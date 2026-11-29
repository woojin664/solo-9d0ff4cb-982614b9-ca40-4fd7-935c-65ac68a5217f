"""Durable volume data for the rehearsal.

The real StatefulSet mounts a PersistentVolumeClaim per ordinal.  Here a
volume is simply a JSON file; the claim name is ``data-<statefulset>-<ordinal>``.
A volume is "owned" by at most one pod at a time: ownership changes only
inside ``VolumeStore.attach``, which detaches any other pod before attaching
the new one.

Scale-down keeps the claim instead of deleting it.  ``archive`` moves the
file into the ``retained/`` directory and ``restore`` brings it back when the
ordinal is recreated.  ``delete_claim`` is the purge path used after the
operator confirms the retained claim is no longer needed.  A purged claim
name is never reused: the next volume for that ordinal gets an ``-vN``
incarnation suffix, so a failed or partially finished delete can never be
mounted again.
"""

from __future__ import annotations

import copy
import json
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path


def _parse_incarnation(claim: str) -> int:
    marker = claim.rsplit("-v", 1)
    if len(marker) == 2 and marker[1].isdigit():
        return int(marker[1])
    return 1


@dataclass
class Volume:
    claim: str
    ordinal: int
    data: dict = field(default_factory=dict)
    owner: str | None = None
    generation: int = 0  # bumped on every attach/detach
    retained: bool = False
    incarnation: int = 1  # >1 after a confirmed purge reissues the claim name

    def to_dict(self) -> dict:
        return {
            "claim": self.claim,
            "ordinal": self.ordinal,
            "owner": self.owner,
            "generation": self.generation,
            "retained": self.retained,
            "data": copy.deepcopy(self.data),
        }


class VolumeStore:
    """File-per-claim persistent volume store with exclusive ownership."""

    def __init__(self, root: str | os.PathLike[str], statefulset: str):
        self.root = Path(root)
        self.statefulset = statefulset
        self.root.mkdir(parents=True, exist_ok=True)
        self.retained_root = self.root / "retained"
        self.retained_root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._volumes: dict[int, Volume] = {}
        self._load()

    def claim_name(self, ordinal: int, incarnation: int = 1) -> str:
        base = f"data-{self.statefulset}-{ordinal}"
        return base if incarnation <= 1 else f"{base}-v{incarnation}"

    def _path(self, ordinal: int, incarnation: int = 1) -> Path:
        return self.root / f"{self.claim_name(ordinal, incarnation)}.json"

    def _retained_path(self, ordinal: int, incarnation: int = 1) -> Path:
        return self.retained_root / f"{self.claim_name(ordinal, incarnation)}.json"

    def seed(self, ordinal: int, data: dict) -> None:
        with self._lock:
            vol = self._volumes.get(ordinal)
            if vol is None:
                vol = Volume(self.claim_name(ordinal), ordinal)
                self._volumes[ordinal] = vol
            for k, v in data.items():
                vol.data.setdefault(k, v)
            vol.data["ordinal"] = ordinal
            self._persist(vol)

    def _persist(self, vol: Volume) -> None:
        base = (
            self._retained_path(vol.ordinal, vol.incarnation)
            if vol.retained
            else self._path(vol.ordinal, vol.incarnation)
        )
        base.parent.mkdir(parents=True, exist_ok=True)
        tmp = base.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(
                {"claim": vol.claim, "ordinal": vol.ordinal, "data": vol.data},
                indent=2,
                sort_keys=True,
            )
            + "\n"
        )
        os.replace(tmp, base)

    @staticmethod
    def _read(path: Path) -> dict | None:
        try:
            raw = json.loads(path.read_text())
        except (OSError, ValueError):
            return None
        return raw if isinstance(raw.get("ordinal"), int) else None

    def _load(self) -> None:
        live: set[int] = set()
        for path in sorted(self.root.glob("data-*.json")):
            raw = self._read(path)
            if raw is None:
                continue
            ordinal = raw["ordinal"]
            claim = raw.get("claim", self.claim_name(ordinal))
            incarnation = _parse_incarnation(claim)
            previous = self._volumes.get(ordinal)
            if previous is not None and previous.incarnation > incarnation:
                continue
            self._volumes[ordinal] = Volume(
                claim=claim,
                ordinal=ordinal,
                data=raw.get("data", {}),
                incarnation=incarnation,
            )
            live.add(ordinal)
        # Retained claims live in a subdirectory.  A live claim always wins;
        # among retained files the newest incarnation wins, so leftovers from
        # an interrupted purge can never shadow the current claim.
        for path in sorted(self.retained_root.glob("data-*.json")):
            raw = self._read(path)
            if raw is None:
                continue
            ordinal = raw["ordinal"]
            if ordinal in live:
                continue
            claim = raw.get("claim", self.claim_name(ordinal))
            incarnation = _parse_incarnation(claim)
            previous = self._volumes.get(ordinal)
            if previous is not None and previous.incarnation > incarnation:
                continue
            self._volumes[ordinal] = Volume(
                claim=claim,
                ordinal=ordinal,
                data=raw.get("data", {}),
                retained=True,
                incarnation=incarnation,
            )

    def retained_file(self, claim: str) -> bool:
        return (self.retained_root / f"{claim}.json").exists()

    def get(self, ordinal: int) -> Volume:
        with self._lock:
            vol = self._volumes.get(ordinal)
            if vol is None:
                vol = Volume(self.claim_name(ordinal), ordinal, data={"ordinal": ordinal})
                self._volumes[ordinal] = vol
            return vol

    def attach(self, ordinal: int, pod_uid: str) -> Volume:
        """Give the claim to ``pod_uid``, detaching any previous owner."""
        with self._lock:
            vol = self.get(ordinal)
            if vol.owner is not None and vol.owner != pod_uid:
                vol.owner = None
                vol.generation += 1
            if vol.owner != pod_uid:
                vol.owner = pod_uid
                vol.generation += 1
                vol.data.setdefault("mounts", 0)
                vol.data["mounts"] = int(vol.data["mounts"]) + 1
            self._persist(vol)
            return vol

    def detach(self, ordinal: int, pod_uid: str) -> None:
        with self._lock:
            vol = self.get(ordinal)
            if vol.owner == pod_uid:
                vol.owner = None
                vol.generation += 1
                self._persist(vol)

    def archive(self, ordinal: int, pod_uid: str) -> Volume:
        """Release the claim and move it to the retained set.

        The data file is moved, not deleted, so recreating the ordinal can
        restore the exact same contents.  The claim name is preserved.
        """
        with self._lock:
            vol = self.get(ordinal)
            if vol.owner == pod_uid:
                vol.owner = None
                vol.generation += 1
            vol.retained = True
            self._persist(vol)
            live = self._path(ordinal, vol.incarnation)
            if live.exists():
                try:
                    live.unlink()
                except FileNotFoundError:
                    pass
            return vol

    def restore(self, ordinal: int) -> Volume:
        """Bring a retained claim back to the live directory."""
        with self._lock:
            vol = self.get(ordinal)
            vol.retained = False
            self._persist(vol)
            retained = self._retained_path(ordinal, vol.incarnation)
            if retained.exists():
                try:
                    retained.unlink()
                except FileNotFoundError:
                    pass
            return vol

    def reincarnate(self, ordinal: int, incarnation: int | None = None) -> Volume:
        """Give the ordinal a brand-new, empty claim.

        The previous claim file (live or retained) is intentionally left in
        place: when a purge has already been accepted, that file is owned by
        the purge and may still be in the middle of being deleted.  The new
        claim gets a different incarnation suffix so the two can never be
        confused.  Callers may pass an explicit (higher) incarnation so a
        claim name that was already purged is never reissued.
        """
        with self._lock:
            old = self._volumes.get(ordinal)
            previous_claim = old.claim if old is not None else None
            current = (old.incarnation + 1) if old is not None else 2
            if incarnation is None or incarnation < current:
                incarnation = current
            vol = Volume(
                claim=self.claim_name(ordinal, incarnation),
                ordinal=ordinal,
                data={"ordinal": ordinal, "fresh": True},
                incarnation=incarnation,
            )
            self._volumes[ordinal] = vol
            self._persist(vol)
            # A fresh volume starts empty; make sure no stale live file under
            # the old plain claim name is ever loaded for this ordinal.
            if previous_claim and previous_claim != vol.claim:
                old_path = self.root / f"{previous_claim}.json"
                if old_path.exists():
                    try:
                        old_path.unlink()
                    except FileNotFoundError:
                        pass
            return vol

    def next_incarnation(self, ordinal: int) -> int:
        """One above every incarnation currently on disk for this ordinal."""
        with self._lock:
            highest = 0
            for folder in (self.root, self.retained_root):
                for path in folder.glob("data-*.json"):
                    raw = self._read(path)
                    if raw is None or raw["ordinal"] != ordinal:
                        continue
                    highest = max(
                        highest,
                        _parse_incarnation(raw.get("claim", "")),
                    )
            current = self._volumes.get(ordinal)
            if current is not None:
                highest = max(highest, current.incarnation)
            return highest + 1

    def delete_claim(self, claim: str) -> None:
        """Delete every file belonging to ``claim``.

        Deleting by claim name (not ordinal) means a purge keeps targeting the
        *original* claim even after the ordinal has been recreated on a newer
        incarnation.  Raise ``OSError`` when nothing could be deleted so the
        caller can keep the purge retryable.
        """
        with self._lock:
            paths = [
                self.root / f"{claim}.json",
                self.retained_root / f"{claim}.json",
            ]
            deleted = False
            for path in paths:
                if path.exists():
                    path.unlink()
                    deleted = True
            if not deleted:
                raise FileNotFoundError(f"卷 {claim} 已无可删除的文件")
            for ordinal, vol in list(self._volumes.items()):
                if vol.claim == claim and not vol.owner:
                    self._volumes.pop(ordinal, None)

    def write(self, ordinal: int, **values) -> Volume:
        with self._lock:
            vol = self.get(ordinal)
            vol.data.update(values)
            self._persist(vol)
            return vol

    def reset(self) -> None:
        with self._lock:
            for path in self.root.glob("data-*.json"):
                try:
                    path.unlink()
                except FileNotFoundError:
                    pass
            if self.retained_root.exists():
                for path in self.retained_root.glob("data-*.json"):
                    try:
                        path.unlink()
                    except FileNotFoundError:
                        pass
            self._volumes.clear()

    def snapshot(self) -> dict[int, dict]:
        with self._lock:
            return {o: v.to_dict() for o, v in sorted(self._volumes.items())}
