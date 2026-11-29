"""Durable volume data for the rehearsal.

The real StatefulSet mounts a PersistentVolumeClaim per ordinal.  Here a
volume is simply a JSON file named after the claim; the claim name is
``data-<statefulset>-<ordinal>``.  A volume is "owned" by at most one pod at a
time: ownership changes only inside ``VolumeStore.attach``, which detaches any
other pod before attaching the new one.
"""

from __future__ import annotations

import copy
import json
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Volume:
    claim: str
    ordinal: int
    data: dict = field(default_factory=dict)
    owner: str | None = None
    generation: int = 0  # bumped on every attach/detach

    def to_dict(self) -> dict:
        return {
            "claim": self.claim,
            "ordinal": self.ordinal,
            "owner": self.owner,
            "generation": self.generation,
            "data": copy.deepcopy(self.data),
        }


class VolumeStore:
    """File-per-claim persistent volume store with exclusive ownership."""

    def __init__(self, root: str | os.PathLike[str], statefulset: str):
        self.root = Path(root)
        self.statefulset = statefulset
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._volumes: dict[int, Volume] = {}
        self._load()

    def claim_name(self, ordinal: int) -> str:
        return f"data-{self.statefulset}-{ordinal}"

    def _path(self, ordinal: int) -> Path:
        return self.root / f"{self.claim_name(ordinal)}.json"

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
        tmp = self._path(vol.ordinal).with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(
                {"claim": vol.claim, "ordinal": vol.ordinal, "data": vol.data},
                indent=2,
                sort_keys=True,
            )
            + "\n"
        )
        os.replace(tmp, self._path(vol.ordinal))

    def _load(self) -> None:
        for path in sorted(self.root.glob("data-*.json")):
            try:
                raw = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            ordinal = raw.get("ordinal")
            if not isinstance(ordinal, int):
                continue
            self._volumes[ordinal] = Volume(
                claim=raw.get("claim", self.claim_name(ordinal)),
                ordinal=ordinal,
                data=raw.get("data", {}),
            )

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
            self._volumes.clear()

    def snapshot(self) -> dict[int, dict]:
        with self._lock:
            return {o: v.to_dict() for o, v in sorted(self._volumes.items())}
