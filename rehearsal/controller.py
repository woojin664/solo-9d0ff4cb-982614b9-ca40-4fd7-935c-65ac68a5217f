"""Simulation engine for a StatefulSet rollout and rollback drill.

The model mirrors the important semantics of a StatefulSet with
``podManagementPolicy: OrderedReady``:

* Pods are replaced in descending ordinal order (2, 1, 0).
* Only one pod may be in flight; the next ordinal is touched only after the
  new pod at the current ordinal reports ready.
* A volume claim is bound to exactly one pod instance at a time.  Replacing a
  pod detaches its claim before the new instance is allowed to attach.
* A rollback can be started while an upgrade is mid-flight.  It does not wait
  for the bad pod to become ready; it retires any not-yet-ready upgrade pod
  immediately (including detaching its claim) and restores the baseline image
  from the highest dirty ordinal down.
* Readiness reports are bound to a pod UID.  A report from a pod that has been
  replaced (or from a stale rollout command) is rejected and never advances
  the current rollout.
* With no rollout in flight the operator may scale down (3→2) and back up
  (2→3).  Scaling down retires the highest ordinal and archives its claim;
  the retained claim is restored when that ordinal comes back.  A retained
  claim can also be purged after an explicit confirmation that is bound to
  the scale-down round, so a confirmation from an older round can never
  delete the current round's claim.
* A purge is *accepted* before the files are deleted.  If deletion fails the
  purge stays retryable, and a later scale-up mounts a brand-new claim
  (``-vN`` incarnation) without waiting for the old files to disappear.
* The effective replica count, retained claims and purge records are written
  to disk, so a container restart keeps the scaled state and lets an accepted
  purge be retried.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .store import VolumeStore

IMAGE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-/:@]{0,199}$")

ACTIVE_PHASES = {"in_progress", "paused"}

PURGE_ACCEPTED = "accepted"
PURGE_DELETED = "deleted"
PURGE_FAILED = "failed"
PURGE_INVALIDATED = "invalidated"


class RehearsalError(Exception):
    def __init__(self, message: str, status: int = 409):
        super().__init__(message)
        self.message = message
        self.status = status


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _short(uid: str) -> str:
    return uid.rsplit("-", 1)[-1]


@dataclass
class Pod:
    uid: str
    name: str
    ordinal: int
    image: str
    revision: str
    created_at: str
    ready: bool = False
    ready_at: str | None = None
    terminated_at: str | None = None

    def to_dict(self, can_report_ready: bool = False) -> dict:
        return {
            "uid": self.uid,
            "short_uid": _short(self.uid),
            "name": self.name,
            "ordinal": self.ordinal,
            "image": self.image,
            "revision": self.revision,
            "ready": self.ready,
            "created_at": self.created_at,
            "ready_at": self.ready_at,
            "can_report_ready": can_report_ready,
        }


@dataclass
class RetiredPod:
    uid: str
    name: str
    ordinal: int
    image: str
    revision: str
    was_ready: bool
    terminated_at: str
    reason: str

    def to_dict(self) -> dict:
        return {
            "uid": self.uid,
            "short_uid": _short(self.uid),
            "name": self.name,
            "ordinal": self.ordinal,
            "image": self.image,
            "revision": self.revision,
            "was_ready": self.was_ready,
            "terminated_at": self.terminated_at,
            "reason": self.reason,
        }


@dataclass
class RetainedClaim:
    """A claim kept alive after its ordinal was scaled down.

    ``scale_round`` and ``claim`` together are the idempotency key: a purge
    confirmation must name both, so a confirmation issued for an earlier
    scale-down round (or for a different incarnation of the claim) cannot
    delete this round's data.
    """

    claim: str
    ordinal: int
    round_id: int
    incarnation: int
    retired_uid: str
    retired_image: str
    retained_at: str

    def to_dict(self) -> dict:
        return {
            "claim": self.claim,
            "ordinal": self.ordinal,
            "round": self.round_id,
            "incarnation": self.incarnation,
            "retired_uid": self.retired_uid,
            "retired_image": self.retired_image,
            "retained_at": self.retained_at,
        }


@dataclass
class PurgeRequest:
    id: int
    ordinal: int
    claim: str
    round_id: int
    requested_at: str
    status: str = PURGE_ACCEPTED  # accepted | deleted | failed | invalidated
    attempts: int = 0
    last_error: str | None = None
    updated_at: str | None = None

    @property
    def active(self) -> bool:
        return self.status in {PURGE_ACCEPTED, PURGE_FAILED}

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "ordinal": self.ordinal,
            "claim": self.claim,
            "round": self.round_id,
            "requested_at": self.requested_at,
            "status": self.status,
            "attempts": self.attempts,
            "last_error": self.last_error,
            "updated_at": self.updated_at,
        }


@dataclass
class Rollout:
    id: int
    kind: str  # "upgrade" | "rollback"
    target_image: str
    from_image: str
    targets: list[int]
    pause_between: bool
    started_at: str
    phase: str = "in_progress"
    stage: str = "idle"  # "awaiting_create" | "awaiting_ready" | "idle"
    current: int | None = None
    awaiting_uid: str | None = None
    remaining: list[int] = field(default_factory=list)
    completed: list[int] = field(default_factory=list)
    finished_at: str | None = None

    @property
    def active(self) -> bool:
        return self.phase in ACTIVE_PHASES

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": self.kind,
            "target_image": self.target_image,
            "from_image": self.from_image,
            "targets": list(self.targets),
            "remaining": list(self.remaining),
            "completed": list(self.completed),
            "phase": self.phase,
            "stage": self.stage,
            "current": self.current,
            "awaiting_uid": self.awaiting_uid,
            "pause_between": self.pause_between,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


class RehearsalController:
    def __init__(
        self,
        volume_root: str,
        *,
        replicas: int = 3,
        statefulset: str = "payments",
        stable_image: str = "registry.example.com/payments-api:1.4.2",
        image_choices: list[str] | None = None,
    ):
        self.replicas = replicas
        self.statefulset = statefulset
        self.stable_image = stable_image
        self.image_choices = image_choices or [
            stable_image,
            "registry.example.com/payments-api:1.5.0-rc3",
            "registry.example.com/payments-api:1.5.0",
        ]
        self.store = VolumeStore(volume_root, statefulset)
        self._lock = threading.RLock()
        self.pods: dict[int, Pod] = {}
        self.retired: list[RetiredPod] = []
        self.rollout: Rollout | None = None
        self.rollout_seq = 0
        self.revision_seq = 0
        self.baseline_image: str | None = None
        self.history: list[dict] = []
        self.events: list[dict] = []
        self.started_at = _now()
        self.cluster_path = Path(volume_root) / f"{statefulset}-cluster-state.json"
        self.desired_replicas = replicas
        self.retained: dict[int, RetainedClaim] = {}
        self.purges: list[PurgeRequest] = []
        self.claim_seq: dict[int, int] = {}
        self.purge_seq = 0
        self.scale_seq = 0
        # The effective replica count, retained claims and purge records are
        # durable; volume contents must also survive a restart.  A scaled
        # cluster is reloaded as scaled instead of being forced back to N.
        self._load_cluster_state()
        self._restore_pods(log=False)

    # ------------------------------------------------------------------ setup

    @staticmethod
    def _sample_data(ordinal: int) -> dict:
        return {
            "ordinal": ordinal,
            "tenant": f"tenant-{ordinal + 1:02d}",
            "schema": "orders-v1",
            "orders": [
                {"id": f"ORD-{ordinal}-{i}", "amount": 12.5 * (ordinal + 1) + i}
                for i in range(1, 4)
            ],
            "checksum": f"sha256:sample-{ordinal}-a91f",
        }

    def _seed_volumes(self) -> None:
        for ordinal in range(self.desired_replicas):
            volume = self.store.get(ordinal)
            if volume.retained or volume.data.get("fresh"):
                # A retained claim keeps its own data, and a claim that was
                # reissued after a purge must stay empty; don't dress it up
                # with the sample fixture.
                continue
            self.store.seed(ordinal, self._sample_data(ordinal))

    def _new_uid(self, ordinal: int) -> str:
        return f"{self.statefulset}-{ordinal}-{secrets.token_hex(4)}"

    # ------------------------------------------------------- durable metadata

    def _load_cluster_state(self) -> None:
        try:
            raw = json.loads(self.cluster_path.read_text())
        except (OSError, ValueError):
            return
        if not isinstance(raw, dict):
            return
        desired = raw.get("desired_replicas")
        if isinstance(desired, int) and 1 <= desired <= self.replicas:
            self.desired_replicas = desired
        for item in raw.get("retained") or []:
            try:
                claim = RetainedClaim(
                    claim=str(item["claim"]),
                    ordinal=int(item["ordinal"]),
                    round_id=int(item["round"]),
                    incarnation=int(item.get("incarnation", 1)),
                    retired_uid=str(item.get("retired_uid", "")),
                    retired_image=str(item.get("retired_image", "")),
                    retained_at=str(item.get("retained_at", "")),
                )
            except (KeyError, TypeError, ValueError):
                continue
            self.retained[claim.ordinal] = claim
        for item in raw.get("purges") or []:
            try:
                purge = PurgeRequest(
                    id=int(item["id"]),
                    ordinal=int(item["ordinal"]),
                    claim=str(item["claim"]),
                    round_id=int(item["round"]),
                    requested_at=str(item.get("requested_at", "")),
                    status=str(item.get("status", PURGE_ACCEPTED)),
                    attempts=int(item.get("attempts", 0)),
                    last_error=item.get("last_error"),
                    updated_at=item.get("updated_at"),
                )
            except (KeyError, TypeError, ValueError):
                continue
            self.purges.append(purge)
            self.purge_seq = max(self.purge_seq, purge.id)
        for key in ("purge_seq", "scale_seq"):
            value = raw.get(key)
            if isinstance(value, int):
                setattr(self, key, max(getattr(self, key), value))
        for key, value in (raw.get("claim_seq") or {}).items():
            try:
                self.claim_seq[int(key)] = int(value)
            except (TypeError, ValueError):
                continue

    def _note_incarnation(self, ordinal: int, incarnation: int) -> None:
        self.claim_seq[ordinal] = max(self.claim_seq.get(ordinal, 0), incarnation)

    def _fresh_incarnation(self, ordinal: int) -> int:
        """Never reuse a claim name, even after its files were purged."""
        incarnation = max(
            self.claim_seq.get(ordinal, 0),
            self.store.next_incarnation(ordinal),
        ) + 1
        self._note_incarnation(ordinal, incarnation)
        return incarnation

    def _save_cluster_state(self) -> None:
        payload = {
            "desired_replicas": self.desired_replicas,
            "retained": [c.to_dict() for c in self.retained.values()],
            "purges": [p.to_dict() for p in self.purges[-24:]],
            "purge_seq": self.purge_seq,
            "scale_seq": self.scale_seq,
            "claim_seq": {str(k): v for k, v in sorted(self.claim_seq.items())},
        }
        self.cluster_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.cluster_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        os.replace(tmp, self.cluster_path)

    def _restore_pods(self, *, log: bool = True) -> None:
        self.pods = {}
        self.retired = []
        self.rollout = None
        self.history = []
        self.baseline_image = None
        self.revision_seq = 0
        self.events = []
        self._seed_volumes()
        for ordinal in range(self.desired_replicas):
            retained = self.retained.pop(ordinal, None)
            current = self.store.get(ordinal)
            purge = self._purge_for(ordinal, claim=current.claim)
            image = retained.retired_image if retained is not None else self.stable_image
            if purge is not None and purge.claim == current.claim:
                # An accepted purge owns the claim the ordinal would mount;
                # never mount files that are (or will be) deleted.
                self.store.reincarnate(
                    ordinal, incarnation=self._fresh_incarnation(ordinal)
                )
            elif retained is not None and retained.claim == current.claim:
                # The ordinal is inside the replica range again and its
                # retained claim is still present: boot on the original data.
                self.store.restore(ordinal)
            elif retained is not None:
                self.store.reincarnate(
                    ordinal, incarnation=self._fresh_incarnation(ordinal)
                )
            # Otherwise the live claim on disk is already the current one; the
            # pod simply attaches it.  Restarting must not mint a new claim.
            if not IMAGE_RE.match(image or ""):
                image = self.stable_image
            self.pods[ordinal] = self._make_pod(
                ordinal, image, "restored", ready=True, persist=False
            )
        # A purged ordinal that is back in range now has a fresh claim; the
        # retained entry for it must not linger and be "restored" later.
        for ordinal in list(self.retained):
            if ordinal < self.desired_replicas:
                self.retained.pop(ordinal, None)
        self._reconcile_purges()
        self._save_cluster_state()
        if log:
            self._log(
                f"演练环境已恢复：{self.desired_replicas} 个基线 Pod 就绪，"
                f"留存卷 {len(self.retained)} 个，待清退 {len(self._active_purges())} 个"
            )
        self._assert_volume_ownership()

    def _reconcile_purges(self) -> None:
        """Finish purges whose files are already gone (e.g. crash after delete)."""
        for purge in self.purges:
            if not purge.active or purge.ordinal < self.desired_replicas:
                continue
            if not self.store.retained_file(purge.claim) and (
                purge.ordinal not in self.retained
            ):
                purge.status = PURGE_DELETED
                purge.updated_at = purge.updated_at or _now()

    def _invalidate_purge(self, purge: PurgeRequest, *, reason: str) -> None:
        if purge.status == PURGE_INVALIDATED:
            return
        purge.status = PURGE_INVALIDATED
        purge.updated_at = _now()
        purge.last_error = reason
        self._log(
            f"清退 #{purge.id}（{purge.claim}）已失效：{reason}",
            level="warn",
            ordinal=purge.ordinal,
        )

    def _active_purges(self) -> list[PurgeRequest]:
        return [p for p in self.purges if p.active]

    def _purge_for(self, ordinal: int, *, claim: str | None = None) -> PurgeRequest | None:
        matches = [
            p
            for p in self.purges
            if p.ordinal == ordinal
            and p.active
            and (claim is None or p.claim == claim)
        ]
        return matches[-1] if matches else None

    def _new_revision(self, image: str) -> str:
        self.revision_seq += 1
        tag = image.rsplit(":", 1)[-1] if ":" in image else image
        tag = re.sub(r"[^A-Za-z0-9._-]", "-", tag)[:24]
        return f"rev{self.revision_seq}-{tag}"

    def _log(self, message: str, *, level: str = "info", ordinal: int | None = None,
             uid: str | None = None) -> None:
        entry = {
            "at": _now(),
            "level": level,
            "message": message,
            "ordinal": ordinal,
            "uid": uid,
        }
        self.events.append(entry)
        if len(self.events) > 250:
            del self.events[: len(self.events) - 250]

    def reset(self, *, wipe_volumes: bool = True, log: bool = True) -> None:
        with self._lock:
            if wipe_volumes:
                self.store.reset()
            self.desired_replicas = self.replicas
            self.retained = {}
            self.purges = []
            self.purge_seq = 0
            self.scale_seq = 0
            self._restore_pods(log=False)
            self._save_cluster_state()
            if log:
                self._log(
                    f"演练环境已重置：{self.desired_replicas} 个有序 Pod 均以基线镜像就绪"
                )
            self._assert_volume_ownership()

    def _make_pod(
        self,
        ordinal: int,
        image: str,
        revision: str,
        *,
        ready: bool = False,
        persist: bool = True,
    ) -> Pod:
        pod = Pod(
            uid=self._new_uid(ordinal),
            name=f"{self.statefulset}-{ordinal}",
            ordinal=ordinal,
            image=image,
            revision=revision,
            created_at=_now(),
            ready=ready,
            ready_at=_now() if ready else None,
        )
        volume = self.store.attach(ordinal, pod.uid)
        self._note_incarnation(ordinal, volume.incarnation)
        self.store.write(
            ordinal,
            last_writer=pod.uid,
            last_image=image,
            last_mount_at=pod.created_at,
        )
        if persist:
            self._save_cluster_state()
        self._log(
            f"实例 {pod.name} 已创建（{image}），挂载卷 {volume.claim}",
            ordinal=ordinal,
            uid=pod.uid,
        )
        if ready:
            self._log(f"实例 {pod.name} 就绪", ordinal=ordinal, uid=pod.uid)
        return pod

    # ------------------------------------------------------------- operations

    def start_upgrade(self, image: str, *, pause_between: bool = False) -> dict:
        with self._lock:
            image = (image or "").strip()
            if not IMAGE_RE.match(image):
                raise RehearsalError("目标镜像格式不合法", 400)
            if self.rollout and self.rollout.active:
                raise RehearsalError("已有进行中的升级或回滚，请先继续或回滚", 409)
            missing = [o for o in range(self.desired_replicas) if o not in self.pods]
            if missing:
                raise RehearsalError(f"实例 {sorted(missing)} 缺失，无法开始升级", 409)
            if self.desired_replicas != self.replicas:
                raise RehearsalError(
                    f"当前已缩容到 {self.desired_replicas} 个副本，"
                    "请先扩回再发起升级",
                    409,
                )
            not_ready = [o for o, p in sorted(self.pods.items()) if not p.ready]
            if not_ready:
                raise RehearsalError(f"实例 {not_ready} 尚未就绪，StatefulSet 不允许滚动升级", 409)
            images = {p.image for p in self.pods.values()}
            if len(images) != 1:
                raise RehearsalError("各实例镜像不一致，请先回滚收敛", 409)
            current_image = images.pop()
            if image == current_image:
                raise RehearsalError("目标镜像与当前运行镜像相同", 409)

            self.baseline_image = current_image
            self.rollout_seq += 1
            rollout = Rollout(
                id=self.rollout_seq,
                kind="upgrade",
                target_image=image,
                from_image=current_image,
                targets=list(range(self.desired_replicas - 1, -1, -1)),
                pause_between=bool(pause_between),
                started_at=_now(),
                remaining=list(range(self.desired_replicas - 1, -1, -1)),
            )
            self.rollout = rollout
            self._log(
                f"发起升级 #{rollout.id}：{current_image} → {image}，倒序 {rollout.targets}",
                ordinal=None,
            )
            self._begin_ordinal(rollout, rollout.remaining[0])
            return self.state()

    def start_rollback(self, *, expected_rollout_id: int | None = None) -> dict:
        with self._lock:
            if self.rollout and self.rollout.active and expected_rollout_id is not None:
                if self.rollout.id != expected_rollout_id:
                    raise RehearsalError("回滚请求已过期：活动操作已变化", 409)
            if self.baseline_image is None:
                raise RehearsalError("没有可回滚的基线：尚未发起过升级", 409)
            if self.rollout and self.rollout.active and self.rollout.kind == "rollback":
                raise RehearsalError("回滚已在进行中，请先继续完成或重置演练", 409)

            dirty = [
                o for o in range(self.desired_replicas)
                if o not in self.pods
                or self.pods[o].image != self.baseline_image
                or not self.pods[o].ready
            ]
            if not dirty:
                raise RehearsalError("当前没有偏离基线的实例，无需回滚", 409)

            previous = self.rollout
            if previous and previous.active:
                previous.phase = "aborted"
                previous.stage = "idle"
                previous.current = None
                previous.awaiting_uid = None
                previous.finished_at = _now()
                self._archive(previous, "aborted")
                self._log(
                    f"升级 #{previous.id} 被回滚中止，未建成的实例立即失效",
                    level="warn",
                )

            # Revoke volumes from not-yet-ready upgrade pods right away.  These
            # pods must never take over a claim after rollback is in effect.
            for ordinal in dirty:
                pod = self.pods.get(ordinal)
                if pod is not None and not pod.ready and pod.image != self.baseline_image:
                    self._retire(ordinal, pod, reason="回滚生效，未建成实例被撤销")

            self.rollout_seq += 1
            from_images = sorted(
                {p.image for p in self.pods.values()} or {previous.target_image if previous else "mixed"}
            )
            rollout = Rollout(
                id=self.rollout_seq,
                kind="rollback",
                target_image=self.baseline_image,
                from_image=" / ".join(from_images),
                targets=sorted(dirty, reverse=True),
                pause_between=False,
                started_at=_now(),
                remaining=sorted(dirty, reverse=True),
            )
            self.rollout = rollout
            self._log(
                f"发起回滚 #{rollout.id} → {self.baseline_image}，倒序 {rollout.targets}；"
                "无需等待坏实例就绪",
                level="warn",
            )
            self._begin_ordinal(rollout, rollout.remaining[0])
            return self.state()

    def continue_rollout(self, *, rollout_id: int | None = None) -> dict:
        with self._lock:
            rollout = self._require_active(rollout_id)
            if rollout.stage != "awaiting_create" or rollout.current is None:
                raise RehearsalError("当前没有停在“拆旧/建新之间”的步骤", 409)
            if rollout.current in self.pods:
                raise RehearsalError("该序号已有运行中的实例，拒绝重复建新", 409)
            rollout.phase = "in_progress"
            self._create_current(rollout)
            return self.state()

    def set_pause(self, enabled: bool, *, rollout_id: int | None = None) -> dict:
        with self._lock:
            rollout = self._require_active(rollout_id)
            rollout.pause_between = bool(enabled)
            self._log(
                "后续重建将在拆旧与建新之间暂停" if enabled else "后续重建将连续执行",
                ordinal=rollout.current,
            )
            return self.state()

    def report_ready(self, ordinal: int, uid: str, *, rollout_id: int | None = None) -> dict:
        with self._lock:
            pod = self.pods.get(ordinal)
            if pod is None or not uid or pod.uid != uid:
                raise RehearsalError(
                    "拒绝就绪上报：该实例已被替换或不存在，迟到的上报不能推进重建",
                    409,
                )
            if pod.ready:
                raise RehearsalError("该实例已经是就绪状态，重复上报被忽略", 409)
            rollout = self.rollout
            if (
                rollout is None
                or not rollout.active
                or (rollout_id is not None and rollout.id != rollout_id)
                or rollout.stage != "awaiting_ready"
                or rollout.current != ordinal
                or rollout.awaiting_uid != uid
            ):
                raise RehearsalError(
                    "拒绝就绪上报：该实例不属于当前等待步骤，重建不推进",
                    409,
                )

            pod.ready = True
            pod.ready_at = _now()
            self._log(f"实例 {pod.name}（{pod.image}）上报就绪", ordinal=ordinal, uid=uid)
            self._complete_current(rollout)
            return self.state()

    def _require_active(self, rollout_id: int | None) -> Rollout:
        rollout = self.rollout
        if rollout is None or not rollout.active:
            raise RehearsalError("当前没有进行中的升级或回滚", 409)
        if rollout_id is not None and rollout.id != rollout_id:
            raise RehearsalError("操作已过期：活动操作已变化", 409)
        return rollout

    # ------------------------------------------------------------- scale down/up

    def _require_idle_for_scale(self) -> None:
        if self.rollout and self.rollout.active:
            raise RehearsalError(
                "有进行中的升级或回滚，完成或撤回后才能缩容/扩回", 409
            )
        not_ready = [o for o, p in sorted(self.pods.items()) if not p.ready]
        if not_ready:
            raise RehearsalError(f"实例 {not_ready} 尚未就绪，不能缩容/扩回", 409)

    def _current_image(self) -> str:
        images = {p.image for p in self.pods.values()}
        return images.pop() if len(images) == 1 else self.stable_image

    def scale_down(self, *, expected_replicas: int | None = None) -> dict:
        with self._lock:
            self._require_idle_for_scale()
            if expected_replicas is not None and expected_replicas != self.desired_replicas:
                raise RehearsalError(
                    "缩容请求已过期：当前副本数已变化", 409
                )
            if self.desired_replicas <= 1:
                raise RehearsalError("至少保留 1 个副本，不能继续缩容", 409)
            ordinal = self.desired_replicas - 1
            pod = self.pods.get(ordinal)
            if pod is None:
                raise RehearsalError(f"序号 {ordinal} 当前没有运行实例，拒绝缩容", 409)
            purge = self._purge_for(ordinal, claim=self.store.get(ordinal).claim)
            if purge is not None:
                raise RehearsalError(
                    f"序号 {ordinal} 的清退 #{purge.id} 已受理，请先重试删除旧卷",
                    409,
                )

            self.scale_seq += 1
            round_id = self.scale_seq
            image = pod.image
            self._retire(ordinal, pod, reason="缩容卸下，卷留存待扩回")
            # Move the claim to the retained set on top of the detach performed
            # by _retire, keeping the same claim name and data.
            volume = self.store.archive(ordinal, pod.uid)
            self.retained[ordinal] = RetainedClaim(
                claim=volume.claim,
                ordinal=ordinal,
                round_id=round_id,
                incarnation=volume.incarnation,
                retired_uid=pod.uid,
                retired_image=image,
                retained_at=_now(),
            )
            self.desired_replicas = ordinal
            self._save_cluster_state()
            self._log(
                f"已缩容到 {self.desired_replicas} 个副本：卸下 {pod.name}，"
                f"留存卷 {volume.claim}（第 {round_id} 轮缩容）",
                level="warn",
                ordinal=ordinal,
                uid=pod.uid,
            )
            self._assert_volume_ownership()
            return self.state()

    def scale_up(self, *, expected_replicas: int | None = None) -> dict:
        with self._lock:
            self._require_idle_for_scale()
            if expected_replicas is not None and expected_replicas != self.desired_replicas:
                raise RehearsalError("扩容请求已过期：当前副本数已变化", 409)
            if self.desired_replicas >= self.replicas:
                raise RehearsalError(
                    f"副本数已是上限 {self.replicas}，无需扩回", 409
                )
            ordinal = self.desired_replicas
            if ordinal in self.pods:
                raise RehearsalError(f"序号 {ordinal} 已有运行实例，拒绝重复建新", 409)

            retained = self.retained.pop(ordinal, None)
            current = self.store.get(ordinal)
            purge = self._purge_for(ordinal, claim=current.claim)
            image = retained.retired_image if retained is not None else self._current_image()
            recovered = False
            purged_claim = None
            if purge is not None:
                # An accepted purge owns this claim; its delete may still be
                # running or failing.  Give the pod a new claim right away and
                # leave the old files to the purge.  Skip every claim name ever
                # used for this ordinal so a completed purge is not reissued.
                purged_claim = purge.claim
                self.store.reincarnate(
                    ordinal, incarnation=self._fresh_incarnation(ordinal)
                )
            elif current.retained:
                # The retained claim is still around: boot on the original data.
                self.store.restore(ordinal)
                recovered = True
            elif retained is not None and retained.claim == current.claim:
                self.store.restore(ordinal)
                recovered = True
            else:
                # A different incarnation already exists, or the ordinal was
                # purged earlier.  Never reuse a claim name that has been
                # purged; otherwise keep the current live claim.
                if any(p.ordinal == ordinal for p in self.purges):
                    self.store.reincarnate(
                        ordinal, incarnation=self._fresh_incarnation(ordinal)
                    )
                # Otherwise the current live claim is the one to mount.
            # Restore the image the ordinal ran with before the scale-down, so
            # scaling cannot silently mix a rolled image with the baseline.
            if not IMAGE_RE.match(image or ""):
                image = self.stable_image
            pod = self._make_pod(ordinal, image, "scale-up", ready=True, persist=False)

            self.pods[ordinal] = pod
            self.desired_replicas = ordinal + 1
            self._save_cluster_state()
            if recovered:
                claim_name = retained.claim if retained is not None else current.claim
                self._log(
                    f"已扩回到 {self.desired_replicas} 个副本：{pod.name} 领到留存卷 "
                    f"{claim_name}，沿用原数据启动",
                    level="success",
                    ordinal=ordinal,
                    uid=pod.uid,
                )
            elif purged_claim is not None:
                self._log(
                    f"已扩回到 {self.desired_replicas} 个副本：{pod.name} 以新卷 "
                    f"{self.store.get(ordinal).claim} 启动；旧卷 {purged_claim} 仍归清退，"
                    "可继续重试删除",
                    level="warn",
                    ordinal=ordinal,
                    uid=pod.uid,
                )
            else:
                self._log(
                    f"已扩回到 {self.desired_replicas} 个副本：{pod.name} 以新卷启动",
                    level="warn",
                    ordinal=ordinal,
                    uid=pod.uid,
                )
            self._assert_volume_ownership()
            return self.state()

    def confirm_purge(
        self,
        ordinal: int,
        *,
        round_id: int | None = None,
        claim: str | None = None,
    ) -> dict:
        """Accept a purge request for a retained claim.

        Acceptance happens before any file deletion.  The confirmation must
        name the scale-down round (and optionally the claim), so a page left
        open from a previous round cannot purge the current round's claim.
        """
        with self._lock:
            self._require_idle_for_scale()
            retained = self.retained.get(ordinal)
            if retained is None:
                raise RehearsalError(
                    f"序号 {ordinal} 没有留存卷可清退", 409
                )
            if round_id is None:
                raise RehearsalError(
                    "清退确认缺少缩容轮次，无法确认是本轮的卷", 400
                )
            if round_id != retained.round_id:
                raise RehearsalError(
                    f"清退确认已过期：该确认属于第 {round_id} 轮缩容，"
                    f"当前留存卷属于第 {retained.round_id} 轮",
                    409,
                )
            if claim is not None and claim != retained.claim:
                raise RehearsalError(
                    f"清退确认与留存卷不符：确认的是 {claim}，当前为 {retained.claim}",
                    409,
                )
            existing = self._purge_for(ordinal, claim=retained.claim)
            if existing is not None:
                raise RehearsalError(
                    f"清退 #{existing.id} 已受理，可重试删除该卷",
                    409,
                )

            self.purge_seq += 1
            purge = PurgeRequest(
                id=self.purge_seq,
                ordinal=ordinal,
                claim=retained.claim,
                round_id=retained.round_id,
                requested_at=_now(),
                status=PURGE_ACCEPTED,
                updated_at=_now(),
            )
            self.purges.append(purge)
            del self.retained[ordinal]
            # Accepting the purge is durable before the delete is attempted.
            self._save_cluster_state()
            self._log(
                f"清退 #{purge.id} 已受理：序号 {ordinal} 的留存卷 {purge.claim}"
                f"（第 {purge.round_id} 轮缩容）",
                level="warn",
                ordinal=ordinal,
            )
            self._attempt_purge(purge)
            return self.state()

    def retry_purge(self, purge_id: int, *, expected_claim: str | None = None) -> dict:
        with self._lock:
            self._require_idle_for_scale()
            purge = next((p for p in self.purges if p.id == purge_id), None)
            if purge is None:
                raise RehearsalError(f"清退 #{purge_id} 不存在", 404)
            if expected_claim is not None and expected_claim != purge.claim:
                raise RehearsalError(
                    f"重试请求与清退记录不符：请求 {expected_claim}，记录 {purge.claim}",
                    409,
                )
            if purge.status == PURGE_INVALIDATED:
                raise RehearsalError(
                    f"清退 #{purge.id} 已失效（扩回先行），无需重试", 409
                )
            if purge.status == PURGE_DELETED:
                raise RehearsalError(f"清退 #{purge.id} 已完成，无需重试", 409)
            self._attempt_purge(purge)
            return self.state()

    def _attempt_purge(self, purge: PurgeRequest) -> None:
        purge.attempts += 1
        purge.updated_at = _now()
        try:
            self.store.delete_claim(purge.claim)
        except OSError as exc:
            purge.status = PURGE_FAILED
            purge.last_error = str(exc)
            self._log(
                f"清退 #{purge.id} 删除卷 {purge.claim} 失败：{exc}；可重试",
                level="warn",
                ordinal=purge.ordinal,
            )
        else:
            purge.status = PURGE_DELETED
            purge.last_error = None
            self._log(
                f"清退 #{purge.id} 完成：已删除留存卷 {purge.claim}",
                level="success",
                ordinal=purge.ordinal,
            )
        self._save_cluster_state()

    # ------------------------------------------------------------ state machine

    def _begin_ordinal(self, rollout: Rollout, ordinal: int) -> None:
        rollout.current = ordinal
        rollout.awaiting_uid = None
        self._teardown(ordinal, rollout)
        if rollout.pause_between:
            rollout.stage = "awaiting_create"
            rollout.phase = "paused"
            self._log(
                f"实例 {self.statefulset}-{ordinal} 旧 Pod 已拆除；"
                f"{'升级' if rollout.kind == 'upgrade' else '回滚'}按设置在建新前暂停",
                level="warn",
                ordinal=ordinal,
            )
            return
        self._create_current(rollout)

    def _create_current(self, rollout: Rollout) -> None:
        assert rollout.current is not None
        ordinal = rollout.current
        if ordinal in self.pods:
            raise RehearsalError("卷已被其他实例占用，拒绝建新", 409)
        revision = self._new_revision(rollout.target_image)
        pod = self._make_pod(ordinal, rollout.target_image, revision)
        self.pods[ordinal] = pod
        rollout.stage = "awaiting_ready"
        rollout.awaiting_uid = pod.uid
        self._log(
            f"实例 {pod.name} 等待就绪后才能推进到下一个序号",
            ordinal=ordinal,
            uid=pod.uid,
        )

    def _teardown(self, ordinal: int, rollout: Rollout) -> None:
        pod = self.pods.get(ordinal)
        if pod is not None:
            self._retire(ordinal, pod, reason=f"{rollout.kind} 替换")
        else:
            self._log(
                f"序号 {ordinal} 当前无运行实例，直接进入重建",
                ordinal=ordinal,
            )

    def _retire(self, ordinal: int, pod: Pod, *, reason: str) -> None:
        pod.terminated_at = _now()
        self.store.detach(ordinal, pod.uid)
        self.retired.append(
            RetiredPod(
                uid=pod.uid,
                name=pod.name,
                ordinal=ordinal,
                image=pod.image,
                revision=pod.revision,
                was_ready=pod.ready,
                terminated_at=pod.terminated_at,
                reason=reason,
            )
        )
        if len(self.retired) > 12:
            del self.retired[: len(self.retired) - 12]
        self.pods.pop(ordinal, None)
        self._log(
            f"实例 {pod.name} 已拆除（UID {_short(pod.uid)}，{reason}），卷已解绑",
            level="warn",
            ordinal=ordinal,
            uid=pod.uid,
        )

    def _complete_current(self, rollout: Rollout) -> None:
        ordinal = rollout.current
        assert ordinal is not None
        if ordinal in rollout.remaining:
            rollout.remaining.remove(ordinal)
        rollout.completed.append(ordinal)
        rollout.stage = "idle"
        rollout.current = None
        rollout.awaiting_uid = None
        if rollout.remaining:
            self._log(
                f"序号 {ordinal} 已完成；继续处理 {rollout.remaining[0]}",
                ordinal=ordinal,
            )
            self._begin_ordinal(rollout, rollout.remaining[0])
        else:
            rollout.phase = "completed"
            rollout.finished_at = _now()
            self._archive(rollout, "completed")
            if rollout.kind == "upgrade":
                self._log(
                    f"升级 #{rollout.id} 完成：全部实例运行 {rollout.target_image}",
                    level="success",
                )
            else:
                self._log(
                    f"回滚 #{rollout.id} 完成：全部实例恢复 {rollout.target_image}",
                    level="success",
                )
                self.baseline_image = None

    def _archive(self, rollout: Rollout, result: str) -> None:
        self.history.append(
            {
                "id": rollout.id,
                "kind": rollout.kind,
                "target_image": rollout.target_image,
                "from_image": rollout.from_image,
                "result": result,
                "started_at": rollout.started_at,
                "finished_at": rollout.finished_at or _now(),
            }
        )
        if len(self.history) > 20:
            del self.history[: len(self.history) - 20]

    # --------------------------------------------------------------- reporting

    def _assert_volume_ownership(self) -> list[str]:
        issues: list[str] = []
        owners: dict[str, int] = {}
        for ordinal, pod in self.pods.items():
            if pod.uid in owners:
                issues.append(f"实例 UID 重复：{pod.uid}")
            owners[pod.uid] = ordinal
        for ordinal, volume in self.store.snapshot().items():
            if volume["owner"] is not None and volume["owner"] not in owners:
                issues.append(
                    f"卷 {volume['claim']} 归属未知实例 {volume['owner']}，违反独占"
                )
            pod = self.pods.get(ordinal)
            if pod is not None and volume["owner"] != pod.uid:
                issues.append(
                    f"卷 {volume['claim']} 未绑定到序号 {ordinal} 的当前实例"
                )
            if pod is not None and volume["retained"]:
                issues.append(
                    f"卷 {volume['claim']} 仍标记为留存，却已被序号 {ordinal} 挂载"
                )
        if len(owners) != len(self.pods):
            issues.append("实例集合不一致")
        if not (self.rollout and self.rollout.active) and set(self.pods) != set(
            range(self.desired_replicas)
        ):
            # A missing pod is expected while a rollout has torn one down;
            # only flag it when no rollout explains the gap.
            issues.append(
                f"运行实例序号 {sorted(self.pods)} 与生效副本数 {self.desired_replicas} 不符"
            )
        for ordinal in self.retained:
            if ordinal < self.desired_replicas:
                issues.append(f"留存卷序号 {ordinal} 已回到副本范围内")
        return issues

    def _can_report(self, ordinal: int, pod: Pod) -> bool:
        rollout = self.rollout
        return bool(
            rollout
            and rollout.active
            and rollout.stage == "awaiting_ready"
            and rollout.current == ordinal
            and rollout.awaiting_uid == pod.uid
            and not pod.ready
        )

    def state(self) -> dict:
        with self._lock:
            pods = []
            for ordinal in range(self.replicas - 1, -1, -1):
                pod = self.pods.get(ordinal)
                retained = self.retained.get(ordinal)
                entry = {
                    "ordinal": ordinal,
                    "pod": pod.to_dict(self._can_report(ordinal, pod)) if pod else None,
                    "volume": self.store.get(ordinal).to_dict(),
                    "claim_owner_pod": (
                        self.pods[ordinal].name if ordinal in self.pods else None
                    ),
                    "retained": retained.to_dict() if retained else None,
                }
                active = self._purge_for(ordinal)
                entry["purge"] = active.to_dict() if active else None
                pods.append(entry)
            volumes = self.store.snapshot()
            owners = [v["owner"] for v in volumes.values() if v["owner"]]
            issues = self._assert_volume_ownership()
            return {
                "statefulset": self.statefulset,
                "replicas": self.desired_replicas,
                "max_replicas": self.replicas,
                "configured_replicas": self.replicas,
                "stable_image": self.stable_image,
                "baseline_image": self.baseline_image,
                "images": list(self.image_choices),
                "pods": pods,
                "rollout": self.rollout.to_dict() if self.rollout else None,
                "history": list(reversed(self.history[-10:])),
                "retired": [r.to_dict() for r in reversed(self.retired[-8:])],
                "events": list(reversed(self.events[-40:])),
                "large_to_small": [
                    self.desired_replicas - 1 - i for i in range(self.desired_replicas)
                ],
                "retained": [c.to_dict() for c in self.retained.values()],
                "purges": [p.to_dict() for p in reversed(self.purges[-8:])],
                "scale_round": self.scale_seq,
                "invariants": {
                    "ok": len(owners) == len(set(owners)) and not issues,
                    "issues": issues,
                },
                "now": _now(),
            }

