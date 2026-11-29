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
"""

from __future__ import annotations

import re
import secrets
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .store import VolumeStore

IMAGE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-/:@]{0,199}$")

ACTIVE_PHASES = {"in_progress", "paused"}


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
        # Preserve volume contents across container restarts; only seed keys
        # that are absent so the per-ordinal sample data survives a restart.
        self.reset(wipe_volumes=False, log=False)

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
        for ordinal in range(self.replicas):
            self.store.seed(ordinal, self._sample_data(ordinal))

    def _new_uid(self, ordinal: int) -> str:
        return f"{self.statefulset}-{ordinal}-{secrets.token_hex(4)}"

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
            self._seed_volumes()
            self.pods = {}
            self.retired = []
            self.rollout = None
            self.history = []
            self.baseline_image = None
            self.revision_seq = 0
            self.events = []
            for ordinal in range(self.replicas):
                pod = self._make_pod(ordinal, self.stable_image, "baseline", ready=True)
                self.pods[ordinal] = pod
            if log:
                self._log("演练环境已重置：三个有序 Pod 均以基线镜像就绪")
            self._assert_volume_ownership()

    def _make_pod(self, ordinal: int, image: str, revision: str, *, ready: bool = False) -> Pod:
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
        self.store.write(
            ordinal,
            last_writer=pod.uid,
            last_image=image,
            last_mount_at=pod.created_at,
        )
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
            missing = [o for o in range(self.replicas) if o not in self.pods]
            if missing:
                raise RehearsalError(f"实例 {sorted(missing)} 缺失，无法开始升级", 409)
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
                targets=list(range(self.replicas - 1, -1, -1)),
                pause_between=bool(pause_between),
                started_at=_now(),
                remaining=list(range(self.replicas - 1, -1, -1)),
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
                o for o in range(self.replicas)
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
                entry = {
                    "ordinal": ordinal,
                    "pod": pod.to_dict(self._can_report(ordinal, pod)) if pod else None,
                    "volume": self.store.get(ordinal).to_dict(),
                    "claim_owner_pod": (
                        self.pods[ordinal].name if ordinal in self.pods else None
                    ),
                }
                pods.append(entry)
            volumes = self.store.snapshot()
            owners = [v["owner"] for v in volumes.values() if v["owner"]]
            return {
                "statefulset": self.statefulset,
                "replicas": self.replicas,
                "stable_image": self.stable_image,
                "baseline_image": self.baseline_image,
                "images": list(self.image_choices),
                "pods": pods,
                "rollout": self.rollout.to_dict() if self.rollout else None,
                "history": list(reversed(self.history[-10:])),
                "retired": [r.to_dict() for r in reversed(self.retired[-8:])],
                "events": list(reversed(self.events[-40:])),
                "large_to_small": [self.replicas - 1 - i for i in range(self.replicas)],
                "invariants": {
                    "ok": len(owners) == len(set(owners)) and not self._assert_volume_ownership(),
                    "issues": self._assert_volume_ownership(),
                },
                "now": _now(),
            }

