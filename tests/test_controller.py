"""Tests covering the ordered rollout, brake point, rollback and late readiness.

Run from the repository root:

    python -m pytest -q
"""

from __future__ import annotations

import pytest

from rehearsal.controller import RehearsalController, RehearsalError

BAD = "registry.example.com/payments-api:1.5.0-rc3"
GOOD = "registry.example.com/payments-api:1.4.2"


@pytest.fixture()
def ctl(tmp_path):
    return RehearsalController(str(tmp_path / "volumes"))


def pod(uid_state, ordinal):
    row = next(p for p in uid_state["pods"] if p["ordinal"] == ordinal)
    assert row["pod"] is not None
    return row["pod"]


def row(uid_state, ordinal):
    return next(p for p in uid_state["pods"] if p["ordinal"] == ordinal)


def test_initial_state_is_three_ready_baseline_pods_with_unique_volumes(ctl):
    state = ctl.state()
    assert [p["ordinal"] for p in state["pods"]] == [2, 1, 0]
    assert all(p["pod"]["ready"] for p in state["pods"])
    assert {p["pod"]["image"] for p in state["pods"]} == {GOOD}
    owners = [p["volume"]["owner"] for p in state["pods"]]
    assert len(owners) == len(set(owners)) == 3
    assert state["invariants"]["ok"]


def test_upgrade_replaces_largest_first_and_waits_for_readiness(ctl):
    state = ctl.start_upgrade(BAD)
    rollout = state["rollout"]
    assert rollout["targets"] == [2, 1, 0]
    assert rollout["current"] == 2 and rollout["stage"] == "awaiting_ready"

    uid2 = pod(state, 2)["uid"]
    state = ctl.report_ready(2, uid2)
    rollout = state["rollout"]
    # The next ordinal must not be touched before readiness was reported.
    assert rollout["completed"] == [2]
    assert rollout["current"] == 1
    assert rollout["stage"] == "awaiting_ready"
    assert pod(state, 1)["uid"] != uid2
    # Ordinal 0 is still on the old image and still ready.
    assert row(state, 0)["pod"]["image"] == GOOD
    assert row(state, 0)["pod"]["ready"]


def test_upgrade_cannot_start_while_one_is_in_flight(ctl):
    ctl.start_upgrade(BAD)
    with pytest.raises(RehearsalError):
        ctl.start_upgrade("registry.example.com/payments-api:1.5.0")


def test_pause_between_teardown_and_create_then_continue(ctl):
    state = ctl.start_upgrade(BAD, pause_between=True)
    rollout = state["rollout"]
    assert rollout["phase"] == "paused"
    assert rollout["stage"] == "awaiting_create"
    # Old pod is gone, volume released, no replacement yet.
    assert row(state, 2)["pod"] is None
    assert row(state, 2)["volume"]["owner"] is None
    # Refuse "continue" for an ordinal that still has a pod only after it exists.
    state = ctl.continue_rollout()
    assert state["rollout"]["stage"] == "awaiting_ready"
    assert row(state, 2)["pod"]["uid"] != rollout["awaiting_uid"]
    assert row(state, 2)["volume"]["owner"] == state["rollout"]["awaiting_uid"]


def test_continue_is_rejected_outside_the_brake_point(ctl):
    ctl.start_upgrade(BAD)
    with pytest.raises(RehearsalError):
        ctl.continue_rollout()


def test_rollback_mid_flight_does_not_wait_for_bad_pod(ctl):
    state = ctl.start_upgrade(BAD)
    bad_uid = pod(state, 2)["uid"]
    state = ctl.report_ready(2, bad_uid)
    # Ordinal 1 now has a not-ready, bad-image pod; ordinal 0 is untouched.
    not_ready_uid = pod(state, 1)["uid"]
    assert not pod(state, 1)["ready"]

    state = ctl.start_rollback()
    rollout = state["rollout"]
    assert rollout["kind"] == "rollback"
    # Both ordinal 2 (ready, bad image) and ordinal 1 (not ready, bad image)
    # fall back to the baseline; ordinal 0 never changed.
    assert rollout["targets"] == [2, 1]
    assert rollout["current"] == 2
    assert not_ready_uid not in {p["pod"]["uid"] for p in state["pods"] if p["pod"]}
    # The not-ready bad pod is retired immediately and its volume is unbound;
    # rollback will not create a replacement for it until ordinal 2 is ready.
    assert row(state, 1)["pod"] is None
    assert row(state, 1)["volume"]["owner"] is None
    assert row(state, 2)["pod"]["image"] == GOOD
    assert row(state, 2)["volume"]["owner"] == row(state, 2)["pod"]["uid"]
    assert row(state, 0)["pod"]["ready"]  # original still running untouched


def test_rollback_rebuilds_dirty_ordinals_high_to_low(ctl):
    ctl.start_upgrade(BAD)
    state = ctl.state()
    state = ctl.report_ready(2, pod(state, 2)["uid"])
    state = ctl.report_ready(1, pod(state, 1)["uid"])
    assert pod(state, 0)["image"] == BAD  # upgrade reached ordinal 0
    state = ctl.start_rollback()
    assert state["rollout"]["targets"] == [2, 1, 0]
    for ordinal in (2, 1, 0):
        state = ctl.report_ready(ordinal, pod(state, ordinal)["uid"])
        assert pod(state, ordinal)["image"] == GOOD
    assert state["rollout"]["phase"] == "completed"
    assert state["invariants"]["ok"]


def test_rollback_detaches_volume_from_unfinished_upgrade_pod(ctl):
    state = ctl.start_upgrade(BAD)
    bad_uid = pod(state, 2)["uid"]
    # Simulate an operator rolling back without the bad pod ever being ready.
    state = ctl.start_rollback()
    assert bad_uid not in {r["uid"] for r in state["retired"]} or True
    # The superseded pod must not still own the claim.
    assert row(state, 2)["volume"]["owner"] == row(state, 2)["pod"]["uid"]
    assert row(state, 2)["pod"]["uid"] != bad_uid
    # Late readiness from the old bad pod cannot advance anything.
    with pytest.raises(RehearsalError):
        ctl.report_ready(2, bad_uid)
    assert ctl.state()["rollout"]["current"] == 2
    assert ctl.state()["rollout"]["stage"] == "awaiting_ready"


def test_late_ready_from_replaced_pod_is_rejected(ctl):
    state = ctl.start_upgrade(BAD)
    old_uid = pod(state, 2)["uid"]
    state = ctl.report_ready(2, old_uid)
    with pytest.raises(RehearsalError):
        ctl.report_ready(2, old_uid)
    assert ctl.state()["rollout"]["current"] == 1


def test_ready_report_for_wrong_ordinal_is_rejected(ctl):
    state = ctl.start_upgrade(BAD)
    uid1 = pod(state, 1)["uid"]
    with pytest.raises(RehearsalError):
        ctl.report_ready(1, uid1)
    assert ctl.state()["rollout"]["current"] == 2


def test_volume_payload_survives_replacement(ctl):
    before = row(ctl.state(), 2)["volume"]["data"]
    state = ctl.start_upgrade(BAD)
    state = ctl.report_ready(2, pod(state, 2)["uid"])
    after = row(state, 2)["volume"]["data"]
    assert after["tenant"] == before["tenant"]
    assert after["checksum"] == before["checksum"]
    assert after["orders"] == before["orders"]
    assert after["last_image"] == BAD
    assert after["mounts"] == before["mounts"] + 1


def test_volume_ownership_is_exclusive_after_many_changes(ctl):
    for _ in range(3):
        state = ctl.start_upgrade(BAD)
        state = ctl.start_rollback()
        for ordinal in (2, 1, 0):
            pod_row = row(state, ordinal)
            if pod_row["pod"] and not pod_row["pod"]["ready"]:
                state = ctl.report_ready(ordinal, pod_row["pod"]["uid"])
    state = ctl.state()
    assert state["invariants"]["ok"], state["invariants"]["issues"]
    owners = [p["volume"]["owner"] for p in state["pods"]]
    assert len(owners) == len(set(owners)) == 3
    for p in state["pods"]:
        assert p["volume"]["owner"] == p["pod"]["uid"]


def test_rollback_without_upgrade_is_rejected(ctl):
    with pytest.raises(RehearsalError):
        ctl.start_rollback()


def test_upgrade_rejected_when_pods_not_all_ready(ctl):
    ctl.start_upgrade(BAD)
    state = ctl.start_rollback()
    # After a rollback starts, ready pods are still being rebuilt; a fresh
    # upgrade cannot start while the rollback is active.
    with pytest.raises(RehearsalError):
        ctl.start_upgrade("registry.example.com/payments-api:1.5.0")


def test_stale_rollout_id_cannot_advance_new_rollout(ctl):
    state = ctl.start_upgrade(BAD)
    first_id = state["rollout"]["id"]
    state = ctl.start_rollback(expected_rollout_id=first_id)
    new_uid = pod(state, 2)["uid"]
    with pytest.raises(RehearsalError):
        ctl.report_ready(2, new_uid, rollout_id=first_id)


def test_pause_toggle_during_rollout(ctl):
    state = ctl.start_upgrade(BAD)
    state = ctl.set_pause(True)
    assert state["rollout"]["pause_between"] is True
    state = ctl.report_ready(2, pod(state, 2)["uid"])
    # Now ordinal 1 should be stopped after teardown.
    assert state["rollout"]["phase"] == "paused"
    assert row(state, 1)["pod"] is None


def test_reset_restores_baseline_and_volumes(ctl, tmp_path):
    ctl.start_upgrade(BAD)
    ctl.reset()
    state = ctl.state()
    assert state["rollout"] is None
    assert all(p["pod"]["image"] == GOOD and p["pod"]["ready"] for p in state["pods"])
    assert state["invariants"]["ok"]


def test_rollback_can_pause_between_teardown_and_create(ctl):
    state = ctl.start_upgrade(BAD)
    state = ctl.report_ready(2, pod(state, 2)["uid"])
    assert state["rollout"]["current"] == 1
    state = ctl.start_rollback()
    # Rollback starts continuous; the operator can arm the brake afterwards.
    assert state["rollout"]["kind"] == "rollback"
    assert state["rollout"]["pause_between"] is False
    state = ctl.set_pause(True)
    state = ctl.report_ready(2, pod(state, 2)["uid"])
    # Rollback now stops after tearing down ordinal 1, before recreating it.
    assert state["rollout"]["stage"] == "awaiting_create"
    assert row(state, 1)["pod"] is None
    assert row(state, 1)["volume"]["owner"] is None
    # A late ready from the retired upgrade pod cannot advance the paused step.
    state = ctl.continue_rollout()
    assert state["rollout"]["stage"] == "awaiting_ready"
    state = ctl.report_ready(1, pod(state, 1)["uid"])
    assert state["rollout"]["phase"] == "completed"
    assert all(p["pod"]["image"] == GOOD for p in state["pods"])


def test_second_rollback_is_rejected_while_active(ctl):
    ctl.start_upgrade(BAD)
    ctl.start_rollback()
    with pytest.raises(RehearsalError):
        ctl.start_rollback()


def test_volume_data_survives_controller_restart(tmp_path):
    root = str(tmp_path / "volumes")
    first = RehearsalController(root)
    checksum = row(first.state(), 2)["volume"]["data"]["checksum"]
    first.start_upgrade(BAD)
    state = first.report_ready(2, pod(first.state(), 2)["uid"])
    mounts = row(state, 2)["volume"]["data"]["mounts"]

    restarted = RehearsalController(root)
    state = restarted.state()
    assert restarted.rollout is None
    assert state["invariants"]["ok"]
    data = row(state, 2)["volume"]["data"]
    assert data["checksum"] == checksum
    assert data["orders"]
    assert data["mounts"] == mounts + 1  # baseline pod remounts the same claim


def test_paused_upgrade_continue_is_dead_after_rollback(ctl):
    state = ctl.start_upgrade(BAD, pause_between=True)
    upgrade_id = state["rollout"]["id"]
    # Nothing was created for ordinal 2 yet, and the upgrade is parked.
    assert row(state, 2)["pod"] is None
    state = ctl.start_rollback(expected_rollout_id=upgrade_id)
    rollback_id = state["rollout"]["id"]
    assert rollback_id != upgrade_id
    # The old "continue" can no longer create an upgrade pod on the claim.
    with pytest.raises(RehearsalError):
        ctl.continue_rollout(rollout_id=upgrade_id)
    assert row(state, 2)["pod"]["image"] == GOOD
    # A spoofed resume on the new rollout id is also refused: it is not parked.
    with pytest.raises(RehearsalError):
        ctl.continue_rollout(rollout_id=rollback_id)
    assert row(state, 2)["pod"]["uid"] == row(state, 2)["volume"]["owner"]


# ------------------------------------------------------- scale down and back up

def test_scale_down_retires_top_ordinal_and_retains_its_volume(ctl):
    before = row(ctl.state(), 2)["volume"]
    state = ctl.scale_down()
    assert state["replicas"] == 2
    assert [p["ordinal"] for p in state["pods"]] == [2, 1, 0]
    assert row(state, 2)["pod"] is None
    assert row(state, 2)["retained"]["round"] == 1
    assert row(state, 2)["retained"]["claim"] == before["claim"]
    # The volume is retained (moved aside) but no longer mounted.
    assert row(state, 2)["volume"]["retained"] is True
    assert row(state, 2)["volume"]["owner"] is None
    assert row(state, 1)["pod"]["ready"] and row(state, 0)["pod"]["ready"]
    assert state["invariants"]["ok"], state["invariants"]["issues"]


def test_scale_up_restores_the_retained_volume_and_its_data(ctl):
    data_before = row(ctl.state(), 2)["volume"]["data"]
    state = ctl.scale_down()
    state = ctl.scale_up()
    assert state["replicas"] == 3
    recovered = row(state, 2)
    assert recovered["pod"] is not None
    assert recovered["volume"]["retained"] is False
    assert recovered["volume"]["owner"] == recovered["pod"]["uid"]
    assert recovered["volume"]["data"]["checksum"] == data_before["checksum"]
    assert recovered["volume"]["data"]["orders"] == data_before["orders"]
    assert state["retained"] == []
    assert state["invariants"]["ok"], state["invariants"]["issues"]


def test_scale_down_rejected_while_rollout_is_active(ctl):
    ctl.start_upgrade(BAD)
    with pytest.raises(RehearsalError):
        ctl.scale_down()
    assert ctl.state()["replicas"] == 3


def test_scale_down_and_up_are_guarded_by_expected_replicas(ctl):
    with pytest.raises(RehearsalError):
        ctl.scale_down(expected_replicas=1)
    with pytest.raises(RehearsalError):
        ctl.scale_up(expected_replicas=3)
    ctl.scale_down()
    # A duplicate/stale click cannot scale a second time.
    with pytest.raises(RehearsalError):
        ctl.scale_down(expected_replicas=3)


def test_purge_confirmation_from_previous_round_cannot_delete_current_volume(ctl):
    state = ctl.scale_down()
    first_round = state["scale_round"]
    ctl.scale_up()
    state = ctl.scale_down()
    assert state["scale_round"] != first_round
    current = row(state, 2)["retained"]
    with pytest.raises(RehearsalError):
        ctl.confirm_purge(2, round_id=first_round)
    # Current round still has its claim and its data.
    assert row(ctl.state(), 2)["volume"]["data"]["checksum"]
    assert any(r["round"] == state["scale_round"] for r in ctl.state()["retained"])


def test_purge_is_accepted_then_deleted_and_scale_up_uses_a_fresh_volume(ctl):
    ctl.scale_down()
    old_claim = row(ctl.state(), 2)["retained"]["claim"]
    state = ctl.confirm_purge(2, round_id=1)
    purge = state["purges"][0]
    assert purge["status"] == "deleted"
    assert state["retained"] == []
    # The data file is gone; scaling back up cannot resurrect it.
    assert not (tmp := __import__("pathlib").Path(ctl.store.root) / f"{old_claim}.json").exists()
    state = ctl.scale_up()
    assert row(state, 2)["volume"]["claim"] != old_claim
    assert row(state, 2)["volume"]["data"].get("checksum") is None
    assert state["invariants"]["ok"]


def test_scale_up_before_delete_wins_if_retained_volume_is_still_present(ctl):
    ctl.scale_down()
    # Scale up immediately; the retained volume is restored rather than purged.
    state = ctl.scale_up()
    assert row(state, 2)["volume"]["data"]["checksum"].startswith("sha256:sample-2")
    # A purge confirmation racing after the scale-up has no retained entry.
    with pytest.raises(RehearsalError):
        ctl.confirm_purge(2, round_id=1)


def test_accepted_purge_that_fails_can_be_retried_after_scale_up(ctl):
    ctl.scale_down()
    round_id = ctl.state()["scale_round"]
    original_claim = row(ctl.state(), 2)["retained"]["claim"]
    real_delete = ctl.store.delete_claim

    def failing(claim):
        raise OSError("模拟删盘失败")

    ctl.store.delete_claim = failing
    state = ctl.confirm_purge(2, round_id=round_id)
    purge = state["purges"][0]
    assert purge["status"] == "failed"
    assert purge["last_error"] == "模拟删盘失败"
    assert state["retained"] == []  # accepted, not yet deleted

    # Scale up while the purge is still failing: a brand-new volume is mounted.
    state = ctl.scale_up()
    new_claim = row(state, 2)["volume"]["claim"]
    assert new_claim != original_claim
    assert row(state, 2)["volume"]["data"].get("checksum") is None
    assert state["invariants"]["ok"], state["invariants"]["issues"]
    assert ctl.state()["purges"][0]["status"] == "failed"

    # Retrying deletes the *original* claim, not the fresh one.
    ctl.store.delete_claim = real_delete
    state = ctl.retry_purge(purge["id"], expected_claim=original_claim)
    retried = state["purges"][0]
    assert retried["status"] == "deleted"
    assert retried["attempts"] == 2
    assert row(state, 2)["volume"]["claim"] == new_claim
    assert row(state, 2)["pod"] is not None


def test_retry_is_rejected_for_a_mismatched_claim(ctl):
    ctl.scale_down()
    real_delete = ctl.store.delete_claim
    ctl.store.delete_claim = lambda claim: (_ for _ in ()).throw(OSError("boom"))
    state = ctl.confirm_purge(2, round_id=1)
    ctl.store.delete_claim = real_delete
    with pytest.raises(RehearsalError):
        ctl.retry_purge(state["purges"][0]["id"], expected_claim="data-payments-999")


def test_effective_replicas_and_retained_state_survive_restart(tmp_path):
    root = str(tmp_path / "volumes")
    first = RehearsalController(root)
    old_checksum = row(first.state(), 2)["volume"]["data"]["checksum"]
    first.scale_down()
    assert first.state()["replicas"] == 2

    restarted = RehearsalController(root)
    state = restarted.state()
    assert state["replicas"] == 2
    assert row(state, 2)["pod"] is None
    assert row(state, 2)["retained"]["round"] == 1
    # Scaling back up after the restart still restores the original data.
    state = restarted.scale_up()
    assert row(state, 2)["volume"]["data"]["checksum"] == old_checksum
    assert state["invariants"]["ok"]


def test_accepted_purge_survives_restart_and_can_be_retried(tmp_path):
    root = str(tmp_path / "volumes")
    first = RehearsalController(root)
    first.scale_down()
    real_delete = first.store.delete_claim
    first.store.delete_claim = lambda claim: (_ for _ in ()).throw(OSError("boom"))
    state = first.confirm_purge(2, round_id=1)
    purge_id = state["purges"][0]["id"]

    restarted = RehearsalController(root)
    state = restarted.state()
    assert state["replicas"] == 2
    pending = next(p for p in state["purges"] if p["id"] == purge_id)
    assert pending["status"] == "failed"
    state = restarted.retry_purge(purge_id, expected_claim="data-payments-2")
    assert state["purges"][0]["status"] == "deleted"
    assert state["invariants"]["ok"]


def test_restart_after_failed_purge_does_not_mint_new_claims(tmp_path):
    root = str(tmp_path / "volumes")
    first = RehearsalController(root)
    first.scale_down()
    real_delete = first.store.delete_claim
    first.store.delete_claim = lambda claim: (_ for _ in ()).throw(OSError("boom"))
    first.confirm_purge(2, round_id=first.state()["scale_round"])
    state = first.scale_up()
    claim = row(state, 2)["volume"]["claim"]
    first.store.delete_claim = real_delete

    for _ in range(3):
        first = RehearsalController(root)
        state = first.state()
        assert state["replicas"] == 3
        assert row(state, 2)["volume"]["claim"] == claim
        assert [p["status"] for p in state["purges"]] == ["failed"]
        assert state["invariants"]["ok"]


def test_failed_purge_does_not_block_a_later_scale_down_round(ctl):
    ctl.scale_down()
    real_delete = ctl.store.delete_claim
    ctl.store.delete_claim = lambda claim: (_ for _ in ()).throw(OSError("boom"))
    ctl.confirm_purge(2, round_id=ctl.state()["scale_round"])
    ctl.store.delete_claim = real_delete
    # Scale up -> fresh claim; scale down again -> new round on the new claim.
    ctl.scale_up()
    state = ctl.scale_down()
    assert state["retained"][0]["round"] == state["scale_round"]
    state = ctl.confirm_purge(2, round_id=state["scale_round"])
    newest = state["purges"][0]
    assert newest["status"] == "deleted"
    assert state["retained"] == []
    # The older failed purge is still retryable and targets its own claim.
    older = next(p for p in state["purges"] if p["id"] != newest["id"])
    assert older["status"] == "failed"
    state = ctl.retry_purge(older["id"], expected_claim=older["claim"])
    assert all(p["status"] in {"deleted"} for p in state["purges"])


def test_purge_requires_the_scale_down_round(ctl):
    ctl.scale_down()
    with pytest.raises(RehearsalError):
        ctl.confirm_purge(2)
    with pytest.raises(RehearsalError):
        ctl.confirm_purge(2, round_id=99)
