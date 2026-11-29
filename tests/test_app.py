"""HTTP-level tests for the Flask drill UI."""

from __future__ import annotations

import pytest

from rehearsal.app import create_app

BAD = "registry.example.com/payments-api:1.5.0-rc3"


@pytest.fixture()
def client(tmp_path):
    app = create_app({"VOLUME_ROOT": str(tmp_path / "vol"), "TESTING": True})
    return app.test_client()


def get_state(client):
    return client.get("/api/state").get_json()


def pod(state, ordinal):
    return next(p for p in state["pods"] if p["ordinal"] == ordinal)["pod"]


def test_index_renders_three_pods(client):
    res = client.get("/")
    assert res.status_code == 200
    html = res.get_data(as_text=True)
    assert "StatefulSet 升级与撤回演练" in html
    assert html.count('class="ordinal-row"') == 3


def test_full_upgrade_via_http(client):
    res = client.post("/api/upgrade", json={"image": BAD})
    assert res.status_code == 200
    state = res.get_json()["state"]
    assert state["rollout"]["current"] == 2
    for ordinal in (2, 1, 0):
        uid = pod(state, ordinal)["uid"]
        res = client.post(f"/api/pods/{ordinal}/ready", json={"uid": uid})
        assert res.status_code == 200
        state = res.get_json()["state"]
    assert state["rollout"]["phase"] == "completed"
    assert {p["pod"]["image"] for p in state["pods"]} == {BAD}


def test_stale_uid_is_rejected_with_409(client):
    state = client.post("/api/upgrade", json={"image": BAD}).get_json()["state"]
    old_uid = pod(state, 2)["uid"]
    res = client.post("/api/pods/2/ready", json={"uid": old_uid})
    assert res.status_code == 200  # first report is fine
    res = client.post("/api/pods/2/ready", json={"uid": old_uid})
    assert res.status_code == 409
    body = res.get_json()
    assert body["ok"] is False
    assert body["state"]["rollout"]["current"] == 1


def test_brake_point_then_rollback_via_http(client):
    state = client.post(
        "/api/upgrade", json={"image": BAD, "pause_between": True}
    ).get_json()["state"]
    assert state["rollout"]["stage"] == "awaiting_create"
    rid = state["rollout"]["id"]
    state = client.post("/api/rollback", json={"rollout_id": rid}).get_json()["state"]
    assert state["rollout"]["kind"] == "rollback"
    # ordinal 2 has no pod: rollback rebuilds it from baseline
    assert pod(state, 2)["image"] == "registry.example.com/payments-api:1.4.2"
    assert client.get("/api/state").get_json()["invariants"]["ok"]


def test_rollback_with_stale_rollout_id_is_rejected(client):
    client.post("/api/upgrade", json={"image": BAD})
    res = client.post("/api/rollback", json={"rollout_id": 999})
    assert res.status_code == 409


def test_continue_requires_paused_step(client):
    client.post("/api/upgrade", json={"image": BAD})
    res = client.post("/api/continue", json={})
    assert res.status_code == 409
    body = res.get_json()
    assert "拆" in body["error"] or "暂停" in body["error"]


def test_reset_endpoint(client):
    client.post("/api/upgrade", json={"image": BAD})
    state = client.post("/api/reset").get_json()["state"]
    assert state["rollout"] is None
    assert all(p["pod"]["ready"] for p in state["pods"])


def test_healthz(client):
    res = client.get("/healthz")
    assert res.status_code == 200
    assert res.get_json()["ok"] is True
