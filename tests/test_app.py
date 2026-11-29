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


# ------------------------------------------------------- scale down / up over HTTP

def test_scale_down_up_and_purge_via_http(client):
    state = get_state(client)
    assert state["replicas"] == 3
    old_claim = pod(state, 2) is not None and next(
        p for p in state["pods"] if p["ordinal"] == 2
    )["volume"]["claim"]

    res = client.post("/api/scale/down", json={"replicas": 3})
    assert res.status_code == 200
    state = res.get_json()["state"]
    assert state["replicas"] == 2
    retained = next(p for p in state["pods"] if p["ordinal"] == 2)["retained"]
    assert retained["claim"] == old_claim

    res = client.post("/api/scale/up", json={"replicas": 2})
    assert res.status_code == 200
    state = res.get_json()["state"]
    assert state["replicas"] == 3
    row2 = next(p for p in state["pods"] if p["ordinal"] == 2)
    assert row2["pod"] is not None and row2["volume"]["retained"] is False
    assert row2["volume"]["data"]["checksum"].startswith("sha256:sample-2")


def test_stale_purge_round_is_409_via_http(client):
    state = client.post("/api/scale/down").get_json()["state"]
    first_round = state["scale_round"]
    client.post("/api/scale/up")
    state = client.post("/api/scale/down").get_json()["state"]
    res = client.post("/api/retained/2/purge", json={"round": first_round, "claim": "data-payments-2"})
    assert res.status_code == 409
    assert res.get_json()["ok"] is False


def test_scale_down_rejected_during_upgrade_via_http(client):
    client.post("/api/upgrade", json={"image": BAD})
    res = client.post("/api/scale/down")
    assert res.status_code == 409


def test_index_shows_replicas_and_retained_volume(client):
    client.post("/api/scale/down")
    html = client.get("/").get_data(as_text=True)
    assert "副本" in html
    assert "留存" in html


def test_index_renders_purge_controls_after_scaling(client):
    state = client.post("/api/scale/down").get_json()["state"]
    html = client.get("/").get_data(as_text=True)
    assert "留存卷与清退" in html
    assert "data-action=\"purge\"" in html
    assert 'id="scale-up-btn"' in html
    assert f"第 {state['scale_round']} 轮" in html


def test_purge_endpoint_accepts_round_and_retry_flow(client):
    state = client.post("/api/scale/down").get_json()["state"]
    round_id = state["scale_round"]
    claim = state["retained"][0]["claim"]
    res = client.post("/api/retained/2/purge", json={"round": round_id, "claim": claim})
    assert res.status_code == 200
    purge = res.get_json()["state"]["purges"][0]
    assert purge["status"] == "deleted"
    res = client.post(f"/api/purges/{purge['id']}/retry", json={"claim": claim})
    assert res.status_code == 409  # already deleted
