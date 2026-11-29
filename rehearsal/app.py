"""Flask drills UI for a stateful rollout with mid-flight rollback."""

from __future__ import annotations

import os

from flask import Flask, jsonify, render_template, request

from .controller import RehearsalController, RehearsalError

DEFAULT_IMAGE = "registry.example.com/payments-api:1.4.2"
BAD_IMAGE_CHOICES = [
    "registry.example.com/payments-api:1.5.0-rc3",
    "registry.example.com/payments-api:1.5.0",
    "registry.example.com/payments-api:1.5.0-canary",
]


def create_app(config: dict | None = None) -> Flask:
    app = Flask(__name__)
    app.config.update(
        VOLUME_ROOT=os.environ.get("VOLUME_ROOT", "./data/volumes"),
        STATEFULSET=os.environ.get("STATEFULSET", "payments"),
        REPLICAS=max(1, min(10, int(os.environ.get("REPLICAS", "3")))),
        STABLE_IMAGE=os.environ.get("STABLE_IMAGE", DEFAULT_IMAGE),
    )
    if config:
        app.config.update(config)

    controller = RehearsalController(
        app.config["VOLUME_ROOT"],
        replicas=app.config["REPLICAS"],
        statefulset=app.config["STATEFULSET"],
        stable_image=app.config["STABLE_IMAGE"],
        image_choices=[app.config["STABLE_IMAGE"], *BAD_IMAGE_CHOICES],
    )
    app.extensions["rehearsal"] = controller

    @app.get("/")
    def index():
        return render_template("index.html", state=controller.state())

    @app.get("/api/state")
    def api_state():
        return jsonify(controller.state())

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True, "statefulset": controller.statefulset})

    def run(action):
        try:
            with_action = action()
            return jsonify({"ok": True, "state": with_action})
        except RehearsalError as exc:
            return (
                jsonify(
                    {"ok": False, "error": exc.message, "state": controller.state()}
                ),
                exc.status,
            )

    @app.post("/api/upgrade")
    def api_upgrade():
        body = request.get_json(silent=True) or request.form
        image = (body.get("image") or "").strip()
        pause = str(body.get("pause_between", "")).lower() in {"1", "true", "on", "yes"}
        return run(lambda: controller.start_upgrade(image, pause_between=pause))

    @app.post("/api/rollback")
    def api_rollback():
        body = request.get_json(silent=True) or request.form
        return run(lambda: controller.start_rollback(expected_rollout_id=_int(body.get("rollout_id"))))

    @app.post("/api/continue")
    def api_continue():
        body = request.get_json(silent=True) or request.form
        return run(lambda: controller.continue_rollout(rollout_id=_int(body.get("rollout_id"))))

    @app.post("/api/pause")
    def api_pause():
        body = request.get_json(silent=True) or request.form
        enabled = str(body.get("enabled", "")).lower() in {"1", "true", "on", "yes"}
        return run(lambda: controller.set_pause(enabled, rollout_id=_int(body.get("rollout_id"))))

    @app.post("/api/pods/<int:ordinal>/ready")
    def api_ready(ordinal: int):
        body = request.get_json(silent=True) or request.form
        uid = (body.get("uid") or "").strip()
        return run(
            lambda: controller.report_ready(
                ordinal, uid, rollout_id=_int(body.get("rollout_id"))
            )
        )

    @app.post("/api/scale/down")
    def api_scale_down():
        body = request.get_json(silent=True) or request.form
        return run(
            lambda: controller.scale_down(
                expected_replicas=_int(body.get("replicas"))
            )
        )

    @app.post("/api/scale/up")
    def api_scale_up():
        body = request.get_json(silent=True) or request.form
        return run(
            lambda: controller.scale_up(
                expected_replicas=_int(body.get("replicas"))
            )
        )

    @app.post("/api/retained/<int:ordinal>/purge")
    def api_purge(ordinal: int):
        body = request.get_json(silent=True) or request.form
        return run(
            lambda: controller.confirm_purge(
                ordinal,
                round_id=_int(body.get("round")),
                claim=(body.get("claim") or "").strip() or None,
            )
        )

    @app.post("/api/purges/<int:purge_id>/retry")
    def api_retry_purge(purge_id: int):
        body = request.get_json(silent=True) or request.form
        return run(
            lambda: controller.retry_purge(
                purge_id,
                expected_claim=(body.get("claim") or "").strip() or None,
            )
        )

    @app.post("/api/reset")
    def api_reset():
        def reset():
            controller.reset(wipe_volumes=True)
            return controller.state()

        return run(reset)

    return app


def _int(value):
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    create_app().run(host="0.0.0.0", port=port, threaded=True)
