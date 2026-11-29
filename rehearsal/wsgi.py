"""WSGI entrypoint used by gunicorn / Docker Compose."""

from .app import create_app

app = create_app()
