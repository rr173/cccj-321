"""Application entry point: ``uvicorn pluginhub.main:app``."""

from __future__ import annotations

import os

from .api import create_app

app = create_app(os.environ.get("PLUGINHUB_DB", "./pluginhub.sqlite3"))
