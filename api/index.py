"""Vercel Python Serverless ASGI Entrypoint for https://api.vorwik.com."""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
SHARED_DIR = ROOT_DIR / "packages" / "vorvik-shared"

for p in (str(SHARED_DIR), str(ROOT_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("ENABLE_KAFKA_CONSUMERS", "false")

from gateway.render_app import app  # noqa: E402, F401
