from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "packages" / "vorvik-shared"))

from vorvik_shared.vercel_adapter import load_isolated_service

app = load_isolated_service("reservation-service", ROOT)
