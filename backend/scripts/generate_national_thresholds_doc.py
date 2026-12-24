"""Write ``docs/national-thresholds.md`` from ``bods/national_thresholds.py``."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))

from opencheck.bods.national_thresholds import render_markdown  # noqa: E402

if __name__ == "__main__":
    (ROOT / "docs" / "national-thresholds.md").write_text(render_markdown(), encoding="utf-8")
