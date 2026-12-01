#!/usr/bin/env python3
"""Render ``docs/sources-by-country.md`` from the adapter registry.

The field-sources ticket (1 Dec 2026): which OpenCheck source supplies which
field, per jurisdiction. Regenerate after declaring or changing a source's
``supplies``, ``countries`` or ``subdivision``, adding a source or a timeline
emitter:

    python3 scripts/generate_field_sources_doc.py            # write
    python3 scripts/generate_field_sources_doc.py --check    # CI: fail on drift

Everything on the page is derived; edit the adapters, not this file.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.field_sources import DOC_PATH, render_markdown  # noqa: E402

OUT_PATH = Path(__file__).resolve().parents[2] / DOC_PATH


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--check", action="store_true", help="fail if the page is stale")
    args = ap.parse_args(argv)
    text = render_markdown()
    if args.check:
        current = OUT_PATH.read_text(encoding="utf-8") if OUT_PATH.exists() else ""
        if current != text:
            print(
                f"{DOC_PATH} is stale: run "
                "`uv run python scripts/generate_field_sources_doc.py` from backend/",
                file=sys.stderr,
            )
            return 1
        print(f"{DOC_PATH} is current")
        return 0
    OUT_PATH.write_text(text, encoding="utf-8")
    print(f"wrote {OUT_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
