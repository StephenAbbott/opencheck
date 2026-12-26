#!/usr/bin/env python
"""Weekly accuracy test — is what production says about 40 companies true?

Looks up every company in ``backend/accuracy_set/`` on the deployed API and
compares the answer with facts read on the register. Writes
``<out>.json`` and ``<out>.md``; when a fact that was right in the last
published report is wrong now, also ``<out>-drop.md``, the text of the ticket
``.github/workflows/accuracy-test.yml`` opens. How a fact is judged is in
``opencheck/accuracy.py``; how to add a company is in ``docs/accuracy-test.md``.

Runnable by hand::

    cd backend
    uv run python scripts/accuracy_test.py --out /tmp/accuracy
    uv run python scripts/accuracy_test.py --only 213800HTIY6D1KMBG757 --pace 0

Exit status: 0 when no fact dropped, 1 when one did, 2 when the run could not
start or no company could be looked up. A wrong fact on its own is part of the
score, not a failure.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

BACKEND = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BACKEND))

import httpx  # noqa: E402

from opencheck import accuracy  # noqa: E402

DEFAULT_BASE = "https://api.opencheck.world"
USER_AGENT = "OpenCheck-accuracy-test/1.0 (+https://github.com/StephenAbbott/opencheck)"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--out", default="accuracy-test", help="Output path without extension.")
    ap.add_argument("--previous", help="Last published accuracy-test.json, to find drops.")
    ap.add_argument("--base-url", default=os.environ.get("OPENCHECK_API_BASE", DEFAULT_BASE))
    ap.add_argument(
        "--pace", type=float, default=accuracy.DEFAULT_PACE_S, help="Seconds between companies."
    )
    ap.add_argument("--only", action="append", default=[], help="Run just this LEI (repeatable).")
    ap.add_argument("--companies", type=Path, default=accuracy.ACCURACY_DIR)
    args = ap.parse_args(argv)

    try:
        companies = accuracy.load_companies(args.companies)
    except (OSError, ValueError) as exc:
        print(f"::error::cannot start: {exc}", file=sys.stderr)
        return 2
    if args.only:
        wanted = {lei.strip().upper() for lei in args.only}
        companies = [c for c in companies if c["lei"] in wanted]
    if not companies:
        print("::error::no companies to test", file=sys.stderr)
        return 2

    previous: dict[str, Any] | None = None
    if args.previous and Path(args.previous).is_file():
        try:
            previous = json.loads(Path(args.previous).read_text(encoding="utf-8"))
        except ValueError:
            print("::warning::previous report is not JSON; no comparison this run", file=sys.stderr)

    with httpx.Client(
        timeout=240, headers={"User-Agent": USER_AGENT}, follow_redirects=True
    ) as client:
        report = accuracy.run(
            companies,
            client=client,
            base_url=args.base_url,
            pace_s=args.pace,
            previous=previous,
            progress=lambda line: print(line, flush=True),
        )

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.with_suffix(".md").write_text(accuracy.render_markdown(report), encoding="utf-8")
    if all(c["error"] for c in report["companies"]):
        # No JSON, so an outage never becomes the report next week compares with.
        print("::error::no company could be looked up", file=sys.stderr)
        return 2
    out.with_suffix(".json").write_text(
        json.dumps(report, indent=1, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    if report["dropped"]:
        out.with_name(f"{out.name}-drop.md").write_text(
            accuracy.render_drop(report), encoding="utf-8"
        )

    for group in accuracy.GROUPS:
        s = report["score"][group]
        print(
            f"{accuracy.GROUP_TITLES[group]}: {s['percent']}% "
            f"({s['right']} of {s['tested']}, {s['not_tested']} not tested)"
        )
    for row in report["dropped"]:
        print(f"::error::{row['company']}: {row['fact']}. OpenCheck: {row['said']}")
    return 1 if report["dropped"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
