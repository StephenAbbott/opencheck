#!/usr/bin/env python3
"""Record the weekly source-health sweep as OKF machine checks.

The sweep (``scripts/source_health.py``, Mondays) reads every registered
source through its adapter against the live upstream and asserts the shape
and the provenance it expects. That is a machine confirming that a source
concept in ``okf/`` still describes something real, which is what OKF's
``verified`` records (§5.2).

This script folds one sweep report into
``opencheck/data/okf_machine_checks.json``: per source, when a sweep last
found it healthy and what the latest sweep found. ``generate_okf.py`` reads
that file — never the network — and writes
``verified: [{by: process:source-health-sweep, at: …}]`` on a source whose
latest status is not a failure.

Usage:
    python backend/scripts/record_okf_checks.py source-health.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from opencheck import okf

CHECKS_FILE = (
    Path(__file__).resolve().parents[1] / "opencheck" / "data" / "okf_machine_checks.json"
)

#: A sweep status that confirms the source. ``degraded`` (a rate limit, a
#: snapshot due a refresh) and ``skipped`` (not tested) confirm nothing, and
#: neither do they contradict an earlier pass; ``fail`` does.
CONFIRMS = "ok"


def fold(report: dict, previous: dict) -> dict:
    """``previous`` updated with one sweep ``report``. Pure: no clock, no I/O."""
    swept_at = report.get("generated_at")
    if okf.as_datetime(swept_at) is None:
        raise ValueError("the sweep report has no readable `generated_at`")
    before = previous.get("sources", {})
    sources: dict[str, dict] = {}
    for source_id in sorted(report.get("sources", {})):
        status = str(report["sources"][source_id].get("status") or "")
        entry = dict(before.get(source_id, {}))
        entry["last_status"] = status
        if status == CONFIRMS:
            entry["last_ok"] = swept_at
        sources[source_id] = entry
    # A source the sweep no longer names has left the registry: drop it.
    return {"swept_at": swept_at, "sources": sources}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("report", help="path to a source-health.json")
    args = ap.parse_args()
    report = json.loads(Path(args.report).read_text(encoding="utf-8"))
    previous = (
        json.loads(CHECKS_FILE.read_text(encoding="utf-8")) if CHECKS_FILE.exists() else {}
    )
    if previous.get("swept_at") and previous["swept_at"] >= report.get("generated_at", ""):
        print(f"Already recorded the sweep of {previous['swept_at']}; nothing to do.")
        return 0
    folded = fold(report, previous)
    CHECKS_FILE.write_text(json.dumps(folded, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    confirmed = sum(1 for e in folded["sources"].values() if e["last_status"] == CONFIRMS)
    print(
        f"Recorded the sweep of {folded['swept_at']}: {confirmed} of "
        f"{len(folded['sources'])} sources confirmed."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
