#!/usr/bin/env python3
"""Check or update the source contract's recorded surface (Step 7 of the
"OpenCheck Out" ticket; ``opencheck/testing/surface.py``).

    uv run python scripts/contract_surface.py            # check (what the test does)
    uv run python scripts/contract_surface.py --update   # record a deliberate change

``--update`` writes ``opencheck/testing/contract_surface.json`` only when
``opencheck.plugins.SOURCE_API_VERSION`` has moved on by what the change
needs: a minor bump (1.0 → 1.1) for names added, a major one (1.x → 2.0) for
names removed or renamed. Bump the version first, then add a ``reuser:`` line
to the branch's changeset saying what changed.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.plugins import SOURCE_API_VERSION  # noqa: E402
from opencheck.testing import surface as S  # noqa: E402


def main(argv: list[str]) -> int:
    snap = S.read_snapshot()
    now = S.current_surface()
    added, removed = S.differences(snap["surface"], now)
    needed = S.required_bump(added, removed)
    for line in added:
        print(f"+ {line}")
    for line in removed:
        print(f"- {line}")
    if "--update" not in argv:
        if needed is None and snap["version"] == SOURCE_API_VERSION:
            print(f"source contract {SOURCE_API_VERSION}: surface unchanged")
            return 0
        print(
            f"source contract surface changed ({needed or 'version only'}); "
            "bump SOURCE_API_VERSION and run with --update",
            file=sys.stderr,
        )
        return 1
    if not S.bump_is_enough(snap["version"], SOURCE_API_VERSION, needed):
        print(
            f"SOURCE_API_VERSION is {SOURCE_API_VERSION}, recorded {snap['version']}; "
            f"this change needs a {needed or 'no'} bump",
            file=sys.stderr,
        )
        return 1
    S.SNAPSHOT.write_text(
        json.dumps({"version": SOURCE_API_VERSION, "surface": now}, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"wrote {S.SNAPSHOT.name} for source contract {SOURCE_API_VERSION}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
