#!/usr/bin/env python3
"""Build the DGCP supplier index (Dominican public procurement).

Downloads the DGCP's two bulk CSVs — the supplier register (~81 MB) and the
inhabilitados table (~1 MB) — from its keyless open-data API, and writes a
small SQLite index: for each **legal person** its RPE number, RNC and
Registro Mercantil number, plus the register's actions in classified form.
No name, no contact, no free text, no natural person.

Published under ODbL 1.0 as the ``dgcp-dominican-index`` release asset (a
Derivative Database of the DGCP's ODbL data). See
``opencheck/sources/dgcp_dominican.py`` for the rules.

    uv run python scripts/build_dgcp_dominican_index.py --out /tmp/dgcp.sqlite --gzip
    uv run python scripts/build_dgcp_dominican_index.py --suppliers prov.csv \\
        --actions inhab.csv --out /tmp/dgcp.sqlite
"""

from __future__ import annotations

import argparse
import gzip
import shutil
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.dgcp_dominican import (  # noqa: E402
    ACTIONS_FILE_URL,
    SUPPLIER_FILE_URL,
    IndexBuildError,
    build_index,
)

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; DGCP supplier index builder)"


def download(url: str, dest: Path, *, attempts: int = 4) -> str:
    """Download ``url`` to ``dest``; return its Last-Modified (or '')."""
    for attempt in range(1, attempts + 1):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(request, timeout=600) as response, open(dest, "wb") as fh:
                shutil.copyfileobj(response, fh, length=1 << 20)
                return response.headers.get("Last-Modified") or ""
        except OSError as exc:
            if attempt == attempts:
                raise
            wait = 30 * attempt
            print(f"download failed ({exc}); retrying in {wait}s", file=sys.stderr)
            time.sleep(wait)
    return ""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--suppliers", type=Path, help="a local copy of the supplier CSV")
    parser.add_argument("--actions", type=Path, help="a local copy of the inhabilitados CSV")
    parser.add_argument("--gzip", action="store_true", help="also write <out>.gz")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as tmp:
        source_meta: dict[str, str] = {}
        suppliers = args.suppliers
        actions = args.actions
        if suppliers is None:
            suppliers = Path(tmp) / "proveedores.csv"
            source_meta["suppliers_last_modified"] = download(SUPPLIER_FILE_URL, suppliers)
        if actions is None:
            actions = Path(tmp) / "inhabilitados.csv"
            source_meta["actions_last_modified"] = download(ACTIONS_FILE_URL, actions)
        try:
            meta = build_index(suppliers, actions, args.out, source_meta=source_meta)
        except IndexBuildError as exc:
            print(f"Refusing to build: {exc}", file=sys.stderr)
            return 1
    for key in ("suppliers", "with_rnc", "with_register_number", "natural_persons_skipped",
                "actions_kept", "actions_to"):
        print(f"{key}: {meta.get(key)}")
    if args.gzip:
        with open(args.out, "rb") as src, gzip.open(f"{args.out}.gz", "wb") as dst:
            shutil.copyfileobj(src, dst)
        print(f"wrote {args.out}.gz")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
