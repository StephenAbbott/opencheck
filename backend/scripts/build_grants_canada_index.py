"""Build the federal Grants and Contributions (Canada) SQLite index.

Federal departments disclose their grants and contributions on open.canada.ca
("Proactive Disclosure - Grants and Contributions", Open Government Licence -
Canada): one CSV of every agreement and amendment, about 2.5 GB, regenerated
daily. ``.github/workflows/refresh-grants-canada-index.yml`` rebuilds the
index monthly and ships it as the ``grants-canada-index`` release asset.

Usage
-----
    python3 scripts/build_grants_canada_index.py --download --cc-index corporations_canada.sqlite \\
        --out grants_canada.sqlite --gzip
    python3 scripts/build_grants_canada_index.py --input grants.csv --cut 2026-12-21 \\
        --cc-index corporations_canada.sqlite --out grants_canada.sqlite

``--cc-index`` is the ``corporations_canada`` index (the
``corporations-canada-index`` release asset, gunzipped). It is required: it
says which Business Numbers are federal corporations'. ``--download`` saves the
CSV beside ``--out`` and reads the cut from the CKAN resource's
``last_modified``.

What the index keeps: see ``opencheck/sources/grants_canada.py``. Rows of
recipient type ``P`` (individuals and sole proprietorships) are never kept.

Exit codes: 0 written, 2 refused input.
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import shutil
import sys
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.grants_canada import (  # noqa: E402
    CSV_URL,
    PACKAGE_API,
    RESOURCE_ID,
    IndexBuildError,
    build_index,
    federal_bns_from_index,
    iter_rows,
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_grants_canada_index")

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"


def _open(url: str, timeout: int = 120):  # type: ignore[no-untyped-def]
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    return urllib.request.urlopen(req, timeout=timeout)


def resource_cut() -> str:
    """The CSV resource's ``last_modified`` day, from the CKAN API."""
    with _open(PACKAGE_API, timeout=60) as resp:
        package = json.loads(resp.read())["result"]
    for res in package.get("resources") or []:
        if res.get("id") == RESOURCE_ID:
            return str(res.get("last_modified") or res.get("created") or "")[:10]
    return ""


def download(dest: Path) -> None:
    for attempt in range(4):
        try:
            with _open(CSV_URL, timeout=300) as resp, open(dest, "wb") as out:
                shutil.copyfileobj(resp, out, 1 << 20)
            return
        except OSError as exc:
            if attempt == 3:
                raise
            log.warning("retrying the download (%s)", exc)
            time.sleep(15 * (attempt + 1))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download", action="store_true", help="fetch the CSV now")
    ap.add_argument("--input", type=Path, help="read this grants.csv")
    ap.add_argument("--cut", help="the file's day (YYYY-MM-DD); default the resource's last_modified")
    ap.add_argument("--cc-index", required=True, type=Path, help="the corporations_canada index (SQLite)")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)
    if not args.cc_index.exists():
        log.error("refused: no corporations_canada index at %s", args.cc_index)
        return 2
    cut = args.cut or ""
    if args.download:
        source = args.out.with_name("grants.csv")
        cut = cut or resource_cut()
        log.info("downloading %s", CSV_URL)
        download(source)
    elif args.input:
        source = args.input
    else:
        ap.error("--download or --input")
    cut = cut or time.strftime("%Y-%m-%d", time.gmtime())
    federal = federal_bns_from_index(args.cc_index)
    log.info("%s Business Numbers name one federal corporation", f"{len(federal):,}")
    try:
        meta = build_index(
            iter_rows(source), args.out, federal_bns=federal,
            source_meta={"cut": cut, "source_url": CSV_URL},
        )
    except IndexBuildError as exc:
        log.error("refused: %s", exc)
        return 2
    log.info("wrote %s (cut %s)", args.out, cut)
    for key in ("rows", "rows_individual", "rows_without_bn", "rows_out_of_scope", "rows_kept",
                "agreements", "recipients", "federal_corporations", "build_seconds"):
        log.info("  %-22s %s", key, meta.get(key))
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s", gz_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
