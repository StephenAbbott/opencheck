"""Build the FINTRAC Money Services Business registry (Canada) SQLite index.

FINTRAC publishes its registry of money services businesses as one XLSX
(``reg-eng.xlsx``, about 1.2 MB, Open Government Licence - Canada), listed on
open.canada.ca as updated daily. ``.github/workflows/refresh-fintrac-msb-index.yml``
rebuilds the index weekly and ships it as the ``fintrac-msb-index`` release
asset.

Usage
-----
    python3 scripts/build_fintrac_msb_index.py --download --out fintrac_msb.sqlite --gzip
    python3 scripts/build_fintrac_msb_index.py --input reg-eng.xlsx --cut 2026-12-18 \\
        --out fintrac_msb.sqlite

``--download`` saves the XLSX beside ``--out`` and reads the cut from the
response's ``Last-Modified`` header.

What the index keeps: see ``opencheck/sources/fintrac_msb.py``. A
registration that names no Canadian jurisdiction or no incorporation number
(a foreign MSB, a sole proprietorship, a partnership) is counted, not kept.

Exit codes: 0 written, 2 refused input.
"""

from __future__ import annotations

import argparse
import gzip
import logging
import shutil
import sys
import time
import urllib.request
from email.utils import parsedate_to_datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.fintrac_msb import (  # noqa: E402
    XLSX_URL,
    IndexBuildError,
    build_index,
    iter_rows,
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_fintrac_msb_index")

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"


def download(dest: Path) -> str:
    """Save the XLSX; return its ``Last-Modified`` day (or "")."""
    for attempt in range(4):
        try:
            req = urllib.request.Request(XLSX_URL, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=120) as resp, open(dest, "wb") as out:
                shutil.copyfileobj(resp, out, 1 << 20)
                modified = resp.headers.get("Last-Modified") or ""
            try:
                return parsedate_to_datetime(modified).date().isoformat() if modified else ""
            except (TypeError, ValueError):
                return ""
        except OSError as exc:
            if attempt == 3:
                raise
            log.warning("retrying the download (%s)", exc)
            time.sleep(15 * (attempt + 1))
    return ""  # pragma: no cover


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download", action="store_true", help="fetch the XLSX now")
    ap.add_argument("--input", type=Path, help="read this reg-eng.xlsx")
    ap.add_argument("--cut", help="the file's day (YYYY-MM-DD); default its Last-Modified")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)
    cut = args.cut or ""
    if args.download:
        source = args.out.with_name("reg-eng.xlsx")
        log.info("downloading %s", XLSX_URL)
        cut = cut or download(source)
    elif args.input:
        source = args.input
    else:
        ap.error("--download or --input")
    cut = cut or time.strftime("%Y-%m-%d", time.gmtime())
    try:
        meta = build_index(
            iter_rows(source), args.out, source_meta={"cut": cut, "source_url": XLSX_URL},
        )
    except IndexBuildError as exc:
        log.error("refused: %s", exc)
        return 2
    log.info("wrote %s (cut %s)", args.out, cut)
    for key in ("rows", "rows_not_canadian", "rows_without_number", "rows_kept", "registrations",
                "status_registered", "status_revoked", "status_ceased", "status_expired",
                "build_seconds"):
        log.info("  %-22s %s", key, meta.get(key))
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s", gz_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
