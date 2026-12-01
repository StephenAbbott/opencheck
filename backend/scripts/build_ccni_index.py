"""Build the Charity Commission for Northern Ireland SQLite index.

The Commission's register search exports the whole register as one CSV,
keyless, generated on request:
``https://www.charitycommissionni.org.uk/api/charity-search/exportSearchResultsToCsv/?pageNumber=1``
(about 10 MB, 8,396 rows on 1 Dec 2026). It answers a datacentre address, so
``.github/workflows/refresh-ccni-index.yml`` rebuilds the index daily and
ships it as the ``ccni-index`` release asset. Licence: UK Open Government
Licence, as the OpenDataNI listing states (Stephen, D6, 1 Dec 2026).

Usage
-----
    python3 scripts/build_ccni_index.py --download --out ccni.sqlite --gzip
    python3 scripts/build_ccni_index.py --csv export.csv --cut 2026-12-01 --out ccni.sqlite

The export carries no date, because it is generated when asked for: the cut
is the day it was downloaded (``--cut`` for a file read from disk).

What the index keeps
--------------------
One row per charity: number, name, the one "other name", registration date,
the status split into registered / removed and the annual return's state
(received on time, received N days late, overdue by N days, new), the
financial year end, the governing document's type, and the town.

**Not kept** (Stephen, D4 and D5): the public address (only its last part,
and only when the register uses that part as an address's last part at least
``MIN_PLACE_USES`` times — a town or a county, never a person's or a house's
name), the website, e-mail and phone, the activity descriptions, and every
money figure. The export's company-number column is ``0`` on every row and is
not kept either.
"""

from __future__ import annotations

import argparse
import collections
import csv
import gzip
import io
import logging
import os
import shutil
import sqlite3
import sys
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.ccni import (  # noqa: E402
    EXPORT_URL,
    INDEX_SCHEMA_VERSION,
    last_place,
    parse_day,
    parse_status,
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_ccni_index")

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"

#: The columns read — a missing one is a changed format.
COLUMNS = (
    "Reg charity number", "Charity name", "Date registered", "Status",
    "Date for financial year ending", "Public address", "Other name",
    "Type of governing document",
)

#: Below this the file is not the register.
MIN_ROWS = 7_000
#: Rows refused (a malformed number or date) above which the format changed.
MAX_MALFORMED = 25
#: How often an address's last part must recur to be kept as a place (D4).
MIN_PLACE_USES = 5

SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE charity (
    reg_no TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    other_name TEXT,
    registered_on TEXT,
    status TEXT,
    return_status TEXT,
    return_days INTEGER,
    year_end TEXT,
    governing_document TEXT,
    locality TEXT
);
"""
INDEXES = "CREATE INDEX charity_name ON charity(name);"


class RefusedInput(RuntimeError):
    """The input is not the register; nothing is written."""


def download() -> bytes:
    request = urllib.request.Request(EXPORT_URL, headers={"User-Agent": USER_AGENT})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=180) as response:  # noqa: S310
                ctype = response.headers.get("Content-Type", "")
                body: bytes = response.read()
            if "html" in ctype.lower():
                raise RefusedInput(f"the export answered {ctype!r}, not a CSV")
            return body
        except RefusedInput:
            raise
        except Exception as exc:  # noqa: BLE001 — retried, then raised
            if attempt == 3:
                raise
            log.warning("download failed (%s); retrying", exc)
            time.sleep(15 * (attempt + 1))
    raise AssertionError("unreachable")


def _clean(value: str | None) -> str:
    return " ".join(str(value or "").split())


def read_rows(body: bytes) -> list[dict[str, str]]:
    text = body.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    missing = [c for c in COLUMNS if c not in (reader.fieldnames or [])]
    if missing:
        raise RefusedInput(f"the export lacks columns {missing!r} — the format has changed")
    return list(reader)


def build(
    rows: list[dict[str, str]],
    out: Path,
    cut: str,
    *,
    min_rows: int = MIN_ROWS,
    min_place_uses: int = MIN_PLACE_USES,
) -> dict[str, int]:
    t0 = time.time()
    stats: collections.Counter[str] = collections.Counter()
    places = collections.Counter(
        p for p in (last_place(r.get("Public address")) for r in rows) if p
    )
    records: dict[str, tuple] = {}
    for row in rows:
        number = _clean(row.get("Reg charity number"))
        name = _clean(row.get("Charity name"))
        if not (len(number) == 6 and number.isdigit()) or not name:
            stats["malformed"] += 1
            continue
        if number in records:
            raise RefusedInput(f"charity {number} appears twice")
        raw_registered = _clean(row.get("Date registered"))
        registered = parse_day(raw_registered, "%d/%m/%Y")
        if raw_registered and not registered:
            stats["malformed"] += 1
        status = parse_status(row.get("Status"))
        if status["status"] not in ("Registered", "Removed"):
            stats["status_unrecognised"] += 1
        place = last_place(row.get("Public address"))
        locality = place if place and places[place] >= min_place_uses else None
        other = _clean(row.get("Other name"))
        if other.casefold() in ("", "n/a", "na", "none", name.casefold()):
            other = ""
        records[number] = (
            number, name, other or None, registered, status["status"],
            status["return"], status["days"],
            parse_day(row.get("Date for financial year ending"), "%d %B %Y", "%d/%m/%Y"),
            _clean(row.get("Type of governing document")) or None,
            locality,
        )
        stats["charity"] += 1
        stats["removed" if status["status"] == "Removed" else "registered"] += 1
        stats["with_locality"] += 1 if locality else 0

    if stats["charity"] < min_rows:
        raise RefusedInput(f"only {stats['charity']:,} charities — not the register")
    if stats["malformed"] > MAX_MALFORMED or stats["status_unrecognised"] > MAX_MALFORMED:
        raise RefusedInput(f"{dict(stats)!r} — the format has changed")

    tmp = out.with_name(out.name + ".tmp")
    tmp.unlink(missing_ok=True)
    con = sqlite3.connect(tmp)
    try:
        con.executescript(SCHEMA)
        con.executemany(
            "INSERT INTO charity VALUES (?,?,?,?,?,?,?,?,?,?)", list(records.values())
        )
        con.executescript(INDEXES)
        con.executemany(
            "INSERT OR REPLACE INTO meta VALUES (?,?)",
            [
                ("schema_version", INDEX_SCHEMA_VERSION),
                ("source", "Charity Commission for Northern Ireland, Register of Charities export"),
                ("cut", cut),
                ("built_at", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
                ("licence", "OGL-3.0 — Charity Commission for Northern Ireland"),
                *[(f"count_{k}", str(v)) for k, v in sorted(stats.items())],
            ],
        )
        con.commit()
        con.execute("VACUUM")
    except Exception:
        con.close()
        tmp.unlink(missing_ok=True)
        raise
    con.close()
    os.replace(tmp, out)
    stats["seconds"] = int(time.time() - t0)
    return dict(stats)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download", action="store_true", help="fetch the export now")
    ap.add_argument("--csv", type=Path, help="read an export saved here")
    ap.add_argument("--cut", help="the export's day (YYYY-MM-DD) for --csv; default today (UTC)")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)

    cut = args.cut or time.strftime("%Y-%m-%d", time.gmtime())
    try:
        if args.download:
            body = download()
        elif args.csv:
            body = args.csv.read_bytes()
        else:
            ap.error("--download or --csv")
        stats = build(read_rows(body), args.out, cut)
    except RefusedInput as exc:
        log.error("refused: %s", exc)
        return 2
    log.info("wrote %s (cut %s)", args.out, cut)
    for key, value in stats.items():
        log.info("  %-24s %s", key, f"{value:,}")
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s", gz_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
