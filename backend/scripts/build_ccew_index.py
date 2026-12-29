"""Build the Charity Commission for England and Wales SQLite index.

The Commission publishes the Register of Charities as a daily extract, one
zipped tab-separated file per table, keyless, on Azure blob storage
(``https://ccewuksprdoneregsadata1.blob.core.windows.net/data/txt/
publicextract.<table>.zip``), under the Open Government Licence v3.0. The
files answer a datacentre address, so ``.github/workflows/refresh-ccew-index.yml``
rebuilds the index daily and ships it as the ``ccew-index`` release asset.

Usage
-----
    python3 scripts/build_ccew_index.py --download --out ccew.sqlite --gzip
    python3 scripts/build_ccew_index.py --dir extracted/ --out ccew.sqlite

``--dir`` reads ``publicextract.<table>.txt`` files already unzipped there.
The cut is the files' own ``date_of_extract`` column; every file must agree.

What the index keeps (measured on the 30 Nov 2026 extract)
----------------------------------------------------------
* ``charity`` — 399,397 rows: 359,166 main charities (``linked_charity_number``
  0; 172,049 registered, 187,117 removed) and 40,231 linked charities, each
  its own record (Stephen, D2). Name, type, registration and removal dates,
  reporting status, the latest accounting period's dates, the company number
  of a charitable company, the insolvency / administration / CIO flags.
  **Not kept** (Stephen, D4 and D5): the street lines, phone, e-mail and any
  money figure. The contact address is kept only as its last line without
  a digit (a town or county) and the postcode district — a small charity's
  contact address is often a trustee's home.
* ``trustee`` — 921,894 rows: current trustees of registered charities only,
  name, chair flag, person or organisation, appointment date.
* ``event`` — removals, asset transfers and re-registrations with the
  associated charity's number and name (standard registrations are dropped:
  the charity row carries the date).
* ``other_name`` — working and previous names.
* ``report`` — the Commission's published regulatory reports (inquiries,
  interim managers, official warnings) with their gov.uk links.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import logging
import os
import re
import shutil
import sqlite3
import sys
import time
import urllib.request
import zipfile
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.identifiers import normalise_ch_company_number  # noqa: E402
from opencheck.sources.ccew import INDEX_SCHEMA_VERSION, postcode_district  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_ccew_index")

csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"
BASE_URL = "https://ccewuksprdoneregsadata1.blob.core.windows.net/data/txt/publicextract.{table}.zip"

TABLES = ("charity", "charity_trustee", "charity_event_history", "charity_other_names",
          "charity_published_report")

#: The columns read from each table — a missing one is a changed format.
COLUMNS = {
    "charity": (
        "date_of_extract", "organisation_number", "registered_charity_number",
        "linked_charity_number", "charity_name", "charity_type",
        "charity_registration_status", "date_of_registration", "date_of_removal",
        "charity_reporting_status", "latest_acc_fin_period_start_date",
        "latest_acc_fin_period_end_date", "charity_contact_address1",
        "charity_contact_address5", "charity_contact_postcode",
        "charity_company_registration_number", "charity_insolvent",
        "charity_in_administration", "charity_previously_excepted",
        "charity_is_cio", "cio_is_dissolved", "date_cio_dissolution_notice",
    ),
    "charity_trustee": (
        "date_of_extract", "organisation_number", "trustee_id", "trustee_name",
        "trustee_is_chair", "individual_or_organisation", "trustee_date_of_appointment",
    ),
    "charity_event_history": (
        "date_of_extract", "organisation_number", "charity_event_order", "event_type",
        "date_of_event", "reason", "assoc_registered_charity_number", "assoc_charity_name",
    ),
    "charity_other_names": (
        "date_of_extract", "organisation_number", "charity_name_type", "charity_name",
    ),
    "charity_published_report": (
        "date_of_extract", "organisation_number", "report_name", "report_location",
        "date_published",
    ),
}

#: Below these the file is not the register.
MIN_ROWS = {
    "charity": 350_000,
    "charity_trustee": 700_000,
    "charity_event_history": 400_000,
    "charity_other_names": 50_000,
    "charity_published_report": 50,
}
#: Rows with the wrong number of fields (an unquoted tab or newline in a
#: name) above which the format has changed.
MAX_MALFORMED = 500

#: Event types kept. A standard or CIO registration repeats the charity
#: row's registration date.
KEPT_EVENTS = frozenset({
    "Removed", "Asset transfer out", "Asset transfer in", "Re-registered",
})

SCHEMA = """
PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
CREATE TABLE charity (
  org_no INTEGER PRIMARY KEY, reg_no TEXT NOT NULL, suffix INTEGER NOT NULL,
  name TEXT, charity_type TEXT, status TEXT, registered_on TEXT, removed_on TEXT,
  reporting_status TEXT, acc_start TEXT, acc_end TEXT, company_no TEXT,
  insolvent INTEGER, in_administration INTEGER, previously_excepted INTEGER,
  is_cio INTEGER, cio_dissolved INTEGER, cio_dissolution_notice TEXT,
  locality TEXT, postcode_district TEXT
);
CREATE TABLE trustee (
  org_no INTEGER, trustee_id TEXT, name TEXT, is_chair INTEGER, kind TEXT, appointed_on TEXT
);
CREATE TABLE event (
  org_no INTEGER, ord INTEGER, event_type TEXT, day TEXT, reason TEXT,
  assoc_reg_no TEXT, assoc_name TEXT
);
CREATE TABLE other_name (org_no INTEGER, name_type TEXT, name TEXT);
CREATE TABLE report (org_no INTEGER, name TEXT, url TEXT, day TEXT);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
"""
INDEXES = """
CREATE UNIQUE INDEX ix_charity_number ON charity(reg_no, suffix);
CREATE INDEX ix_charity_company ON charity(company_no) WHERE company_no IS NOT NULL;
CREATE INDEX ix_charity_name ON charity(name);
CREATE INDEX ix_trustee ON trustee(org_no);
CREATE INDEX ix_event ON event(org_no);
CREATE INDEX ix_other_name ON other_name(org_no);
CREATE INDEX ix_report ON report(org_no);
"""

#: The name search (28 Dec 2026), read by ``opencheck.sources.name_fts``: a
#: ``LIKE`` search reads the whole table. ``listed_first`` marks registered
#: charities (``y``), and those of them linked to another (``z``).
#: Optional to the reader, so no schema bump. Contentless, keyed on
#: ``org_no``.
NAME_FTS = """
CREATE VIRTUAL TABLE entity_fts USING fts5(
  name, listed_first, content='', tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO entity_fts(rowid, name, listed_first)
  SELECT org_no, name, CASE WHEN status <> 'Registered' THEN ''
    WHEN suffix = 0 THEN 'y' ELSE 'z' END
  FROM charity WHERE name IS NOT NULL;
INSERT INTO entity_fts(entity_fts) VALUES ('optimize');
"""


class RefusedInput(Exception):
    """The input is not the register as this builder knows it."""


def _day(raw: str | None) -> str | None:
    """``2026-11-30 00:00:00.0000000`` → ``2026-11-30``; anything else None."""
    text = (raw or "").strip()[:10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return None
    try:
        datetime.strptime(text, "%Y-%m-%d")
    except ValueError:
        return None
    return text


def _clean(value: str | None) -> str:
    return re.sub(r"\s+", " ", (value or "")).strip()


def _flag(value: str | None) -> int | None:
    text = (value or "").strip().lower()
    if text == "true":
        return 1
    if text == "false":
        return 0
    return None


def contact_locality(lines: list[str]) -> str | None:
    """The last line of a contact address that holds no digit — a town or a
    county — and only when the address has two lines or more, so a single
    street line is never kept (Stephen, D4)."""
    filled = [_clean(x) for x in lines if _clean(x)]
    if len(filled) < 2:
        return None
    for line in reversed(filled):
        if not re.search(r"\d", line):
            return line
    return None


def report_url(raw: str | None) -> str | None:
    """The Commission's gov.uk links are filed in capitals; gov.uk paths are
    lower case, so a gov.uk link is lowered. Anything else is kept as filed."""
    text = (raw or "").strip()
    if not text:
        return None
    if re.match(r"(?i)https?://(www\.)?gov\.uk/", text):
        return text.lower()
    return text


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------


def download(work: Path) -> dict[str, Path]:
    """Fetch and unzip the five tables into ``work``."""
    paths: dict[str, Path] = {}
    for table in TABLES:
        url = BASE_URL.format(table=table)
        log.info("downloading %s", url)
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=300) as resp:
            data = resp.read()
        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            members = [m for m in zf.namelist() if m.endswith(".txt")]
            if len(members) != 1:
                raise RefusedInput(f"{table}: zip holds {members!r}, not one text file")
            dest = work / f"publicextract.{table}.txt"
            with zf.open(members[0]) as src, open(dest, "wb") as fh:
                shutil.copyfileobj(src, fh, 1 << 20)
        paths[table] = dest
    return paths


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def _rows(path: Path, table: str, stats: dict[str, int], cuts: set[str]):
    """Yield well-formed rows of one table, counting the malformed ones."""
    with open(path, encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
        header = [h.strip() for h in next(reader, [])]
        missing = [c for c in COLUMNS[table] if c not in header]
        if missing:
            raise RefusedInput(f"{path.name}: no column {missing!r}")
        width = len(header)
        for raw in reader:
            if len(raw) != width:
                stats[f"{table}_malformed"] = stats.get(f"{table}_malformed", 0) + 1
                continue
            row = dict(zip(header, raw, strict=True))
            if not row["organisation_number"].strip().isdigit():
                stats[f"{table}_malformed"] = stats.get(f"{table}_malformed", 0) + 1
                continue
            cut = _day(row["date_of_extract"])
            if cut:
                cuts.add(cut)
            stats[table] = stats.get(table, 0) + 1
            yield row


def build(
    paths: dict[str, Path], out: Path, *, min_rows: dict[str, int] | None = None
) -> dict[str, int]:
    """Build the index; ``min_rows`` overrides ``MIN_ROWS`` (tests pass ``{}``)."""
    floors = MIN_ROWS if min_rows is None else min_rows
    t0 = time.time()
    tmp = out.with_name(out.name + ".building")
    if tmp.exists():
        tmp.unlink()
    con = sqlite3.connect(str(tmp))
    con.executescript(SCHEMA)
    stats: dict[str, int] = {}
    cuts: set[str] = set()

    def flush(sql: str, batch: list[tuple]) -> None:
        if batch:
            con.executemany(sql, batch)
            batch.clear()

    try:
        sql = "INSERT OR REPLACE INTO charity VALUES (" + ",".join("?" * 20) + ")"
        batch: list[tuple] = []
        for row in _rows(paths["charity"], "charity", stats, cuts):
            reg = _clean(row["registered_charity_number"])
            suffix = _clean(row["linked_charity_number"]) or "0"
            if not reg.isdigit() or not suffix.isdigit():
                stats["charity_malformed"] = stats.get("charity_malformed", 0) + 1
                stats["charity"] -= 1
                continue
            company = normalise_ch_company_number(row["charity_company_registration_number"])
            batch.append((
                int(row["organisation_number"]), reg, int(suffix),
                _clean(row["charity_name"]) or None,
                _clean(row["charity_type"]) or None,
                _clean(row["charity_registration_status"]) or None,
                _day(row["date_of_registration"]), _day(row["date_of_removal"]),
                _clean(row["charity_reporting_status"]) or None,
                _day(row["latest_acc_fin_period_start_date"]),
                _day(row["latest_acc_fin_period_end_date"]),
                company,
                _flag(row["charity_insolvent"]), _flag(row["charity_in_administration"]),
                _flag(row["charity_previously_excepted"]),
                _flag(row["charity_is_cio"]), _flag(row["cio_is_dissolved"]),
                _day(row["date_cio_dissolution_notice"]),
                contact_locality([row[f"charity_contact_address{i}"] for i in range(1, 6)]),
                postcode_district(row["charity_contact_postcode"]),
            ))
            if len(batch) >= 50_000:
                flush(sql, batch)
        flush(sql, batch)
        log.info("charities: %s rows, %.0fs", f"{stats.get('charity', 0):,}", time.time() - t0)

        sql = "INSERT INTO trustee VALUES (?,?,?,?,?,?)"
        for row in _rows(paths["charity_trustee"], "charity_trustee", stats, cuts):
            name = _clean(row["trustee_name"])
            if not name:
                continue
            kind = _clean(row["individual_or_organisation"]).upper()
            batch.append((
                int(row["organisation_number"]), _clean(row["trustee_id"]) or None, name,
                _flag(row["trustee_is_chair"]) or 0, kind if kind in ("P", "O") else None,
                _day(row["trustee_date_of_appointment"]),
            ))
            if len(batch) >= 50_000:
                flush(sql, batch)
        flush(sql, batch)
        log.info("trustees: %s rows, %.0fs", f"{stats.get('charity_trustee', 0):,}", time.time() - t0)

        sql = "INSERT INTO event VALUES (?,?,?,?,?,?,?)"
        for row in _rows(paths["charity_event_history"], "charity_event_history", stats, cuts):
            kind = _clean(row["event_type"])
            if kind not in KEPT_EVENTS:
                continue
            order = _clean(row["charity_event_order"])
            batch.append((
                int(row["organisation_number"]), int(order) if order.isdigit() else None, kind,
                _day(row["date_of_event"]), _clean(row["reason"]) or None,
                _clean(row["assoc_registered_charity_number"]) or None,
                _clean(row["assoc_charity_name"]) or None,
            ))
            if len(batch) >= 50_000:
                flush(sql, batch)
        flush(sql, batch)

        sql = "INSERT INTO other_name VALUES (?,?,?)"
        for row in _rows(paths["charity_other_names"], "charity_other_names", stats, cuts):
            name = _clean(row["charity_name"])
            if name:
                batch.append((int(row["organisation_number"]),
                              _clean(row["charity_name_type"]) or None, name))
            if len(batch) >= 50_000:
                flush(sql, batch)
        flush(sql, batch)

        sql = "INSERT INTO report VALUES (?,?,?,?)"
        for row in _rows(paths["charity_published_report"], "charity_published_report", stats, cuts):
            name = _clean(row["report_name"])
            if name:
                batch.append((int(row["organisation_number"]), name,
                              report_url(row["report_location"]), _day(row["date_published"])))
        flush(sql, batch)

        for table in TABLES:
            if stats.get(table, 0) < floors.get(table, 0):
                raise RefusedInput(f"{table}: only {stats.get(table, 0):,} rows — not the register")
            if stats.get(f"{table}_malformed", 0) > MAX_MALFORMED:
                raise RefusedInput(
                    f"{table}: {stats[f'{table}_malformed']:,} malformed rows — the format has changed"
                )
        if len(cuts) != 1:
            raise RefusedInput(f"the files carry extract dates {sorted(cuts)!r}, not one")
    except Exception:
        con.close()
        tmp.unlink(missing_ok=True)
        raise

    cut = cuts.pop()
    con.commit()
    con.executescript(INDEXES)
    con.executemany(
        "INSERT OR REPLACE INTO meta VALUES (?,?)",
        [
            ("schema_version", INDEX_SCHEMA_VERSION),
            ("source", "Charity Commission for England and Wales, Register of Charities daily extract"),
            ("cut", cut),
            ("built_at", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
            ("licence", "OGL-3.0 — Charity Commission for England and Wales"),
            *[(f"count_{k}", str(v)) for k, v in sorted(stats.items())],
        ],
    )
    con.commit()
    con.execute("VACUUM")
    con.executescript(NAME_FTS)
    con.commit()
    con.close()
    os.replace(tmp, out)
    stats["seconds"] = int(time.time() - t0)
    stats["megabytes"] = int(os.path.getsize(out) / 1e6)
    return stats


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download", action="store_true", help="fetch today's extract")
    ap.add_argument("--work", type=Path, help="where --download unzips (default: beside --out)")
    ap.add_argument("--dir", type=Path, help="read publicextract.<table>.txt from here")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)

    try:
        if args.download:
            work = args.work or args.out.parent
            work.mkdir(parents=True, exist_ok=True)
            paths = download(work)
        elif args.dir:
            paths = {t: args.dir / f"publicextract.{t}.txt" for t in TABLES}
        else:
            ap.error("--download or --dir")
        stats = build(paths, args.out)
    except RefusedInput as exc:
        log.error("refused: %s", exc)
        return 2
    log.info("wrote %s (%s MB, %ss)", args.out, stats["megabytes"], stats["seconds"])
    for key, value in stats.items():
        log.info("  %-34s %s", key, f"{value:,}")
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s (%s MB)", gz_path, int(os.path.getsize(gz_path) / 1e6))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
