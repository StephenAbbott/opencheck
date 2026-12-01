"""Build the ASIC company-register SQLite index.

ASIC publishes its company register extract on data.gov.au every Tuesday
(``asic-companies``, CC BY 3.0 AU, keyless): one zipped file, tab-separated
despite its ``.csv`` name, UTF-8 with a byte-order mark and CRLF line ends.
Its banned and disqualified organisations register is a second, small
dataset (``asic-banned-disqualified-org``, a ``.tsv``). The file name changes
monthly (``company_202612.zip``), so the builder reads the current links from
CKAN's ``package_show``. data.gov.au answers a datacentre address, so
``.github/workflows/refresh-asic-companies-index.yml`` rebuilds the index
weekly and ships it as the ``asic-companies-index`` release asset.

Usage
-----
    python3 scripts/build_asic_companies_index.py --download --out asic_companies.sqlite --gzip
    python3 scripts/build_asic_companies_index.py --company COMPANY.csv \\
        --banned bd_org.tsv --cut 2026-11-30 --out asic_companies.sqlite

What the index keeps (measured on the file published 30 Nov 2026)
-----------------------------------------------------------------
* ``company`` — one row per ACN (the ARBN for a foreign company or a
  registrable Australian body), from the rows whose *Current Name Indicator*
  is ``Y``: name, type, class, sub-class, status, registration and
  deregistration dates (ISO), the state of first registration and its
  number, the ABN (ASIC's ``0`` = none), and the day the current name took
  effect.
* ``former_name`` — every other row: an earlier name of the company.
* ``banned_org`` — ASIC's banned and disqualified organisations, keyed on
  the ACN: the kind of banning, its dates ("Permanent banning" as a flag),
  ASIC's link and comment ("Not available" and "No comment made" dropped).
* No name index and no full-text table: the lookup reads by number only.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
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

from opencheck.sources.asic_companies import INDEX_SCHEMA_VERSION  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_asic_companies_index")

csv.field_size_limit(min(sys.maxsize, 2**31 - 1))

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"
CKAN = "https://data.gov.au/data/api/3/action/package_show?id={id}"
COMPANY_PACKAGE = "asic-companies"
BANNED_PACKAGE = "asic-banned-disqualified-org"

COMPANY_COLUMNS = (
    "Company Name", "ACN", "Type", "Class", "Sub Class", "Status",
    "Date of Registration", "Date of Deregistration",
    "Previous State of Registration", "State Registration number",
    "Modified since last report", "Current Name Indicator", "ABN",
    "Current Name", "Current Name Start Date",
)
BANNED_COLUMNS = (
    "BD_ORG_ACN", "BD_ORG_NAME", "BD_ORG_TYPE", "BD_ORG_URL",
    "BD_ORG_START_DT", "BD_ORG_END_DT", "BD_ORG_COMMENT",
)

#: Below these the files are not the registers.
MIN_COMPANIES = 3_500_000
MIN_BANNED = 5
#: Rows with the wrong number of fields or a malformed ACN above which the
#: format has changed.
MAX_MALFORMED = 1_000
#: More than this many ACNs with two current rows means the file is not
#: one row per company.
MAX_DUPLICATE_CURRENT = 100

SCHEMA = """
PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
CREATE TABLE company (
  acn TEXT PRIMARY KEY, name TEXT, type TEXT, class TEXT, subclass TEXT,
  status TEXT, registered_on TEXT, deregistered_on TEXT, prev_state TEXT,
  state_number TEXT, abn TEXT, name_since TEXT
) WITHOUT ROWID;
CREATE TABLE former_name (acn TEXT NOT NULL, name TEXT NOT NULL);
CREATE TABLE banned_org (
  acn TEXT NOT NULL, name TEXT, kind TEXT, start_on TEXT, end_on TEXT,
  permanent INTEGER NOT NULL DEFAULT 0, url TEXT, comment TEXT
);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
"""
INDEXES = """
CREATE INDEX ix_former_name ON former_name(acn);
CREATE INDEX ix_banned_org ON banned_org(acn);
"""


class RefusedInput(Exception):
    """The input is not the register as this builder knows it."""


def au_day(raw: str | None) -> str | None:
    """``08/01/1990`` → ``1990-01-08``; anything else None."""
    text = (raw or "").strip()
    try:
        return datetime.strptime(text, "%d/%m/%Y").strftime("%Y-%m-%d")
    except ValueError:
        return None


def _clean(value: str | None) -> str:
    return re.sub(r"\s+", " ", (value or "")).strip()


def _acn(value: str | None) -> str | None:
    digits = re.sub(r"\D", "", value or "")
    if not digits or len(digits) > 9:
        return None
    return digits.zfill(9)


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------


def _get(url: str, timeout: int = 600) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def current_resource(package: str, fmt: str) -> tuple[str, str]:
    """The URL and last-modified day of a package's current resource of
    ``fmt`` (``ZIP``, ``TSV``). Refuses a package with none, or several."""
    data = json.loads(_get(CKAN.format(id=package), timeout=60))
    if not data.get("success"):
        raise RefusedInput(f"{package}: CKAN answered without success")
    resources = [
        r for r in data["result"].get("resources") or []
        if str(r.get("format") or "").upper() == fmt and "current" in str(r.get("name") or "").lower()
    ]
    if len(resources) != 1:
        raise RefusedInput(f"{package}: {len(resources)} current {fmt} resources, not one")
    res = resources[0]
    day = str(res.get("last_modified") or res.get("metadata_modified") or "")[:10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
        raise RefusedInput(f"{package}: no last-modified day on the resource")
    return str(res["url"]), day


def download(work: Path) -> tuple[Path, Path, str, str]:
    """Fetch the company zip and the banned-organisations file into ``work``.

    Returns the two paths and the two resources' last-modified days."""
    company_url, cut = current_resource(COMPANY_PACKAGE, "ZIP")
    log.info("downloading %s (published %s)", company_url, cut)
    data = _get(company_url)
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
        if len(members) != 1:
            raise RefusedInput(f"company zip holds {members!r}, not one file")
        company = work / "company.tsv"
        with zf.open(members[0]) as src, open(company, "wb") as fh:
            shutil.copyfileobj(src, fh, 1 << 20)
    banned_url, banned_cut = current_resource(BANNED_PACKAGE, "TSV")
    log.info("downloading %s (published %s)", banned_url, banned_cut)
    banned = work / "bd_org.tsv"
    banned.write_bytes(_get(banned_url, timeout=60))
    return company, banned, cut, banned_cut


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def _reader(path: Path, columns: tuple[str, ...]):
    fh = open(path, encoding="utf-8-sig", newline="")
    reader = csv.reader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
    header = [h.strip() for h in next(reader, [])]
    missing = [c for c in columns if c not in header]
    if missing:
        fh.close()
        raise RefusedInput(f"{path.name}: no column {missing!r} — is it tab-separated?")
    return fh, reader, header


def build(
    company_path: Path,
    banned_path: Path,
    out: Path,
    *,
    cut: str,
    banned_cut: str | None = None,
    min_companies: int | None = None,
    min_banned: int | None = None,
) -> dict[str, int]:
    """Build the index; the ``min_*`` overrides are for tests."""
    floor = MIN_COMPANIES if min_companies is None else min_companies
    banned_floor = MIN_BANNED if min_banned is None else min_banned
    t0 = time.time()
    tmp = out.with_name(out.name + ".building")
    if tmp.exists():
        tmp.unlink()
    con = sqlite3.connect(str(tmp))
    con.executescript(SCHEMA)
    stats: dict[str, int] = {
        "companies": 0, "former_names": 0, "malformed": 0, "duplicate_current": 0,
        "banned": 0,
    }
    seen: set[str] = set()

    try:
        fh, reader, header = _reader(company_path, COMPANY_COLUMNS)
        width = len(header)
        current: list[tuple] = []
        former: list[tuple] = []
        name_since: dict[str, str] = {}
        with fh:
            for raw in reader:
                if len(raw) != width:
                    stats["malformed"] += 1
                    continue
                row = dict(zip(header, raw, strict=True))
                acn = _acn(row["ACN"])
                name = _clean(row["Company Name"])
                if acn is None or not name:
                    stats["malformed"] += 1
                    continue
                if _clean(row["Current Name Indicator"]).upper() == "Y":
                    if acn in seen:
                        stats["duplicate_current"] += 1
                        continue
                    seen.add(acn)
                    abn = re.sub(r"\D", "", row["ABN"])
                    current.append((
                        acn, name, _clean(row["Type"]) or None, _clean(row["Class"]) or None,
                        _clean(row["Sub Class"]) or None, _clean(row["Status"]) or None,
                        au_day(row["Date of Registration"]), au_day(row["Date of Deregistration"]),
                        _clean(row["Previous State of Registration"]) or None,
                        _clean(row["State Registration number"]) or None,
                        abn if len(abn) == 11 else None,
                        None,
                    ))
                    stats["companies"] += 1
                else:
                    former.append((acn, name))
                    stats["former_names"] += 1
                    since = au_day(row["Current Name Start Date"])
                    if since:
                        name_since[acn] = since
                if len(current) >= 100_000:
                    con.executemany("INSERT INTO company VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", current)
                    current.clear()
                if len(former) >= 100_000:
                    con.executemany("INSERT INTO former_name VALUES (?,?)", former)
                    former.clear()
        con.executemany("INSERT INTO company VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", current)
        con.executemany("INSERT INTO former_name VALUES (?,?)", former)
        con.executemany(
            "UPDATE company SET name_since = ? WHERE acn = ?",
            ((since, acn) for acn, since in name_since.items()),
        )
        log.info("companies: %s, former names %s, %.0fs",
                 f"{stats['companies']:,}", f"{stats['former_names']:,}", time.time() - t0)

        fh, reader, header = _reader(banned_path, BANNED_COLUMNS)
        width = len(header)
        banned: list[tuple] = []
        with fh:
            for raw in reader:
                if len(raw) != width:
                    stats["malformed"] += 1
                    continue
                row = dict(zip(header, raw, strict=True))
                acn = _acn(row["BD_ORG_ACN"])
                if acn is None:
                    stats["malformed"] += 1
                    continue
                end_text = _clean(row["BD_ORG_END_DT"])
                url = _clean(row["BD_ORG_URL"])
                comment = _clean(row["BD_ORG_COMMENT"])
                banned.append((
                    acn, _clean(row["BD_ORG_NAME"]) or None, _clean(row["BD_ORG_TYPE"]) or None,
                    au_day(row["BD_ORG_START_DT"]), au_day(end_text),
                    1 if "permanent" in end_text.lower() else 0,
                    url if url.lower().startswith("http") else None,
                    None if comment.lower() in ("", "no comment made") else comment,
                ))
        con.executemany("INSERT INTO banned_org VALUES (?,?,?,?,?,?,?,?)", banned)
        stats["banned"] = len(banned)

        if stats["companies"] < floor:
            raise RefusedInput(f"only {stats['companies']:,} companies — not the register")
        if stats["banned"] < banned_floor:
            raise RefusedInput(f"only {stats['banned']} banned organisations — not the register")
        if stats["malformed"] > MAX_MALFORMED:
            raise RefusedInput(f"{stats['malformed']:,} malformed rows — the format has changed")
        if stats["duplicate_current"] > MAX_DUPLICATE_CURRENT:
            raise RefusedInput(
                f"{stats['duplicate_current']:,} ACNs with two current rows — not one row per company"
            )
    except Exception:
        con.close()
        tmp.unlink(missing_ok=True)
        raise

    con.commit()
    con.executescript(INDEXES)
    con.executemany(
        "INSERT OR REPLACE INTO meta VALUES (?,?)",
        [
            ("schema_version", INDEX_SCHEMA_VERSION),
            ("source", "ASIC company dataset and banned and disqualified organisations, data.gov.au"),
            ("cut", cut),
            ("banned_cut", banned_cut or ""),
            ("built_at", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
            ("licence", "CC BY 3.0 AU — Australian Securities and Investments Commission"),
            *[(f"count_{k}", str(v)) for k, v in sorted(stats.items())],
        ],
    )
    con.commit()
    con.execute("VACUUM")
    con.close()
    os.replace(tmp, out)
    stats["seconds"] = int(time.time() - t0)
    stats["megabytes"] = int(os.path.getsize(out) / 1e6)
    return stats


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download", action="store_true", help="fetch the current files from data.gov.au")
    ap.add_argument("--work", type=Path, help="where --download writes (default: beside --out)")
    ap.add_argument("--company", type=Path, help="a company file already unzipped")
    ap.add_argument("--banned", type=Path, help="a banned-organisations .tsv")
    ap.add_argument("--cut", help="the company file's publication day (YYYY-MM-DD), with --company")
    ap.add_argument("--banned-cut", help="the banned file's publication day, with --banned")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)

    try:
        if args.download:
            work = args.work or args.out.parent
            work.mkdir(parents=True, exist_ok=True)
            company, banned, cut, banned_cut = download(work)
        elif args.company and args.banned and args.cut:
            company, banned, cut, banned_cut = args.company, args.banned, args.cut, args.banned_cut
        else:
            ap.error("--download, or --company, --banned and --cut")
        stats = build(company, banned, args.out, cut=cut, banned_cut=banned_cut)
    except RefusedInput as exc:
        log.error("refused: %s", exc)
        return 2
    log.info("wrote %s (%s MB, %ss)", args.out, stats["megabytes"], stats["seconds"])
    for key, value in stats.items():
        log.info("  %-24s %s", key, f"{value:,}")
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s (%s MB)", gz_path, int(os.path.getsize(gz_path) / 1e6))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
