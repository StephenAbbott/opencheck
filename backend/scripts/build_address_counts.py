"""Count live companies per registered address, from bulk register files.

    uv run python scripts/build_address_counts.py --work /tmp/addr --out address_counts.sqlite --gzip

Reads seven indexes OpenCheck already publishes as release assets, plus the
Irish and UK registers' own bulk files, one at a time, and deletes each file
it downloaded once it is counted. The output holds a hash and a number for
every address with ten or more live companies, and nothing else (see
``opencheck/shared_address.py``). Built monthly by
``.github/workflows/refresh-address-counts.yml``.

``--previous`` names the last published file. A register that cannot be read
this month keeps its earlier counts and their date; one whose live companies
fell by more than a fifth stops the build.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import logging
import re
import shutil
import sqlite3
import sys
import time
import urllib.request
import zipfile
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck import shared_address as sa  # noqa: E402
from opencheck.config import get_settings  # noqa: E402
from opencheck.sources import cyprus_drcor, ica_israel  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_address_counts")

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"
CRO_ZIP = (
    "https://opendata.cro.ie/dataset/bf6f837d-0946-4c14-9a99-82cd6980c121/resource/"
    "3fef41bc-b8f4-4b10-8434-ce51c29b1bba/download/companies.csv.zip"
)
CH_PAGE = "https://download.companieshouse.gov.uk/en_output.html"

#: A register that lost more than this share of its live companies since the
#: last file is a broken read, not news.
MAX_FALL = 0.2
#: Fewer live companies than this is not a register.
MIN_LIVE = 50_000

Rows = Iterator[dict[str, Any]]


class BuildError(ValueError):
    """A file is not what the builder expects; nothing is written."""


# ---------------------------------------------------------------------------
# Reading each register's live companies
# ---------------------------------------------------------------------------


def _csv_in_zip(path: Path, encoding: str) -> Rows:
    with zipfile.ZipFile(path) as archive:
        names = [n for n in archive.namelist() if n.lower().endswith(".csv")]
        if len(names) != 1:
            raise BuildError(f"{path.name}: expected one CSV, found {len(names)}")
        with archive.open(names[0]) as raw:
            text = io.TextIOWrapper(raw, encoding=encoding, errors="replace", newline="")
            reader = csv.DictReader(text)
            reader.fieldnames = [f.strip() for f in reader.fieldnames or []]
            yield from reader


def ireland(path: Path) -> Rows:
    for row in _csv_in_zip(path, "utf-8-sig"):
        if (row.get("company_status") or "").strip() == "Normal":
            yield row


def united_kingdom(path: Path) -> Rows:
    for row in _csv_in_zip(path, "utf-8-sig"):
        if (row.get("CompanyStatus") or "").startswith("Active"):
            yield {
                "care_of": row.get("RegAddress.CareOf"),
                "po_box": row.get("RegAddress.POBox"),
                "address_line_1": row.get("RegAddress.AddressLine1"),
                "address_line_2": row.get("RegAddress.AddressLine2"),
                "postal_code": row.get("RegAddress.PostCode"),
            }


def _select(sql: str, keep: Callable[[sqlite3.Row], bool] | None = None) -> Callable[[Path], Rows]:
    def rows(path: Path) -> Rows:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            for row in conn.execute(sql):
                if keep is None or keep(row):
                    yield dict(row)
        finally:
            conn.close()

    return rows


INDEX_ROWS: dict[str, Callable[[Path], Rows]] = {
    "bce_belgium": _select(
        "SELECT zipcode, street, house FROM entity WHERE type = '2' AND status = 'AC' AND situation = '000'"
    ),
    "bolagsverket": _select("SELECT street, postcode FROM org WHERE deregistered_on IS NULL"),
    "corporations_canada": _select("SELECT street, postal_code FROM corp WHERE status LIKE 'Active%'"),
    "cyprus_drcor": _select(
        "SELECT e.status, a.street, a.territory FROM entity e LEFT JOIN address a ON a.seq = e.address_seq"
        " WHERE e.type_code = 'C'",
        lambda r: cyprus_drcor.status_class(r["status"]) == "live",
    ),
    "ica_israel": _select(
        "SELECT kind, status_code, sub_status, city, street, house FROM entity",
        lambda r: ica_israel.status_class(r["kind"], r["status_code"], r["sub_status"]) == "live",
    ),
    "jar_lithuania": _select("SELECT address FROM entity WHERE deregistered_on IS NULL"),
    "si_prs": _select("SELECT settlement, street, house, house_suffix FROM entity WHERE legal_person = 1"),
}


# ---------------------------------------------------------------------------
# Counting
# ---------------------------------------------------------------------------


def count(source_id: str, rows: Rows) -> tuple[int, dict[bytes, int]]:
    """``(live companies, {hash: companies})``, from :data:`CARD_FROM` up."""
    if source_id == "cro":
        return _count_ireland(rows)
    live = 0
    totals: Counter[bytes] = Counter()
    for fields in rows:
        live += 1
        keys = sa.address_keys(source_id, fields)
        if keys:
            totals[sa.key_hash(source_id, keys[0])] += 1
    return live, {h: n for h, n in totals.items() if n >= sa.CARD_FROM}


#: A spelling joins an Eircode when at least two companies write it with that
#: code, and four in five of those that carry any code agree.
_TWINS = 2
_AGREE = 0.8


def _count_ireland(rows: Rows) -> tuple[int, dict[bytes, int]]:
    """Group by Eircode, taking in the spellings filed without one."""
    live = 0
    with_code: dict[str, Counter[str]] = defaultdict(Counter)
    without: Counter[str] = Counter()
    a_building: dict[str, bool] = {}
    codes: Counter[str] = Counter()
    for fields in rows:
        live += 1
        keys = sa.address_keys("cro", fields)
        words = next((k for k in keys if k.startswith("W|")), None)
        code = next((k for k in keys if k.startswith("EIR|")), None)
        if code:
            codes[code] += 1
            if words:
                with_code[words][code] += 1
        elif words:
            without[words] += 1
            a_building[words] = sa.irish_words_name_a_building(words, fields)

    joined: dict[str, str] = {}
    for words, seen in with_code.items():
        code, n = seen.most_common(1)[0]
        if n >= _TWINS and n >= _AGREE * sum(seen.values()):
            joined[words] = code
    for words, n in without.items():
        if words in joined:
            codes[joined[words]] += n

    out = {sa.key_hash("cro", code): n for code, n in codes.items() if n >= sa.CARD_FROM}
    for words, code in joined.items():
        if codes[code] >= sa.CARD_FROM:
            out[sa.key_hash("cro", words)] = codes[code]
    for words, n in without.items():
        if words not in joined and a_building[words] and n >= sa.CARD_FROM:
            out[sa.key_hash("cro", words)] = n
    return live, out


# ---------------------------------------------------------------------------
# Getting the files
# ---------------------------------------------------------------------------


def _open(url: str) -> Any:
    return urllib.request.urlopen(  # noqa: S310 — fixed https URLs
        urllib.request.Request(url, headers={"User-Agent": USER_AGENT}), timeout=300
    )


def _download(url: str, dest: Path) -> None:
    """Save *url*, unpacking a ``.gz``."""
    for attempt in range(4):
        try:
            with _open(url) as response, open(dest, "wb") as out:
                body = gzip.GzipFile(fileobj=response) if url.endswith(".gz") else response
                shutil.copyfileobj(body, out, 1 << 20)
            return
        except OSError as exc:
            if attempt == 3:
                raise
            log.warning("retrying %s (%s)", url, type(exc).__name__)
            time.sleep(15 * (attempt + 1))


def _companies_house_url() -> str:
    with _open(CH_PAGE) as response:
        page = response.read().decode("utf-8", "replace")
    names = re.findall(r"BasicCompanyDataAsOneFile-\d{4}-\d{2}-\d{2}\.zip", page)
    if not names:
        raise BuildError("no BasicCompanyDataAsOneFile on the Companies House page")
    return CH_PAGE.rsplit("/", 1)[0] + "/" + max(names)


def fetch(source_id: str, work: Path) -> tuple[Path, str, bool]:
    """``(file, its date, whether this call downloaded it)``."""
    if source_id == "cro":
        path = work / "companies.csv.zip"
        fetched = not path.exists()
        if fetched:
            _download(CRO_ZIP, path)
        with zipfile.ZipFile(path) as archive:  # the day the register wrote the CSV
            year, month, day = max(i.date_time for i in archive.infolist())[:3]
        return path, f"{year:04d}-{month:02d}-{day:02d}", fetched
    if source_id == "companies_house":
        here = sorted(work.glob("BasicCompanyDataAsOneFile-*.zip"))
        url = "" if here else _companies_house_url()
        path = here[-1] if here else work / url.rsplit("/", 1)[1]
        if url:
            _download(url, path)
        return path, path.stem[-10:], bool(url)
    path = work / f"{source_id}.sqlite"
    fetched = not path.exists()
    if fetched:
        _download(getattr(get_settings(), f"{source_id}_db_url"), path)
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        cut = conn.execute("SELECT value FROM meta WHERE key = 'cut'").fetchone()
    finally:
        conn.close()
    return path, str(cut[0])[:10] if cut else "", fetched


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------


def _previous(path: Path | None) -> sqlite3.Connection | None:
    if path is None or not path.exists():
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    # Counts under other keys cannot be carried over.
    return conn if version and version[0] == sa.SCHEMA_VERSION else None


def build(out: Path, work: Path, previous: Path | None = None) -> None:
    before = _previous(previous)
    tmp = out.with_suffix(".tmp")
    tmp.unlink(missing_ok=True)
    conn = sqlite3.connect(tmp)
    conn.executescript(
        "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);"
        "CREATE TABLE register (source_id TEXT PRIMARY KEY, cut TEXT NOT NULL,"
        " live INTEGER NOT NULL, addresses INTEGER NOT NULL);"
        "CREATE TABLE address (hash BLOB PRIMARY KEY, source_id TEXT NOT NULL,"
        " companies INTEGER NOT NULL) WITHOUT ROWID;"
    )
    for source_id in sa.REGISTERS:
        started = time.monotonic()
        old = (
            before.execute("SELECT cut, live FROM register WHERE source_id = ?", (source_id,)).fetchone()
            if before
            else None
        )
        try:
            path, cut, fetched = fetch(source_id, work)
            reader = {"cro": ireland, "companies_house": united_kingdom}.get(source_id) or INDEX_ROWS[source_id]
            live, counts = count(source_id, reader(path))
            if fetched:
                path.unlink()
        except (OSError, sqlite3.Error, zipfile.BadZipFile) as exc:
            if old is None or before is None:
                raise BuildError(f"{source_id}: could not be read, and there are no earlier counts") from exc
            print(f"::warning::{source_id} could not be read ({type(exc).__name__}); keeping {old[0]}")
            cut, live = old
            counts = dict(
                before.execute("SELECT hash, companies FROM address WHERE source_id = ?", (source_id,))
            )
        if live < MIN_LIVE or not counts or not cut:
            raise BuildError(f"{source_id}: {live} live companies, {len(counts)} shared addresses, date {cut!r}")
        if old and live < old[1] * (1 - MAX_FALL):
            raise BuildError(f"{source_id}: live companies fell from {old[1]} to {live}")
        conn.execute("INSERT INTO register VALUES (?, ?, ?, ?)", (source_id, cut, live, len(counts)))
        conn.executemany("INSERT INTO address VALUES (?, ?, ?)", ((h, source_id, n) for h, n in counts.items()))
        log.info(
            "%-20s %s  %9d live  %6d addresses  most %d  %.0fs",
            source_id, cut, live, len(counts), max(counts.values()), time.monotonic() - started,
        )
    built = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn.executemany("INSERT INTO meta VALUES (?, ?)", [("schema_version", sa.SCHEMA_VERSION), ("built_at", built)])
    conn.commit()
    conn.execute("VACUUM")
    conn.close()
    if before:
        before.close()
    tmp.replace(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work", required=True, type=Path, help="where the source files are, or are downloaded to")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--previous", type=Path, help="the last published file")
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)
    args.work.mkdir(parents=True, exist_ok=True)
    try:
        build(args.out, args.work, args.previous)
    except BuildError as exc:
        log.error("refused: %s", exc)
        return 2
    if args.gzip:
        with open(args.out, "rb") as src, gzip.open(f"{args.out}.gz", "wb") as dst:
            shutil.copyfileobj(src, dst)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
