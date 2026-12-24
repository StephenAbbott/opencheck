#!/usr/bin/env python3
"""Build the Bolagsverket (Sweden) index from its open bulk file.

Bolagsverket publishes every organisation it has registered as one weekly
file, free of charge, under the EU high-value datasets rules:
``bolagsverket_bulkfil.zip`` on ``vardefulla-datamangder.bolagsverket.se``.
The firewall in front of that host answers cloud addresses with **HTTP 200
and a "Request Rejected" page** (24 Dec 2026), so the index is built where the
file can be downloaded, a home connection, and shipped in as the
``bolagsverket-index`` release asset that production downloads at boot
(``bolagsverket.warm_index``): the Lithuania arrangement.

    python3 scripts/build_bolagsverket_index.py --out /tmp/bolagsverket.sqlite --gzip

``scripts/refresh_bolagsverket_index.sh`` runs this and replaces the release
asset. Standard library only, on purpose: it must run with a bare ``python3``.

The file
--------

One text file, 996 MB and 2,998,760 rows on 21 Dec 2026: UTF-8, ``;`` between
eleven fields, every field in double quotes. It is **not** CSV: a quote inside
a field is ``\\"``, which Python's ``csv`` reads as the end of the field. Inside
a field, ``$`` separates parts and ``|`` separates list items. ``split_row``
is the whole parser.

What is left out, and why
-------------------------

* **People.** Sole traders and estates are filed under a personal identity
  number (``$PERSON-IDORG``, ``$DODSBO-IDORG``): 1.04M of the rows. Only
  organisation numbers are kept, and a sole trader (``E-ORGFO``) filed under
  one is dropped as well. So is any "organisation number" whose third digit is
  0 or 1: an organisation number's is always 2 or more, which is what tells it
  from a personal identity number (14 rows on 21 Dec 2026).
* **The c/o line** of an address, which often names a private person, and the
  business description.
* **Secondary and foreign-language names.** The first name is the registered one.

Codes are stored as the register writes them, without its suffix. No list of
what they mean comes with the file; ``opencheck.sources.bolagsverket`` words
only the ones that are certain.
"""

from __future__ import annotations

import argparse
import datetime as dt
import email.utils
import gzip
import io
import logging
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.request
import zipfile
from collections.abc import Iterable, Iterator
from pathlib import Path

log = logging.getLogger("build_bolagsverket_index")

#: Bump when the table layout changes; the adapter refuses any other value
#: (``bolagsverket.INDEX_SCHEMA_VERSION``, pinned equal by a test).
SCHEMA_VERSION = "1"

FILE_URL = (
    "https://vardefulla-datamangder.bolagsverket.se/bolagsverket/bolagsverket_bulkfil.zip"
)
PAGE_URL = (
    "https://bolagsverket.se/apierochoppnadata/hamtaforetagsinformation/"
    "vardefulladatamangder.5294.html"
)
MEMBER = "bolagsverket_bulkfil.txt"

HEADER = [
    "organisationsidentitet", "namnskyddslopnummer", "registreringsland",
    "organisationsnamn", "organisationsform", "avregistreringsdatum",
    "avregistreringsorsak", "pagandeAvvecklingsEllerOmstruktureringsforfarande",
    "registreringsdatum", "verksamhetsbeskrivning", "postadress",
]

#: Floor well under the 1,957,007 organisations kept on 21 Dec 2026: a file
#: with fewer was cut short, or is not the file. ``--min-rows`` lowers it for
#: fixtures.
MIN_ROWS = 1_700_000
#: Rows that do not read as eleven fields. There were none on 21 Dec 2026.
MAX_MALFORMED = 100

USER_AGENT = "OpenCheck Bolagsverket index builder (+https://opencheck.world)"

_ORG_RE = re.compile(r"^\d{10}$")
#: The third digit of an organisation number is at least 2, so that it can never
#: be read as the month of a personal identity number.
_PERSONAL_RE = re.compile(r"^\d{2}[01]\d{7}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
#: The start of a record: a quoted identity.
_ROW_START_RE = re.compile(r'^"\d+\$')

_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE org (
    id INTEGER PRIMARY KEY,         -- the ten-digit organisation number
    name TEXT NOT NULL,             -- the registered name
    form TEXT,                      -- AB, HB, KB, BRF, ...
    registered_on TEXT,
    deregistered_on TEXT,           -- NULL while registered
    deregistration_code TEXT,       -- VERKUPP, KKAV, ...
    pending TEXT,                   -- "KK:2025-02-13 LI:2024-01-02"
    street TEXT,
    postcode TEXT,
    city TEXT,
    country TEXT                    -- ISO 3166-1 alpha-2
);
"""


class BuildRefused(RuntimeError):
    """The input is not what the index may be built from."""


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------


def download(dest: Path, *, attempts: int = 3) -> str:
    """Fetch the ZIP to ``dest``; return the day the register last changed it.

    A refusal arrives as HTTP 200 with an HTML page, so the content type is
    checked, never the status alone.
    """
    last: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            req = urllib.request.Request(FILE_URL, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=300) as resp:
                ctype = resp.headers.get("Content-Type", "")
                if "zip" not in ctype.lower():
                    raise BuildRefused(
                        f"expected a ZIP, got {ctype!r}: Bolagsverket's firewall "
                        "refuses this address. Run the builder on a home connection."
                    )
                modified = resp.headers.get("Last-Modified")
                if not modified:
                    raise BuildRefused("the download carries no Last-Modified date")
                cut = email.utils.parsedate_to_datetime(modified).date().isoformat()
                expected = int(resp.headers.get("Content-Length") or 0)
                tmp = dest.with_suffix(dest.suffix + ".part")
                with open(tmp, "wb") as fh:
                    shutil.copyfileobj(resp, fh, length=1 << 20)
                size = tmp.stat().st_size
                if expected and size != expected:
                    raise OSError(f"got {size} of {expected} bytes")
                tmp.replace(dest)
                log.info("downloaded %d bytes, last modified %s", size, cut)
                return cut
        except BuildRefused:
            raise
        except Exception as exc:  # noqa: BLE001 — retried, then reported
            last = exc
            log.warning("download failed (attempt %d/%d): %s", attempt, attempts, exc)
            if attempt < attempts:
                time.sleep(10 * attempt)
    raise BuildRefused(f"could not download the bulk file ({last})")


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def split_row(line: str) -> list[str] | None:
    """The eleven fields of one record, or None when it is not one."""
    if len(line) < 2 or line[0] != '"' or line[-1] != '"' or line.endswith('\\"'):
        return None
    fields = line[1:-1].split('";"')
    if len(fields) != len(HEADER):
        return None
    return [f.replace('\\"', '"') for f in fields]


def read_records(lines: Iterable[str], counts: dict[str, int]) -> Iterator[list[str]]:
    """Every record in the file, after checking the header.

    A line that is not a whole record is joined to the ones after it (a line
    break inside a field) until it is one, or until the next record starts,
    which makes it malformed. ``counts["malformed"]`` says how many were lost.
    """
    it = iter(lines)
    first = next(it, "").rstrip("\r\n")
    if first.split(";") != HEADER:
        raise BuildRefused(f"the first line is not the expected header: {first[:200]!r}")
    held = ""
    for raw in it:
        line = raw.rstrip("\r\n")
        if held and _ROW_START_RE.match(line):
            counts["malformed"] += 1
            held = ""
        held = f"{held} {line}" if held else line
        fields = split_row(held)
        if fields is not None:
            held = ""
            yield fields
    if held.strip():
        counts["malformed"] += 1


def _code(value: str) -> str | None:
    """``AB-ORGFO`` reads ``AB``; ``null`` and nothing read None."""
    value = value.strip()
    return None if not value or value == "null" else value.rsplit("-", 1)[0]


def _date(value: str) -> str | None:
    value = value.strip()
    return value if _DATE_RE.match(value) else None


def _clean(value: str) -> str | None:
    return " ".join(value.split()) or None


def registered_name(value: str) -> str | None:
    """The first name in the list. ``name$type$date[$description]``."""
    return _clean(value.split("|", 1)[0].split("$", 1)[0])


def pending_codes(value: str) -> str | None:
    """``|KK-AVOMFO$2025-02-13`` reads ``KK:2025-02-13``, space-separated."""
    out = []
    for item in value.split("|"):
        code, _, day = item.partition("$")
        short = _code(code)
        if short:
            out.append(f"{short}:{_date(day) or ''}")
    return " ".join(out) or None


def address(value: str) -> tuple[str | None, str | None, str | None, str | None]:
    """``(street, postcode, city, country)``; the c/o part is dropped."""
    parts = value.split("$")
    if len(parts) != 5:
        return None, None, None, None
    street, _care_of, city, postcode, country = parts
    return _clean(street), _clean(postcode), _clean(city), _code(country)


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def build_index(
    zip_path: Path,
    out_path: Path,
    *,
    cut: str,
    min_rows: int = MIN_ROWS,
    started: dt.datetime | None = None,
) -> dict[str, str]:
    """Build the SQLite index at ``out_path``; return its ``meta`` table.

    Written beside ``out_path`` and renamed at the end, so a failed build
    never leaves a half-written index where one was.
    """
    if not _date(cut):
        raise BuildRefused(f"{cut!r} is not a date")
    started = started or dt.datetime.now(dt.timezone.utc)
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.name + ".building")
    tmp.unlink(missing_ok=True)

    conn = sqlite3.connect(tmp)
    try:
        conn.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;" + _SCHEMA)
        counts = _load(conn, zip_path)
        if counts["malformed"] > MAX_MALFORMED:
            raise BuildRefused(f"{counts['malformed']} rows do not read as eleven fields")
        kept = conn.execute("SELECT count(*) FROM org").fetchone()[0]
        if kept < min_rows:
            raise BuildRefused(f"{kept} organisations, fewer than {min_rows}")
        meta = {
            "schema_version": SCHEMA_VERSION,
            "cut": cut,
            "built_at": started.astimezone(dt.timezone.utc).replace(microsecond=0).isoformat(),
            "organisations": str(kept),
            "rows_read": str(counts["rows"]),
            "people_left_out": str(counts["people"]),
            "repeated": str(counts["repeated"]),
            "unnamed": str(counts["unnamed"]),
            "malformed": str(counts["malformed"]),
            "source_page": PAGE_URL,
            "source_files": MEMBER,
        }
        conn.executemany("INSERT INTO meta VALUES (?, ?)", sorted(meta.items()))
        conn.commit()
        conn.execute("VACUUM")
    except BaseException:
        conn.close()
        tmp.unlink(missing_ok=True)
        raise
    conn.close()
    os.replace(tmp, out_path)
    log.info("built %s: %d organisations, cut %s", out_path, kept, cut)
    return meta


def _load(conn: sqlite3.Connection, zip_path: Path) -> dict[str, int]:
    counts = dict.fromkeys(("rows", "people", "repeated", "unnamed", "malformed"), 0)
    try:
        archive = zipfile.ZipFile(zip_path)
    except (OSError, zipfile.BadZipFile) as exc:
        raise BuildRefused(f"{zip_path}: not a ZIP file ({exc})") from exc
    with archive:
        if MEMBER not in archive.namelist():
            raise BuildRefused(f"{zip_path}: holds no {MEMBER}")
        # newline="\n": Python's universal newlines would also split a record
        # at a bare carriage return inside a field.
        with io.TextIOWrapper(archive.open(MEMBER), encoding="utf-8", newline="\n") as text:
            for f in read_records(text, counts):
                counts["rows"] += 1
                number, _, kind = f[0].partition("$")
                form = _code(f[4])
                if kind != "ORGNR-IDORG" or form == "E" or _PERSONAL_RE.match(number):
                    counts["people"] += 1
                    continue
                if not _ORG_RE.match(number):
                    raise BuildRefused("an organisation number is not ten digits")
                name = registered_name(f[3])
                if name is None:
                    counts["unnamed"] += 1
                    continue
                gone = _date(f[5])
                conn.execute(
                    # Thirty numbers repeat, once per protected name. The
                    # first row stands unless it is deregistered and a later
                    # one is not.
                    "INSERT INTO org VALUES (?,?,?,?,?,?,?,?,?,?,?)"
                    " ON CONFLICT(id) DO UPDATE SET name=excluded.name,"
                    " form=excluded.form, registered_on=excluded.registered_on,"
                    " deregistered_on=NULL, deregistration_code=NULL,"
                    " pending=excluded.pending, street=excluded.street,"
                    " postcode=excluded.postcode, city=excluded.city,"
                    " country=excluded.country"
                    " WHERE org.deregistered_on IS NOT NULL"
                    " AND excluded.deregistered_on IS NULL",
                    (
                        int(number), name, form, _date(f[8]), gone,
                        _code(f[6]) if gone else None, pending_codes(f[7]),
                        *address(f[10]),
                    ),
                )
    kept = conn.execute("SELECT count(*) FROM org").fetchone()[0]
    counts["repeated"] = counts["rows"] - counts["people"] - counts["unnamed"] - kept
    return counts


def gzip_file(path: Path) -> Path:
    out = path.with_name(path.name + ".gz")
    with open(path, "rb") as src, gzip.open(out, "wb", compresslevel=9) as dst:
        shutil.copyfileobj(src, dst, length=1 << 20)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--out", required=True, type=Path, help="the SQLite file to write")
    parser.add_argument(
        "--from-zip", type=Path, help="build from a ZIP already downloaded; needs --cut"
    )
    parser.add_argument("--cut", help="the ZIP's Last-Modified day, YYYY-MM-DD")
    parser.add_argument("--gzip", action="store_true", help="also write <out>.gz")
    parser.add_argument("--min-rows", type=int, default=MIN_ROWS, help="fixtures only")
    args = parser.parse_args(argv)
    if bool(args.from_zip) != bool(args.cut):
        parser.error("--from-zip and --cut go together")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    started = dt.datetime.now(dt.timezone.utc)
    with tempfile.TemporaryDirectory(prefix="bolagsverket-") as scratch:
        try:
            if args.from_zip:
                source, cut = args.from_zip, args.cut
            else:
                source = Path(scratch) / "bolagsverket_bulkfil.zip"
                cut = download(source)
            meta = build_index(
                source, args.out, cut=cut, min_rows=args.min_rows, started=started
            )
        except BuildRefused as exc:
            log.error("refused: %s", exc)
            return 2
    if args.gzip:
        gz = gzip_file(args.out)
        log.info("gzipped: %s (%d bytes)", gz, gz.stat().st_size)
    print(" ".join(f"{k}={v}" for k, v in meta.items() if k != "source_page"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
