"""Build the Slovak register (RPO) SQLite index from its bulk export.

The Statistical Office of the Slovak Republic publishes the whole Register of
Legal Persons (Register právnických osôb) in a public bucket, CC BY 4.0:

* ``batch-init/init_<date>_NNN.json.gz``: every record, about 23 files and
  950 MB, replaced on the first weekend of each month.
* ``batch-daily/actual_<date>.json.gz``: the records changed that day, whole,
  1 to 3 MB, written about 03:00 UTC and kept for some 45 days.

``.github/workflows/refresh-rpo-slovakia-index.yml`` runs this daily and
replaces the ``rpo-slovakia-index`` release asset the backend downloads at
boot (``RPO_SLOVAKIA_DB_URL``).

Usage
-----
    python3 scripts/build_rpo_slovakia_index.py --out rpo_slovakia.sqlite --gzip
    python3 scripts/build_rpo_slovakia_index.py --base old.sqlite --out rpo_slovakia.sqlite

``--base`` is yesterday's index: the daily files after its cut are applied to
it, so an ordinary day reads a few megabytes. The full set is read when there
is no base, when the base has another schema, when a newer full set is out, or
when a day is missing between the base and the bucket.

What is kept
------------
One row per record with an IČO, dissolved ones included (``RECORD_COLUMNS`` in
the adapter). **Sole traders are left out** (about two thirds of the register:
1.6 of 2.4 million records): the search is for companies, and those rows are
people's names. The API still answers for one of their numbers. Officers,
shareholders and activities are in the export and are not read.

Each line of a file holds one record, some lines with a comma in front. A
record dated in the future has no name or number yet and is skipped.
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.request
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.rpo_slovakia import (  # noqa: E402
    BRANCH_FORMS,
    INDEX_SCHEMA_VERSION,
    RECORD_COLUMNS,
    record_from_item,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("build_rpo_slovakia_index")

BUCKET = "https://frkqbrydxwdp.compat.objectstorage.eu-frankfurt-1.oraclecloud.com/susr-rpo"
USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world)"

#: Legal forms of a natural person in business: a sole trader, a farmer, a
#: member of a liberal profession, entered in the Business Register or not.
#: Any other form whose name says "fyzická osoba" is one too.
PERSON_FORMS = frozenset({"001", *(str(n) for n in range(101, 111))})

#: Refuse a full build with fewer rows, and any build with more unreadable lines.
MIN_ROWS = 600_000
MAX_UNREADABLE = 50

SCHEMA = f"""
PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
CREATE TABLE IF NOT EXISTS entity (
  id INTEGER PRIMARY KEY, {', '.join(f'{c} TEXT' for c in RECORD_COLUMNS[1:])}
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
"""
#: Rebuilt whole every time: a contentless table takes no updates.
INDEXES = f"""
CREATE INDEX IF NOT EXISTS ix_entity_ico ON entity(ico);
DROP TABLE IF EXISTS entity_fts;
CREATE VIRTUAL TABLE entity_fts USING fts5(
  name, former, listed_first, content='', tokenize='unicode61 remove_diacritics 2'
);
INSERT INTO entity_fts(rowid, name, former, listed_first)
  SELECT id, name, CASE former_names WHEN '[]' THEN '' ELSE former_names END,
    CASE WHEN termination IS NULL AND coalesce(form_code, '') NOT IN
      ({', '.join(repr(f) for f in sorted(BRANCH_FORMS))}) THEN 'y' ELSE '' END
  FROM entity;
INSERT INTO entity_fts(entity_fts) VALUES ('optimize');
"""


class BuildRefused(RuntimeError):
    """The input is not the register as this builder knows it."""


# ---------------------------------------------------------------------------
# The bucket
# ---------------------------------------------------------------------------


def _open(url: str):
    return urllib.request.urlopen(
        urllib.request.Request(url, headers={"User-Agent": USER_AGENT}), timeout=300
    )


def list_bucket() -> list[str]:
    with _open(f"{BUCKET}?max-keys=1000") as resp:
        body = resp.read().decode("utf-8")
    if "<IsTruncated>true" in body:
        raise BuildRefused("the bucket lists more than 1,000 files; read the next page")
    return re.findall(r"<Key>([^<]+)</Key>", body)


def plan(keys: list[str], base_cut: str | None) -> tuple[list[str], list[str], str]:
    """The full-set files to read (none when the base can be brought up to
    date), the daily files to apply in order, and the resulting cut."""
    full = sorted(k for k in keys if re.fullmatch(r"batch-init/init_\d{4}-\d\d-\d\d_\d+\.json\.gz", k))
    daily = {
        m.group(1): k for k in keys
        if (m := re.fullmatch(r"batch-daily/actual_(\d{4}-\d\d-\d\d)\.json\.gz", k))
    }
    dates = {k[16:26] for k in full}
    if len(dates) > 1:
        # Two sets while one replaces the other: the newer may be incomplete.
        raise BuildRefused(f"full sets of {sorted(dates)} are both in the bucket")
    full_cut = dates.pop() if dates else None
    if base_cut:
        next_day = (date.fromisoformat(base_cut) + timedelta(days=1)).isoformat()
        after = sorted(d for d in daily if d > base_cut)
        if (not full_cut or full_cut <= base_cut) and (not after or after[0] == next_day):
            return [], [daily[d] for d in after], after[-1] if after else base_cut
    if not full_cut:
        raise BuildRefused("no full set in the bucket")
    numbers = [int(k[27:-8]) for k in full]
    if numbers != list(range(1, len(numbers) + 1)):
        raise BuildRefused(f"the full set of {full_cut} has parts {numbers}")
    # The full set's own day again, too: it is cut during that day.
    after = sorted(d for d in daily if d >= full_cut)
    return full, [daily[d] for d in after], max([full_cut, *after])


def download(key: str, work: Path) -> Path:
    dest = work / Path(key).name
    for attempt in range(1, 4):
        try:
            with _open(f"{BUCKET}/{key}") as resp, open(dest, "wb") as fh:
                shutil.copyfileobj(resp, fh, 1 << 20)
                expected = int(resp.headers.get("Content-Length") or 0)
            if expected and dest.stat().st_size != expected:
                raise OSError(f"{dest.stat().st_size} of {expected} bytes")
            return dest
        except OSError as exc:
            log.warning("%s, attempt %d: %s", key, attempt, exc)
            if attempt == 3:
                raise
            time.sleep(5 * attempt)
    raise AssertionError("unreachable")


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def is_person(item: dict) -> bool:
    forms = item.get("legalForms") or []
    current = [f for f in forms if not f.get("validTo")] or forms
    values = [f.get("value") or {} for f in current]
    return any(
        v.get("code") in PERSON_FORMS or "fyzická osoba" in str(v.get("value") or "").lower()
        for v in values
    )


def _items(path: Path) -> Iterator[dict | None]:
    """The records of one file; ``None`` for a line that cannot be read."""
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            text = line.strip().strip(",")
            if not text or text == "]}" or text.startswith('{"exportDate"'):
                continue
            try:
                yield json.loads(text)
            except ValueError:
                yield None


def read_file(path: Path) -> tuple[list[tuple], dict[str, int]]:
    """The rows of one file, and what was left out."""
    rows: list[tuple] = []
    stats = {"records": 0, "people": 0, "no_number": 0, "unreadable": 0}
    for item in _items(path):
        if item is None:
            stats["unreadable"] += 1
            continue
        stats["records"] += 1
        if is_person(item):
            stats["people"] += 1
            continue
        record = record_from_item(item)
        if record is None:
            stats["no_number"] += 1
            continue
        record["former_names"] = json.dumps(record["former_names"], ensure_ascii=False)
        rows.append(tuple(record[c] for c in RECORD_COLUMNS))
    return rows, stats


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def base_cut(path: Path | None) -> str | None:
    """The cut of yesterday's index; ``None`` when it cannot be built on."""
    if path is None or not path.exists():
        return None
    try:
        with sqlite3.connect(path) as conn:
            meta = dict(conn.execute("SELECT key, value FROM meta"))
    except sqlite3.Error as exc:
        log.warning("the base cannot be read (%s): reading the full set", exc)
        return None
    if meta.get("schema_version") != INDEX_SCHEMA_VERSION:
        log.info("the base has schema %s: reading the full set", meta.get("schema_version"))
        return None
    return meta.get("cut")


def build(
    files: list[Path], out: Path, cut: str, *,
    base: Path | None = None, min_rows: int = MIN_ROWS, workers: int | None = None,
) -> dict[str, int]:
    """Write ``files`` in order over ``base`` (or nothing) into ``out``; a
    later record replaces an earlier one with the same ``id``."""
    started = time.time()
    tmp = out.with_name(out.name + ".building")
    tmp.unlink(missing_ok=True)
    if base is not None:
        shutil.copyfile(base, tmp)
    conn = sqlite3.connect(tmp)
    totals: dict[str, int] = {}
    try:
        conn.executescript(SCHEMA)
        insert = f"INSERT OR REPLACE INTO entity VALUES ({','.join('?' * len(RECORD_COLUMNS))})"
        with ProcessPoolExecutor(max_workers=workers) as pool:
            # One worker reads in this process (the tests).
            read = map(read_file, files) if workers == 1 else pool.map(read_file, files)
            for path, (rows, stats) in zip(files, read, strict=True):
                conn.executemany(insert, rows)
                for key, value in stats.items():
                    totals[key] = totals.get(key, 0) + value
                log.info("%s: %s kept of %s", path.name, f"{len(rows):,}", f"{stats['records']:,}")
        totals["rows"] = conn.execute("SELECT count(*) FROM entity").fetchone()[0]
        if totals["rows"] < min_rows:
            raise BuildRefused(f"only {totals['rows']:,} rows, not the register")
        if totals.get("unreadable", 0) > MAX_UNREADABLE:
            raise BuildRefused(f"{totals['unreadable']:,} unreadable lines: the format has changed")
        conn.executescript(INDEXES)
        meta = {
            "schema_version": INDEX_SCHEMA_VERSION,
            "source": "Register právnických osôb (RPO) bulk export, ŠÚ SR",
            "licence": "CC BY 4.0",
            "cut": cut,
            "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "rows": str(totals["rows"]),
        }
        conn.executemany("INSERT OR REPLACE INTO meta VALUES (?,?)", meta.items())
        conn.commit()
        conn.execute("VACUUM")
        conn.close()
    except BaseException:
        conn.close()
        tmp.unlink(missing_ok=True)
        raise
    os.replace(tmp, out)
    totals["seconds"] = int(time.time() - started)
    totals["megabytes"] = int(out.stat().st_size / 1e6)
    return totals


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--base", type=Path, help="yesterday's index, brought up to date when it can be")
    ap.add_argument("--dir", type=Path, help="read files already downloaded here, before the bucket")
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)

    try:
        held = base_cut(args.base)
        full, daily, cut = plan(list_bucket(), held)
        log.info("base %s; %d full files, %d daily files, cut %s", held, len(full), len(daily), cut)
        with tempfile.TemporaryDirectory(dir=args.out.resolve().parent) as folder:
            files = []
            for key in [*full, *daily]:
                local = args.dir / Path(key).name if args.dir else None
                files.append(local if local and local.exists() else download(key, Path(folder)))
            stats = build(files, args.out, cut, base=None if full else args.base)
    except BuildRefused as exc:
        log.error("refused: %s", exc)
        return 2
    for key, value in stats.items():
        log.info("  %-12s %s", key, f"{value:,}")
    if args.gzip:
        gz_path = args.out.with_name(args.out.name + ".gz")
        with open(args.out, "rb") as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        log.info("wrote %s (%d MB)", gz_path, gz_path.stat().st_size // 1_000_000)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
