#!/usr/bin/env python3
"""Build or extend the BORME index (Spain, Section A acts since 2020).

Reads the BOE open-data API — no key, and it answers a datacentre address:

* ``GET /datosabiertos/api/borme/sumario/YYYYMMDD`` (XML) lists one day's
  province files; a day with no issue (a weekend, a Madrid holiday) is 404;
* ``GET /diario_borme/xml.php?id=BORME-A-…`` is one province's acts.

Each act is parsed by ``opencheck.sources.borme.parse_act_document`` — the
same code the tests run — so the index holds only labelled facts with every
DNI/NIE-shaped number removed (decision D on the BORME ticket). Attorneys and
auditors are never stored (decision E).

**Incremental.** With ``--db`` pointing at an existing index (the workflow
downloads the published asset first), the build starts the day after
``meta.last_day``; a new index starts on ``--since`` (1 January 2020). It
stops at the first day it cannot read completely and records the last day
that was read whole, so a failed run leaves a consistent index that the next
run continues. ``--max-days`` bounds one run (the first backfill is ~1,700
days and is spread over several runs).

Usage::

    uv run python scripts/build_borme_index.py --db borme.sqlite --max-days 400 --gzip
"""

from __future__ import annotations

import argparse
import gzip
import http.client
import json
import shutil
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.borme import (  # noqa: E402
    ACT_XML_URL,
    INDEX_SCHEMA_VERSION,
    SUMMARY_URL,
    WINDOW_START,
    has_document_number,
    name_key,
    parse_act_document,
    parse_summary,
)

USER_AGENT = "OpenCheck BORME index builder (+https://opencheck.world)"

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS day (day TEXT PRIMARY KEY, files INTEGER, acts INTEGER);
CREATE TABLE IF NOT EXISTS act (
    published TEXT NOT NULL,
    act INTEGER NOT NULL,
    sheet TEXT,
    name TEXT,
    province TEXT,
    doc TEXT,
    inscription TEXT,
    inscription_date TEXT,
    facts TEXT,
    PRIMARY KEY (published, act)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS act_sheet ON act(sheet);
"""

Fetch = Callable[[str], bytes | None]


def http_get(url: str, *, tries: int = 6) -> bytes | None:
    """The body, or None for a 404 (no issue that day). Raises after retries.

    Any transport failure is retried: a TLS error or a connection cut while
    the body is read (``ssl.SSLError``, ``http.client.IncompleteRead``) is not
    a ``URLError``, and one such error on 7 Dec 2021 stopped a 2,100-day
    backfill after 142 days (1 Dec 2026).
    """
    delay = 2.0
    for attempt in range(tries):
        request = urllib.request.Request(
            url, headers={"User-Agent": USER_AGENT, "Accept": "application/xml"}
        )
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            if attempt == tries - 1:
                raise
        except (OSError, http.client.HTTPException):  # URLError, SSLError, timeouts, resets
            if attempt == tries - 1:
                raise
        time.sleep(delay)
        delay *= 2
    return None  # pragma: no cover


def read_day(day: date, fetch: Fetch, workers: int) -> tuple[int, list[tuple]] | None:
    """``(files, rows)`` for one publication day, ``(0, [])`` for a day with
    no issue. Raises when any part of the day cannot be read."""
    summary = fetch(SUMMARY_URL.format(day=day.strftime("%Y%m%d")))
    if summary is None:
        return 0, []
    items = parse_summary(summary)

    def _one(item: dict[str, str]) -> list[tuple]:
        payload = fetch(item.get("xml") or ACT_XML_URL.format(doc=item["doc"]))
        if payload is None:
            raise RuntimeError(f"{item['doc']}: listed in the summary but 404")
        meta, acts = parse_act_document(payload)
        published = meta["published"] or day.isoformat()
        province = meta["province"] or item.get("province") or ""
        rows = []
        for act in acts:
            facts = json.dumps(act["events"], ensure_ascii=False, separators=(",", ":"))
            if has_document_number(facts) or has_document_number(act["name"]):
                raise RuntimeError(f"{item['doc']}: a document number survived the scrub")
            rows.append(
                (
                    published, act["act"], act["sheet"], act["name"], province,
                    meta["doc"] or item["doc"], act["inscription"], act["inscription_date"],
                    facts,
                )
            )
        return rows

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        results = list(pool.map(_one, items))
    return len(items), [row for rows in results for row in rows]


def rebuild_companies(conn: sqlite3.Connection) -> int:
    """The company, name-key and search tables, from every act held."""
    conn.executescript(
        """
        DROP TABLE IF EXISTS company;
        DROP TABLE IF EXISTS name_key;
        DROP TABLE IF EXISTS company_fts;
        CREATE TABLE company (
            id INTEGER PRIMARY KEY, sheet TEXT UNIQUE, name TEXT, province TEXT,
            first_published TEXT, last_published TEXT, acts INTEGER, terminal INTEGER
        );
        CREATE TABLE name_key (key TEXT, sheet TEXT, PRIMARY KEY (key, sheet)) WITHOUT ROWID;
        -- Contentless: the name is read back from ``company`` by rowid.
        CREATE VIRTUAL TABLE company_fts USING fts5(
            name, content = '', tokenize = 'unicode61 remove_diacritics 2'
        );
        """
    )
    companies: dict[str, dict] = {}
    keys: set[tuple[str, str]] = set()
    for published, sheet, name, province, facts in conn.execute(
        "SELECT published, sheet, name, province, facts FROM act"
        " WHERE sheet IS NOT NULL ORDER BY published, act"
    ):
        c = companies.setdefault(
            sheet,
            {"name": name, "province": province, "first": published, "acts": 0, "terminal": 0},
        )
        c.update(name=name or c["name"], province=province or c["province"], last=published)
        c["acts"] += 1
        if '"k":"extinguished"' in (facts or ""):
            c["terminal"] = 1
        if name_key(name):
            keys.add((name_key(name), sheet))
        if '"k":"renamed"' in (facts or ""):
            for event in json.loads(facts or "[]"):
                if event.get("k") == "renamed" and name_key(event.get("to")):
                    keys.add((name_key(event["to"]), sheet))
                    c["name"] = event["to"]
    rows = [
        (i, s, c["name"], c["province"], c["first"], c["last"], c["acts"], c["terminal"])
        for i, (s, c) in enumerate(sorted(companies.items()), start=1)
    ]
    conn.executemany("INSERT INTO company VALUES (?,?,?,?,?,?,?,?)", rows)
    conn.executemany("INSERT INTO name_key VALUES (?,?)", sorted(keys))
    conn.executemany(
        "INSERT INTO company_fts (rowid, name) VALUES (?,?)", [(r[0], r[2]) for r in rows]
    )
    return len(companies)


def build(
    db: Path,
    *,
    since: date,
    until: date,
    max_days: int,
    workers: int,
    fetch: Fetch = http_get,
    log: Callable[[str], None] = print,
) -> dict[str, str]:
    conn = sqlite3.connect(db)
    conn.executescript(SCHEMA)
    meta = dict(conn.execute("SELECT key, value FROM meta"))
    if meta and meta.get("schema_version") != INDEX_SCHEMA_VERSION:
        raise SystemExit(f"{db}: schema {meta.get('schema_version')}, want {INDEX_SCHEMA_VERSION}")
    start = since
    if meta.get("last_day"):
        start = max(since, date.fromisoformat(meta["last_day"]) + timedelta(days=1))
    day = start
    read = 0
    last_whole: date | None = date.fromisoformat(meta["last_day"]) if meta.get("last_day") else None
    stopped = ""
    while day <= until and read < max_days:
        try:
            result = read_day(day, fetch, workers)
        except Exception as exc:  # noqa: BLE001 — stop at the first gap, keep what is whole
            stopped = f"{day.isoformat()}: {type(exc).__name__}: {exc}"
            log(f"stopping: {stopped}")
            break
        files, rows = result or (0, [])
        with conn:
            conn.executemany("INSERT OR REPLACE INTO act VALUES (?,?,?,?,?,?,?,?,?)", rows)
            conn.execute("INSERT OR REPLACE INTO day VALUES (?,?,?)", (day.isoformat(), files, len(rows)))
            conn.execute(
                "INSERT OR REPLACE INTO meta VALUES ('last_day', ?)", (day.isoformat(),)
            )
        if files:
            log(f"{day.isoformat()}: {files} files, {len(rows)} acts")
        last_whole = day
        read += 1
        day += timedelta(days=1)
    with conn:
        companies = rebuild_companies(conn)
        published_days = [
            r[0] for r in conn.execute("SELECT day FROM day WHERE files > 0 ORDER BY day DESC LIMIT 1")
        ]
        totals = {
            "schema_version": INDEX_SCHEMA_VERSION,
            "since": WINDOW_START,
            "last_day": last_whole.isoformat() if last_whole else "",
            "cut": published_days[0] if published_days else "",
            "built_at": datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
            "acts": str(conn.execute("SELECT COUNT(*) FROM act").fetchone()[0]),
            "acts_without_sheet": str(
                conn.execute("SELECT COUNT(*) FROM act WHERE sheet IS NULL").fetchone()[0]
            ),
            "companies": str(companies),
            "stopped": stopped,
            "source": "BOE open-data API, BORME Section A",
        }
        conn.executemany("INSERT OR REPLACE INTO meta VALUES (?,?)", totals.items())
    conn.execute("VACUUM")
    conn.close()
    return totals


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--since", default=WINDOW_START)
    parser.add_argument("--until", default=date.today().isoformat())
    parser.add_argument("--max-days", type=int, default=100000)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--gzip", action="store_true", help="also write <db>.gz")
    args = parser.parse_args()
    totals = build(
        args.db,
        since=date.fromisoformat(args.since),
        until=date.fromisoformat(args.until),
        max_days=args.max_days,
        workers=args.workers,
    )
    print(json.dumps(totals, indent=2))
    if args.gzip:
        with open(args.db, "rb") as src, gzip.open(f"{args.db}.gz", "wb", compresslevel=9) as dst:
            shutil.copyfileobj(src, dst)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
