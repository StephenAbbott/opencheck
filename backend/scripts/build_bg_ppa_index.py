#!/usr/bin/env python3
"""Build the CAIS EOP contracts index from the Public Procurement Agency's open data.

Run weekly by ``.github/workflows/refresh-bg-ppa-index.yml``, which uploads
the gzipped result as the ``bg-ppa-index`` release asset that production
downloads at boot. Also the way to build one locally:

    python3 scripts/build_bg_ppa_index.py --out bg_ppa.sqlite

What it reads from ``https://storage.eop.bg`` (each bucket's listing is
public, so a file is found by its kind, not by guessing its name):

* the yearly JSON contracts file (``договори``) of every year from 2020 to
  the year before ``OCDS_FROM``;
* from ``OCDS_FROM`` on, the OCDS file (``OCDS``) of each finished year, else
  of each finished month, and of each day of the current month.

The agency can lock one day's bucket by mistake (17 December 2026 answered
403 while every other day opened). Up to ``MAX_REFUSED_DAYS`` refused days are
left out, printed and recorded in the index's ``refused_days``; a refused month
or year, or more days than that, stops the build. Every build is a full
rebuild, so a day left out is read once its bucket, or its month's, opens.

About 1.5 GB is fetched; each file is read and deleted before the next.
Then point ``BG_PPA_DB_FILE`` at the output (and set ``BG_PPA_DB_URL=``
empty to keep boot from replacing it).
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import re
import shutil
import sys
import tempfile
import time
import urllib.parse
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.bg_ppa import (  # noqa: E402
    JSON_FROM_YEAR,
    OCDS_FROM,
    STORE_URL,
    Contract,
    ReadCounts,
    build_index,
    contracts_from_json,
    contracts_from_ocds,
    iter_json_rows,
    iter_ocds_releases,
)

ATTEMPTS = 6
#: The JSON contracts file's name contains this word; the OCDS file this one.
JSON_MARK = "договори"
OCDS_MARK = "OCDS"
#: How many of the month's days may answer 403 before it looks like a block.
MAX_REFUSED_DAYS = 2


class BucketRefused(SystemExit):
    """A bucket that still answered 403 on the last attempt.

    A ``SystemExit``, so it stops the build wherever it is not caught.
    """


def _client():
    import httpx

    return httpx.Client(
        timeout=httpx.Timeout(60.0, read=300.0),
        follow_redirects=True,
        headers={"User-Agent": "OpenCheck index builder (+https://opencheck.world)"},
    )


def list_bucket(client, bucket: str) -> list[str] | None:
    """The object keys in one period's bucket, or None when it does not exist.

    Raises ``BucketRefused`` when the store will not open it.
    """
    refused = False
    for attempt in range(1, ATTEMPTS + 1):
        try:
            resp = client.get(f"{STORE_URL}/{bucket}/")
        except Exception as exc:  # noqa: BLE001 — retried, then raised below
            refused = False
            print(f"listing {bucket}: attempt {attempt}: {type(exc).__name__}", flush=True)
            time.sleep(5 * attempt)
            continue
        if resp.status_code == 404 or "NoSuchBucket" in resp.text:
            return None
        if resp.status_code != 200:
            refused = resp.status_code == 403
            print(f"listing {bucket}: HTTP {resp.status_code}", flush=True)
            time.sleep(5 * attempt)
            continue
        return re.findall(r"<Key>(.*?)</Key>", resp.text)
    if refused:
        raise BucketRefused(f"bucket {bucket} is refused (HTTP 403)")
    raise SystemExit(f"could not list bucket {bucket}")


def pick(keys: list[str] | None, mark: str) -> str | None:
    found = [k for k in keys or [] if mark in k]
    return found[0] if found else None


def download(client, bucket: str, key: str, target: Path) -> None:
    url = f"{STORE_URL}/{bucket}/{urllib.parse.quote(key)}"
    for attempt in range(1, ATTEMPTS + 1):
        try:
            with client.stream("GET", url) as resp:
                resp.raise_for_status()
                expected = int(resp.headers.get("content-length") or 0)
                with open(target, "wb") as fh:
                    for chunk in resp.iter_bytes():
                        fh.write(chunk)
            if expected and target.stat().st_size != expected:
                raise OSError(f"short read: {target.stat().st_size} of {expected}")
            return
        except Exception as exc:  # noqa: BLE001 — retried, then raised below
            print(f"{bucket}: attempt {attempt}: {type(exc).__name__}", flush=True)
            time.sleep(min(60, 5 * attempt))
    raise SystemExit(f"download failed after {ATTEMPTS} attempts: {bucket}/{key}")


def plan(client, today: date) -> tuple[list[tuple[str, str, str]], list[date]]:
    """(bucket, key, kind) for every file to read, in publication order, and
    the days of this month left out because the store refused them."""
    files: list[tuple[str, str, str]] = []
    ocds_from = date.fromisoformat(OCDS_FROM)
    for year in range(JSON_FROM_YEAR, ocds_from.year):
        bucket = f"open-data-{year}"
        key = pick(list_bucket(client, bucket), JSON_MARK)
        if key is None:
            raise SystemExit(f"no JSON contracts file in {bucket}")
        files.append((bucket, key, "json"))
    for year in range(ocds_from.year, today.year + 1):
        if year < today.year:
            bucket = f"open-data-{year}"
            key = pick(list_bucket(client, bucket), OCDS_MARK)
            if key:
                files.append((bucket, key, "ocds"))
                continue
        last_month = 12 if year < today.year else today.month - 1
        for month in range(1, last_month + 1):
            bucket = f"open-data-{year}-{month:02d}"
            key = pick(list_bucket(client, bucket), OCDS_MARK)
            if key is None:
                raise SystemExit(f"no OCDS file in {bucket}")
            files.append((bucket, key, "ocds"))
    refused: list[date] = []
    day = today.replace(day=1)
    while day < today:
        bucket = f"open-data-{day.isoformat()}"
        try:
            key = pick(list_bucket(client, bucket), OCDS_MARK)
        except BucketRefused as exc:
            refused.append(day)
            if len(refused) > MAX_REFUSED_DAYS:
                raise SystemExit(
                    f"{len(refused)} days refused this month, more than "
                    f"{MAX_REFUSED_DAYS}: {', '.join(d.isoformat() for d in refused)}"
                ) from exc
            # "::warning::" puts the line on the workflow run's summary page.
            print(f"::warning::{exc}; building without that day", flush=True)
            key = None
        if key:  # today's file appears the next morning; a missing day is skipped
            files.append((bucket, key, "ocds"))
        day += timedelta(days=1)
    return files, refused


def newest_day(today: date, refused: list[date]) -> date:
    """The day before the run, or the newest one before it that was not refused."""
    day = today - timedelta(days=1)
    while day in refused:
        day -= timedelta(days=1)
    return day


def contracts(client, files: list[tuple[str, str, str]], scratch: Path,
              counts: ReadCounts) -> Iterator[Contract]:
    for bucket, key, kind in files:
        target = scratch / f"{bucket}.json"
        download(client, bucket, key, target)
        size = target.stat().st_size
        if kind == "json":
            batch = list(contracts_from_json(iter_json_rows(target), counts))
        else:
            batch = list(contracts_from_ocds(iter_ocds_releases(target), counts))
        target.unlink()
        print(f"{bucket} ({kind}, {size:,} bytes): {len(batch):,} contracts", flush=True)
        yield from batch


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", required=True, type=Path, help="SQLite file to write")
    parser.add_argument("--gzip", action="store_true", help="also write <out>.gz")
    parser.add_argument("--today", help="pretend today is this day (YYYY-MM-DD)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    today = date.fromisoformat(args.today) if args.today else datetime.now(UTC).date()
    counts = ReadCounts()
    with _client() as client, tempfile.TemporaryDirectory() as scratch:
        files, refused = plan(client, today)
        print(f"{len(files)} files to read", flush=True)
        meta = build_index(
            contracts(client, files, Path(scratch), counts),
            args.out,
            counts=counts,
            source_meta={
                "source_url": STORE_URL,
                "source_files": str(len(files)),
                "source_as_of": newest_day(today, refused).isoformat(),
                # Days the store refused, comma-separated; usually empty.
                "refused_days": ",".join(d.isoformat() for d in refused),
            },
        )

    if args.gzip:
        with open(args.out, "rb") as src, gzip.open(f"{args.out}.gz", "wb", compresslevel=9) as dst:
            shutil.copyfileobj(src, dst)
    print(json.dumps(meta, indent=2, ensure_ascii=False))
    print(f"{args.out}: {args.out.stat().st_size:,} bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
