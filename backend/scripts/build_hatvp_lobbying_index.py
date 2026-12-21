"""Build the HATVP lobbying-register SQLite index.

The Haute Autorité pour la transparence de la vie publique publishes its
register of interest representatives as one keyless JSON file, regenerated
each night: ``https://www.hatvp.fr/agora/opendata/agora_repertoire_opendata.json``
(139 MB, 4,127 registrants on 1 Dec 2026). It answers a datacentre address,
so ``.github/workflows/refresh-hatvp-lobbying-index.yml`` rebuilds the index
daily and ships it as the ``hatvp-lobbying-index`` release asset. Licence:
Licence Ouverte / Etalab 2.0.

Usage
-----
    python3 scripts/build_hatvp_lobbying_index.py --download --out hatvp_lobbying.sqlite --gzip
    python3 scripts/build_hatvp_lobbying_index.py --json agora.json --cut 2026-12-01 --out hatvp_lobbying.sqlite

The file carries no date of its own: the cut is its ``Last-Modified`` day
(``--cut`` for a file read from disk, default today in UTC).

What the index keeps
--------------------
One row per registrant with a SIREN: name, category, first publication on the
register, the day and reason it left, how many people it declares lobby for
it, how many activity reports it has filed, and its latest report — the
financial year, whether it was filed, filed as no activity or not filed, the
spend band and the number of activities. And one row per (client SIREN,
registrant) for every current client of a registrant still on the register,
whatever that registrant's identifier.

**Not kept** (Stephen, decisions 4 and 5, 1 Dec 2026): any person's name
(directors, the people who lobby), contact details, addresses, the activity
sheets, the affiliations and every earlier year.
"""

from __future__ import annotations

import argparse
import collections
import email.utils
import gzip
import http.client
import json
import logging
import os
import shutil
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from opencheck.sources.hatvp_lobbying import (  # noqa: E402
    DATA_URL,
    INDEX_SCHEMA_VERSION,
    latest_report,
    parse_day,
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("build_hatvp_lobbying_index")

USER_AGENT = "OpenCheck/1.0 (+https://opencheck.world; index builder)"

#: Below this the file is not the register.
MIN_REGISTRANTS = 3_000
#: SIREN registrants refused (a malformed number) above which the format changed.
MAX_MALFORMED = 25

SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE registrant (
    siren TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    category_code TEXT,
    category TEXT,
    first_published TEXT,
    ceased_on TEXT,
    ceased_reason TEXT,
    people_count INTEGER,
    latest_year INTEGER,
    latest_start TEXT,
    latest_end TEXT,
    latest_state TEXT,
    latest_spend TEXT,
    latest_activities INTEGER,
    latest_filed_on TEXT,
    reports_filed INTEGER
);
CREATE TABLE client (
    client_siren TEXT NOT NULL,
    registrant_key TEXT NOT NULL,
    PRIMARY KEY (client_siren, registrant_key)
);
"""
INDEXES = "CREATE INDEX registrant_name ON registrant(name);"


class RefusedInput(RuntimeError):
    """The input is not the register; nothing is written."""


class SourceUnavailableError(RuntimeError):
    """The HATVP did not serve the file (a 5xx or a network failure, after
    every retry). Nothing is written; ``main`` exits ``EXIT_UNAVAILABLE`` so
    the workflow can keep the previous asset rather than go red at once."""


#: ``sysexits.h`` EX_TEMPFAIL: the workflow reads it as "try again tomorrow".
EXIT_UNAVAILABLE = 75
#: Attempts, and the longest wait between two of them (seconds).
ATTEMPTS = 4
MAX_WAIT = 300


def _wait(exc: Exception, attempt: int) -> int:
    """Seconds before the next attempt: the server's ``Retry-After`` when it
    sends one in seconds (the HATVP's maintenance page says 300), else a
    growing step; never more than ``MAX_WAIT``."""
    headers = getattr(exc, "headers", None)
    retry_after = headers.get("Retry-After") if headers is not None else None
    if retry_after and str(retry_after).strip().isdigit():
        return min(int(retry_after), MAX_WAIT)
    return min(30 * (attempt + 1), MAX_WAIT)


def download() -> tuple[bytes, str | None]:
    """The file and its ``Last-Modified`` day.

    The whole of hatvp.fr goes into maintenance now and then (20 Dec 2026:
    "Le service est actuellement en maintenance", HTTP 503 with
    ``Retry-After: 300`` from its load balancer, all day). A 5xx or a network
    failure that outlasts the retries is ``SourceUnavailableError``; a 4xx is
    raised as it is, since it means the address or the file changed.
    """
    request = urllib.request.Request(DATA_URL, headers={"User-Agent": USER_AGENT})
    for attempt in range(ATTEMPTS):
        try:
            with urllib.request.urlopen(request, timeout=300) as response:  # noqa: S310
                ctype = response.headers.get("Content-Type", "")
                modified = response.headers.get("Last-Modified")
                body: bytes = response.read()
            if "html" in ctype.lower():
                raise RefusedInput(f"the register answered {ctype!r}, not JSON")
            day = None
            if modified:
                parsed = email.utils.parsedate_to_datetime(modified)
                day = parsed.date().isoformat()
            return body, day
        except RefusedInput:
            raise
        except urllib.error.HTTPError as exc:
            if exc.code < 500:
                raise
            failure: Exception = exc
        except (OSError, http.client.HTTPException) as exc:  # URLError, timeouts, a cut body
            failure = exc
        if attempt == ATTEMPTS - 1:
            raise SourceUnavailableError(f"{failure} after {ATTEMPTS} attempts")
        wait = _wait(failure, attempt)
        log.warning("download failed (%s); retrying in %ss", failure, wait)
        time.sleep(wait)
    raise AssertionError("unreachable")


def _clean(value: Any) -> str:
    return " ".join(str(value or "").split())


def _siren(value: Any) -> str | None:
    text = "".join(str(value or "").split())
    return text if len(text) == 9 and text.isdigit() else None


def read_publications(body: bytes) -> list[dict[str, Any]]:
    try:
        data = json.loads(body)
    except ValueError as exc:
        raise RefusedInput(f"not JSON: {exc}") from exc
    items = data.get("publications") if isinstance(data, dict) else None
    if not isinstance(items, list):
        raise RefusedInput("no 'publications' list — the format has changed")
    return items


def _rank(record: tuple) -> tuple:
    """Of two registrations of one SIREN, the one still on the register,
    then the more recent."""
    return (record[5] is None, record[4] or "")


def build(
    publications: list[dict[str, Any]],
    out: Path,
    cut: str,
    *,
    min_registrants: int = MIN_REGISTRANTS,
) -> dict[str, int]:
    t0 = time.time()
    stats: collections.Counter[str] = collections.Counter()
    records: dict[str, tuple] = {}
    clients: set[tuple[str, str]] = set()
    for pub in publications:
        if not isinstance(pub, dict):
            stats["malformed"] += 1
            continue
        stats["registrants_all"] += 1
        id_type = _clean(pub.get("typeIdentifiantNational")).upper()
        national = _clean(pub.get("identifiantNational"))
        ceased_on = parse_day(pub.get("dateCessation"))
        if not ceased_on and national:
            # Decision 2: clients of a registrant still on the register,
            # whatever its identifier; current clients only.
            key = f"{id_type}:{national}"
            for client in pub.get("clients") or []:
                if not isinstance(client, dict) or client.get("ancienClient"):
                    continue
                if _clean(client.get("typeIdentifiantNational")).upper() != "SIREN":
                    continue
                siren = _siren(client.get("identifiantNational"))
                if siren:
                    clients.add((siren, key))
        if id_type != "SIREN":
            continue
        siren = _siren(national)
        name = _clean(pub.get("denomination"))
        if not siren or not name:
            stats["malformed"] += 1
            continue
        category = pub.get("categorieOrganisation") or {}
        exercises = [e for e in pub.get("exercices") or [] if isinstance(e, dict)]
        latest = latest_report(exercises, cut) or {}
        filed = sum(
            1 for e in exercises if (e.get("publicationCourante") or {}).get("publicationDate")
        )
        record = (
            siren, name,
            _clean(category.get("code")) or None,
            _clean(category.get("label")) or None,
            parse_day(pub.get("datePremierePublication")),
            ceased_on,
            _clean(pub.get("motifDesinscription")) or None,
            len([p for p in pub.get("collaborateurs") or [] if isinstance(p, dict)]),
            latest.get("year"), latest.get("start"), latest.get("end"), latest.get("state"),
            latest.get("spend"), latest.get("activities"), latest.get("filed_on"),
            filed,
        )
        if siren in records:
            stats["repeated_siren"] += 1
            if _rank(record) <= _rank(records[siren]):
                continue
        records[siren] = record

    stats["registrant"] = len(records)
    stats["ceased"] = sum(1 for r in records.values() if r[5])
    stats["client_rows"] = len(clients)
    stats["client_sirens"] = len({c for c, _ in clients})
    if stats["registrant"] < min_registrants:
        raise RefusedInput(f"only {stats['registrant']:,} SIREN registrants — not the register")
    if stats["malformed"] > MAX_MALFORMED:
        raise RefusedInput(f"{dict(stats)!r} — the format has changed")

    tmp = out.with_name(out.name + ".tmp")
    tmp.unlink(missing_ok=True)
    con = sqlite3.connect(tmp)
    try:
        con.executescript(SCHEMA)
        con.executemany(
            "INSERT INTO registrant VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            list(records.values()),
        )
        con.executemany("INSERT INTO client VALUES (?,?)", sorted(clients))
        con.executescript(INDEXES)
        con.executemany(
            "INSERT OR REPLACE INTO meta VALUES (?,?)",
            [
                ("schema_version", INDEX_SCHEMA_VERSION),
                ("source", "HATVP, Répertoire des représentants d'intérêts, open data file"),
                ("cut", cut),
                ("built_at", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
                ("licence", "Etalab-2.0 — Haute Autorité pour la transparence de la vie publique"),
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
    ap.add_argument("--download", action="store_true", help="fetch the file now")
    ap.add_argument("--json", type=Path, help="read a file saved here")
    ap.add_argument("--cut", help="the file's day (YYYY-MM-DD); default its Last-Modified, else today (UTC)")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--gzip", action="store_true", help="also write <out>.gz, the release asset's shape")
    args = ap.parse_args(argv)

    try:
        modified: str | None = None
        if args.download:
            body, modified = download()
        elif args.json:
            body = args.json.read_bytes()
        else:
            ap.error("--download or --json")
        cut = args.cut or modified or time.strftime("%Y-%m-%d", time.gmtime())
        stats = build(read_publications(body), args.out, cut)
    except RefusedInput as exc:
        log.error("refused: %s", exc)
        return 2
    except SourceUnavailableError as exc:
        log.error("the HATVP did not serve the file: %s", exc)
        return EXIT_UNAVAILABLE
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
