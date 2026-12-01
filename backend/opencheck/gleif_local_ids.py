"""Register number → LEI, read locally from the Golden Copy mirror.

The "Find companies with no LEI by name" ticket (Step 1). A name search on
the national registers returns a register number; whether GLEIF holds an LEI
for that company is a reverse lookup on GLEIF's ``registeredAs``. Asking
GLEIF live for every row would spend the anchor's budget on a picker, so the
answer is read from a small table built from the mirror:

    local_ids(scheme, local_id, lei, registration_status)

``scheme`` and ``local_id`` are exactly what a register-anchored lookup uses
— the scheme the GLEIF mapper writes for the number
(``bods.mapper.gleif_registration_scheme``) and the number after the owning
register hop's own normaliser (``register_hops``) — so a register row and
the LEI record agree by construction, not by a second normalisation. Only
numbers a hop can follow are kept: a fund code or a number on a register
OpenCheck does not read has no row to bridge to.

The table is its own file beside the mirror (``gleif_local_ids.sqlite``),
not a table inside it: the mirror's full build runs on a plain ``python3``
with nothing but ``httpx`` (``mirror_build``), and the hop normalisers live
in the adapters. So it is built by the backend from the mirror it already
holds — in a **subprocess**, because scanning 3.4M compressed rows in a
thread would hold the GIL against requests (the prefilter rule) — whenever
the mirror's ``built_at`` is not the one the table was built from, and kept
current by each delta (:func:`on_delta`). Until it exists the bridge answers
``None`` and the caller says the LEI was not checked; it never guesses.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import subprocess
import sys
import threading
import zlib
from collections.abc import Iterable, Iterator
from functools import cache
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

FILE_NAME = "gleif_local_ids.sqlite"
SCHEMA_VERSION = "1"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS local_ids (
    scheme TEXT NOT NULL,
    local_id TEXT NOT NULL,
    lei TEXT NOT NULL,
    registration_status TEXT,
    PRIMARY KEY (scheme, local_id, lei)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_local_ids_lei ON local_ids(lei);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
"""

_BATCH = 20_000

_build_lock = threading.Lock()


def mirror_path() -> Path | None:
    from .entity_pages import _db_path

    return _db_path()


def table_path(mirror: Path | None = None) -> Path | None:
    mirror = mirror if mirror is not None else mirror_path()
    return mirror.with_name(FILE_NAME) if mirror is not None else None


@cache
def _hop_normaliser(scheme: str) -> Any:
    from .register_hops import hop_for

    hop = hop_for(scheme)
    return hop.normalise if hop is not None else None


def local_id_rows(
    lei: str,
    jurisdiction: str | None,
    registration_status: str | None,
    detail: dict | None,
) -> list[tuple[str, str, str, str | None]]:
    """The ``(scheme, local_id, lei, registration_status)`` rows one LEI
    record gives: its ``registeredAs`` under the scheme the mapper writes,
    normalised by the register hop for that scheme. Empty when the number
    has no hop or the hop refuses it."""
    from .bods.mapper import gleif_registration_scheme, normalise_registered_as

    if not detail:
        return []
    authority = detail.get("registeredAt") or {}
    value = normalise_registered_as(detail.get("registeredAs"))
    ra = (authority.get("id") or "").strip().upper()
    if not ra or not value:
        return []
    scheme, _name = gleif_registration_scheme(
        ra, jurisdiction, authority.get("other"), value
    )
    normalise = _hop_normaliser(scheme)
    if normalise is None:
        return []
    try:
        local_id = normalise(value)
    except (ValueError, TypeError):
        return []
    if not local_id:
        return []
    return [(scheme, str(local_id), lei, registration_status)]


def _mirror_rows(
    conn: sqlite3.Connection, leis: Iterable[str] | None = None
) -> Iterator[tuple[str, str, str, str | None]]:
    from .entity_pages import DETAIL_ZDICT_META_KEY, decode_zdict, decompress_detail

    row = conn.execute(
        "SELECT value FROM meta WHERE key = ?", (DETAIL_ZDICT_META_KEY,)
    ).fetchone()
    zdict = decode_zdict(row[0]) if row else None
    sql = "SELECT lei, jurisdiction, registration_status, detail_json FROM entities"
    if leis is None:
        batches: Iterable[list[str] | None] = [None]
    else:
        wanted = sorted(set(leis))
        batches = [wanted[i : i + 500] for i in range(0, len(wanted), 500)]
    for chunk in batches:
        if chunk is None:
            cursor = conn.execute(sql)
        else:
            marks = ",".join("?" * len(chunk))
            cursor = conn.execute(f"{sql} WHERE lei IN ({marks})", chunk)
        for lei, jurisdiction, status, raw in cursor:
            if not raw:
                continue
            try:
                text = decompress_detail(raw, zdict) if isinstance(raw, bytes) else raw
                detail = json.loads(text)
            except (ValueError, zlib.error):
                continue
            if isinstance(detail, dict):
                yield from local_id_rows(lei, jurisdiction, status, detail)


def _mirror_meta(conn: sqlite3.Connection) -> dict[str, str]:
    try:
        return {k: v for k, v in conn.execute("SELECT key, value FROM meta").fetchall()}
    except sqlite3.Error:
        return {}


def build(mirror: Path, out: Path) -> int:
    """Build the table from ``mirror`` into ``out`` (written beside it and
    moved into place). Returns the number of rows."""
    src = sqlite3.connect(f"file:{mirror}?mode=ro", uri=True, timeout=60.0)
    tmp = out.with_name(out.name + ".building")
    tmp.unlink(missing_ok=True)
    dst = sqlite3.connect(tmp)
    count = 0
    try:
        dst.executescript(_SCHEMA)
        built_from = _mirror_meta(src).get("built_at", "")
        batch: list[tuple[str, str, str, str | None]] = []
        for row in _mirror_rows(src):
            batch.append(row)
            if len(batch) >= _BATCH:
                dst.executemany("INSERT OR REPLACE INTO local_ids VALUES (?, ?, ?, ?)", batch)
                count += len(batch)
                batch.clear()
        if batch:
            dst.executemany("INSERT OR REPLACE INTO local_ids VALUES (?, ?, ?, ?)", batch)
            count += len(batch)
        dst.executemany(
            "INSERT OR REPLACE INTO meta VALUES (?, ?)",
            [
                ("schema_version", SCHEMA_VERSION),
                ("mirror_built_at", built_from),
                ("rows", str(count)),
            ],
        )
        dst.commit()
    finally:
        dst.close()
        src.close()
    os.replace(tmp, out)
    return count


def _table_meta(path: Path) -> dict[str, str]:
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10.0)
    except sqlite3.Error:
        return {}
    try:
        return _mirror_meta(conn)
    finally:
        conn.close()


def needs_build(mirror: Path | None = None) -> bool:
    """True when the mirror exists and the table is missing, of another
    schema, or built from a different full build of the mirror."""
    mirror = mirror if mirror is not None else mirror_path()
    if mirror is None or not mirror.exists():
        return False
    out = table_path(mirror)
    assert out is not None
    if not out.exists():
        return True
    meta = _table_meta(out)
    if meta.get("schema_version") != SCHEMA_VERSION:
        return True
    try:
        conn = sqlite3.connect(f"file:{mirror}?mode=ro", uri=True, timeout=10.0)
    except sqlite3.Error:
        return False
    try:
        built_at = _mirror_meta(conn).get("built_at", "")
    finally:
        conn.close()
    return meta.get("mirror_built_at", "") != built_at


def ensure_built(timeout_s: float = 1800.0) -> dict[str, Any]:
    """Build the table in a subprocess when it is missing or stale. Blocking —
    call it from a thread (the boot warm-up does). Never raises."""
    mirror = mirror_path()
    if mirror is None or not mirror.exists():
        return {"status": "no_mirror"}
    if not _build_lock.acquire(blocking=False):
        return {"status": "already_building"}
    try:
        if not needs_build(mirror):
            return {"status": "current"}
        out = table_path(mirror)
        result = subprocess.run(  # noqa: S603 — our own module, fixed arguments
            [sys.executable, "-m", "opencheck.gleif_local_ids", str(mirror), str(out)],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
        if result.returncode != 0:
            log.warning("GLEIF local-id table build failed: %s", result.stderr[-500:])
            return {"status": "failed"}
        return {"status": "built", "detail": result.stdout.strip()}
    except Exception as exc:  # noqa: BLE001 — a warm-up step never raises
        log.warning("GLEIF local-id table build failed: %s", exc)
        return {"status": "failed"}
    finally:
        _build_lock.release()


def on_delta(mirror: Path, leis: set[str]) -> int:
    """Rewrite the rows of the LEIs a delta carried. A no-op without a table
    (the next build reads the delta's rows from the mirror). Never raises."""
    out = table_path(mirror)
    if not leis or out is None or not out.exists():
        return 0
    try:
        src = sqlite3.connect(f"file:{mirror}?mode=ro", uri=True, timeout=60.0)
        dst = sqlite3.connect(out, timeout=60.0)
    except sqlite3.Error as exc:
        log.warning("GLEIF local-id table not updated: %s", exc)
        return 0
    try:
        rows = list(_mirror_rows(src, leis))
        wanted = sorted(leis)
        for i in range(0, len(wanted), 500):
            chunk = wanted[i : i + 500]
            marks = ",".join("?" * len(chunk))
            dst.execute(f"DELETE FROM local_ids WHERE lei IN ({marks})", chunk)
        dst.executemany("INSERT OR REPLACE INTO local_ids VALUES (?, ?, ?, ?)", rows)
        dst.commit()
        return len(rows)
    except sqlite3.Error as exc:
        log.warning("GLEIF local-id table not updated: %s", exc)
        return 0
    finally:
        src.close()
        dst.close()


def available() -> bool:
    out = table_path()
    return bool(out is not None and out.exists())


def leis_for(pairs: Iterable[tuple[str, str]]) -> dict[tuple[str, str], list[dict[str, str | None]]] | None:
    """``{(scheme, local_id): [{"lei", "registration_status"}, …]}`` for every
    pair, or ``None`` when there is no table (the LEI was not checked —
    never "no LEI"). Synchronous: run it off the event loop."""
    out = table_path()
    if out is None or not out.exists():
        return None
    wanted = list(dict.fromkeys(pairs))
    found: dict[tuple[str, str], list[dict[str, str | None]]] = {p: [] for p in wanted}
    try:
        conn = sqlite3.connect(f"file:{out}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return None
    try:
        for scheme, local_id in wanted:
            for lei, status in conn.execute(
                "SELECT lei, registration_status FROM local_ids "
                "WHERE scheme = ? AND local_id = ? ORDER BY lei",
                (scheme, local_id),
            ):
                found[(scheme, local_id)].append(
                    {"lei": lei, "registration_status": status}
                )
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return found


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: python -m opencheck.gleif_local_ids <mirror.sqlite> <out.sqlite>")
        return 2
    count = build(Path(argv[0]), Path(argv[1]))
    print(f"{count} rows")
    return 0


if __name__ == "__main__":  # pragma: no cover — the subprocess entry point
    raise SystemExit(main(sys.argv[1:]))
