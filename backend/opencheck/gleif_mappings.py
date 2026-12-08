"""GLEIF's official LEI mapping files as local tables (the PermID mapping ticket).

GLEIF publishes certified mappings between the LEI and other identifiers as
keyless two-column CSV files in a zip, each behind one stable endpoint,
``https://mapping.gleif.org/api/v2/<kind>/latest``. Until this module
OpenCheck read those ids only off the **live** Level 1 record (``ocid``,
``qcc``, ``bic``, ``mic``, ``spglobal``), so an anchor served from the Golden
Copy — the rate-limit fallback, or the mirror when its one live top-up could
not run — lost them, and with ``ocid`` it lost the OpenCorporates dispatch.

One spec per mapping (``SPECS``). A new mapping GLEIF announces is one new
row: its endpoint kind, its value column, the Level 1 attribute the live API
carries it under, and its licence. Each kind is its own SQLite file, built
and swapped like ``isin_index`` (``<dir>/gleif_mapping_<kind>.sqlite``), and
refreshed on its own: GLEIF's cadences differ (PermID weekly, OpenCorporates
fortnightly, BIC / MIC / QCC / GEM monthly).

Not here, on purpose:

* **ISIN** — its own table and reader (``isin_index``, Phase 258): 9.2 million
  rows, read by page and by prefix, not by value.
* **S&P CIQ** — GLEIF publishes it only inline on the API (``spglobal-lei``
  answers 401). The live top-up still reads it.

Rules that will be re-derived otherwise:

* **The live record wins.** ``fill_attributes`` only fills an attribute the
  record lacks; it never overrides what GLEIF's API said.
* **A single-valued attribute takes exactly one value.** PermID's file names
  two PermIDs for 21 LEIs (30 Nov 2026); such an LEI gets none from the file
  (precision over coverage). ``bic`` and ``mic`` are lists on the API and take
  every value.
* **A table older than ``max_age_days`` is not used** (three cadences), so a
  refresh that keeps failing degrades to what shipped before, never to an
  old pair. Absent, half-built or wrong-schema reads as "no table".
* **Licences travel with the spec.** BIC and MIC are SWIFT's, under a
  licence that requires SWIFT's notice on any republished copy of the pairs;
  GLEIF states none for PermID, OpenCorporates or QCC. OpenCheck republishes
  single ids on a statement, never the files.

Never raises into a request.
"""

from __future__ import annotations

import asyncio
import csv
import io
import logging
import os
import re
import sqlite3
import tempfile
import threading
import time
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from .config import get_settings
from .secret_scrub import describe_exception

log = logging.getLogger(__name__)

MAPPING_API = "https://mapping.gleif.org/api/v2"
SCHEMA_VERSION = "1"
_LEI_RE = re.compile(r"^[A-Z0-9]{20}$")
_BATCH = 50_000


@dataclass(frozen=True)
class MappingSpec:
    #: The endpoint kind: ``https://mapping.gleif.org/api/v2/<kind>/latest``.
    kind: str
    #: The value column's header in GLEIF's CSV (upper-cased).
    column: str
    #: The Level 1 attribute the live API carries the same id under.
    attribute: str
    #: ``True`` when the API carries a list (an entity can hold many BICs).
    multi: bool
    #: What the value must look like; a row that does not is skipped.
    pattern: str
    #: Who makes the mapping, for ``/signalstats`` and the docs.
    publisher: str
    #: The licence GLEIF publishes the file under, as stated (``None`` = none).
    licence: str | None
    #: GLEIF's stated cadence in days; three of them is the age limit.
    cadence_days: float
    #: Values are upper-cased (codes) or kept as filed (OpenCorporates ids).
    upper: bool = True
    #: A third column some files carry about each pair (upper-cased header),
    #: kept in the ``details`` table — Open Supply Hub's entity level.
    detail_column: str | None = None
    #: The values the detail may take, exactly as filed; any other skips the row.
    detail_values: tuple[str, ...] = ()
    #: ``False`` when the live record carries the ids in a shape the table
    #: cannot rebuild: ``fill_attributes`` then never writes the attribute.
    fills_record: bool = True

    @property
    def max_age_days(self) -> float:
        return self.cadence_days * 3


#: Every GLEIF mapping file OpenCheck reads, by endpoint kind. Order is the
#: order the boot warm-up downloads them (smallest first).
SPECS: dict[str, MappingSpec] = {
    spec.kind: spec
    for spec in (
        MappingSpec(
            kind="mic-lei", column="MIC", attribute="mic", multi=True,
            pattern=r"^[A-Z0-9]{4}$", publisher="SWIFT (ISO 10383 registration authority)",
            licence="MIC/LEI Mapping Table License Agreement (SWIFT notice required)",
            cadence_days=31,
        ),
        MappingSpec(
            kind="gem-lei", column="GEM", attribute="gem", multi=False,
            pattern=r"^E[0-9]{9,12}$", publisher="Global Energy Monitor",
            licence=None, cadence_days=31,
        ),
        MappingSpec(
            kind="bic-lei", column="BIC", attribute="bic", multi=True,
            pattern=r"^[A-Z0-9]{8}([A-Z0-9]{3})?$", publisher="SWIFT (ISO 9362 registration authority)",
            licence="BIC/LEI Mapping Table License Agreement (SWIFT notice required)",
            cadence_days=31,
        ),
        MappingSpec(
            kind="oc-lei", column="OPENCORPORATESID", attribute="ocid", multi=False,
            pattern=r"^[a-z]{2}(_[a-z0-9]{1,3})?/\S+$", publisher="OpenCorporates",
            licence=None, cadence_days=14, upper=False,
        ),
        MappingSpec(
            kind="qcc-lei", column="QCC", attribute="qcc", multi=False,
            pattern=r"^Q[A-Z0-9]{9}$", publisher="QCC",
            licence=None, cadence_days=31,
        ),
        MappingSpec(
            kind="osid-lei", column="OPENSUPPLYHUBID", attribute="openSupplyHub", multi=True,
            pattern=r"^[A-Z]{2}[0-9]{7}[0-9A-Z]{6}$",
            publisher="Open Supply Hub, with GLEIF",
            licence=None, cadence_days=31,
            detail_column="OPENSUPPLYHUBENTITYLEVEL", detail_values=("Site", "Parent"),
            # The live record carries ``[{osid, entityLevel}]`` with the level
            # null (8 Dec 2026); the file is the only source of the level, and
            # the record is never filled from it.
            fills_record=False,
        ),
        MappingSpec(
            kind="permid-lei", column="PERMID", attribute="permid", multi=False,
            pattern=r"^[0-9]{1,19}$", publisher="LSEG (certified by GLEIF)",
            licence=None, cadence_days=7,
        ),
    )
}

_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID;
CREATE TABLE pairs (lei TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (lei, value)) WITHOUT ROWID;
"""
_REVERSE_INDEX = "CREATE INDEX pairs_value ON pairs (value)"
#: Only for a spec with a ``detail_column``; other tables never carry it, so
#: their schema (and ``SCHEMA_VERSION``) is unchanged.
_DETAILS = "CREATE TABLE details (lei TEXT NOT NULL, value TEXT NOT NULL, detail TEXT NOT NULL, PRIMARY KEY (lei, value)) WITHOUT ROWID"


class MappingBuildError(Exception):
    """The file could not be turned into a table (wrong header, no rows)."""


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------


def mappings_dir() -> Path:
    configured = get_settings().gleif_mappings_dir
    if configured:
        return Path(configured)
    return Path(tempfile.gettempdir()) / "opencheck" / "gleif_mappings"


def table_path(kind: str) -> Path:
    return mappings_dir() / f"gleif_mapping_{kind}.sqlite"


def sync_enabled() -> bool:
    settings = get_settings()
    return bool(settings.allow_live and settings.gleif_mappings_sync)


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------


def _open_rows(source: Path) -> Iterator[list[str]]:
    """Rows of the CSV, whether ``source`` is GLEIF's zip or a bare CSV."""
    if zipfile.is_zipfile(source):
        with zipfile.ZipFile(source) as zf:
            members = [n for n in zf.namelist() if n.lower().endswith(".csv")]
            if not members:
                raise MappingBuildError("the zip holds no CSV")
            with zf.open(members[0]) as raw:
                yield from csv.reader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
        return
    with open(source, encoding="utf-8-sig", newline="") as fh:
        yield from csv.reader(fh)


def build_table(
    spec: MappingSpec,
    source: Path,
    out: Path,
    *,
    file_name: str,
    uploaded_at: str,
    source_url: str = "",
) -> dict[str, str]:
    """Build one mapping's table from GLEIF's zip (or its CSV). Blocking.

    Written to ``<out>.building`` and swapped in with ``os.replace``, so a
    reader never sees a half-built file and a failed build leaves the old
    table in place.
    """
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(out.name + ".building")
    if tmp.exists():
        tmp.unlink()
    started = time.monotonic()
    value_re = re.compile(spec.pattern)
    conn = sqlite3.connect(tmp)
    try:
        conn.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;")
        conn.executescript(_SCHEMA)
        if spec.detail_column:
            conn.execute(_DETAILS)
        rows = _open_rows(source)
        header = [h.strip().upper() for h in next(rows, [])]
        expected = ["LEI", spec.column] + ([spec.detail_column] if spec.detail_column else [])
        if header[: len(expected)] != expected:
            raise MappingBuildError(f"unexpected header {header[:4]!r}")
        batch: list[tuple[str, str]] = []
        details: list[tuple[str, str, str]] = []
        skipped = staged = 0
        for row in rows:
            if len(row) < len(expected):
                skipped += 1
                continue
            lei = row[0].strip().upper()
            value = row[1].strip()
            if spec.upper:
                value = value.upper()
            if not _LEI_RE.match(lei) or not value_re.match(value):
                skipped += 1
                continue
            if spec.detail_column:
                detail = row[2].strip()
                if detail not in spec.detail_values:
                    skipped += 1
                    continue
                details.append((lei, value, detail))
            batch.append((lei, value))
            if len(batch) >= _BATCH:
                conn.executemany("INSERT OR IGNORE INTO pairs VALUES (?, ?)", batch)
                conn.executemany("INSERT OR IGNORE INTO details VALUES (?, ?, ?)", details)
                staged += len(batch)
                batch.clear()
                details.clear()
        if batch:
            conn.executemany("INSERT OR IGNORE INTO pairs VALUES (?, ?)", batch)
            staged += len(batch)
        if details:
            conn.executemany("INSERT OR IGNORE INTO details VALUES (?, ?, ?)", details)
        if staged == 0:
            raise MappingBuildError("the file holds no rows")
        conn.execute(_REVERSE_INDEX)
        pairs = conn.execute("SELECT COUNT(*) FROM pairs").fetchone()[0]
        leis = conn.execute("SELECT COUNT(DISTINCT lei) FROM pairs").fetchone()[0]
        meta = {
            "schema_version": SCHEMA_VERSION,
            "kind": spec.kind,
            "file_name": file_name,
            "uploaded_at": uploaded_at,
            "source_url": source_url,
            "built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "pairs": str(pairs),
            "leis": str(leis),
            "skipped_rows": str(skipped),
            "build_seconds": f"{time.monotonic() - started:.1f}",
        }
        conn.executemany("INSERT INTO meta VALUES (?, ?)", list(meta.items()))
        conn.commit()
    except BaseException:
        conn.close()
        try:
            tmp.unlink()
        except OSError:  # pragma: no cover - best effort
            pass
        raise
    conn.close()
    os.replace(tmp, out)
    log.info(
        "gleif_mappings: built %s — %s pairs on %s LEIs in %ss",
        file_name, meta["pairs"], meta["leis"], meta["build_seconds"],
    )
    return meta


# ---------------------------------------------------------------------------
# Read
# ---------------------------------------------------------------------------

_SHARED: dict[str, tuple[sqlite3.Connection, dict[str, str]]] = {}
_SHARED_LOCK = threading.Lock()


def read_meta(kind: str) -> dict[str, str]:
    target = table_path(kind)
    if not target.exists():
        return {}
    try:
        conn = sqlite3.connect(f"file:{target}?mode=ro", uri=True)
        try:
            return dict(conn.execute("SELECT key, value FROM meta").fetchall())
        finally:
            conn.close()
    except sqlite3.Error:
        return {}


def age_days(meta: dict[str, str]) -> float | None:
    """How old the file is, from GLEIF's ``uploadedAt``."""
    raw = meta.get("uploaded_at") or ""
    try:
        when = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - when).total_seconds() / 86_400


def _conn(kind: str) -> tuple[sqlite3.Connection, dict[str, str]] | None:
    """A read-only connection to a current, usable table, or ``None``.

    The connection is shared across threads, so it is used only under
    ``_SHARED_LOCK`` (Python's sqlite3 is not safe on one connection from two
    threads at once); every read here is one indexed lookup."""
    held = _SHARED.get(kind)
    if held is None:
        path = table_path(kind)
        if not path.exists():
            return None
        meta = read_meta(kind)
        if meta.get("schema_version") != SCHEMA_VERSION or meta.get("kind") != kind:
            return None
        try:
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
        except sqlite3.Error:
            return None
        held = (conn, meta)
        _SHARED[kind] = held
    spec = SPECS[kind]
    age = age_days(held[1])
    if age is None or age > spec.max_age_days:
        return None
    return held


def reset_connection(kind: str | None = None) -> None:
    """Forget the cached connection(s) (after a rebuild, and in tests).

    Deliberately not closed: a reader in another thread may be mid-query, and
    the old connection keeps reading the file it opened after ``os.replace``.
    """
    for k in [kind] if kind else list(_SHARED):
        _SHARED.pop(k, None)


def usable(kind: str) -> bool:
    return kind in SPECS and _conn(kind) is not None


def values_for(kind: str, lei: str) -> list[str] | None:
    """The values a mapping pairs with ``lei``, sorted — or ``None`` when
    there is no usable table. An LEI the table lacks is ``[]``: the file is
    the publisher's complete mapping, but ``[]`` says only that no pair is
    published, never that the entity has no such id."""
    held = _conn(kind)
    if held is None:
        return None
    try:
        with _SHARED_LOCK:
            rows = held[0].execute(
                "SELECT value FROM pairs WHERE lei = ? ORDER BY value", (lei.strip().upper(),)
            ).fetchall()
    except sqlite3.Error as exc:
        log.warning("gleif_mappings: read of %s failed: %s", kind, exc)
        return None
    return [r[0] for r in rows]


def pairs_with_detail(kind: str, lei: str) -> list[tuple[str, str]] | None:
    """``(value, detail)`` for every pair of ``lei``, sorted by value — or
    ``None`` when there is no usable table or the mapping carries no detail.
    ``[]`` says only that the file publishes no pair for the LEI."""
    spec = SPECS.get(kind)
    if spec is None or not spec.detail_column:
        return None
    held = _conn(kind)
    if held is None:
        return None
    try:
        with _SHARED_LOCK:
            rows = held[0].execute(
                "SELECT value, detail FROM details WHERE lei = ? ORDER BY value",
                (lei.strip().upper(),),
            ).fetchall()
    except sqlite3.Error as exc:
        log.warning("gleif_mappings: detail read of %s failed: %s", kind, exc)
        return None
    return [(r[0], r[1]) for r in rows]


def leis_for(kind: str, value: str) -> list[str] | None:
    """The LEIs a mapping pairs with ``value``, sorted — or ``None`` when
    there is no usable table."""
    held = _conn(kind)
    if held is None:
        return None
    spec = SPECS[kind]
    value = value.strip().upper() if spec.upper else value.strip()
    try:
        with _SHARED_LOCK:
            rows = held[0].execute(
                "SELECT lei FROM pairs WHERE value = ? ORDER BY lei", (value,)
            ).fetchall()
    except sqlite3.Error as exc:
        log.warning("gleif_mappings: reverse read of %s failed: %s", kind, exc)
        return None
    return [r[0] for r in rows]


def single_value(kind: str, lei: str) -> str | None:
    """The one value a single-valued mapping pairs with ``lei``; ``None`` when
    there is no table, no pair, or more than one (never a choice)."""
    values = values_for(kind, lei)
    if not values or len(values) != 1:
        return None
    return values[0]


def file_backed_attributes() -> tuple[str, ...]:
    """The Level 1 attributes a mapping file can supply."""
    return tuple(spec.attribute for spec in SPECS.values() if spec.fills_record)


def _absent(value: Any) -> bool:
    return value in (None, "", [])


def fill_attributes(attrs: dict[str, Any], lei: str) -> list[str]:
    """Fill a Level 1 record's mapping attributes from the tables, where the
    record lacks them. Returns the attributes filled.

    Never overrides a value the record carries (the live API wins), never
    fills a single-valued attribute from an LEI the file pairs with more than
    one value.
    """
    filled: list[str] = []
    for spec in SPECS.values():
        if not spec.fills_record or not _absent(attrs.get(spec.attribute)):
            continue
        if spec.multi:
            values = values_for(spec.kind, lei)
            if values:
                attrs[spec.attribute] = values
                filled.append(spec.attribute)
        else:
            value = single_value(spec.kind, lei)
            if value:
                attrs[spec.attribute] = value
                filled.append(spec.attribute)
    return filled


def covers_attribute(attribute: str) -> bool:
    """A usable table can answer for this Level 1 attribute."""
    return any(
        s.attribute == attribute and s.fills_record and usable(s.kind) for s in SPECS.values()
    )


# ---------------------------------------------------------------------------
# Sync
# ---------------------------------------------------------------------------

_BUILD_LOCK = threading.Lock()
_STATE: dict[str, dict[str, Any]] = {}


def latest_file(kind: str) -> dict[str, str]:
    """``{file_name, uploaded_at, url}`` of GLEIF's newest file of ``kind``."""
    import httpx

    resp = httpx.get(f"{MAPPING_API}/{kind}/latest", timeout=60.0, follow_redirects=True)
    resp.raise_for_status()
    attrs = ((resp.json() or {}).get("data") or {}).get("attributes") or {}
    url = str(attrs.get("downloadLink") or "")
    name = str(attrs.get("fileName") or "")
    uploaded = str(attrs.get("uploadedAt") or "")
    if not (url and name and uploaded):
        raise MappingBuildError("the mapping API named no file")
    return {"file_name": name, "uploaded_at": uploaded, "url": url}


def _download(url: str, target: Path) -> int:
    import httpx

    target.parent.mkdir(parents=True, exist_ok=True)
    size = 0
    with httpx.stream("GET", url, timeout=300.0, follow_redirects=True) as response:
        response.raise_for_status()
        with open(target, "wb") as fh:
            for chunk in response.iter_bytes():
                size += len(chunk)
                fh.write(chunk)
    return size


def _retrying(fn, attempts: int = 3, pause_s: float = 5.0):
    import httpx

    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except (httpx.TransportError, httpx.HTTPStatusError) as exc:
            if attempt == attempts or (
                isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code < 500
            ):
                raise
            log.info("gleif_mappings: %s, retrying (%d/%d)", exc, attempt, attempts)
            time.sleep(pause_s * attempt)
    raise AssertionError("unreachable")  # pragma: no cover


def _outcome(kind: str, outcome: str, meta: dict[str, str], *, error: str | None = None) -> dict[str, Any]:
    result: dict[str, Any] = {
        "outcome": outcome,
        "file_name": meta.get("file_name") or None,
        "uploaded_at": meta.get("uploaded_at") or None,
        "pairs": int(meta["pairs"]) if meta.get("pairs") else None,
    }
    if error:
        result["error"] = error
    result["checked_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    _STATE[kind] = result
    return result


def sync_one(kind: str, *, force: bool = False) -> dict[str, Any]:
    """Make sure one mapping's table holds GLEIF's newest file. Blocking;
    never raises. A failure keeps whatever table there was."""
    spec = SPECS[kind]
    path = table_path(kind)
    with _BUILD_LOCK:
        meta = read_meta(kind)
        current = meta.get("schema_version") == SCHEMA_VERSION
        if not sync_enabled():
            return _outcome(kind, "kept" if current else "not_configured", meta)
        archive = path.with_name(path.name + ".zip")
        try:
            latest = _retrying(lambda: latest_file(kind))
            if not force and current and latest["file_name"] == meta.get("file_name"):
                return _outcome(kind, "kept", meta)
            _retrying(lambda: _download(latest["url"], archive))
            new_meta = build_table(
                spec, archive, path,
                file_name=latest["file_name"],
                uploaded_at=latest["uploaded_at"],
                source_url=latest["url"],
            )
            reset_connection(kind)
            return _outcome(kind, "built", new_meta)
        except Exception as exc:  # noqa: BLE001 - reported, never raised
            log.warning("gleif_mappings: sync of %s failed: %s", kind, exc)
            return _outcome(kind, "failed", meta, error=describe_exception(exc)[:300])
        finally:
            if archive.exists():
                try:
                    archive.unlink()
                except OSError:  # pragma: no cover - best effort
                    pass


def sync_all(*, force: bool = False) -> dict[str, Any]:
    """Every mapping in ``SPECS``, one after the other. Blocking."""
    return {kind: sync_one(kind, force=force) for kind in SPECS}


def warm_mappings() -> dict[str, Any]:
    """Startup hook: build each table when absent, refresh it when GLEIF has
    published a newer file. Synchronous; run in a thread."""
    if not sync_enabled():
        return {kind: _outcome(kind, "not_configured", read_meta(kind)) for kind in SPECS}
    return sync_all()


#: After a failed sync the loop tries again sooner than the full interval.
RETRY_AFTER_FAILURE_S = 900.0


def _next_wait(interval_s: float) -> float:
    failed = any((s or {}).get("outcome") == "failed" for s in _STATE.values())
    return min(interval_s, RETRY_AFTER_FAILURE_S) if failed else interval_s


async def refresh_loop(interval_s: float) -> None:
    """Ask GLEIF for newer files every ``interval_s`` (sooner after a
    failure). The first check waits: boot's ``warm_mappings`` has just run."""
    while True:
        await asyncio.sleep(_next_wait(interval_s))
        try:
            await asyncio.to_thread(sync_all)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - never kill the loop
            log.warning("gleif_mappings: refresh failed: %s", exc)


def status() -> dict[str, Any]:
    """Each table, for ``/signalstats``: its file, age, size, whether it is
    used and what the last sync did. No LEI or value appears."""
    out: dict[str, Any] = {}
    for kind, spec in SPECS.items():
        meta = read_meta(kind)
        age = age_days(meta) if meta else None
        last = _STATE.get(kind) or {}
        out[kind] = {
            "attribute": spec.attribute,
            "publisher": spec.publisher,
            "licence": spec.licence,
            "present": bool(meta),
            "usable": usable(kind),
            "file_name": meta.get("file_name") or None,
            "uploaded_at": meta.get("uploaded_at") or None,
            "age_days": round(age, 2) if age is not None else None,
            "max_age_days": spec.max_age_days,
            "pairs": int(meta["pairs"]) if meta.get("pairs") else None,
            "leis": int(meta["leis"]) if meta.get("leis") else None,
            "last_outcome": last.get("outcome"),
            "last_error": last.get("error"),
            "last_checked_at": last.get("checked_at"),
        }
    return out


def reset_for_tests() -> None:
    reset_connection()
    _STATE.clear()


__all__ = [
    "MappingBuildError",
    "MappingSpec",
    "SPECS",
    "build_table",
    "covers_attribute",
    "file_backed_attributes",
    "fill_attributes",
    "leis_for",
    "pairs_with_detail",
    "read_meta",
    "refresh_loop",
    "reset_connection",
    "reset_for_tests",
    "single_value",
    "status",
    "sync_all",
    "sync_one",
    "table_path",
    "usable",
    "values_for",
    "warm_mappings",
]
