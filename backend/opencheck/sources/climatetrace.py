"""Climate TRACE / Global Energy Monitor adapter.

This adapter bridges two complementary open datasets:

* **Global Energy Monitor (GEM)** — tracks fossil-fuel infrastructure
  worldwide. GEM publishes an ownership tracker (``ownership.zip``) under
  CC BY 4.0 that maps facility ownership to named entities with LEI codes
  where known. OpenCheck downloads and indexes this file so that any LEI
  resolved during a ``/lookup`` call can be cross-referenced to a GEM
  entity ID.

* **Climate TRACE** — provides per-asset and aggregate emissions estimates
  derived from satellite and sensor data. Entities in Climate TRACE share
  the same ``ownerIds`` namespace as GEM entity IDs, so the bridge is
  transparent: look up a LEI → GEM entity ID → Climate TRACE emissions.

Category: **ESG** (environmental, social and governance) — this is not a
customer due diligence source. Data is surfaced separately from CDD sources
in the OpenCheck UI.

Data licensing
--------------
GEM ownership tracker: CC BY 4.0 — use directly, no NC restriction.
Climate TRACE: CC BY 4.0.
GLEIF GEM-to-LEI mapping: CC BY 4.0.
(Do **not** use the OpenSanctions GEM dataset — it adds a NC restriction.)

LEI → GEM entity ID resolution — two sources, merged
------------------------------------------------------
1. **GLEIF certified mapping** (primary): monthly-updated file at
   ``https://mapping.gleif.org/api/v2/gem-lei/latest/download`` published
   jointly by GLEIF and GEM from June 2026. Contains ~5,400 GLEIF-certified
   LEI ↔ GEM entity ID pairs in a two-column CSV (``LEI,GEM``).
   Cached at ``{data_root}/gem/gleif-gem-lei.zip``.

2. **GEM self-reported LEIs** (supplementary fallback): the "Global Legal
   Entity Identifier Index" column in GEM's ownership.zip. Less reliable
   than the certified mapping (unvalidated, may have stale or missing LEIs),
   but covers more entities.  Takes effect only where the GLEIF file has no
   entry.

GLEIF-certified entries override GEM self-reported entries for the same
entity when both are present and differ.

GEM ownership data download — GCS bucket first, GitHub zip fallback
-------------------------------------------------------------------
GEM refreshes its ownership data in the Climate TRACE GCS bucket every two
months (dated ``DDMMYY`` filenames, e.g. ``ownership_all_entities_050826.csv``).
The GitHub ``ownership.zip`` mirror lags behind the bucket (observed: zip on
the Feb 2026 release while the bucket served May 2026), so the bucket is the
preferred source:

1. List ``gs://climate_trace/ownership/`` via the public JSON API and download
   the latest ``ownership_all_entities_*.csv``,
   ``ownership_all_entity_relationships_*.csv`` and
   ``ownership_all_entity_asset_relationships_*.csv``. Cached at
   ``{data_root}/gem/ownership_all_<kind>.csv`` and refreshed when older than
   ``_GEM_MAX_AGE_DAYS``.
2. Fallback: the GitHub zip at
   ``https://github.com/climatetracecoalition/climate-trace-tools/raw/main/
   climate_trace_tools/data/ownership/ownership.zip``, cached at
   ``{data_root}/gem/ownership.zip``. A pre-seeded zip with no cached CSVs is
   used as-is without any network access (offline/test friendly).

The entity-relationship CSV (entity → entity edges with ``percent_of_ownership``)
and the entity-asset CSV (Climate TRACE ``source_id`` → immediate owner) feed an
ownership summary per entity: direct asset count, group (transitive) asset
count, subsidiary count and a sector breakdown.

Climate TRACE API v7 endpoints used
-------------------------------------
``GET /v7/owners?name=<name>``  — owner/entity name search.
``GET /v7/sources/emissions?ownerIds=<id>&year=<year>&gas=co2e_100yr``
    — aggregate emissions for an owner across all direct assets.
``GET /v7/sources?ownerIds=<id>``
    — list of assets owned.
"""

from __future__ import annotations

import asyncio
import csv
import gzip
import io
import json
import logging
import re
import zipfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import httpx

from .. import degradation, provenance
from ..cache import Cache, data_root
from ..config import get_settings
from ..http import build_client
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo

log = logging.getLogger(__name__)

_GEM_ZIP_URL = (
    "https://github.com/climatetracecoalition/climate-trace-tools/raw/main/"
    "climate_trace_tools/data/ownership/ownership.zip"
)
# Public listing of the Climate TRACE GCS bucket folder GEM refreshes
# every two months. Preferred over the GitHub zip, which lags behind.
_GCS_LIST_URL = (
    "https://storage.googleapis.com/storage/v1/b/climate_trace/o"
    "?prefix=ownership/&fields=items(name,updated)"
)
_GCS_FILE_URL = "https://storage.googleapis.com/climate_trace/{name}"
# The three CSV kinds GEM publishes. Order matters for substring matching:
# "entity_relationships" is NOT a substring of "entity_asset_relationships".
_GEM_CSV_KINDS = ("entities", "entity_relationships", "entity_asset_relationships")
_GEM_MAX_AGE_DAYS = 70  # bucket refreshes roughly every 2 months
# GLEIF-certified GEM Entity ID ↔ LEI mapping.  Published monthly by GLEIF
# and GEM from June 2026 under CC BY 4.0.  Two-column CSV: ``LEI,GEM``.
# The ``/latest/download`` path always serves the most recent release.
# https://www.gleif.org/en/lei-data/lei-mapping/download-gem-to-lei-relationship-files
_GLEIF_GEM_URL = "https://mapping.gleif.org/api/v2/gem-lei/latest/download"

_CT_API = "https://api.climatetrace.org"
_CACHE_NS = "climatetrace"

# Column names in the GEM ownership CSVs.
_LEI_COL = "Global Legal Entity Identifier Index"
_ENTITY_ID_COL = "Entity ID"
_ENTITY_NAME_COL = "Full Name"          # was "Entity Name" in earlier schema
_PARENT_IDS_COL = "Gem parents IDs"
_PARENT_NAMES_COL = "Gem parents"
_COUNTRY_COL = "Headquarters Country"  # ISO 3166-1 alpha-3

# Module-level singletons — built lazily on first access so import is cheap.
_lei_index: dict[str, str] | None = None          # LEI → GEM entity ID
_entity_index: dict[str, dict[str, str]] | None = None  # GEM entity ID → row
_rel_children: dict[str, list[dict[str, Any]]] | None = None  # owner → owned entities
_rel_owners: dict[str, list[dict[str, Any]]] | None = None    # owned entity → direct owners
_asset_index: dict[str, list[dict[str, str]]] | None = None   # entity → CT assets


def _gem_zip_path() -> Path:
    return data_root() / "gem" / "ownership.zip"


def _gem_csv_path(kind: str) -> Path:
    """Local cache path for a GCS-sourced GEM CSV (kind in _GEM_CSV_KINDS)."""
    return data_root() / "gem" / f"ownership_all_{kind}.csv"


def _gleif_gem_zip_path() -> Path:
    return data_root() / "gem" / "gleif-gem-lei.zip"


def _gem_release_path() -> Path:
    """Sidecar recording which GEM release the cached CSVs are (Phase 313)."""
    return data_root() / "gem" / "release.json"


#: GEM dates its CSVs ``…_DDMMYY.csv`` — read as day, month, year
#: (``ownership_all_entities_050826.csv`` as the 5 August 2026 release).
#: **GEM documents neither order**, and the two readings are
#: indistinguishable while the day is 12 or lower, so this is a convention,
#: not a fact: ``_071026`` reads as 7 October 2026 here and as 10 July 2026
#: under MM/DD/YY, and the bucket uploaded it on 29 July 2026, which only the
#: second reading fits. ``not_after`` below is what keeps the convention
#: honest; confirming the order with GEM would retire the guess.
_GEM_DATED_NAME = re.compile(r"_(\d{2})(\d{2})(\d{2})\.csv$")


def _release_date_from_name(name: str | None, *, not_after: str | None = None) -> str | None:
    """The ISO release date in a dated GEM filename, or ``None``.

    ``not_after`` is a stamp the release cannot postdate — the bucket's
    ``updated`` for a GCS download, the file's mtime for the zip. A file
    cannot be published after it was uploaded, so a parse that lands later
    than its own stamp has read the digits in the wrong order and is refused;
    the caller then falls back to the stamp rather than dating statements
    from a day that had not happened yet. Until this check, the current
    release (``_071026``, uploaded 29 July 2026) dated every GEM-derived
    statement 2026-10-07.
    """
    from datetime import date

    m = _GEM_DATED_NAME.search(name or "")
    if not m:
        return None
    day, month, year = (int(g) for g in m.groups())
    try:
        parsed = date(2000 + year, month, day).isoformat()
    except ValueError:
        return None
    limit = (not_after or "")[:10]
    if limit and parsed > limit:
        log.warning(
            "GEM release date %s from %r postdates the file's own stamp %s — "
            "refusing it and dating the release by the stamp instead",
            parsed, name, limit,
        )
        return None
    return parsed


def _write_gem_release(name: str, gcs_updated: str | None) -> None:
    """Remember the dated release the entities CSV was saved from. The local
    path drops the date from the name, and the date is what the statements
    mapped from it are true as of."""
    from datetime import datetime, timezone

    record = {
        "file": name,
        "release_date": _release_date_from_name(name, not_after=gcs_updated)
        or ((gcs_updated or "")[:10] or None),
        "gcs_updated": gcs_updated,
        "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    try:
        _gem_release_path().write_text(json.dumps(record), encoding="utf-8")
    except OSError as exc:
        log.warning("Could not record the GEM release: %s", exc)


def gem_release() -> dict[str, Any] | None:
    """Which GEM ownership release is in use: ``{"release_date",
    "downloaded_at", "file"}``, any of them ``None`` when unknown; ``None``
    when no GEM data is on disk (Phase 313).

    ``release_date`` is GEM's own date for the release — from the dated
    filename (sidecar for the GCS CSVs, member name for the zip), else the
    bucket's ``updated`` stamp. ``downloaded_at`` is when OpenCheck saved the
    file: the sidecar's stamp, else the file's mtime. Neither is guessed.
    """
    from datetime import datetime, timezone

    def _mtime(path: Path) -> str:
        return datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc).isoformat(
            timespec="seconds"
        )

    csv_path = _gem_csv_path("entities")
    if csv_path.exists():
        sidecar: dict[str, Any] = {}
        try:
            sidecar = json.loads(_gem_release_path().read_text(encoding="utf-8"))
        except (OSError, ValueError):
            sidecar = {}
        return {
            "file": sidecar.get("file"),
            "release_date": sidecar.get("release_date"),
            "downloaded_at": sidecar.get("downloaded_at") or _mtime(csv_path),
        }
    zip_path = _gem_zip_path()
    if zip_path.exists():
        member = None
        try:
            with zipfile.ZipFile(zip_path) as zf:
                member = next(
                    (
                        n for n in zf.namelist()
                        if "all_entities" in n and n.endswith(".csv")
                        and not n.startswith("__MACOSX")
                    ),
                    None,
                )
        except (OSError, zipfile.BadZipFile):
            member = None
        downloaded_at = _mtime(zip_path)
        return {
            "file": member,
            "release_date": _release_date_from_name(member, not_after=downloaded_at),
            "downloaded_at": downloaded_at,
        }
    return None


def _declare_gem_snapshot(release: dict[str, Any] | None) -> None:
    """Record the GEM CSVs as a snapshot on its two clocks (Phases 313/314).

    Until Phase 313 nothing was recorded for them, so ownership rows from a
    release months old inherited the Climate TRACE API call's live timestamp.
    GEM's release date is GEM's clock (``source_as_of`` → ``statementDate``);
    when OpenCheck downloaded the file is ours (``retrieved_at`` →
    ``source.retrievedAt``). Neither stands in for the other.
    """
    if release is None:
        return
    label = release.get("release_date")
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(release.get("downloaded_at")),
        source_as_of=provenance.parse_moment(label),
        detail="Global Energy Monitor ownership data"
        + (f" (release of {label})" if label else ""),
    )


def _csv_age_days(path: Path) -> float:
    import time

    return (time.time() - path.stat().st_mtime) / 86_400


def _download_gem_csvs_from_gcs() -> bool:
    """Download the latest dated GEM CSVs from the Climate TRACE GCS bucket.

    Returns True if at least the entities CSV was downloaded successfully.
    """
    try:
        with httpx.Client(timeout=120, follow_redirects=True) as client:
            listing = client.get(_GCS_LIST_URL)
            listing.raise_for_status()
            items = listing.json().get("items") or []
            ok = False
            for kind in _GEM_CSV_KINDS:
                # Dated filenames, e.g. ownership_all_entities_050826.csv.
                # Sort matching names descending so the lexicographically
                # greatest (not necessarily newest — DDMMYY) doesn't mislead:
                # pick by the GCS "updated" timestamp instead.
                matches = [
                    it for it in items
                    if f"all_{kind}_" in (it.get("name") or "")
                    and it["name"].endswith(".csv")
                ]
                if not matches:
                    continue
                latest = max(matches, key=lambda it: it.get("updated") or "")
                url = _GCS_FILE_URL.format(name=latest["name"])
                r = client.get(url)
                r.raise_for_status()
                path = _gem_csv_path(kind)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(r.content)
                log.info("GEM %s CSV saved from GCS: %s (%d bytes)",
                         kind, latest["name"], len(r.content))
                if kind == "entities":
                    _write_gem_release(latest["name"], latest.get("updated"))
                    ok = True
            return ok
    except Exception as exc:
        log.warning("Could not download GEM CSVs from GCS: %s", exc)
        return False


def _ensure_gem_data() -> None:
    """Make GEM ownership data available locally.

    Preference order:
    1. Cached GCS CSVs younger than ``_GEM_MAX_AGE_DAYS`` — use as-is.
    2. Stale GCS CSVs — try to refresh from the bucket; keep stale copy on failure.
    3. No CSVs but a pre-seeded ownership.zip — use the zip without any
       network access (keeps offline/test environments untouched).
    4. Nothing on disk — try the GCS bucket first, then fall back to the
       GitHub ownership.zip.
    """
    entities_csv = _gem_csv_path("entities")
    if entities_csv.exists():
        if _csv_age_days(entities_csv) < _GEM_MAX_AGE_DAYS:
            return
        log.info("GEM CSVs are stale — refreshing from GCS bucket")
        _download_gem_csvs_from_gcs()  # keep stale copy if refresh fails
        return

    zip_path = _gem_zip_path()
    if zip_path.exists():
        return

    if _download_gem_csvs_from_gcs():
        return

    zip_path.parent.mkdir(parents=True, exist_ok=True)
    log.info("Downloading GEM ownership.zip from %s", _GEM_ZIP_URL)
    try:
        with httpx.Client(timeout=120, follow_redirects=True) as client:
            r = client.get(_GEM_ZIP_URL)
            r.raise_for_status()
        zip_path.write_bytes(r.content)
        log.info("GEM ownership.zip saved to %s (%d bytes)", zip_path, len(r.content))
    except Exception as exc:
        log.warning("Could not download GEM ownership.zip: %s", exc)


def _read_gem_csv_text(kind: str) -> str | None:
    """Return the text of a GEM CSV by kind, from cached GCS CSV or the zip.

    Matches zip members by the ``all_<kind>_`` / ``all_<kind>.`` substring so
    both dated (``ownership_all_entities_050826.csv``) and undated
    (``all_entities.csv``) release filenames work.
    """
    path = _gem_csv_path(kind)
    if path.exists():
        try:
            return path.read_text(encoding="utf-8-sig", errors="replace")
        except Exception as exc:
            log.warning("Error reading GEM %s CSV: %s", kind, exc)

    zip_path = _gem_zip_path()
    if not zip_path.exists():
        return None
    try:
        with zipfile.ZipFile(zip_path) as zf:
            candidates = [
                n for n in zf.namelist()
                if (f"all_{kind}_" in n or n.endswith(f"all_{kind}.csv"))
                and not n.startswith("__MACOSX")
                and n.endswith(".csv")
            ]
            if not candidates:
                return None
            with zf.open(candidates[0]) as raw:
                return raw.read().decode("utf-8-sig", errors="replace")
    except Exception as exc:
        log.warning("Error reading %s from GEM zip: %s", kind, exc)
        return None


_GLEIF_GEM_MAX_AGE_DAYS = 32  # re-download after ~one month


def _ensure_gleif_gem_data() -> None:
    """Download the GLEIF-certified GEM Entity ID-to-LEI mapping if absent or stale.

    The mapping is published monthly by GLEIF and GEM.  A cached copy older than
    ``_GLEIF_GEM_MAX_AGE_DAYS`` is treated as stale and re-downloaded automatically
    so the Render instance always uses a reasonably current version.
    """
    import time

    path = _gleif_gem_zip_path()
    if path.exists():
        age_days = (time.time() - path.stat().st_mtime) / 86_400
        if age_days < _GLEIF_GEM_MAX_AGE_DAYS:
            return
        log.info(
            "GLEIF GEM mapping is %.0f days old (max %d) — refreshing",
            age_days,
            _GLEIF_GEM_MAX_AGE_DAYS,
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    log.info("Downloading GLEIF GEM-to-LEI mapping from %s", _GLEIF_GEM_URL)
    try:
        with httpx.Client(timeout=60, follow_redirects=True) as client:
            r = client.get(_GLEIF_GEM_URL)
            r.raise_for_status()
        path.write_bytes(r.content)
        log.info(
            "GLEIF GEM-to-LEI mapping saved to %s (%d bytes)", path, len(r.content)
        )
    except Exception as exc:
        log.warning("Could not download GLEIF GEM-to-LEI mapping: %s", exc)


def _load_gleif_gem_mapping() -> dict[str, str]:
    """Parse the GLEIF-certified GEM-to-LEI zip and return LEI → GEM entity ID.

    The zip contains a single CSV with two columns: ``LEI`` and ``GEM``.
    Returns an empty dict if the file cannot be read.
    """
    _ensure_gleif_gem_data()
    lei_to_gem: dict[str, str] = {}
    path = _gleif_gem_zip_path()
    if not path.exists():
        return lei_to_gem
    try:
        with zipfile.ZipFile(path) as zf:
            candidates = [
                n for n in zf.namelist()
                if n.endswith(".csv") and not n.startswith("__MACOSX")
            ]
            if not candidates:
                return lei_to_gem
            with zf.open(candidates[0]) as raw:
                text = raw.read().decode("utf-8-sig", errors="replace")
        reader = csv.DictReader(io.StringIO(text))
        for row in reader:
            lei = (row.get("LEI") or "").strip().upper()
            gem_id = (row.get("GEM") or "").strip()
            if len(lei) == 20 and gem_id:
                lei_to_gem[lei] = gem_id
    except Exception as exc:
        log.warning("Error parsing GLEIF GEM-to-LEI mapping: %s", exc)
    log.info("GLEIF GEM mapping loaded: %d certified LEI → GEM pairs", len(lei_to_gem))
    return lei_to_gem


def _load_gem_indexes() -> tuple[dict[str, str], dict[str, dict[str, str]]]:
    """Parse the GEM entities CSV and build LEI and entity indexes.

    Downloads the GEM data (GCS CSVs preferred, GitHub ownership.zip fallback)
    if it is not already on disk (Render and other ephemeral-filesystem hosts
    start with a clean slate on every deploy, so the download must happen at
    runtime, not build time).

    Returns ``(lei_index, entity_index)`` where:
    * ``lei_index`` maps a normalised LEI string → GEM entity ID.
    * ``entity_index`` maps a GEM entity ID → the full CSV row dict.
    """
    _ensure_gem_data()  # no-op if data already exists

    lei_idx: dict[str, str] = {}
    ent_idx: dict[str, dict[str, str]] = {}

    text = _read_gem_csv_text("entities")
    if text is None:
        log.warning("GEM entities CSV not available — index will be empty")
        return lei_idx, ent_idx

    try:
        reader = csv.DictReader(io.StringIO(text))
        for row in reader:
            entity_id = (row.get(_ENTITY_ID_COL) or "").strip()
            if not entity_id:
                continue
            ent_idx[entity_id] = dict(row)

            lei_raw = (row.get(_LEI_COL) or "").strip()
            if lei_raw and lei_raw.lower() not in ("", "not found", "n/a"):
                # GEM sometimes stores multiple LEIs in one cell (semicolon-delimited).
                for lei in lei_raw.split(";"):
                    lei = lei.strip().upper()
                    if len(lei) == 20 and lei not in lei_idx:
                        lei_idx[lei] = entity_id

    except Exception as exc:
        log.warning("Error parsing GEM entities CSV: %s", exc)

    log.info(
        "GEM index built: %d entities, %d self-reported LEI → entity mappings",
        len(ent_idx),
        len(lei_idx),
    )

    # Merge GLEIF-certified mappings on top — they take precedence over GEM's
    # self-reported LEI column, which can be unvalidated or stale.
    gleif_mapping = _load_gleif_gem_mapping()
    overrides = 0
    additions = 0
    for lei, gem_id in gleif_mapping.items():
        if lei in lei_idx:
            if lei_idx[lei] != gem_id:
                lei_idx[lei] = gem_id
                overrides += 1
        else:
            lei_idx[lei] = gem_id
            additions += 1
    if gleif_mapping:
        log.info(
            "GLEIF certified mapping applied: %d overrides, %d new LEI → entity entries",
            overrides,
            additions,
        )

    return lei_idx, ent_idx


def _get_indexes() -> tuple[dict[str, str], dict[str, dict[str, str]]]:
    global _lei_index, _entity_index
    if _lei_index is None or _entity_index is None:
        _lei_index, _entity_index = _load_gem_indexes()
    return _lei_index, _entity_index


def warm_caches() -> dict[str, int]:
    """Build every lazily-loaded GEM index (downloading data if needed).

    Called from the FastAPI lifespan in a background thread so the first
    user's lookup never pays the multi-MB download + parse cost on the
    event loop. Synchronous by design — run via ``asyncio.to_thread``.
    """
    lei_idx, ent_idx = _get_indexes()
    rel_children, asset_index = _get_relationship_indexes()
    geot = _get_geot_data()
    return {
        "lei_mappings": len(lei_idx),
        "entities": len(ent_idx),
        "owners_with_subsidiaries": len(rel_children),
        "entities_with_owners": len(_rel_owners or {}),
        "entities_with_assets": len(asset_index),
        "geot_entities": len(geot.get("entities") or {}),
        "geot_entity_status": len(geot.get("entity_status") or {}),
    }


def _load_relationship_indexes() -> tuple[
    dict[str, list[dict[str, Any]]],
    dict[str, list[dict[str, str]]],
    dict[str, list[dict[str, Any]]],
]:
    """Build the entity→subsidiaries, entity→assets and entity→owners indexes.

    * ``rel_children`` maps an owner GEM entity ID → list of
      ``{"entity_id", "name", "percent"}`` for entities it directly owns
      (from ``ownership_all_entity_relationships``; ``percent`` is a float
      or None when GEM doesn't publish a share).
    * ``rel_owners`` is the same file read the other way: an owned entity's
      GEM ID → list of ``{"entity_id", "name", "percent", "source_urls"}`` for
      its **direct** owners. Phase 199: this is where the owner that makes a
      group's top entity what it is lives — PT Pertamina (Persero)'s parent
      column names Pertamina itself, and only this file says the Government
      of Indonesia holds it at 100 %.
    * ``asset_index`` maps a GEM entity ID → list of
      ``{"source_id", "name", "sector", "subsector"}`` Climate TRACE assets
      it immediately owns (from ``ownership_all_entity_asset_relationships``).

    Both are empty when the CSVs are unavailable (e.g. pre-May-2026 zips
    without them, or offline test environments) — callers must tolerate that.
    """
    rel_children: dict[str, list[dict[str, Any]]] = {}
    asset_index: dict[str, list[dict[str, str]]] = {}
    rel_owners: dict[str, list[dict[str, Any]]] = {}

    text = _read_gem_csv_text("entity_relationships")
    if text:
        try:
            reader = csv.DictReader(io.StringIO(text))
            imputed_col = _share_imputed_column(reader.fieldnames)
            for row in reader:
                owner = (row.get("owner_entity_id") or "").strip()
                subject = (row.get("subject_entity_id") or "").strip()
                if not owner or not subject:
                    continue
                pct_raw = (row.get("percent_of_ownership") or "").strip()
                try:
                    pct: float | None = float(pct_raw) if pct_raw else None
                except ValueError:
                    pct = None
                rel_children.setdefault(owner, []).append(
                    {
                        "entity_id": subject,
                        "name": (row.get("subject_name") or "").strip(),
                        "percent": pct,
                    }
                )
                rel_owners.setdefault(subject, []).append(
                    {
                        "entity_id": owner,
                        "name": (row.get("owner_name") or "").strip(),
                        "percent": pct,
                        "source_urls": _split_source_urls(row.get("data_source_url")),
                        # None when the CSV has no "Share Imputed?" column
                        # (the July 2026 schema) or the cell is blank.
                        "share_imputed": (
                            _parse_share_imputed(row.get(imputed_col)) if imputed_col else None
                        ),
                    }
                )
        except Exception as exc:
            log.warning("Error parsing GEM entity relationships CSV: %s", exc)

    text = _read_gem_csv_text("entity_asset_relationships")
    if text:
        try:
            for row in csv.DictReader(io.StringIO(text)):
                owner = (row.get("immediate_source_owner_entity_id") or "").strip()
                source_id = (row.get("source_id") or "").strip()
                if not owner or not source_id:
                    continue
                asset_index.setdefault(owner, []).append(
                    {
                        "source_id": source_id,
                        "name": (row.get("source_name") or "").strip(),
                        "sector": (row.get("source_sector") or "").strip(),
                        "subsector": (row.get("source_subsector") or "").strip(),
                    }
                )
        except Exception as exc:
            log.warning("Error parsing GEM entity-asset relationships CSV: %s", exc)

    log.info(
        "GEM relationship indexes built: %d owners with subsidiaries, "
        "%d entities with owners, %d entities with assets",
        len(rel_children),
        len(rel_owners),
        len(asset_index),
    )
    return rel_children, asset_index, rel_owners


def _get_relationship_indexes() -> tuple[
    dict[str, list[dict[str, Any]]], dict[str, list[dict[str, str]]]
]:
    """``(rel_children, asset_index)``, building all three relationship
    indexes on first use. The owner-ward index is read through
    ``_parse_owners`` so this signature — which callers and tests rely on —
    stays as it was."""
    global _rel_children, _asset_index, _rel_owners
    if _rel_children is None or _asset_index is None or _rel_owners is None:
        _rel_children, _asset_index, _rel_owners = _load_relationship_indexes()
    return _rel_children, _asset_index


def _split_source_urls(raw: str | None) -> list[str]:
    """GEM's ``data_source_url`` holds one URL or several joined by commas."""
    # Split only on a comma that starts another URL: a comma inside one URL's
    # query string must not cut it in two.
    parts = re.split(r",\s*(?=https?://)", (raw or "").strip())
    return [u.strip() for u in parts if u.strip().startswith(("http://", "https://"))]


# ---------------------------------------------------------------------------
# "Share Imputed?" — which percentages GEM derived itself
# ---------------------------------------------------------------------------
#
# GEOT's Entity Ownership sheet (August 2026 onwards) says, per holding,
# whether the percentage is a "known value, not imputed" or an "imputed value"
# — GEM's own arithmetic, overwhelmingly an equal split among the owners it
# knows of (100, 50, 33.3, 25 …), with 0 standing for "size not known". The
# relationships CSV in the Climate TRACE bucket is still on the July 2026
# schema without the column, so it is read defensively — any header whose
# letters contain "imputed", either GEM's wording or a plain boolean — and
# the repo-shipped GEOT artifact (``imputed_shares``, built from the xlsx) is
# the fallback. The artifact is consulted only when the CSV row's own share
# equals the imputed figure: a CSV value that differs is not the number GEM
# imputed. Measured on the August 2026 xlsx against the July CSV: the CSV
# leaves the share blank on 1,983 of the 1,989 rows GEM imputed, so today the
# flag mostly matters for the next bucket release.

_SHARE_IMPUTED_WORDS: dict[str, bool] = {
    "imputed value": True,
    "known value, not imputed": False,
    "true": True,
    "yes": True,
    "1": True,
    "false": False,
    "no": False,
    "0": False,
}

#: Two shares are "the same figure" within GEM's one-decimal rounding.
_IMPUTED_SHARE_TOLERANCE = 0.05


def _parse_share_imputed(raw: object) -> bool | None:
    """GEM's "Share Imputed?" cell → True / False, or None when blank or not
    a value GEM uses.

    Kept in step with ``scripts/build_geot_projects.py::_parse_share_imputed``
    (the xlsx carrier) — ``test_climatetrace.py`` pins the two equal.
    """
    if isinstance(raw, bool):
        return raw
    text = " ".join(str(raw if raw is not None else "").split()).casefold()
    return _SHARE_IMPUTED_WORDS.get(text)


def _share_imputed_column(fieldnames: Sequence[str] | None) -> str | None:
    """The CSV header carrying GEM's imputation flag, whatever its spelling
    ("Share Imputed?", "share_imputed", …), or None for the July schema."""
    for name in fieldnames or []:
        if "imputed" in re.sub(r"[^a-z]", "", (name or "").casefold()):
            return name
    return None


def _share_imputed(
    subject_id: str, party_id: str, share: object, row_flag: bool | None
) -> bool | None:
    """Whether GEM imputed *share* for the subject←party holding.

    The row's own flag wins; otherwise the GEOT artifact's ``imputed_shares``
    says True when it holds this pair at this same figure. None means "GEM has
    not said" — never read as known. A missing or zero share has nothing to
    flag (the mapper publishes no share for either).
    """
    if not isinstance(share, (int, float)) or isinstance(share, bool) or share <= 0:
        return None
    if row_flag is not None:
        return row_flag
    imputed = (
        (_get_geot_data().get("imputed_shares") or {}).get(subject_id) or {}
    ).get(party_id)
    if isinstance(imputed, (int, float)) and abs(float(imputed) - float(share)) <= (
        _IMPUTED_SHARE_TOLERANCE
    ):
        return True
    return None


# ---------------------------------------------------------------------------
# GEOT project portfolio — repo-shipped artifact
# ---------------------------------------------------------------------------
#
# The Global Energy Ownership Tracker xlsx sits behind a download form
# (reCAPTCHA), so its per-tracker ownership-closure sheets cannot be fetched
# at runtime. scripts/build_geot_projects.py condenses each release into
# opencheck/data/geot_projects.json.gz (CC BY 4.0, attribution in meta),
# keyed by GEM entity ID:
#
#   {"total": [live, operating, controlled],          # controlled = live ≥50%
#    "statuses": {"operating": n, "development": n, "mothballed": n,
#                 "retired": n, "cancelled": n, "other": n},
#    "trackers": {"coal_plant": [live, operating, controlled], ...}}
#
# From the August 2026 release the artifact also carries an "entity_status"
# section (dissolved/amalgamated status, successor entity with name and LEI,
# source URLs, joint-venture flag) — see _entity_status below.

_GEOT_PROJECTS_PATH = Path(__file__).resolve().parent.parent / "data" / "geot_projects.json.gz"
_geot_data: dict[str, Any] | None = None


def _get_geot_data() -> dict[str, Any]:
    """Lazy-load the GEOT project artifact; empty structure when absent."""
    global _geot_data
    if _geot_data is None:
        try:
            with gzip.open(_GEOT_PROJECTS_PATH, "rt", encoding="utf-8") as f:
                _geot_data = json.load(f)
            log.info(
                "GEOT project artifact loaded: %s entities (%s release)",
                _geot_data.get("meta", {}).get("entity_count"),
                _geot_data.get("meta", {}).get("release"),
            )
        except Exception as exc:
            log.warning("GEOT project artifact unavailable: %s", exc)
            _geot_data = {"meta": {}, "entities": {}}
    return _geot_data


def _declare_geot_snapshot(meta: dict[str, Any]) -> None:
    """Record the committed GEOT artifact as a snapshot. ``meta.generated`` is
    the day OpenCheck built it from GEM's release — our clock. The release is
    named only by month ("August 2026"), which is not a date, so no source
    date is claimed (Phases 313/314)."""
    release = meta.get("release")
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("generated")),
        source_as_of=None,
        detail="Global Energy Ownership Tracker artifact"
        + (f" ({release} release)" if release else ""),
    )


def _geot_projects(entity_id: str) -> dict[str, Any] | None:
    """Project-portfolio summary for a GEM entity, or None when not a parent.

    Returns the per-entity record plus the artifact meta (release label and
    attribution) so the frontend can cite the GEOT release it came from.
    """
    data = _get_geot_data()
    rec = data["entities"].get(entity_id)
    if rec is None:
        return None
    return {**rec, "meta": data.get("meta") or {}}


# ---------------------------------------------------------------------------
# Entity status — dissolved / amalgamated / joint venture (August 2026 GEOT)
# ---------------------------------------------------------------------------
#
# The August 2026 GEOT release added corporate-lifecycle columns to the
# entities data: Entity Status (dissolved/amalgamated), Merged Into (the
# successor's GEM entity ID), Joint Venture, and Entity Status Data Source
# URL. The GCS bucket CSVs are still on the July 2026 schema without them, so
# the repo-shipped GEOT artifact (built from the xlsx, successor name and LEI
# pre-resolved) is the primary source; the CSV columns are parsed defensively
# as a fallback so newly flagged entities surface once the bucket catches up.
#
# The xlsx's own spelling of these columns is not fixed: September 2026 kept
# every header and changed the status-URL *format* (see _parse_status_urls),
# so the fallback reads both formats. It is read-both rather than
# read-the-latest because the bucket is three months behind the xlsx and may
# ship either.

_STATUS_COL = "Entity Status"
_MERGED_INTO_COL = "Merged Into"
_JV_COL = "Joint Venture"
_STATUS_URL_COL = "Entity Status Data Source URL"
_ENTITY_STATUSES = ("dissolved", "amalgamated")


def _first_valid_lei(raw: str | None) -> str | None:
    """First valid 20-char LEI in a GEM LEI cell, or None.

    The column also holds "not found" and semicolon-delimited multiples.
    """
    for token in (raw or "").split(";"):
        lei = token.strip().upper()
        if len(lei) == 20 and lei not in ("NOT FOUND", "N/A"):
            return lei
    return None


def _parse_status_urls(raw: str | None) -> list[str]:
    """Parse the Entity Status Data Source URL cell.

    The format has already changed once: August 2026 published stringified
    Python lists ("['https://a', 'https://b']"), September 2026 publishes one
    semicolon-delimited string ("https://a; https://b") — 73 of its 317
    url-bearing rows carry more than one. Both are read, and a multi-URL cell
    is split whichever wrapper it arrives in; the August-only reading turned
    a September cell into a single unopenable string, which is what these
    URLs are published as evidence *for*.

    Kept in step with ``scripts/build_geot_projects.py::_parse_status_urls``
    (the xlsx carrier) — ``test_climatetrace.py`` pins the two equal.
    """
    text = (raw or "").strip()
    if not text:
        return []
    tokens: list[str] = []
    if text.startswith("["):
        try:
            import ast

            parsed = ast.literal_eval(text)
            if isinstance(parsed, (list, tuple)):
                tokens = [str(u) for u in parsed]
        except (ValueError, SyntaxError):
            tokens = []
    if not tokens:
        tokens = [text]

    urls: list[str] = []
    for token in tokens:
        for part in token.split(";"):
            url = part.strip().strip(",").strip()
            if url and url not in urls:
                urls.append(url)
    return urls


def _row_entity_status(gem_row: dict[str, str]) -> dict[str, Any] | None:
    """Corporate-lifecycle record parsed from a GEM entities-CSV row, or None.

    Returns None both for active non-JV entities and for rows from CSVs that
    predate the columns (July 2026 schema and earlier).
    """
    rec: dict[str, Any] = {}
    status = (gem_row.get(_STATUS_COL) or "").strip().lower()
    if status in _ENTITY_STATUSES:
        rec["status"] = status
        # 115 of 117 August-2026 values carry a float-coercion ".0" suffix.
        merged = (gem_row.get(_MERGED_INTO_COL) or "").strip().removesuffix(".0")
        if merged:
            rec["merged_into"] = merged
            # Resolve the successor's name and LEI from the entities index
            # (already built by the time any bundle is assembled).
            _, ent_idx = _get_indexes()
            successor = ent_idx.get(merged)
            if successor:
                name = (successor.get(_ENTITY_NAME_COL) or "").strip()
                if name:
                    rec["merged_into_name"] = name
                lei = _first_valid_lei(successor.get(_LEI_COL))
                if lei:
                    rec["merged_into_lei"] = lei
        urls = _parse_status_urls(gem_row.get(_STATUS_URL_COL))
        if urls:
            rec["urls"] = urls
    # The literal "Unknown" (4 rows in August 2026) is not an assertion.
    if (gem_row.get(_JV_COL) or "").strip().lower() == "true":
        rec["jv"] = True
    return rec or None


def _entity_status(entity_id: str, gem_row: dict[str, str]) -> dict[str, Any] | None:
    """Merged corporate-lifecycle record for a GEM entity, or None.

    The artifact record wins when present (curated release, successor LEI
    pre-resolved); otherwise the CSV row supplies the fields — covering
    entities flagged after the committed GEOT release once the GCS bucket
    ships the new columns.
    """
    artifact = (_get_geot_data().get("entity_status") or {}).get(entity_id)
    if artifact:
        return dict(artifact)
    return _row_entity_status(gem_row)


_MAX_OWNERSHIP_DEPTH = 25  # GEOT's longest observed chain is 17 hops


def _ownership_summary(entity_id: str) -> dict[str, Any]:
    """Summarise GEM ownership reach for an entity.

    Walks the entity→entity ownership graph downwards (breadth-first, cycle
    safe) and counts Climate TRACE assets owned directly and across the whole
    group. Counts are of distinct assets — GEM ownership chains routinely
    overlap, and shares along a chain must never be summed naively.
    """
    rel_children, asset_index = _get_relationship_indexes()

    direct_assets = asset_index.get(entity_id, [])

    # BFS over owned entities.
    seen: set[str] = {entity_id}
    frontier = [entity_id]
    depth = 0
    while frontier and depth < _MAX_OWNERSHIP_DEPTH:
        next_frontier: list[str] = []
        for eid in frontier:
            for child in rel_children.get(eid, []):
                cid = child["entity_id"]
                if cid not in seen:
                    seen.add(cid)
                    next_frontier.append(cid)
        frontier = next_frontier
        depth += 1

    group_asset_ids: set[str] = set()
    by_sector: dict[str, int] = {}
    for eid in seen:
        for asset in asset_index.get(eid, []):
            sid = asset["source_id"]
            if sid in group_asset_ids:
                continue
            group_asset_ids.add(sid)
            sector = asset.get("sector") or "unknown"
            by_sector[sector] = by_sector.get(sector, 0) + 1

    return {
        "direct_asset_count": len({a["source_id"] for a in direct_assets}),
        "group_asset_count": len(group_asset_ids),
        "subsidiary_count": len(seen) - 1,
        "group_assets_by_sector": by_sector,
        "direct_subsidiaries": rel_children.get(entity_id, []),
    }


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class _CtHttpError(Exception):
    """Climate TRACE answered with a non-success status; ``status`` is
    ``"HTTP <code>"``, the shape ``degradation.reason_for_failure`` reads."""

    def __init__(self, status: str) -> None:
        super().__init__(status)
        self.status = status


class ClimateTRACEAdapter(SourceAdapter):
    """GEM + Climate TRACE adapter — ESG category."""

    id = "climatetrace"
    supplies = frozenset({"identity", "shareholders"})

    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name="Global Energy Monitor / Climate TRACE",
            homepage="https://globalenergymonitor.org/",
            description=(
                "Global fossil-fuel asset ownership data (GEM) combined with "
                "satellite-derived emissions estimates (Climate TRACE). "
                "LEI resolution uses the GLEIF-certified GEM Entity ID mapping. "
                "Carries the Global Energy Ownership Tracker's corporate-"
                "lifecycle records (from August 2026): dissolved and amalgamated "
                "entities with their successors, and joint-venture flags. "
                "Enables ESG and climate risk screening by LEI."
            ),
            license="GEM-CC-BY-4.0",
            attribution=(
                "Global Energy Monitor, CC BY 4.0 "
                "(https://globalenergymonitor.org/creative-commons-license). "
                "Climate TRACE, CC BY 4.0. "
                "GLEIF GEM Entity ID-to-LEI mapping, CC BY 4.0."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=settings.allow_live,
            category="esg",
        )

    # ------------------------------------------------------------------
    # Search — Climate TRACE owner name search
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind == SearchKind.PERSON:
            return []

        cache_key = f"{_CACHE_NS}/search/{query.lower().strip()}"
        if not self.info.live_available and not self._cache.has(cache_key):
            return self._stub_search(query)

        try:
            payload = await self._ct_get(
                "/v7/owners",
                params={"name": query},
                cache_key=cache_key,
            )
        except Exception as exc:
            log.warning("Climate TRACE search failed: %s", exc)
            return []

        owners = payload if isinstance(payload, list) else payload.get("owners") or []
        hits: list[SourceHit] = []
        for owner in owners[:10]:
            owner_id = str(owner.get("id") or "")
            name = owner.get("name") or owner_id
            if not owner_id:
                continue
            hits.append(
                SourceHit(
                    source_id=self.id,
                    hit_id=owner_id,
                    kind=SearchKind.ENTITY,
                    name=name,
                    summary=f"GEM/Climate TRACE entity · ID {owner_id}",
                    identifiers={"gem_entity_id": owner_id},
                    raw=owner,
                    is_stub=False,
                )
            )
        return hits

    # ------------------------------------------------------------------
    # Fetch by GEM entity ID
    # ------------------------------------------------------------------

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        entity_id = hit_id.strip()
        cache_key = f"{_CACHE_NS}/fetch/{entity_id}"
        if not self.info.live_available and not self._cache.has(cache_key):
            return {"source_id": self.id, "entity_id": entity_id, "is_stub": True}

        return await self._fetch_entity_data(entity_id, cache_key)

    # ------------------------------------------------------------------
    # LEI-based lookup (called by /lookup endpoint)
    # ------------------------------------------------------------------

    async def fetch_by_lei(self, lei: str) -> dict[str, Any] | None:
        """Map a LEI to a GEM entity ID, then fetch full emissions data.

        Returns ``None`` if the LEI is not present in the GEM ownership index.
        """
        lei_norm = lei.strip().upper()
        # The first call may download + parse the GEM CSVs (several MB) —
        # run off the event loop so a cold start doesn't block other requests.
        lei_idx, ent_idx = await asyncio.to_thread(_get_indexes)
        await asyncio.to_thread(_get_relationship_indexes)
        await asyncio.to_thread(_get_geot_data)
        entity_id = lei_idx.get(lei_norm)
        if not entity_id:
            return None

        cache_key = f"{_CACHE_NS}/by_lei/{lei_norm}"
        if not self.info.live_available and not self._cache.has(cache_key):
            # Return a stub with just the GEM CSV row — no live emissions.
            row = ent_idx.get(entity_id) or {}
            return _stub_bundle(entity_id, row, lei_norm)

        return await self._fetch_entity_data(entity_id, cache_key)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _fetch_entity_data(
        self, entity_id: str, cache_key: str
    ) -> dict[str, Any]:
        """Fetch full GEM + Climate TRACE data for a GEM entity ID."""
        _, ent_idx = await asyncio.to_thread(_get_indexes)
        await asyncio.to_thread(_get_relationship_indexes)
        geot = await asyncio.to_thread(_get_geot_data)
        gem_row = ent_idx.get(entity_id) or {}
        # Phase 313: every statement this bundle maps comes from GEM's CSVs
        # (and, for project counts and lifecycle, the committed GEOT
        # artifact) — say how old they are rather than letting the Climate
        # TRACE emissions call below stand in for them.
        release = await asyncio.to_thread(gem_release)
        _declare_gem_snapshot(release)
        if entity_id in (geot.get("entities") or {}) or entity_id in (
            geot.get("entity_status") or {}
        ):
            _declare_geot_snapshot(geot.get("meta") or {})

        # Aggregate emissions (2024, CO2e 100-year GWP)
        emissions_payload: dict[str, Any] = {}
        assets_payload: list[dict[str, Any]] = []
        #: The Climate TRACE reads that did not answer, with why. GEM's rows
        #: still make the card; the missing part is said, and the bundle is
        #: not cached (the Phase 262 rule) — before the failure-path audit a
        #: 503 read as "no emissions" and was kept.
        unread: list[tuple[str, str]] = []

        try:
            emissions_payload = await self._ct_get(
                "/v7/sources/emissions",
                params={
                    "ownerIds": entity_id,
                    "year": "2024",
                    "gas": "co2e_100yr",
                },
                cache_key=f"{cache_key}/emissions",
            )
        except Exception as exc:  # noqa: BLE001 — a failed read is a degradation
            log.warning("Climate TRACE emissions fetch failed for %s: %s", entity_id, exc)
            unread.append(("emissions", type(exc).__name__ if not isinstance(exc, _CtHttpError) else exc.status))

        try:
            assets_raw = await self._ct_get(
                "/v7/sources",
                params={"ownerIds": entity_id},
                cache_key=f"{cache_key}/assets",
            )
            assets_payload = (
                assets_raw if isinstance(assets_raw, list)
                else assets_raw.get("sources") or []
            )
        except Exception as exc:  # noqa: BLE001 — a failed read is a degradation
            log.warning("Climate TRACE sources fetch failed for %s: %s", entity_id, exc)
            unread.append(("assets", type(exc).__name__ if not isinstance(exc, _CtHttpError) else exc.status))

        bundle = {
            "source_id": self.id,
            "entity_id": entity_id,
            "entity_name": gem_row.get(_ENTITY_NAME_COL) or entity_id,
            "lei": (gem_row.get(_LEI_COL) or "").strip(),
            "gem_row": gem_row,
            "emissions": _parse_emissions(emissions_payload),
            "assets": assets_payload,
            "parents": _parse_parents(gem_row),
            "owners": _parse_owners(entity_id),
            "ownership": _ownership_summary(entity_id),
            "projects": _geot_projects(entity_id),
            "entity_status": _entity_status(entity_id, gem_row),
            # Phase 313: GEM's release date — the statements' statementDate.
            "gem_release": (release or {}).get("release_date"),
            "is_stub": False,
        }
        if unread:
            parts = " and ".join(
                "asset-level emissions" if part == "emissions" else "emitting assets"
                for part, _ in unread
            )
            degradation.record(
                self.id,
                f"Climate TRACE did not answer for the {parts}, so they are not shown; "
                "the ownership from GEM's files is. This is not a confirmation that "
                "the company has no emissions or assets on Climate TRACE.",
                check=degradation.CHECK_SOURCE_READ,
                reason=degradation.reason_for_failure(unread[0][1]),
            )
            bundle["climate_trace_unread"] = [part for part, _ in unread]
            return bundle
        self._cache.put(cache_key, bundle)
        return bundle

    async def _ct_get(
        self,
        path: str,
        params: dict[str, str],
        cache_key: str,
    ) -> Any:
        """GET from the Climate TRACE API with caching."""
        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            return cached[0]

        url = _CT_API + path
        async with build_client() as client:
            response = await client.get(url, params=params)
            if not response.is_success:
                log.warning(
                    "Climate TRACE API %s returned %s", url, response.status_code
                )
                raise _CtHttpError(f"HTTP {response.status_code}")
            payload = response.json()

        self._cache.put(cache_key, payload)
        return payload

    def _stub_search(self, query: str) -> list[SourceHit]:
        return [
            SourceHit(
                source_id=self.id,
                hit_id="E0",
                kind=SearchKind.ENTITY,
                name=f"{query} (stub)",
                summary=(
                    "Stub GEM/Climate TRACE result — set OPENCHECK_ALLOW_LIVE=true "
                    "to query live data."
                ),
                identifiers={"gem_entity_id": "E0"},
                raw={},
                is_stub=True,
            )
        ]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _parse_emissions(payload: Any) -> dict[str, Any]:
    """Normalise the Climate TRACE v7 emissions response to a flat summary.

    Climate TRACE API v7 ``/v7/sources/emissions`` response shape::

        {
            "totals": {
                "summaries": [{"gas": "co2e_100yr", "emissionsQuantity": 345183438.27, ...}],
                ...
            },
            "sectors": {
                "summaries": [{"sector": "fossil-fuel-operations", "gas": "co2e_100yr",
                               "emissionsQuantity": 333224762.65, ...}],
                ...
            },
            ...
        }

    Falls back to the older flat-list shape (``emissions_quantity`` / ``co2e_100yr``
    fields per row) in case of cached pre-v7 responses.
    """
    total_co2e: float = 0.0
    by_sector: dict[str, float] = {}

    if isinstance(payload, dict) and "totals" in payload:
        # ── v7 structured response ──────────────────────────────────────────
        totals = payload.get("totals") or {}
        for summary in totals.get("summaries") or []:
            if summary.get("gas") == "co2e_100yr":
                try:
                    total_co2e = float(summary.get("emissionsQuantity") or 0)
                except (TypeError, ValueError):
                    pass
                break

        sectors = payload.get("sectors") or {}
        for sec in sectors.get("summaries") or []:
            if sec.get("gas") != "co2e_100yr":
                continue
            sector_name = sec.get("sector") or "unknown"
            try:
                value = float(sec.get("emissionsQuantity") or 0)
            except (TypeError, ValueError):
                value = 0.0
            by_sector[sector_name] = by_sector.get(sector_name, 0.0) + value

    else:
        # ── legacy / flat-list fallback ─────────────────────────────────────
        rows: list[dict[str, Any]] = []
        if isinstance(payload, list):
            rows = payload
        elif isinstance(payload, dict):
            rows = payload.get("emissions") or payload.get("sources") or []

        for row in rows:
            value_raw = (
                row.get("emissions_quantity")
                or row.get("emissionsQuantity")
                or row.get("co2e_100yr")
                or row.get("emissions")
                or 0
            )
            try:
                value = float(value_raw)
            except (TypeError, ValueError):
                value = 0.0

            total_co2e += value
            sector = row.get("sector") or row.get("subsector") or "unknown"
            by_sector[sector] = by_sector.get(sector, 0.0) + value

    return {
        "total_co2e_tonnes": total_co2e,
        "unit": "tonnes CO2e (GWP100)",
        "year": 2024,
        "by_sector": by_sector,
    }


# GEM appends the ownership share in square brackets to both the parent ID
# and parent name columns, e.g. "E100000000817 [55.0%]" / "Vivant Corp [55.0%]".
# ~12,000 of ~13,600 populated rows carry the suffix (May 2026 release).
_PARENT_SHARE_RE = re.compile(r"\s*\[\s*([\d.]+)\s*%?\s*\]\s*$")


def _split_parent_token(token: str) -> tuple[str, float | None]:
    """Split "E100000000817 [55.0%]" into ("E100000000817", 55.0)."""
    token = token.strip()
    m = _PARENT_SHARE_RE.search(token)
    if not m:
        return token, None
    try:
        share: float | None = float(m.group(1))
    except ValueError:
        share = None
    return token[: m.start()].strip(), share


def _parent_gem_row(entity_id: str) -> dict[str, str] | None:
    """The parent's own row from the GEM entities CSV, or None.

    Deliberately reads the already-built module index instead of calling
    ``_get_indexes()``: this is a pure parser and must not trigger a data
    download as a side effect. Every caller runs after the subject lookup has
    built the index, so in practice the row is there; when it is not, the
    caller records "no row" rather than guessing at the parent's type.
    """
    if _entity_index is None:
        return None
    return _entity_index.get(entity_id)


def _parse_parents(gem_row: dict[str, str]) -> list[dict[str, Any]]:
    """Extract parent entities declared in the GEM CSV row.

    Each parent dict has ``entity_id``, ``name``, ``share`` (float percentage,
    or None when GEM doesn't publish one), ``share_imputed`` (True when GEM
    marks that figure as its own estimate, else None — see
    ``_share_imputed``), ``entity_type`` and ``country``.
    The share suffix that GEM embeds in both columns ("… [55.0%]") is stripped
    from the values.

    ``entity_type`` and ``country`` come from the *parent's own row* in the
    entities CSV, not from the subject's row, which carries only the parent's
    ID, name and share. GEM types entities in BODS vocabulary ("state",
    "state body", "legal entity", …); carrying it raw here lets the mapper
    type the parent's entity statement instead of falling back to
    ``unknownEntity`` — which is what the BODS *representing state-owned
    enterprises* requirement needs, since an SOE is only recognisable as one
    when the state above it is typed ``state`` / ``stateBody``. Both are None
    when the parent has no row of its own.
    """
    subject_id = (gem_row.get(_ENTITY_ID_COL) or "").strip()
    parent_ids_raw = (gem_row.get(_PARENT_IDS_COL) or "").strip()
    parent_names_raw = (gem_row.get(_PARENT_NAMES_COL) or "").strip()

    if not parent_ids_raw:
        return []

    ids = [p for p in (t.strip() for t in parent_ids_raw.split(";")) if p]
    names = [p for p in (t.strip() for t in parent_names_raw.split(";")) if p]

    parents = []
    for i, raw_id in enumerate(ids):
        pid, share = _split_parent_token(raw_id)
        if not pid:
            continue
        if i < len(names):
            pname, name_share = _split_parent_token(names[i])
            if share is None:
                share = name_share
        else:
            pname = pid
        entity_type, country = _owner_type_and_country(_parent_gem_row(pid) or {})
        parents.append(
            {
                "entity_id": pid,
                "name": pname or pid,
                "share": share,
                # The entities CSV has no flag of its own for this column.
                "share_imputed": _share_imputed(subject_id, pid, share, None),
                "entity_type": entity_type,
                "country": country,
            }
        )
    return parents


def _owner_type_and_country(owner_row: dict[str, str]) -> tuple[str | None, str | None]:
    """The raw GEM ``Entity Type`` and country from an entity's own row."""
    entity_type = (owner_row.get("Entity Type") or "").strip().lower() or None
    country = (
        owner_row.get(_COUNTRY_COL) or owner_row.get("Registration Country") or ""
    ).strip() or None
    return entity_type, country


def _parse_owners(entity_id: str) -> list[dict[str, Any]]:
    """The subject's **direct** owners, from GEM's relationships CSV.

    Same shape as ``_parse_parents`` — ``entity_id``, ``name``, ``share``,
    ``entity_type``, ``country`` — plus ``source_urls``, GEM's citation for
    the holding. Type and country come from the *owner's own* entities-CSV
    row, exactly as for a parent, so a government owner arrives as ``state``.

    Reads the already-built module indexes and never loads them: like
    ``_parent_gem_row``, this is a parser and must not trigger a data download
    as a side effect. Every caller has built the indexes first; when they are
    absent the answer is "no owners known", not a fetch.
    """
    if _rel_owners is None:
        return []
    owners: list[dict[str, Any]] = []
    seen: set[str] = set()
    for edge in _rel_owners.get(entity_id, []):
        oid = edge.get("entity_id") or ""
        if not oid or oid in seen:
            # A repeated subject→owner row would map to two relationship
            # statements under one statementId. None in the July 2026 release;
            # the first row wins if one appears.
            continue
        seen.add(oid)
        owner_row = _parent_gem_row(oid) or {}
        entity_type, country = _owner_type_and_country(owner_row)
        owners.append(
            {
                "entity_id": oid,
                # The owner's own Full Name first: the relationships CSV
                # abbreviates ("Mahanada Suppliers" for "Mahanada Suppliers Pvt
                # Ltd"), and the statementId is shared with the statement the
                # owner gets when it is looked up itself, so a merged graph
                # should see one name for one node.
                "name": (owner_row.get(_ENTITY_NAME_COL) or "").strip()
                or edge.get("name")
                or oid,
                "share": edge.get("percent"),
                "share_imputed": _share_imputed(
                    entity_id, oid, edge.get("percent"), edge.get("share_imputed")
                ),
                "entity_type": entity_type,
                "country": country,
                "source_urls": list(edge.get("source_urls") or []),
            }
        )
    return owners


def _stub_bundle(
    entity_id: str,
    gem_row: dict[str, str],
    lei: str,
) -> dict[str, Any]:
    """Return a partial bundle from GEM CSV data alone (no live API call)."""
    return {
        "source_id": "climatetrace",
        "entity_id": entity_id,
        "entity_name": gem_row.get(_ENTITY_NAME_COL) or entity_id,
        "lei": lei,
        "gem_row": gem_row,
        "emissions": {},
        "assets": [],
        "parents": _parse_parents(gem_row),
        "owners": _parse_owners(entity_id),
        "ownership": _ownership_summary(entity_id),
        "projects": _geot_projects(entity_id),
        "entity_status": _entity_status(entity_id, gem_row),
        "is_stub": True,
    }


# ---------------------------------------------------------------------------
# Phase 185 — GEM's directly owned entities, for the Subsidiaries tab
# ---------------------------------------------------------------------------


def _gem_to_lei(lei_idx: dict[str, str]) -> dict[str, str]:
    """Invert the LEI → GEM index. GEM stores several LEIs in one cell for
    some entities; the first in index order wins, which after the GLEIF
    certified overlay is the certified one where there is one."""
    out: dict[str, str] = {}
    for lei, gem_id in lei_idx.items():
        out.setdefault(gem_id, lei)
    return out


def gem_direct_subsidiaries(lei: str | None) -> dict[str, Any] | None:
    """The entities GEM records the subject as directly owning, with an LEI on
    every row the GEM↔LEI index can resolve.

    Returns ``None`` when the LEI is not in the GEM ownership index (the
    subject is not a GEM entity — not a finding that it owns nothing), and
    ``{"available": False}`` when the GEM data is not on disk at all.
    Synchronous and possibly slow on first call (it may download the CSVs);
    callers run it in a thread.
    """
    key = (lei or "").strip().upper()
    lei_idx, ent_idx = _get_indexes()
    if not ent_idx:
        return {"available": False, "rows": []}
    entity_id = lei_idx.get(key)
    if not entity_id:
        return None
    rel_children, _ = _get_relationship_indexes()
    gem_to_lei = _gem_to_lei(lei_idx)
    rows: list[dict[str, Any]] = []
    for child in rel_children.get(entity_id, []):
        cid = child.get("entity_id") or ""
        child_row = ent_idx.get(cid) or {}
        child_lei = gem_to_lei.get(cid) or _first_valid_lei(child_row.get(_LEI_COL))
        rows.append(
            {
                "gem_id": cid,
                "name": child.get("name") or (child_row.get(_ENTITY_NAME_COL) or "").strip() or cid,
                # GEM writes 0 for "size not known": no stated share.
                "percent": child.get("percent") or None,
                "lei": child_lei,
                "country": (child_row.get(_COUNTRY_COL) or "").strip() or None,
            }
        )
    rows.sort(key=lambda r: (-(r["percent"] or 0.0), r["name"].casefold()))
    return {
        "available": True,
        "gem_id": entity_id,
        "name": (ent_idx.get(entity_id, {}).get(_ENTITY_NAME_COL) or "").strip(),
        "rows": rows,
    }
