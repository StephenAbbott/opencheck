"""opensanctions_cache — where OpenSanctions and EveryPolitician answers are
kept, how long each is trusted, and how the bulk deltas expire them.

The OpenSanctions bulk-files ticket (29 Nov 2026). Three things that will be
re-derived otherwise:

* **The cache used to be wiped several times a day.** Both adapters wrote to
  ``Cache()`` under the data root, which is ephemeral on Render, so every
  deploy threw away every answer and the next lookups asked OpenSanctions
  again. The advertised "7-day" cache was in practice hours. With
  ``OPENCHECK_OPENSANCTIONS_CACHE_DIR`` set (``render.yaml``: the persistent
  disk, the KvK arrangement) answers survive deploys.
* **A cache that survives deploys must be shorter, not longer** (Stephen:
  "hours is better than 7 days"). A search or ``/match`` answer says *which*
  records a name hits, and nothing tells OpenCheck when that changes, so it
  is trusted for :func:`search_max_age_days` (a day by default). An
  ``/entities/{id}`` read is different: the bulk deltas name every record
  that changed, so while the daily-changes worker is reading them
  (:func:`invalidation_current`) a cached record is deleted the version its
  record changes and is otherwise kept for :data:`ENTITY_MAX_AGE_DAYS`. When
  the worker is not keeping up the record falls back to
  :data:`ENTITY_MAX_AGE_UNWATCHED_DAYS`.
* **What a delta expires**: each changed record's own entry, and every cached
  record that names a changed record in a property value — an
  ``/entities`` answer nests the sanctions, positions and ownership edges
  that point at it, so a new ``Sanction`` entity changes the company record
  that holds it. Ids are matched by string, without FollowTheMoney's schema
  (the ``ftm`` extra is optional): a value that is not a cached record's id
  costs a ``stat`` and nothing else.

A baseline (the first run, or a gap the deltas cannot cover) cannot say what
changed, so it deletes every cached entity record and starts the watch again.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from .cache import Cache

log = logging.getLogger(__name__)

#: The namespaces the two adapters write under.
NAMESPACES = ("opensanctions", "everypolitician")

#: How long a cached entity record is kept while the deltas expire it.
ENTITY_MAX_AGE_DAYS = 30.0
#: …and when they are not being read (no worker, or it has fallen behind).
ENTITY_MAX_AGE_UNWATCHED_DAYS = 7.0
#: The worker reads every 3 hours; a watch older than this is not current.
INVALIDATION_STALE_AFTER_S = 12 * 3600
#: Files older than this are deleted at boot, whatever they are.
PRUNE_AFTER_DAYS = 31.0

_MARKER = "opensanctions-invalidation.json"

_store: Cache | None = None
_store_dir: str | None = None


def _setting_dir() -> str | None:
    from .config import get_settings

    directory = get_settings().opensanctions_cache_dir
    return directory if isinstance(directory, str) and directory else None


def cache() -> Cache:
    """The cache both adapters read and write, on the persistent disk where
    one is configured. Resolved on every use, like ``Cache``'s own root, so a
    test's environment reaches the long-lived adapter instances."""
    global _store, _store_dir
    directory = _setting_dir()
    if _store is None or _store_dir != directory:
        _store = Cache(Path(directory)) if directory else Cache()
        _store_dir = directory
    return _store


def _live_root() -> Path:
    return cache()._live()  # noqa: SLF001 — same package, same layout


def _marker_path() -> Path:
    return cache()._root() / _MARKER  # noqa: SLF001


def search_max_age_days() -> float:
    from .config import get_settings

    hours = float(get_settings().opensanctions_search_max_age_hours or 24.0)
    return max(hours, 0.0) / 24.0


def slug(text: str) -> str:
    """The adapters' cache-key slug for an entity id."""
    return hashlib.sha256(text.lower().strip().encode("utf-8")).hexdigest()[:16]


def entity_key(namespace: str, entity_id: str) -> str:
    return f"{namespace}/entity/{slug(entity_id)}"


# ---------------------------------------------------------------------------
# The watch marker
# ---------------------------------------------------------------------------


def _read_marker() -> dict[str, Any] | None:
    try:
        data = json.loads(_marker_path().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _write_marker(data: dict[str, Any]) -> None:
    path = _marker_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
        tmp.replace(path)
    except OSError as exc:
        log.warning("opensanctions cache: could not write the watch marker (%s)", exc)


def watching() -> bool:
    """Whether a delta watch has been started on this cache."""
    return _read_marker() is not None


def invalidation_current(now: float | None = None) -> bool:
    """Whether the deltas have been read up to date recently enough for a
    cached entity record to be trusted for :data:`ENTITY_MAX_AGE_DAYS`."""
    marker = _read_marker()
    if not marker:
        return False
    try:
        at = float(marker.get("current_at") or 0)
    except (TypeError, ValueError):
        return False
    return ((now if now is not None else time.time()) - at) <= INVALIDATION_STALE_AFTER_S


def entity_max_age_days() -> float:
    return ENTITY_MAX_AGE_DAYS if invalidation_current() else ENTITY_MAX_AGE_UNWATCHED_DAYS


def restart_watch(version: str) -> int:
    """A baseline: nothing says what changed before ``version``, so every
    cached entity record goes and the watch starts from it."""
    removed = 0
    for ns in NAMESPACES:
        folder = _live_root() / ns / "entity"
        if not folder.is_dir():
            continue
        for path in folder.glob("*.json"):
            try:
                path.unlink()
                removed += 1
            except OSError:
                pass
    _write_marker({"since_version": version, "version": version, "current_at": None, "removed": 0})
    return removed


def mark_read(version: str) -> None:
    """The deltas have been applied up to ``version``."""
    marker = _read_marker() or {"since_version": version}
    marker["version"] = version
    _write_marker(marker)


def mark_current() -> None:
    """A tick read every version published — the watch is up to date. A
    store that never took a baseline is not watched, so nothing is marked."""
    marker = _read_marker()
    if not marker:
        return
    marker["current_at"] = time.time()
    _write_marker(marker)


def referenced_ids(entity: dict[str, Any]) -> set[str]:
    """Every string in an FtM entity's properties that could be an entity id
    (no whitespace, not too long). Over-collecting is harmless: a value that
    is not a cached record's id is a ``stat`` that finds nothing."""
    out: set[str] = set()

    def walk(value: Any) -> None:
        if isinstance(value, str):
            if 0 < len(value) <= 200 and not any(c.isspace() for c in value):
                out.add(value)
        elif isinstance(value, list):
            for v in value:
                walk(v)
        elif isinstance(value, dict):  # a nested entity
            if value.get("id"):
                walk(str(value["id"]))
            for nested in (value.get("properties") or {}).values():
                walk(nested)

    for values in (entity.get("properties") or {}).values():
        walk(values)
    return out


def invalidate(ids: Iterable[str]) -> int:
    """Delete the cached entity record of every id in ``ids``. Returns how
    many entries went."""
    root = _live_root()
    removed = 0
    for entity_id in set(ids):
        for ns in NAMESPACES:
            path = root / f"{entity_key(ns, entity_id)}.json"
            try:
                path.unlink()
                removed += 1
            except FileNotFoundError:
                continue
            except OSError:
                continue
    if removed:
        marker = _read_marker()
        if marker is not None:
            marker["removed"] = int(marker.get("removed") or 0) + removed
            _write_marker(marker)
    return removed


def prune(max_age_days: float = PRUNE_AFTER_DAYS, now: float | None = None) -> int:
    """Delete every cached file older than ``max_age_days`` (by mtime): none
    of them would be served, and the persistent disk is shared."""
    cutoff = (now if now is not None else time.time()) - max_age_days * 86400
    removed = 0
    for ns in NAMESPACES:
        base = _live_root() / ns
        if not base.is_dir():
            continue
        for path in base.rglob("*.json"):
            try:
                if path.stat().st_mtime < cutoff:
                    path.unlink()
                    removed += 1
            except OSError:
                continue
    return removed


def status() -> dict[str, Any]:
    """The cache half of ``/signalstats`` → ``opensanctions``."""
    marker = _read_marker() or {}
    current_at = marker.get("current_at")
    return {
        "persistent": _setting_dir() is not None,
        "search_max_age_hours": round(search_max_age_days() * 24, 2),
        "entity_max_age_days": entity_max_age_days(),
        "invalidation_current": invalidation_current(),
        "invalidation_version": marker.get("version"),
        "invalidation_current_at": (
            time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(float(current_at)))
            if current_at
            else None
        ),
        "invalidated_entries": int(marker.get("removed") or 0),
    }


def reset_for_tests() -> None:
    global _store, _store_dir
    _store = None
    _store_dir = None
