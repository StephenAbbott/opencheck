"""opensanctionsstats — where OpenCheck's OpenSanctions requests go.

The OpenSanctions bulk-files ticket (29 Nov 2026). OpenCheck's public-interest
API grant is 200,000 requests a month, and on 11 Nov 2026 it ran out. The usage
log OpenSanctions sent (31 Aug – 11 Nov) shows the endpoints and the days, but
not who asked: ~6,000–9,000 requests a day, flat across the hours, 78%
``/search/default``, 21% ``/search/peps``. Nothing in OpenCheck counted them.

Counted, per UTC **day**, **route** (which OpenCheck surface asked — the
``gleifstats`` route names), **purpose** (which part of the work: the subject
screen, a related party, a PEP role read…) and **endpoint**:

* ``sent`` — an HTTP request that left for ``api.opensanctions.org``;
* ``queries`` — what OpenSanctions meters: one per ``/search`` request, one per
  query in a ``/match`` batch;
* ``answered`` / ``http_429`` / ``http_4xx`` / ``http_5xx`` / ``unreachable``
  — how a sent request ended (``http_4xx`` is any other 4xx: an exhausted grant
  answers one of these or a 429);
* ``cache_hit`` — answered from OpenCheck's cache, nothing sent;
* ``local`` — answered from the bulk-file table (the LEI subject screen),
  nothing sent.

Same contract as ``/signalstats``, where it is served as the ``opensanctions``
section: public, aggregate only, closed vocabularies — no name, LEI or query
can reach a counter. Unlike the GLEIF counter it **survives deploys**: with
``OPENCHECK_OPENSANCTIONS_STATS_DB_FILE`` set (``render.yaml`` puts it on the
persistent disk) every count is written through to a small SQLite file, the
``consistencystats`` arrangement, because OpenCheck deploys several times a
day and the question is a monthly one. Unset, or an unwritable path, keeps the
counts in-process and never touches the request.
"""

from __future__ import annotations

import contextvars
import logging
import sqlite3
import threading
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from . import sqlite_schema

log = logging.getLogger(__name__)

#: Which part of OpenCheck's work asked. ``other`` = not scoped.
PURPOSES = frozenset(
    {
        "subject_screen",  # the lookup's own LEI screen
        "entity_read",  # /entities/{id}: deepen, the Data drawer, counts
        "related_entity",  # cross_check, a related company by name
        "related_person",  # cross_check, related people (batched /match)
        "related_politician",  # EveryPolitician, a related person by name
        "subject_name",  # a register-anchored lookup's own name
        "pep_role",  # pep_merge reading a PEP's positions
        "debarment",  # debarment reading a ban's terms
        "sanction_dates",  # sanction_dates reading a listing's dates
        "search",  # the /search route and opencheck_search
        "person_check",  # /person-check and BackgroundCheck
        "other",
    }
)

ENDPOINTS = frozenset({"search_default", "search_peps", "match_default", "entities", "other"})

OUTCOMES = (
    "sent",
    "queries",
    "answered",
    "http_429",
    "http_4xx",
    "http_5xx",
    "unreachable",
    "cache_hit",
    "local",
)
_OUTCOME_SET = frozenset(OUTCOMES)

#: Days of per-day counts served (and kept in the file).
KEEP_DAYS = 62

_purpose: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "opencheck_opensanctions_purpose", default=None
)


@contextmanager
def purpose(name: str) -> Iterator[None]:
    """Attribute OpenSanctions requests inside the block to ``name``. An
    outer scope wins over an inner one, so the lookup's subject screen keeps
    its name through the adapter's own default."""
    if _purpose.get() is not None:
        yield
        return
    token = _purpose.set(name if name in PURPOSES else "other")
    try:
        yield
    finally:
        _purpose.reset(token)


def current_purpose(default: str = "other") -> str:
    return _purpose.get() or (default if default in PURPOSES else "other")


def outcome_for_status(status: int) -> str:
    if 200 <= status < 300:
        return "answered"
    if status == 429:
        return "http_429"
    if 400 <= status < 500:
        return "http_4xx"
    return "http_5xx"


# ---------------------------------------------------------------------------
# State and persistence
# ---------------------------------------------------------------------------

_SCHEMA = """
CREATE TABLE IF NOT EXISTS counts (
    day TEXT NOT NULL,
    route TEXT NOT NULL,
    purpose TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    outcome TEXT NOT NULL,
    n INTEGER NOT NULL,
    PRIMARY KEY (day, route, purpose, endpoint, outcome)
);
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT
)
"""

_PREFILTER_SCHEMA = """
CREATE TABLE IF NOT EXISTS prefilter (
    day TEXT NOT NULL,
    purpose TEXT NOT NULL,
    rule TEXT NOT NULL,
    outcome TEXT NOT NULL,
    n INTEGER NOT NULL,
    PRIMARY KEY (day, purpose, rule, outcome)
)
"""

MIGRATIONS: tuple[sqlite_schema.Migration, ...] = (
    sqlite_schema.Migration(1, "the OpenSanctions request counter", sqlite_schema.statements(_SCHEMA)),
    sqlite_schema.Migration(
        2, "the name prefilter's shadow counts", sqlite_schema.statements(_PREFILTER_SCHEMA)
    ),
)

#: The purposes a name prefilter would apply to — the per-name screens.
PREFILTER_PURPOSES = frozenset({"related_entity", "related_person", "related_politician", "subject_name"})

_Key = tuple[str, str, str, str, str]
_PKey = tuple[str, str, str, str]


class _State:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.started = time.time()
        self.counts: Counter[_Key] = Counter()
        self.prefilter: Counter[_PKey] = Counter()
        self.path: Path | None = None
        self.boots = 1
        self.last_refused_at: float | None = None
        self.last_refused_outcome: str | None = None


_state = _State()


def reset() -> None:
    """Clear the counters and detach any file. Tests only."""
    global _state
    _state = _State()


def _conn(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=5.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def _day(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(), UTC).strftime("%Y-%m-%d")


def configure(path: str | Path | None) -> bool:
    """Attach the counters to ``path`` (create or load it). Called once at
    boot. A path that cannot be used leaves the counters in-process."""
    if not path:
        with _state.lock:
            _state.path = None
        return False
    p = Path(path)
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        conn = _conn(p)
        try:
            sqlite_schema.migrate(conn, p, MIGRATIONS)
            cutoff = _day(time.time() - KEEP_DAYS * 86400)
            conn.execute("DELETE FROM counts WHERE day < ?", (cutoff,))
            conn.execute("DELETE FROM prefilter WHERE day < ?", (cutoff,))
            prows = conn.execute("SELECT day, purpose, rule, outcome, n FROM prefilter").fetchall()
            meta = {k: v for k, v in conn.execute("SELECT key, value FROM meta")}
            rows = conn.execute(
                "SELECT day, route, purpose, endpoint, outcome, n FROM counts"
            ).fetchall()
            with _state.lock:
                _state.path = p
                _state.started = float(meta.get("started", "0") or 0) or time.time()
                _state.boots = int(meta.get("boots", "0")) + 1
                _state.counts = Counter({(d, r, pu, e, o): int(n) for d, r, pu, e, o, n in rows})
                _state.prefilter = Counter({(d, pu, ru, o): int(n) for d, pu, ru, o, n in prows})
                _state.last_refused_at = float(meta["last_refused_at"]) if meta.get("last_refused_at") else None
                _state.last_refused_outcome = meta.get("last_refused_outcome")
                conn.executemany(
                    "INSERT INTO meta (key, value) VALUES (?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    [("started", repr(_state.started)), ("boots", str(_state.boots))],
                )
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001 — instrumentation never breaks a boot
        log.warning("opensanctionsstats: %s is not usable (%s); counters stay in-process", p, exc)
        with _state.lock:
            _state.path = None
        return False
    return True


def _write_through(changed: list[_Key], refused: bool) -> None:
    """Caller holds the lock."""
    path = _state.path
    if path is None:
        return
    try:
        conn = _conn(path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.executemany(
                "INSERT INTO counts (day, route, purpose, endpoint, outcome, n) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(day, route, purpose, endpoint, outcome) DO UPDATE SET n = excluded.n",
                [(*k, _state.counts[k]) for k in changed],
            )
            if refused:
                conn.executemany(
                    "INSERT INTO meta (key, value) VALUES (?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    [
                        ("last_refused_at", repr(_state.last_refused_at)),
                        ("last_refused_outcome", _state.last_refused_outcome),
                    ],
                )
            conn.execute("COMMIT")
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        log.warning("opensanctionsstats: write to %s failed (%s); counting in-process", path, exc)
        _state.path = None


def record(
    endpoint: str,
    outcome: str,
    *,
    queries: int = 0,
    purpose_default: str = "other",
) -> None:
    """Count one OpenSanctions answer. ``outcome`` is one of :data:`OUTCOMES`
    other than ``sent``/``queries``; a sent request (``answered`` or a
    failure) also counts ``sent`` and ``queries``. Never raises."""
    try:
        from .gleifstats import ROUTES, current_route

        if outcome not in _OUTCOME_SET or outcome in ("sent", "queries"):
            return
        route = current_route()
        route = route if route in ROUTES else "other"
        pu = current_purpose(purpose_default)
        ep = endpoint if endpoint in ENDPOINTS else "other"
        day = _day()
        increments: Counter[_Key] = Counter({(day, route, pu, ep, outcome): 1})
        refused = False
        if outcome not in ("cache_hit", "local"):
            increments[(day, route, pu, ep, "sent")] += 1
            if queries:
                increments[(day, route, pu, ep, "queries")] += int(queries)
            refused = outcome in ("http_429", "http_4xx")
        with _state.lock:
            _state.counts.update(increments)
            if refused:
                _state.last_refused_at = time.time()
                _state.last_refused_outcome = outcome
            _write_through(list(increments), refused)
    except Exception as exc:  # noqa: BLE001 — instrumentation never breaks a call
        log.debug("opensanctionsstats.record failed: %s", exc)


def record_failure(endpoint: str, exc: BaseException, *, queries: int = 0, purpose_default: str = "other") -> None:
    """Count a request that left and did not come back as a 2xx."""
    import httpx

    if isinstance(exc, httpx.HTTPStatusError):
        outcome = outcome_for_status(exc.response.status_code)
    else:
        outcome = "unreachable"
    record(endpoint, outcome, queries=queries, purpose_default=purpose_default)


def record_prefilter(
    purpose: str, verdicts: dict[str, bool], *, hit: bool, signal: bool, same_name: bool
) -> None:
    """Count one shadow check of the name prefilter
    (``opensanctions_prefilter``): the API answered a name screened for
    ``purpose``; ``verdicts`` says which rules would have skipped it; ``hit``
    / ``signal`` whether the answer held a candidate / a gated match, and ``same_name``
    whether one of those matches is not a different name. Never
    raises; closed vocabularies only."""
    try:
        from .opensanctions_prefilter import RULES

        if purpose not in PREFILTER_PURPOSES:
            return
        day = _day()
        increments: Counter[_PKey] = Counter()
        for rule in RULES:
            if rule not in verdicts:
                continue
            increments[(day, purpose, rule, "screened")] += 1
            if verdicts[rule]:
                increments[(day, purpose, rule, "would_skip")] += 1
                if hit:
                    increments[(day, purpose, rule, "missed_hit")] += 1
                if signal:
                    increments[(day, purpose, rule, "missed_signal")] += 1
                if signal and same_name:
                    increments[(day, purpose, rule, "missed_same_name")] += 1
        if not increments:
            return
        with _state.lock:
            _state.prefilter.update(increments)
            path = _state.path
            if path is None:
                return
            try:
                conn = _conn(path)
                try:
                    conn.executemany(
                        "INSERT INTO prefilter (day, purpose, rule, outcome, n) VALUES (?,?,?,?,?) "
                        "ON CONFLICT(day, purpose, rule, outcome) DO UPDATE SET n = excluded.n",
                        [(*k, _state.prefilter[k]) for k in increments],
                    )
                finally:
                    conn.close()
            except Exception as exc:  # noqa: BLE001
                log.warning("opensanctionsstats: prefilter write to %s failed (%s)", path, exc)
                _state.path = None
    except Exception as exc:  # noqa: BLE001
        log.debug("opensanctionsstats.record_prefilter failed: %s", exc)


def prefilter_stats(now: float | None = None) -> dict[str, Any]:
    """The shadow counts: every day kept, per purpose and rule, plus the
    totals per rule. ``missed_signal`` must stay 0 for a rule to be safe."""
    from .opensanctions_prefilter import OUTCOMES as P_OUTCOMES

    with _state.lock:
        counts = Counter(_state.prefilter)
    oldest = (
        datetime.fromtimestamp(now if now is not None else time.time(), UTC) - timedelta(days=KEEP_DAYS)
    ).strftime("%Y-%m-%d")

    def blank() -> dict[str, int]:
        return {k: 0 for k in P_OUTCOMES}

    by_rule: dict[str, dict[str, int]] = {}
    by_purpose: dict[str, dict[str, dict[str, int]]] = {}
    first_day: str | None = None
    for (day, pu, rule, outcome), n in counts.items():
        if day < oldest:
            continue
        first_day = day if first_day is None or day < first_day else first_day
        by_rule.setdefault(rule, blank())[outcome] += n
        by_purpose.setdefault(pu, {}).setdefault(rule, blank())[outcome] += n
    return {
        "since_day": first_day,
        "by_rule": dict(sorted(by_rule.items())),
        "by_purpose": {k: dict(sorted(v.items())) for k, v in sorted(by_purpose.items())},
    }


# ---------------------------------------------------------------------------
# The /signalstats section
# ---------------------------------------------------------------------------


def _blank() -> dict[str, int]:
    return {k: 0 for k in OUTCOMES}


def _iso(ts: float | None) -> str | None:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts)) if ts else None


def stats(now: float | None = None) -> dict[str, Any]:
    """The ``opensanctions`` section of ``/signalstats``."""
    with _state.lock:
        counts = Counter(_state.counts)
        started, boots, persisted = _state.started, _state.boots, _state.path is not None
        refused_at, refused_outcome = _state.last_refused_at, _state.last_refused_outcome
    today = datetime.fromtimestamp(now if now is not None else time.time(), UTC)
    month = today.strftime("%Y-%m")
    oldest = (today - timedelta(days=KEEP_DAYS)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[str, int]] = {}
    by_purpose: dict[str, dict[str, int]] = {}
    by_route: dict[str, dict[str, int]] = {}
    by_endpoint: dict[str, dict[str, int]] = {}
    month_queries = 0
    for (day, route, pu, ep, outcome), n in counts.items():
        if day < oldest:
            continue
        by_day.setdefault(day, _blank())[outcome] += n
        if day.startswith(month):
            by_purpose.setdefault(pu, _blank())[outcome] += n
            by_route.setdefault(route, _blank())[outcome] += n
            by_endpoint.setdefault(ep, _blank())[outcome] += n
            if outcome == "queries":
                month_queries += n
    return {
        "since": _iso(started),
        "persisted": persisted,
        "boots": boots,
        "month": month,
        "month_queries": month_queries,
        "last_refused_at": _iso(refused_at),
        "last_refused_outcome": refused_outcome,
        # This month's counts, three ways; ``by_day`` covers the last
        # :data:`KEEP_DAYS` days.
        "by_purpose": dict(sorted(by_purpose.items())),
        "by_route": dict(sorted(by_route.items())),
        "by_endpoint": dict(sorted(by_endpoint.items())),
        "by_day": dict(sorted(by_day.items(), reverse=True)),
    }


def local_screen_status() -> dict[str, Any]:
    """Whether the lookup's LEI subject screen can be read from the bulk
    table (``daily_changes.os_leis``) — counts and an age only."""
    from . import daily_changes
    from .config import get_settings

    max_lag_h = float(get_settings().opensanctions_local_screen_max_lag_hours or 0)
    store = daily_changes.get_store()
    if store is None:
        return {"available": False, "reason": "no_store", "max_lag_hours": max_lag_h}
    age = store.os_current_age_s()
    lag_h = round(age / 3600, 2) if age is not None else None
    ready = max_lag_h > 0 and lag_h is not None and lag_h <= max_lag_h
    return {
        "available": ready,
        "reason": None if ready else ("off" if max_lag_h <= 0 else ("no_baseline" if lag_h is None else "stale")),
        "lag_hours": lag_h,
        "max_lag_hours": max_lag_h,
        "organisations": store.os_count(),
    }
