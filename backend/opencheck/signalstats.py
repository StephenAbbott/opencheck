"""signalstats — which sources actually contribute which risk signals.

Motivation (2026-08-16): "is OpenAleph screening contributing anything in
production?" was unanswerable without running lookups by hand and counting.
The only available method was a client-side sweep, and a sweep is both
expensive and misleading: every ``/lookup`` is a live fan-out across ~38
upstreams, so even a few hundred LEIs would put real load on a free-tier
instance, risk tripping upstream rate limits — which produces **degraded**
results that read as "signal absent", the exact trap that caused two
retracted findings during Phase 98 testing — pull CC BY-NC data at volume
for what is effectively analytics, and yield a sample biased toward
whichever LEIs happened to be chosen.

Server-side counting has none of those problems. It observes traffic that
was going to happen anyway, is exact rather than sampled, and keeps
working without anyone re-running anything.

What is counted, and where:

* **Signals per ``(code, source_id)``** — recorded inside
  ``_merge_signals`` in ``routers/lookup.py``, which is where the
  deduplication rules live. Counting there rather than at the call site
  makes "count after dedup" true by construction rather than by
  discipline, which matters because related-party paths now emit multiple
  signals per hit: pre-dedup numbers would overstate.
* **``degraded_sources`` per ``(source_id, check, reason)``** — a signal
  count is meaningless without the denominator of screens that actually
  ran. An empty signal list next to a non-empty degraded list is not a
  clean screen, and the same holds in aggregate.
* **Lookups** — so counts can be read as "per lookup" rather than as
  absolutes.
* **Companies House walks** (Phase 184) — recorded by the adapter at the
  end of every corporate-PSC walk, split by *origin* (a subject lookup or
  a FullCheck register hop, set through ``walk_origin`` by the caller):
  how many related companies the walk pulled in, the depth it reached,
  why it stopped (the closed ``unfollowed`` reason vocabulary), how many
  register calls it made and how many were answered from the cache, and
  the wall time. This is the measurement the "Live-fed UK PSC graph"
  ticket asks for before a local graph is built: whether the live walk —
  four serial register calls per company, a 600-per-five-minutes key —
  is what limits UK chains in production, and how deep those chains go.

* **Unattributed statements** (Phase 267) — recorded by the export routes
  through ``bods.source_ids.record_unresolved``: statements shipped in an
  export whose source matched no registered adapter, so no licence could be
  attached, by ``(surface, reason)``.

**Privacy.** Counts are aggregate only. The recorders read *only* closed-
vocabulary fields — a signal's ``code`` and ``source_id``, a degradation's
``source_id`` / ``check`` / ``reason`` — and never ``summary``, ``hit_id``,
``evidence`` or a degradation's free-text ``detail``. Entity names, LEIs
and related-party names are structurally unable to reach these counters,
which is the same contract ``degraded_sources`` already establishes.
``test_signalstats.py`` enforces it.

**Durability.** These are in-process counters, so they reset on every
deploy and whenever Render spins the instance down — exactly like
``memwatch``. That is acceptable for the rough picture this is for; making
it durable means scraping ``/signalstats`` periodically, which is a
separate decision and deliberately not made here.

Everything fails soft: instrumentation must never take down or slow a
lookup, so every public entry point swallows its own errors.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter
from contextvars import ContextVar
from typing import Any, Iterable, Mapping

log = logging.getLogger("opencheck.signalstats")

#: Codes assessed against the MERGED bundle by the cross-source screens,
#: rather than produced by a single source's own record. They answer a
#: different question from subject-level codes — screening *reach* versus
#: subject *risk* — so ``stats()`` reports them split as well as combined.
_RELATED_PREFIX = "RELATED_"

#: Upper bound on distinct keys per counter. The real matrix is ~25 signal
#: codes x ~38 sources, so this is nowhere near a working limit — it exists
#: so that a defect upstream (an id built from an unbounded value, say)
#: becomes a visible ``truncated`` flag instead of unbounded memory growth
#: on a small instance.
_MAX_KEYS = 2_000


#: Where a Companies House walk was started from. ``"lookup"`` is the
#: subject's own dispatch in ``_lookup_pipeline``; ``"hop"`` is a FullCheck
#: register hop (``_register_one_layer`` sets it for the duration of the
#: fetch). A ContextVar because the adapter is the one place that knows a
#: walk's shape, and it has no other way to know who asked.
walk_origin: ContextVar[str] = ContextVar("opencheck_ch_walk_origin", default="lookup")

_WALK_ORIGINS = ("lookup", "hop")
#: Phase 188: how a chain was found — the adapter's closed vocabulary.
_CHAIN_SOURCES = frozenset({"live", "graph", "graph_unavailable"})

#: Related-company histogram buckets. The cap is 25 per walk, so the top
#: bucket is closed.
_RELATED_BUCKETS = ((0, "0"), (1, "1"), (3, "2-3"), (6, "4-6"), (12, "7-12"), (25, "13-25"))


def _related_bucket(n: int) -> str:
    for upper, label in _RELATED_BUCKETS:
        if n <= upper:
            return label
    return "26+"


class _Walks:
    """Companies House walk counters, all aggregate."""

    def __init__(self) -> None:
        self.walks: Counter[str] = Counter()  # origin
        self.related: Counter[tuple[str, str]] = Counter()  # origin, bucket
        self.depth: Counter[tuple[str, str]] = Counter()  # origin, depth reached
        self.unfollowed: Counter[tuple[str, str]] = Counter()  # origin, reason
        self.calls_live: Counter[str] = Counter()
        self.calls_cached: Counter[str] = Counter()
        self.seconds: dict[str, float] = {}
        self.max_related: Counter[str] = Counter()
        self.max_depth: Counter[str] = Counter()
        # Phase 188: how each chain was found (origin, chain) and, for the
        # walks the PSC graph proposed, how good the proposal was — companies
        # proposed, companies the register's own chain reached that the
        # graph did not name (missed), companies named but not reached
        # (extra) — and what the concurrent prefetch took.
        self.chain: Counter[tuple[str, str]] = Counter()
        self.graph_predicted: Counter[str] = Counter()
        self.graph_missed: Counter[str] = Counter()
        self.graph_extra: Counter[str] = Counter()
        self.prefetch_seconds: dict[str, float] = {}


class _Counters:
    """Mutable module state, guarded by a lock.

    The lock is not strictly required for the current call paths, but the
    pipeline touches ``asyncio.to_thread`` in places and a dropped
    increment would be an annoying thing to debug for no gain.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.started = time.time()
        self.lookups = 0
        self.signals: Counter[tuple[str, str]] = Counter()
        self.degraded: Counter[tuple[str, str, str]] = Counter()
        self.walks = _Walks()
        self.unresolved_sources: Counter[tuple[str, str]] = Counter()
        # The declaration-subject phase: how each source bundle's subject was
        # found for ``declarationSubject`` — (source_id, outcome).
        self.declaration_subject: Counter[tuple[str, str]] = Counter()
        self.truncated = False


totals = _Counters()


def reset() -> None:
    """Clear all counters. Tests only."""
    global totals
    totals = _Counters()


def _bounded_increment(counter: Counter, key: tuple[str, ...]) -> None:
    """Increment, refusing to create a new key past the cardinality cap."""
    if key not in counter and len(counter) >= _MAX_KEYS:
        totals.truncated = True
        return
    counter[key] += 1


def record_signals(signals: Iterable[Mapping[str, Any]]) -> None:
    """Count each finalised signal under ``(code, source_id)``.

    Reads nothing but those two fields — see the privacy note above.
    Called from ``_merge_signals`` with the post-deduplication list, so a
    signal a user sees once is counted once.
    """
    try:
        with totals.lock:
            for sig in signals:
                code = sig.get("code")
                source_id = sig.get("source_id")
                if not isinstance(code, str) or not isinstance(source_id, str):
                    continue  # malformed — skip it, never fail the lookup
                _bounded_increment(totals.signals, (code, source_id))
    except Exception as exc:  # noqa: BLE001
        log.debug("signalstats.record_signals failed, ignoring: %s", exc)


def record_degraded(degraded: Iterable[Mapping[str, Any]]) -> None:
    """Count each degradation under ``(source_id, check, reason)``.

    ``detail`` is deliberately not read: it is the only free-text field on
    a ``DegradedSource``, and while its own contract already forbids names,
    a counter keyed on it would have unbounded cardinality anyway.
    """
    try:
        with totals.lock:
            for rec in degraded:
                key = (rec.get("source_id"), rec.get("check"), rec.get("reason"))
                if not all(isinstance(part, str) for part in key):
                    continue
                _bounded_increment(totals.degraded, key)  # type: ignore[arg-type]
    except Exception as exc:  # noqa: BLE001
        log.debug("signalstats.record_degraded failed, ignoring: %s", exc)


#: Surfaces that report statements they could not attribute to a registered
#: source (Phase 267). Closed: anything else is folded into ``other``.
UNRESOLVED_SURFACES = frozenset({"export", "export_network"})
#: The reasons ``bods.source_ids`` gives. Closed likewise.
UNRESOLVED_REASONS = frozenset({"no_source", "unrecognised"})


def record_unresolved_sources(surface: str, counts: Mapping[str, int]) -> None:
    """Count statements an export shipped without a source OpenCheck could
    name — and so without a licence attribution — by ``(surface, reason)``.

    Phase 267: the licence lookup used to fail open with no trace. Only the
    closed vocabularies above are recorded; nothing from a statement.
    """
    try:
        key_surface = surface if surface in UNRESOLVED_SURFACES else "other"
        with totals.lock:
            for reason, n in counts.items():
                if reason not in UNRESOLVED_REASONS or not isinstance(n, int) or n <= 0:
                    continue
                key = (key_surface, reason)
                if key not in totals.unresolved_sources and len(totals.unresolved_sources) >= _MAX_KEYS:
                    totals.truncated = True
                    continue
                totals.unresolved_sources[key] += n
    except Exception as exc:  # noqa: BLE001
        log.debug("signalstats.record_unresolved_sources failed, ignoring: %s", exc)


def record_declaration_subject(source_id: str, outcome: str) -> None:
    """Count how one source bundle's subject was found for its
    ``declarationSubject`` (``bods.declaration.OUTCOMES``) — by source id and
    outcome, both closed vocabularies. ``unresolved`` is the number to watch:
    a source whose bundles OpenCheck cannot name the subject of alone.
    """
    try:
        from .bods.declaration import OUTCOMES

        if outcome not in OUTCOMES or not isinstance(source_id, str) or not source_id:
            return
        with totals.lock:
            key = (source_id, outcome)
            if key not in totals.declaration_subject and len(totals.declaration_subject) >= _MAX_KEYS:
                totals.truncated = True
                return
            totals.declaration_subject[key] += 1
    except Exception as exc:  # noqa: BLE001
        log.debug("signalstats.record_declaration_subject failed, ignoring: %s", exc)


def record_lookup() -> None:
    """Count one completed lookup pipeline run — the denominator.

    NOTE: this counts *pipeline executions*, not user-visible lookups. A
    page refresh, a shared URL or an SSE reconnect is answered from the
    replay cache without re-running the pipeline. Pipeline runs are the
    right denominator for "does this source contribute signals when it is
    actually queried", but they are not sessions.
    """
    try:
        with totals.lock:
            totals.lookups += 1
    except Exception as exc:  # noqa: BLE001
        log.debug("signalstats.record_lookup failed, ignoring: %s", exc)


def record_ch_walk(
    *,
    related: int,
    depth: int,
    calls_live: int,
    calls_cached: int,
    seconds: float,
    unfollowed: Iterable[str],
    chain: str = "live",
    predicted: int = 0,
    missed: int = 0,
    extra: int = 0,
    prefetch_seconds: float = 0.0,
) -> None:
    """Count one Companies House corporate-PSC walk under its origin.

    *related* is how many companies beyond the subject the walk pulled in
    (0–25), *depth* the deepest hop it fetched (0 = the subject only),
    *unfollowed* the reasons (closed vocabulary — the adapter's ``_SKIP_*``
    strings) it stopped following corporate PSCs, one entry per PSC not
    followed. Reads no names or numbers: the adapter passes counts and
    reason codes only, and the ``unfollowed`` entries' particulars stay on
    the bundle.

    Phase 188: *chain* says how the chain was found (``live``, ``graph``,
    ``graph_unavailable`` — the adapter's closed vocabulary); when the graph
    proposed it, *predicted* / *missed* / *extra* are the proposal's size
    and its two kinds of error against the register's own chain.
    """
    try:
        origin = walk_origin.get()
        if origin not in _WALK_ORIGINS:
            origin = "lookup"
        # Coerce everything before touching a counter, so a malformed call
        # counts nothing rather than half a walk.
        n_related = max(0, int(related))
        n_depth = max(0, int(depth))
        n_live = max(0, int(calls_live))
        n_cached = max(0, int(calls_cached))
        secs = max(0.0, float(seconds))
        reasons = [r for r in (unfollowed or ()) if isinstance(r, str)]
        how = chain if chain in _CHAIN_SOURCES else "live"
        n_predicted = max(0, int(predicted))
        n_missed = max(0, int(missed))
        n_extra = max(0, int(extra))
        prefetch_secs = max(0.0, float(prefetch_seconds))
        with totals.lock:
            w = totals.walks
            w.walks[origin] += 1
            w.related[(origin, _related_bucket(n_related))] += 1
            w.depth[(origin, str(n_depth))] += 1
            for reason in reasons:
                _bounded_increment(w.unfollowed, (origin, reason))
            w.calls_live[origin] += n_live
            w.calls_cached[origin] += n_cached
            w.seconds[origin] = w.seconds.get(origin, 0.0) + secs
            w.max_related[origin] = max(w.max_related[origin], n_related)
            w.max_depth[origin] = max(w.max_depth[origin], n_depth)
            w.chain[(origin, how)] += 1
            if how == "graph":
                w.graph_predicted[origin] += n_predicted
                w.graph_missed[origin] += n_missed
                w.graph_extra[origin] += n_extra
                w.prefetch_seconds[origin] = w.prefetch_seconds.get(origin, 0.0) + prefetch_secs
    except Exception as exc:  # noqa: BLE001
        log.debug("signalstats.record_ch_walk failed, ignoring: %s", exc)


def _walk_stats(w: _Walks) -> dict[str, Any]:
    """The ``companies_house_walks`` section: per origin, then histograms.

    ``calls_live`` / ``calls_cached`` / ``seconds`` are totals; divide by
    ``walks`` for the per-walk figure. ``depth`` and ``related`` are
    histograms keyed ``origin|value`` so the shape of UK chains — not only
    their average — can be read off.
    """
    per_origin: dict[str, dict[str, Any]] = {}
    for origin in _WALK_ORIGINS:
        n = w.walks[origin]
        if not n:
            continue
        per_origin[origin] = {
            "walks": n,
            "calls_live": w.calls_live[origin],
            "calls_cached": w.calls_cached[origin],
            "seconds": round(w.seconds.get(origin, 0.0), 3),
            "max_related": w.max_related[origin],
            "max_depth": w.max_depth[origin],
        }
    # Phase 188: per origin, the walks the graph proposed and how the
    # proposal did. ``missed`` is the number that matters — a company the
    # register's chain reached that the graph did not know, i.e. the stream
    # or the seed running behind the register; ``extra`` is a wasted
    # prefetch. Divide ``prefetch_seconds`` by ``walks`` for the per-walk cost.
    graph: dict[str, dict[str, Any]] = {}
    for origin in _WALK_ORIGINS:
        n = w.chain[(origin, "graph")]
        if not n:
            continue
        graph[origin] = {
            "walks": n,
            "predicted": w.graph_predicted[origin],
            "missed": w.graph_missed[origin],
            "extra": w.graph_extra[origin],
            "prefetch_seconds": round(w.prefetch_seconds.get(origin, 0.0), 3),
        }
    return {
        "by_origin": per_origin,
        "related": {f"{o}|{b}": n for (o, b), n in sorted(w.related.items())},
        "depth": {f"{o}|{d}": n for (o, d), n in sorted(w.depth.items())},
        "unfollowed": {f"{o}|{r}": n for (o, r), n in sorted(w.unfollowed.items())},
        "chain": {f"{o}|{c}": n for (o, c), n in sorted(w.chain.items())},
        "graph": graph,
    }


def _split_related(
    signals: Counter[tuple[str, str]],
) -> tuple[dict[str, int], dict[str, int]]:
    """Partition the matrix into subject-level and related-party halves."""
    subject: dict[str, int] = {}
    related: dict[str, int] = {}
    for (code, source_id), n in signals.items():
        bucket = related if code.startswith(_RELATED_PREFIX) else subject
        bucket[f"{code}|{source_id}"] = n
    return subject, related


def stats() -> dict[str, Any]:
    """Aggregate-only snapshot for ``/signalstats``.

    Flat ``"a|b"`` string keys so the payload is JSON-safe without a
    client-side tuple convention. Contains no entity names, LEIs, related-
    party names, hit ids or evidence — only closed-vocabulary codes, source
    ids, check names and degradation reasons, plus counts.
    """
    with totals.lock:
        signals = Counter(totals.signals)
        degraded = Counter(totals.degraded)
        lookups = totals.lookups
        started = totals.started
        truncated = totals.truncated
        walks = _walk_stats(totals.walks)
        unresolved = Counter(totals.unresolved_sources)
        declaration = Counter(totals.declaration_subject)

    subject, related = _split_related(signals)
    return {
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started)),
        "uptime_s": int(time.time() - started),
        # Completed pipeline runs, NOT user-visible lookups — replayed runs
        # are served from cache and never reach the pipeline.
        "lookups": lookups,
        "signals_total": sum(signals.values()),
        "signals": {f"{code}|{sid}": n for (code, sid), n in signals.items()},
        "signals_subject": subject,
        "signals_related": related,
        "degraded_total": sum(degraded.values()),
        "degraded": {"|".join(key): n for key, n in degraded.items()},
        # Phase 184: the Companies House corporate-PSC walk, by origin.
        "companies_house_walks": walks,
        # Phase 267: statements an export shipped whose source matched no
        # registered adapter, so no licence could be attached to them, by
        # ``surface|reason``. Anything but zero is worth a look.
        "unresolved_sources_total": sum(unresolved.values()),
        "unresolved_sources": {"|".join(key): n for key, n in unresolved.items()},
        # The declaration-subject phase: how each source bundle's subject was
        # found for ``declarationSubject``, by ``source_id|outcome``
        # (``bods.declaration.OUTCOMES``). ``unresolved`` rows name a source
        # whose bundle OpenCheck cannot name the subject of on its own.
        "declaration_subject": {"|".join(key): n for key, n in declaration.items()},
        # True only if the cardinality cap was hit — i.e. something is
        # generating keys it should not be, and these numbers are partial.
        "truncated": truncated,
        # Phase 238: the lookup gate — who starts runs, how often one is
        # queued or refused, queue waits and run times (pipelinestats.py).
        "pipelines": _pipeline_stats(),
        # The search-speed ticket (1 Dec 2026): per source, how long its name
        # search took and how it ended; per run, the first answer and how
        # late the event loop woke (searchstats.py).
        "search": _search_stats(),
        # Phase 258: where the shared GLEIF budget goes, by route and GLEIF
        # endpoint, the throttle's refusals by reason, how /securities was
        # served, and the ISIN table's state (gleifstats.py).
        "gleif": _gleif_stats(),
        # Phase 334: whether the Form 13F index is loaded, and for which
        # quarter — counts and dates only (form13f.status()).
        "form13f": _form13f_stats(),
        # RIK's credentialed services (the Estonian REST API and the SOAP
        # history): today's requests against the contract's daily allowance,
        # by service and outcome, refusals and the one-query queue
        # (sources/ariregister_rest.py).
        "ariregister_rik": _ariregister_rik_stats(),
        # The NTA Corporate Number Web-API (Japan): calls by service (the
        # lookup's ``num`` fallback, the History tab's ``history``) and
        # outcome, and today's soft cap — never a number or a name
        # (sources/nta_japan.py ``api_stats``).
        "nta_japan_api": _nta_japan_api_stats(),
        # The daily changes list (shadow): days held and counts by band and
        # counter key — never an LEI or a name (daily_changes.stats()).
        "daily_changes": _daily_changes_stats(),
        # The OpenSanctions bulk-files ticket: OpenSanctions API requests by
        # purpose, route and endpoint (persisted across deploys), the cache's
        # windows and delta watch, and whether the LEI subject screen can be
        # read from the bulk table (opensanctionsstats.py).
        "opensanctions": _opensanctions_stats(),
    }


def _opensanctions_stats() -> dict[str, Any]:
    out: dict[str, Any] = {}
    try:
        from . import opensanctionsstats

        out = opensanctionsstats.stats()
    except Exception as exc:  # noqa: BLE001 — never fail /signalstats
        out = {"error": type(exc).__name__}
    try:
        from . import opensanctions_cache

        out["cache"] = opensanctions_cache.status()
    except Exception as exc:  # noqa: BLE001
        out["cache"] = {"error": type(exc).__name__}
    try:
        out["local_screen"] = opensanctionsstats.local_screen_status()
    except Exception as exc:  # noqa: BLE001
        out["local_screen"] = {"error": type(exc).__name__}
    try:
        from . import opensanctions_prefilter

        out["prefilter"] = {
            **opensanctions_prefilter.status(),
            **opensanctionsstats.prefilter_stats(),
        }
    except Exception as exc:  # noqa: BLE001
        out["prefilter"] = {"error": type(exc).__name__}
    return out


def _ariregister_rik_stats() -> dict[str, Any]:
    try:
        from .sources import ariregister_rest

        return ariregister_rest.stats()
    except Exception as exc:  # noqa: BLE001 — never fail /signalstats
        return {"available": False, "error": type(exc).__name__}


def _nta_japan_api_stats() -> dict[str, Any]:
    try:
        from .sources import nta_japan

        return nta_japan.api_stats()
    except Exception as exc:  # noqa: BLE001 — never fail /signalstats
        return {"available": False, "error": type(exc).__name__}


def _daily_changes_stats() -> dict[str, Any]:
    try:
        from . import daily_changes

        return daily_changes.stats()
    except Exception as exc:  # noqa: BLE001 — never fail /signalstats
        return {"enabled": False, "error": type(exc).__name__}


def _form13f_stats() -> dict[str, Any]:
    try:
        from . import form13f

        return form13f.status()
    except Exception as exc:  # noqa: BLE001 — never fail /signalstats
        return {"available": False, "error": type(exc).__name__}


def _pipeline_stats() -> dict[str, Any]:
    try:
        from . import pipelinestats

        return pipelinestats.stats()
    except Exception as exc:  # noqa: BLE001 — never fail /signalstats
        log.debug("pipelinestats.stats failed, ignoring: %s", exc)
        return {}


def _search_stats() -> dict[str, Any]:
    try:
        from . import searchstats

        return searchstats.stats()
    except Exception as exc:  # noqa: BLE001 — never fail /signalstats
        log.debug("searchstats.stats failed, ignoring: %s", exc)
        return {}


def _gleif_stats() -> dict[str, Any]:
    try:
        from . import gleifstats

        return gleifstats.stats()
    except Exception as exc:  # noqa: BLE001 — never fail /signalstats
        log.debug("gleifstats.stats failed, ignoring: %s", exc)
        return {}
