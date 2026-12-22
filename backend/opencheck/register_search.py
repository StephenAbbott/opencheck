"""Search the national registers by name, for companies with no LEI.

The "Find companies with no LEI by name" ticket, Step 1 (Stephen's
decisions of 1 Dec 2026). The web picker searches GLEIF, so a company GLEIF
does not hold — most UK LLPs, most small companies anywhere — could only be
reached by its register number. This search asks the registers themselves:

1. **The index tier** — every register OpenCheck holds as a local index
   (``INDEX_SOURCES``), each under a short budget (``INDEX_BUDGET_S``).
2. **The live tier** — a short allowlist of fast register APIs
   (``LIVE_SOURCES``), each under ``LIVE_BUDGET_S``, behind a per-client
   quota (``LIVE_QUOTA``) because every query is a request to a register.
   Never KvK (one request a minute per address), never OpenCorporates or
   any source that is not a register.

A row is a company on one register, carrying exactly what
``/lookup-register?scheme=&id=`` needs: the scheme the register hop owns
and the number after that hop's own normaliser. A hit no hop can follow is
dropped — every row is a next step — and so is a placeholder hit and a
fuzzy name match. Rows of two registers naming the same number are folded.

The LEI is read from the source's own record where it carries one, else
from the local register-number → LEI table (``gleif_local_ids``); without
the table ``lei_checked`` is false and no row says "no LEI".
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from typing import Any

from .lookup_budget import Quota
from .register_hops import RegisterHop, hop_schemes
from .search_rank import MATCH_TIERS, best_match, rank_hits, status_rank, status_segment
from .secret_scrub import describe_exception
from .sources import REGISTRY, SearchKind, SourceHit

#: Registers read from a local index. Charity registers are registers too.
#: Left out: ``borme`` (a gazette, joined by name — no number to look up),
#: ``onrc_romania`` (its number belongs to ANAF's hop and is reached there)
#: and ``oece_rnp`` (a procurement self-declaration, not a register).
INDEX_SOURCES: tuple[str, ...] = (
    "apr_serbia",
    "ariregister",
    "asp_moldova",
    "bce_belgium",
    "bg_tr",
    "ccew",
    "ccni",
    "corporations_canada",
    "cyprus_drcor",
    "dart_korea",
    "edr_ukraine",
    "ica_israel",
    "jar_lithuania",
    "nta_japan",
    "registro_sociedades_argentina",
    "si_prs",
    "sunbiz_florida",
)

#: Live register APIs fast enough for a picker: production p90 under ~3 s on
#: 1 Dec 2026 (``/signalstats`` → ``search``), ABR the one slower exception
#: Stephen named. Never KvK, OpenCorporates or a non-register.
LIVE_SOURCES: tuple[str, ...] = (
    "companies_house",
    "brreg",
    "burtgel_mongolia",
    "prh",
    "cro",
    "nz_companies",
    "abr_australia",
    "ares",
    "rpo_slovakia",
    "ur_latvia",
    "zefix",
)

INDEX_BUDGET_S = 1.5
LIVE_BUDGET_S = 6.0

#: Each live search sends one request to each live register.
LIVE_QUOTA = Quota("register-search:live", "30/minute")

DEFAULT_LIMIT = 30
MAX_LIMIT = 50
#: The query length below which the live registers are not asked.
LIVE_MIN_QUERY = 3

#: The match tiers a row may have; ``fuzzy`` rows are cut.
_KEEP_TIERS = frozenset(range(MATCH_TIERS.index("fuzzy")))


def _hops_by_key() -> dict[str, list[RegisterHop]]:
    by_key: dict[str, list[RegisterHop]] = {}
    for scheme, hop in hop_schemes().items():
        if hop.derived_key and not scheme.startswith("REG-"):
            by_key.setdefault(hop.derived_key, []).append(hop)
    return by_key


def _hop_sources(hop: RegisterHop) -> set[str]:
    sources = {hop.source_id}
    while hop.fallback is not None:
        hop = hop.fallback
        sources.add(hop.source_id)
    return sources


def register_of(hit: SourceHit) -> tuple[RegisterHop, str] | None:
    """The register hop and normalised number this hit can be looked up by:
    the hop that owns the hit's own source first, else any hop one of its
    identifiers names. ``None`` when no hop can follow it."""
    by_key = _hops_by_key()
    candidates: list[tuple[int, RegisterHop, str]] = []
    for key, value in hit.identifiers.items():
        if not value:
            continue
        for hop in by_key.get(key, []):
            try:
                local_id = hop.normalise(str(value))
            except (ValueError, TypeError):
                continue
            if not local_id:
                continue
            own = 0 if hit.source_id in _hop_sources(hop) else 1
            candidates.append((own, hop, str(local_id)))
    if not candidates:
        return None
    candidates.sort(key=lambda c: (c[0], c[1].scheme))
    _own, hop, local_id = candidates[0]
    return hop, local_id


def _jurisdiction(hop: RegisterHop) -> str:
    # A US state register is the state, not the country (``US-DC``).
    return hop.scheme if hop.scheme.startswith("US-") else hop.country


def _register_name(source_id: str) -> str:
    adapter = REGISTRY.get(source_id)
    return adapter.info.name if adapter is not None else source_id


def shape_rows(query: str, hits: list[SourceHit]) -> list[dict[str, Any]]:
    """Rank, filter and fold ``hits`` into register rows (no LEI yet)."""
    rows: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for hit in rank_hits(query, [h for h in hits if not h.is_stub]):
        tier, matched_former = best_match(query, hit)
        if tier not in _KEEP_TIERS:
            continue
        register = register_of(hit)
        if register is None:
            continue
        hop, local_id = register
        key = (hop.scheme, local_id)
        if key in seen:
            continue
        seen.add(key)
        own_lei = hit.identifiers.get("lei")
        row: dict[str, Any] = {
            "name": hit.name,
            "register": {
                "scheme": hop.scheme,
                "id": local_id,
                "source_id": hit.source_id,
                "register_name": _register_name(hit.source_id),
            },
            "status": status_segment(hit.summary),
            "status_rank": status_rank(hit.summary),
            "jurisdiction": _jurisdiction(hop),
            "match": MATCH_TIERS[tier],
            "match_rank": tier,
            "summary": hit.summary,
            "lei": str(own_lei) if own_lei else None,
            "lei_source": "source" if own_lei else None,
        }
        if matched_former:
            row["matched_former_name"] = matched_former
        rows.append(row)
    return rows


def _attach_leis_sync(rows: list[dict[str, Any]]) -> bool:
    """Fill ``lei`` from the local table for rows whose source carried none.
    Returns whether the table was read (``lei_checked``)."""
    from . import gleif_local_ids

    pairs = [
        (r["register"]["scheme"], r["register"]["id"]) for r in rows if not r["lei"]
    ]
    found = gleif_local_ids.leis_for(pairs)
    if found is None:
        return False
    for row in rows:
        if row["lei"]:
            continue
        matches = found.get((row["register"]["scheme"], row["register"]["id"])) or []
        if len(matches) == 1:
            row["lei"] = matches[0]["lei"]
            row["lei_source"] = "gleif"
            row["lei_registration_status"] = matches[0]["registration_status"]
        elif len(matches) > 1:
            # GLEIF files the number on more than one LEI (a duplicate, a
            # branch): named, never chosen.
            row["lei_candidates"] = [m["lei"] for m in matches]
    return True


def register_leis(hits: list[SourceHit]) -> list[dict[str, Any]] | None:
    """What GLEIF files for the register number of each hit with no LEI of
    its own, for ``/search`` and ``opencheck_search``: one row per hit whose
    number was looked up, with ``lei`` (one match), ``lei_candidates``
    (several: named, never chosen) or neither (GLEIF files none). A hit no
    register hop follows has no row. ``None`` when there is no table, so
    nothing was checked. Blocking: run it off the event loop.

    The LEI stays beside the hit, never in its ``identifiers``: the register
    did not publish it, and the reconciler reads an identifier on two hits
    as two sources agreeing."""
    from . import gleif_local_ids

    numbers: list[tuple[SourceHit, str, str]] = []
    for hit in hits:
        if hit.is_stub or hit.source_id == "gleif" or hit.identifiers.get("lei"):
            continue
        register = register_of(hit)
        if register is not None:
            numbers.append((hit, register[0].scheme, register[1]))
    found = gleif_local_ids.leis_for([(scheme, local_id) for _h, scheme, local_id in numbers])
    if found is None:
        return None
    rows: list[dict[str, Any]] = []
    for hit, scheme, local_id in numbers:
        matches = found.get((scheme, local_id)) or []
        row: dict[str, Any] = {
            "source_id": hit.source_id,
            "hit_id": hit.hit_id,
            "scheme": scheme,
            "id": local_id,
            "lei": None,
        }
        if len(matches) == 1:
            row["lei"] = matches[0]["lei"]
            row["lei_registration_status"] = matches[0]["registration_status"]
        elif matches:
            row["lei_candidates"] = [m["lei"] for m in matches]
        rows.append(row)
    return rows


def _plan(query: str, *, allow_live: bool) -> list[tuple[str, Any, float, str]]:
    plan: list[tuple[str, Any, float, str]] = []
    for source_id in INDEX_SOURCES:
        adapter = REGISTRY.get(source_id)
        if adapter is not None and SearchKind.ENTITY in adapter.info.supports:
            plan.append((source_id, adapter, INDEX_BUDGET_S, "index"))
    if allow_live:
        for source_id in LIVE_SOURCES:
            adapter = REGISTRY.get(source_id)
            if adapter is not None and SearchKind.ENTITY in adapter.info.supports:
                plan.append((source_id, adapter, LIVE_BUDGET_S, "live"))
    return plan


def live_refusal(query: str) -> str | None:
    """Why the live tier is not asked: ``short_query`` or ``rate_limited``."""
    if len(query.strip()) < LIVE_MIN_QUERY:
        return "short_query"
    if LIVE_QUOTA.retry_after() is not None:
        return "rate_limited"
    return None


async def _run_one(
    source_id: str, adapter: Any, query: str, budget: float
) -> tuple[str, list[SourceHit] | Exception, float]:
    started = time.monotonic()
    try:
        hits = await asyncio.wait_for(adapter.search(query, SearchKind.ENTITY), timeout=budget)
        return source_id, hits, time.monotonic() - started
    except TimeoutError:
        return source_id, TimeoutError(f"No answer within {budget:g} s"), budget
    except Exception as exc:  # noqa: BLE001 — a source failure is reported
        return source_id, exc, time.monotonic() - started


def _outcome(result: list[SourceHit] | Exception) -> tuple[str, str | None]:
    if isinstance(result, TimeoutError):
        return "timeout", str(result)
    if isinstance(result, Exception):
        return "error", describe_exception(result)
    return "answered", None


async def stream(query: str) -> AsyncIterator[tuple[str, dict[str, Any]]]:
    """``(event, payload)`` pairs: ``started`` (the plan), one ``rows`` per
    source as it answers (rows not already sent, LEIs attached), ``done``.
    The client merges and orders rows by ``match_rank``, ``status_rank``."""
    query = query.strip()
    refusal = live_refusal(query)
    if refusal is None:
        LIVE_QUOTA.hit()
    plan = _plan(query, allow_live=refusal is None)
    yield "started", {
        "query": query,
        "sources": [
            {"source_id": sid, "source_name": a.info.name, "tier": tier}
            for sid, a, _budget, tier in plan
        ],
        "live": refusal or "asked",
    }
    tasks = {
        asyncio.create_task(_run_one(sid, adapter, query, budget))
        for sid, adapter, budget, _tier in plan
    }
    sent: set[tuple[str, str]] = set()
    lei_checked = True
    counts = {"answered": 0, "timeout": 0, "error": 0}
    try:
        while tasks:
            done, tasks = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                source_id, result, elapsed = task.result()
                outcome, detail = _outcome(result)
                counts[outcome] += 1
                rows: list[dict[str, Any]] = []
                if not isinstance(result, Exception):
                    rows = [
                        r for r in shape_rows(query, result)
                        if (r["register"]["scheme"], r["register"]["id"]) not in sent
                    ]
                    sent.update((r["register"]["scheme"], r["register"]["id"]) for r in rows)
                    if rows:
                        lei_checked = await asyncio.to_thread(_attach_leis_sync, rows) and lei_checked
                payload: dict[str, Any] = {
                    "source_id": source_id,
                    "outcome": outcome,
                    "elapsed_ms": round(elapsed * 1000),
                    "rows": rows,
                    "lei_checked": lei_checked,
                }
                if detail:
                    payload["detail"] = detail
                yield "rows", payload
    finally:
        for task in tasks:
            task.cancel()
    yield "done", {"query": query, "rows": len(sent), **counts, "lei_checked": lei_checked}


#: The fields a row is ordered by, in order, after which it keeps its arrival
#: order: match tier, register status, then a row with an LEI before one
#: without. ``frontend/src/lib/registerSearch.ts`` (``mergeRegisterRows``)
#: re-sorts the streamed rows the same way; ``test_register_row_order.py``
#: parses its comparator and runs the shared case table
#: ``registerRowOrderCases.json`` on both sides, so one cannot move alone.
ROW_ORDER_FIELDS = ("match_rank", "status_rank", "lei")


def order_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rows in the order the whole answer gives them (``ROW_ORDER_FIELDS``,
    then arrival). A stable sort, so equal rows keep the order they came in."""
    return sorted(
        rows,
        key=lambda r: (r["match_rank"], r["status_rank"], 0 if r["lei"] else 1),
    )


async def search(query: str, *, limit: int = DEFAULT_LIMIT) -> dict[str, Any]:
    """The whole answer at once: rows ranked across registers, cut at
    ``limit`` (the cut is said), and each source's outcome."""
    rows: list[dict[str, Any]] = []
    sources: list[dict[str, Any]] = []
    started: dict[str, Any] = {}
    lei_checked = True
    async for event, payload in stream(query):
        if event == "started":
            started = payload
        elif event == "rows":
            rows.extend(payload["rows"])
            lei_checked = payload["lei_checked"]
            entry = {k: payload[k] for k in ("source_id", "outcome", "elapsed_ms")}
            if "detail" in payload:
                entry["detail"] = payload["detail"]
            sources.append(entry)
    rows = order_rows(rows)
    limit = max(1, min(limit, MAX_LIMIT))
    return {
        "query": started.get("query", query),
        "rows": rows[:limit],
        "total": len(rows),
        "truncated": len(rows) > limit,
        "lei_checked": lei_checked,
        "live": started.get("live"),
        "sources": sorted(sources, key=lambda s: s["source_id"]),
    }
