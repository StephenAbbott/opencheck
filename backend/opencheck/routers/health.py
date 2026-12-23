"""Health and sources endpoints."""

from __future__ import annotations

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .. import __version__, consistencystats, instance, memwatch, mirrorstats, signalstats, source_health
from ..bo_access import notice_for
from ..config import get_settings
from ..sources import REGISTRY, SourceInfo, lineage

router = APIRouter()


class HealthResponse(BaseModel):
    status: str
    version: str
    allow_live: bool
    #: The deployed commit, where the host names one (Render does). It is how
    #: the release steward confirms a deploy: the version moves monthly, and
    #: the frontend's version.json does not move for a backend-only change.
    commit: str | None = None


class SourcesResponse(BaseModel):
    sources: list[SourceInfo]


@router.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    settings = get_settings()
    return HealthResponse(
        status="ok",
        version=__version__,
        allow_live=settings.allow_live,
        commit=instance.software().get("opencheckCommit"),
    )


@router.get("/memstats")
async def memstats() -> JSONResponse:
    """Aggregate memory + traffic counters since the last deploy.

    Public and unauthenticated by design: it powers the weekly scheduled
    check that decides whether crawler traffic on ``/og`` justifies moving
    the entity pages to a static generic og:image (see the memwatch module
    doc). Contains ONLY aggregate counts per path bucket and the process
    memory figures — no IPs, User-Agents, LEIs or query strings, matching
    the GoatCounter path-bucket privacy contract. Undecorated (no rate
    limit), like /health: it is a single dict dump, cheap by construction.
    """
    return JSONResponse(memwatch.stats(), headers={"Cache-Control": "no-store"})


@router.get("/signalstats")
async def signal_stats() -> JSONResponse:
    """Which sources contributed which risk signals, since the last deploy.

    Answers questions that previously required running lookups by hand and
    counting: does OpenAleph screening contribute in production and how
    often relative to OpenSanctions; which sources produce signals so
    rarely they may not be earning their latency budget; how often each
    screen is degrading; and whether a change moved the new code's share of
    signals as predicted. Counted server-side rather than by sweeping
    ``/lookup``, which would load a free-tier instance, risk rate limits
    that make degraded results read as "signal absent", pull CC BY-NC data
    at volume for analytics, and sample whichever LEIs were chosen.

    Same contract as /memstats: public, unauthenticated, undecorated (no
    rate limit — a single dict dump), and aggregate only. Keys are closed
    vocabularies — signal codes, adapter ids, check names, degradation
    reasons — so entity names, LEIs and related-party names cannot appear,
    matching the ``degraded_sources`` privacy rule. In-process, so the
    counters reset on deploy and on Render spin-down.
    """
    return JSONResponse(signalstats.stats(), headers={"Cache-Control": "no-store"})


@router.get("/consistencystats")
async def consistency_stats() -> JSONResponse:
    """How often independent sources agree about the same entity, per field
    and source pair, since the last deploy (Phase 152, shadow mode).

    Same contract as /signalstats: public, unauthenticated, aggregate only,
    closed-vocabulary keys (field names, adapter ids, relation names), so no
    entity name, identifier or date can appear. Read ``disagree_rate`` per
    ``field|source_a|source_b`` row: under 10 % after two weeks of traffic
    is the gate for showing that comparison (see opencheck/consistency.py).
    """
    return JSONResponse(consistencystats.stats(), headers={"Cache-Control": "no-store"})


@router.get("/mirror")
async def mirror_stats() -> JSONResponse:
    """How the GLEIF mirror is being used, since the last deploy (Phase 179).

    The numbers the Golden Copy ticket's measurement gate reads before
    ``OPENCHECK_GLEIF_MIRROR_FIRST`` is flipped on by default: anchors and
    subsidiary networks served from the mirror against misses that went
    live, the live GLEIF calls those hits displaced, and — with the
    live-confirm flag on — how often a mirror-served record disagreed with
    the live one on a field the mapper reads, by field. Plus what the
    configured file is: a Phase 178 mirror or a v1 snapshot, its Golden Copy
    watermark and row counts.

    Same contract as /signalstats: public, unauthenticated, undecorated,
    aggregate only. Keys are a closed vocabulary (counter names and the
    fixed list of record paths), so no LEI or entity name can appear.
    In-process; resets on deploy.
    """
    return JSONResponse(mirrorstats.stats(), headers={"Cache-Control": "no-store"})


@router.get("/pscgraph")
async def psc_graph_stats() -> JSONResponse:
    """The UK PSC graph's state (Phase 186): whether a store is configured
    and open, what the file is — the snapshot date it was built from, when,
    how many records, companies and UK corporate-PSC edges it holds, the
    release asset it came from, and (from Phase 187) the stream watermark —
    and the periodic asset check's outcomes. About the file, never about a
    company or a person; the same contract as ``/mirror``, undecorated for
    the same reason: one dict dump, no upstream call."""
    from .. import psc_graph

    return JSONResponse(psc_graph.summary(), headers={"Cache-Control": "no-store"})


@router.get("/instance")
async def instance_info() -> dict[str, object]:
    """Who runs this copy of OpenCheck: its name, the "powered by" line for a
    copy run by someone else, what it switches on, and how many sources it
    registers. The site reads it at load (``frontend/src/lib/instance.ts``)."""
    from .. import instance

    return instance.describe()


@router.get("/sources", response_model=SourcesResponse)
async def sources() -> SourcesResponse:
    # Attach the computed EU/EEA beneficial ownership access notice per register.
    # Adapters declare only the static `country`; the (date-dependent) notice is
    # computed here so it flips on the restriction date without a code change.
    out: list[SourceInfo] = []
    for source_id, adapter in REGISTRY.items():
        info = adapter.info
        notice = notice_for(info.country)
        update: dict = {"derived_from": sorted(lineage.derived_from(source_id))}
        if notice:
            update["bo_access"] = notice
        out.append(info.model_copy(update=update))
    return SourcesResponse(sources=out)


@router.get("/source-health")
async def source_health_report() -> JSONResponse:
    """The last weekly sweep's verdict on every source (Phase 161).

    Read from the ``source-health-latest`` release asset the sweep uploads,
    refreshed at most hourly, served stale (and marked so) when the asset
    cannot be re-read, ``overdue`` when the sweep itself has not published
    for more than eight days (Phase 278), and ``available: false`` when no
    sweep has published one. Nothing here contacts a source: see ``opencheck/source_health.py``.
    Same contract as /sources: public, unauthenticated, undecorated — a
    cached dict dump.
    """
    payload = await source_health.load()
    return JSONResponse(payload, headers={"Cache-Control": "public, max-age=3600"})
