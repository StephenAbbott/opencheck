"""Lookup endpoints — /lookup, /lookup-stream, /deepen, /report."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time

import httpx
from dataclasses import dataclass, field as dc_field
from typing import Any, AsyncIterator

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field
from sse_starlette.sse import EventSourceResponse

from .. import __version__
from .. import bods as _bods
from .. import paid_sources as _paid
from .. import plugins as _plugins
from .. import identifiers
from .. import degradation as _degradation
from .. import outbound_rate as _outbound_rate
from .. import provenance as _provenance
from .. import consistency, consistencystats, signalstats
from ..provenance import Provenance
from ..bods import unique_statements, validate_shape
from ..sources.base import LookupDeriver, raw_redaction_notice
from ..sources.ccew import CCEW_RA_CODE as _CCEW_RA_CODE
from ..sources.ccew import charity_for_company as _ccew_charity_for_company
from ..sources.ccni import CCNI_RA_CODE as _CCNI_RA_CODE
from ..sources.corporations_canada import CA_CORP_RA_CODE as _CA_CORP_RA_CODE
from ..sources.req_quebec import FEDERAL_KEY_PREFIX as _REQ_FEDERAL_KEY_PREFIX
from ..sources.req_quebec import federal_key as _req_quebec_federal_key
from ..sources.fintrac_msb import provincial_key as _fintrac_provincial_key
from .. import bods_data
from ..config import get_settings
from ..secret_scrub import describe_exception, scrub
from ..cross_check import NameScreen, assess_cross_source_names
from ..findings import (
    finding_bods_gleif,
    finding_climatetrace,
    finding_companies_house,
    finding_everypolitician,
    finding_gleif,
    finding_openaleph,
    finding_opencorporates,
    finding_ted_eu,
    finding_wikidata,
)
from ..ftm import subject_to_ftm_entity
from ..gleif_throttle import GleifRateLimitedError
from ..licensing import signal_source_ids
from .. import bot_gate
from ..icij_check import assess_icij_names
from ..names import normalise_name
from ..openaleph_check import assess_openaleph_names
from .. import lei_registration as _lei_registration
from .. import lei_successor as _lei_successor
from ..subject_profile import build_subject_profile
from ..knowability import chain_for_lei as knowability_chain_for_lei
from .. import integrated_ownership as _integrated_ownership
from .. import latin_names as _latin_names
from .. import ownership_answer as _ownership_answer
from .. import proprietary as _proprietary
from .. import disclosure as _disclosure
from ..coverage import source_coverage as _source_coverage
from .. import sanctions_ownership as _sanctions_ownership
from ..bods.lifecycle import today_iso as _today_iso
from .. import listing as _listing
from .. import form13f as _form13f
from .. import production_locations as _production_locations
from .. import tax_reports as _tax_reports
from .. import ra_codes as _ra_codes
from .. import register_links as _register_links
from .. import debarment as _debarment
from .. import sanction_dates as _sanction_dates
from .. import pep_merge as _pep_merge
from .. import joint_bo as _joint_bo
from .. import register_roles as _register_roles
from .. import shared_address as _shared_address
from .. import sector_exposure as _sector_exposure
from .. import unread_parties as _unread_parties
from ..subject_identity import subject_identity
from ..verdict import build_verdict
from ..reconcile import possibly_same_entities, reconcile
from .. import pipelinestats as _pipelinestats
from ..cross_check import CHECK_NAME as _CROSS_CHECK, RELATED_PEP
from ..icij_check import CHECK_NAME as _ICIJ_CHECK
from ..openaleph_check import CHECK_NAME as _OPENALEPH_CHECK
from ..risk import (
    DegradedSource,
    RiskSignal,
    assess_bundle,
    assess_hits,
    assess_subject_record,
)
from ..risk import merge_listed_jurisdiction as _risk_merge_listed
from ..risk import merge_non_eu_jurisdiction as _risk_merge_non_eu
from ..risk import merge_subsidiary_listed_jurisdiction as _risk_merge_subsidiary_listed
from ..risk import STATE_OWNERSHIP_CODES, merge_state_signals
from ..signal_fold import fold_same_record
from ..bods import republished as _republished
from ..bods.declaration import apply_network_subjects, network_subjects, stamp_bundle
from ..bods.refs import resolve_signal_references
from ..bods.state_bodies import classify_government_entities
from ..ratelimit import default_tier, limiter, lookup_tier
from ..sources import REGISTRY, SearchKind, SourceHit, SourceInfo
from ..sources.eiti import us_ein_for_lei as eiti_us_ein_for_lei
from ..sources.eiti_zambia import tpin_for_lei as eiti_zambia_tpin_for_lei
from ..sources.opencorporates import repair_ocid
from ..sources.schemas import SourceSchemaError

# Phase 168: the per-source hit builders and the context they read moved to
# `hit_builders.py`. Imported back by name — tests and the pipeline below
# both reach for these directly, and moving code is not moving its address.
from .hit_builders import (  # noqa: F401
    _bh_acra_singapore,
    _bh_anaf_romania,
    _bh_apr_serbia,
    _bh_asp_moldova,
    _bh_austender,
    _bh_kimdis_greece,
    _bh_mtender_moldova,
    _bh_prozorro_ukraine,
    _bh_chilecompra,
    _bh_compras_gov_br,
    _bh_bg_ppa,
    _bh_seao_quebec,
    _bh_grants_canada,
    _bh_dgcp_dominican,
    _bh_find_tender_uk,
    _EITI_IDENTIFIER_KEY_BY_COUNTRY,
    _LookupCtx,
    _PERSON_CAPABLE_SOURCES,
    _REGISTRATION_SOURCES,
    _REGISTRATION_SOURCE_INDEX,
    _REGISTRY_SOURCES,
    _REGISTRY_SOURCE_INDEX,
    _RegistrySource,
    _WIKIRATE_IDENTIFIER_KEYS,
    _bh_abr_australia,
    _bh_ares,
    _bh_ariregister,
    _bh_bce_belgium,
    _bh_bods_gleif,
    _bh_bolagsverket,
    _bh_borme,
    _bh_brreg,
    _bh_cac_nigeria,
    _bh_eiti_assessment,
    _bh_climatetrace,
    _bh_cnpj_brazil,
    _bh_companies_house,
    _bh_corporations_canada,
    _bh_cr_hongkong,
    _bh_gcis_taiwan,
    _bh_dart_korea,
    _bh_cro,
    _bh_cvr_denmark,
    _bh_dlcp_dc,
    _bh_ny_dos,
    _bh_ct_sots,
    _bh_rues_colombia,
    _bh_pa_dos,
    _bh_eiti,
    _bh_eiti_bo,
    _bh_eiti_soe,
    _bh_eiti_zambia,
    _bh_estma,
    _bh_nrgi_noc,
    _bh_firmenbuch,
    _bh_gemi_greece,
    _bh_inpi,
    _bh_sirene,
    _bh_jar_lithuania,
    _bh_krs_poland,
    _bh_kvk,
    _bh_malta_mbr,
    _bh_meip,
    _bh_mca_india,
    _bh_nz_companies,
    _bh_opencorporates,
    _bh_opencorporates_mismatch,
    _bh_prh,
    _bh_rpo_slovakia,
    _bh_rpvs_slovakia,
    _bh_ruz_slovakia,
    _bh_sudreg_croatia,
    _bh_ted_eu,
    _bh_ur_latvia,
    _bh_wikidata,
    _bh_wikirate,
    _bh_zefix,
    _collect_registry_sources,
    _extract_edgar_cik,
    _hit,
    _local_id_for,
    registration_key as _registration_key,
)

# Phase 246: the replay cache, the pipeline gate, the flights and the fold live
# in ``opencheck/lookup_replay.py``; the FullCheck expansion endpoints in
# ``routers/expand.py``. Re-exported here because saved reports, share cards,
# batch, the MCP tools and the tests reach them through this module. The cache
# and in-flight dicts are the same objects under both names; a module-level
# setting (``_QUEUE_POLL_S``) must be patched where it is read, in
# ``lookup_replay``.
from ..lookup_replay import (  # noqa: F401  (re-exported)
    DEEPEN_TOP_MAX,
    LookupEvent,
    _Flight,
    _GATE,
    _IN_FLIGHT,
    _PipelineBusyError,
    _PipelineGate,
    _QUEUE_POLL_S,
    _REFUNDED_STATUSES,
    _REPLAY_CACHE,
    _REPLAY_MAX_ENTRIES,
    _REPLAY_TTL_SECONDS,
    _ReplayEntry,
    _TRANSIENT_EVENTS,
    _Waiter,
    _gate,
    _invalidate_replay,
    _knowability_payload,
    _lookup_pipeline_cached,
    _queue_wait_for,
    _replay_key,
    _run_flight,
    clamp_deepen_top,
    fold_lookup_events,
    pipelines_queued,
    pipelines_running,
    replay_entry,
)
from ..graph_shape import (  # noqa: F401  (re-exported, Phase 246)
    _count_parties,
    _graph_shape,
    _identifier_keys,
)
from .national_id import (  # noqa: F401  (re-exported, Phase 246)
    NationalIdMatch,
    ResolveNationalIdResponse,
    _RA_BY_COUNTRY,
    _resolve_national_id_impl,
    resolve_national_id,
)

router = APIRouter()

_LOG = logging.getLogger(__name__)


def _fmt_source_error(exc: Exception) -> str:
    """Format a source fetch exception for the errors dict and SSE events.

    Never ``str(exc)`` directly: an httpx status error's message is the full
    request URL, and two adapters authenticate in the query string. See
    :mod:`opencheck.secret_scrub`.
    """
    if isinstance(exc, SourceSchemaError):
        return f"Source API changed — {scrub(str(exc))}"
    if isinstance(exc, (_paid.CallBudgetSpent, _paid.OrderPending)):
        # OpenCheck's own sentence (``paid_sources``): a count and a date, or
        # the adapter's word that an order is waiting. No URL, no secret.
        return scrub(str(exc.args[0]) if exc.args else "")
    return describe_exception(exc)


def _mapper_for(source_id: str) -> Any | None:
    """BODS mapper for a source, by convention: ``opencheck.bods.map_<id>``.

    Adding ``map_<name>()`` to bods/mapper.py (exported via bods/__init__)
    is all it takes to wire a mapper — there is no hand-maintained dict.
    """
    mapper = getattr(_bods, f"map_{source_id}", None)
    if mapper is None:
        # A source shipped as a plugin (opencheck/plugins.py) brings its own.
        mapper = _plugins.mapper_for(source_id)
    return mapper

async def _fetch_with_provenance(
    adapter: Any, hit_id: str, **kwargs: Any
) -> tuple[dict[str, Any], Provenance]:
    """Fetch a source payload and record where it actually came from.

    The recorder is populated by ``Cache`` reads and ``build_client()`` calls
    made anywhere beneath this await, so adapters need no changes. Each source
    is dispatched in its own asyncio task, and a task copies the context on
    creation, so concurrent fetches cannot see each other's observations.
    """
    with _provenance.recording() as recorder:
        raw = await adapter.fetch(hit_id, **kwargs)
    is_stub = bool(raw.get("is_stub")) if isinstance(raw, dict) else False
    return raw, recorder.resolve(is_stub=is_stub)


def _stamp(hit: SourceHit | None, prov: Provenance | None) -> SourceHit | None:
    """Attach resolved provenance to a hit before it leaves the pipeline."""
    if hit is None:
        return None
    if prov is not None:
        hit.liveness = prov.liveness
        hit.retrieved_at = prov.retrieved_at
    return hit


async def _run_source(src_id: str, coro: Any) -> tuple[str, Any, Provenance]:
    """Await one dispatched source inside its own provenance scope.

    The one way a dispatched source is run — by the lookup pipeline and by the
    per-source retry (``/lookup-source``). Cache reads and HTTP client
    construction beneath this await record themselves into the scope, so the
    resolved value describes what this source actually did. A timeout or a
    failure comes back as the exception, with stub provenance: nothing was
    read. Until Phase 331 the retry awaited the same coroutine with no scope
    at all, so every retried result read "stub" with no retrieval date.
    """
    budget = _source_budget(src_id)
    with _provenance.recording() as recorder:
        try:
            result = await asyncio.wait_for(coro, timeout=budget)
        except asyncio.TimeoutError:
            return src_id, TimeoutError(
                f"source exceeded its {budget:.0f}s time budget"
            ), _provenance.STUB_PROVENANCE
        except Exception as exc:  # noqa: BLE001
            return src_id, exc, _provenance.STUB_PROVENANCE
    is_stub = bool(result.get("is_stub")) if isinstance(result, dict) else False
    return src_id, result, recorder.resolve(is_stub=is_stub)


def _source_error_type(exc: Exception) -> str:
    """The ``error_type`` a ``source_error`` event names for ``exc``."""
    if isinstance(exc, SourceSchemaError):
        return "schema_changed"
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, _paid.CallBudgetSpent):
        return _paid.ERROR_TYPE_BUDGET_SPENT
    if isinstance(exc, _paid.OrderPending):
        return _paid.ERROR_TYPE_PENDING
    return "fetch_error"


#: Search-style adapters whose result is already a list of hits.
_LIST_RESULT_SOURCES = ("opensanctions", "openaleph")


@dataclass
class _SourceOutcome:
    """What one dispatched source amounts to on the report (Phase 331).

    ``hits`` are stamped with ``provenance``; ``provenance`` is the entry the
    run's ``source_liveness`` carries for the source. A source with a stored
    Open Ownership bundle that failed or came back empty is served from the
    bundle, and its provenance is the bundle's (a snapshot with its publication
    date), not the failed attempt's stub. ``error`` is set only when nothing
    could be shown.
    """

    source_id: str
    hits: list[SourceHit]
    provenance: Provenance
    error: str | None = None
    error_type: str | None = None
    #: Seconds until an ordered report is worth asking for again
    #: (``paid_sources.OrderPending``); ``None`` otherwise.
    retry_after_s: int | None = None


def _source_outcome(
    source_id: str, result: Any, prov: Provenance, ctx: "_LookupCtx"
) -> _SourceOutcome:
    """Turn one source's result into hits — shared by the pipeline and the retry.

    One function, so ``/lookup-source`` cannot read a result differently from
    the run it retries: the same stamping, the same list-source filter and the
    same stored-bundle fallback.
    """
    if isinstance(result, Exception):
        # A stored OO bundle is canonical — serve it instead of surfacing the
        # live error (e.g. a Companies House outage).
        bkey = _stored_bundle_key(source_id, ctx)
        if bkey is not None:
            return _SourceOutcome(
                source_id,
                [_stored_bundle_hit(source_id, bkey, ctx)],
                _stored_bundle_provenance(source_id, bkey),
            )
        error_type = _source_error_type(result)
        if isinstance(result, (_paid.CallBudgetSpent, _paid.OrderPending)):
            # Recorded with its own reason, so the verdict and the MCP
            # CAUTION say why the source has no answer rather than calling it
            # an upstream error (``add_source_errors`` skips a covered source).
            _degradation.record(
                source_id,
                _degradation.SOURCE_ERROR_DETAIL,
                reason=(
                    _degradation.REASON_PENDING
                    if isinstance(result, _paid.OrderPending)
                    else _degradation.REASON_BUDGET_SPENT
                ),
            )
        return _SourceOutcome(
            source_id, [], prov,
            error=_fmt_source_error(result),
            error_type=error_type,
            retry_after_s=(
                result.retry_after_s if isinstance(result, _paid.OrderPending) else None
            ),
        )

    if source_id in _LIST_RESULT_SOURCES:
        list_hits = (
            [h for h in result if not h.is_stub] if isinstance(result, list) else []
        )
        for sh in list_hits:
            _stamp(sh, prov)
        if not list_hits:
            unanswered = _unanswered_outcome(source_id, prov)
            if unanswered is not None:
                return unanswered
        return _SourceOutcome(source_id, list_hits, prov)

    hit = _stamp(_build_result_hit(source_id, result, ctx), prov)
    if hit is None:
        # No live hit (stub / not found). If a stored OO bundle exists,
        # surface it anyway so the source card isn't lost to a live outage.
        bkey = _stored_bundle_key(source_id, ctx)
        if bkey is not None:
            # Keyed: without `bkey` the helper cannot open the bundle and
            # falls back to a dateless "Open Ownership bulk dataset", so the
            # one thing a snapshot most needs to say — when it was published
            # — went missing.
            bprov = _stored_bundle_provenance(source_id, bkey)
            return _SourceOutcome(
                source_id, [_stored_bundle_hit(source_id, bkey, ctx)], bprov
            )
        unanswered = _unanswered_outcome(source_id, prov)
        if unanswered is not None:
            return unanswered
        return _SourceOutcome(source_id, [], prov)
    return _SourceOutcome(source_id, [hit], prov)


def _unanswered_outcome(source_id: str, prov: Provenance) -> _SourceOutcome | None:
    """A source that produced nothing because it could not reach its upstream.

    The adapter degraded instead of raising (Phase 324): it recorded a
    ``source_fetch`` degradation and returned a stub. Until 27 Oct 2026 that
    read as an answer with no record — KvK was listed under "Answered with no
    record", counted as answered, and had no card to retry from, while the
    degraded-sources notice above said it had been rate-limited. It is a
    source that did not answer, so it is reported as one: an error carrying
    the adapter's own sentence (never an entity name — the degradation rule),
    a ``timeout`` or ``fetch_error`` type, and the Try again card.
    """
    failure = _degradation.unanswered_fetch(source_id)
    if failure is None:
        return None
    return _SourceOutcome(
        source_id, [], prov,
        error=failure.detail,
        error_type=(
            "timeout" if failure.reason == _degradation.REASON_TIMEOUT else "fetch_error"
        ),
    )


_NC_LICENSES = {"CC-BY-NC-4.0", "CC-BY-NC-SA-4.0"}

# 20-char ISO 17442 LEI shape (shared; see opencheck/identifiers.py). Check
# digits are additionally enforced via lei_check_digit_error when
# OPENCHECK_IDENTIFIER_CHECKSUMS_ENFORCED is on (the default).
_LEI_SHAPE = identifiers.LEI_PATH_SHAPE


class SearchResponse(BaseModel):
    query: str
    kind: SearchKind
    hits: list[SourceHit]
    errors: dict[str, str]
    cross_source_links: list[dict[str, Any]]
    risk_signals: list[dict[str, Any]]


class DeepenResponse(BaseModel):
    """One source's full record for one hit — the Data drawer's payload."""

    #: Adapter id of the source read.
    source_id: str
    #: The adapter-local id of the record read (``SourceHit.hit_id``).
    hit_id: str
    #: The source's own payload, as fetched — redacted to a notice for a
    #: source whose licence forbids republishing it (OpenCorporates).
    raw: dict[str, Any]
    #: The BODS v0.4 statements mapped from this one source's record.
    bods: list[dict[str, Any]]
    #: Shape problems the BODS validator found in ``bods`` — empty when clean.
    bods_issues: list[str]
    #: The source's licence identifier (``OGL-3.0``, ``CC-BY-NC-4.0`` …).
    license: str
    #: A per-record licence notice the adapter attached (a non-commercial
    #: source's wording), or None.
    license_notice: str | None = None
    #: The signals this one source's record produced on its own — never the
    #: cross-source RELATED_* screens, which need the merged graph.
    risk_signals: list[dict[str, Any]] = []


class ReportResponse(BaseModel):
    """Aggregate post-search synthesis for a single subject."""

    #: What was looked up: the LEI, the ``SCHEME:id`` register reference or
    #: the search string.
    query: str
    #: ``entity`` or ``person`` — what the query names.
    kind: SearchKind
    #: One ``SourceHit`` per source that answered with a record or a note card.
    hits: list[SourceHit]
    #: Sources that failed, keyed by source id, each a secret-scrubbed one-line
    #: error. A source here is also a ``degraded_sources`` entry.
    errors: dict[str, str]
    #: Confirmed bridges between hits that describe the same subject — one
    #: ``CrossSourceLink`` per shared identifier (see *Objects inside lists*).
    cross_source_links: list[dict[str, Any]]
    #: Every ``RiskSignal`` the run produced, after merging — see *Risk
    #: signals and degraded sources*.
    risk_signals: list[dict[str, Any]]
    #: The merged BODS v0.4 bundle: every deepened source's statements, one
    #: per id, the subject's own records folded onto one node.
    bods: list[dict[str, Any]]
    #: Shape problems the BODS validator found in ``bods`` — empty when clean.
    bods_issues: list[str]
    #: Licence notices, each ``source_id`` / ``hit_id`` / ``notice`` — a
    #: non-commercial source's wording to carry with the data: one per record
    #: read, and one for a source only the risk signals quote.
    license_notices: list[dict[str, str]]
    #: Name-only "likely same" entity candidates (same name + jurisdiction, no
    #: shared identifier) — human-review suggestions, never auto-merges.
    possibly_same_entities: list[dict[str, Any]] = []
    #: Derived risk checks that did not fully run for this result (issue
    #: #50) — empty when every screen completed. Each record carries
    #: source_id / check / affected_signals / detail / reason (closed
    #: vocabulary: upstream_error, timeout, not_configured, rate_limited,
    #: truncated, budget_spent, pending).
    #: An empty risk_signals list with a non-empty degraded_sources list
    #: is NOT a clean screen. Never contains related-party names.
    degraded_sources: list[dict[str, Any]] = []
    #: Informational related-party matches from OpenAleph percolation
    #: (Phase 96): attributed, similarity-gated hits whose topics map to no
    #: RELATED_* code — leak/court collections, poi, corp.disqual. Each
    #: entry carries statement_id / matched_name / collection / url /
    #: surface_form. Name-derived — never identifier corroboration.
    openaleph_screening: list[dict[str, Any]] = []
    #: How current each source's payload is, keyed by source_id: liveness
    #: ('live' / 'cached' / 'snapshot' / 'curated' / 'stub'), a display label,
    #: the retrieval time OpenCheck actually observed (null when nothing was
    #: fetched) and a short detail string. Sibling to degraded_sources: data
    #: that is not current must not read as live, just as a check that could
    #: not run must not read as clean. Per-hit values ride on each SourceHit.
    source_liveness: dict[str, dict[str, Any]] = {}
    #: How big the mapped graph is: companies / people / relationships across
    #: the sources that answered (deduplicated by statementId), plus the
    #: longest ownership chain the risk layer measured, or null when it did
    #: not. Counts what this check holds — never what a deeper one might find.
    graph_shape: dict[str, Any] = {}
    #: One deterministic sentence stating what the check found — see
    #: ``opencheck.verdict``. Rendered at the top of the report, above the
    #: evidence and above the AI summary. Template-built, never a model
    #: call, and defaulted so replayed payloads recorded before Phase 122
    #: still validate.
    verdict: str | None = None
    #: What the registers say the subject *is* (Phase 154): legal form,
    #: register status, founding date and registered address, each with the
    #: sources stating it and their independent count — read from the
    #: subject's own entity statements only (``opencheck.subject_profile``).
    #: Facts, never findings. None for a name search or before any source
    #: has been deepened.
    subject_profile: dict[str, Any] | None = None
    #: What is knowable about a company in the subject's jurisdiction
    #: (Phase 224): the dated statement from ``opencheck.knowability`` —
    #: who may see beneficial owners there, what the register records, and
    #: what OpenCheck reads of it — as the ``knowability`` stream event
    #: carried it, plus ``as_of``. Describes, never judges; nothing here is
    #: a signal. Frozen at run time so a saved report replays the sentence
    #: that was true that day. None for a name search, for a payload recorded
    #: before this field existed, or when the subject's jurisdiction is unknown.
    knowability: dict[str, Any] | None = None
    #: What is knowable along the ownership path (Phase 226): ``subject``
    #: (the subject's code), ``codes`` (every jurisdiction on the upward walk
    #: from the subject, subject first then path order, ended links included)
    #: and one ``statements[]`` entry per code, plus ``as_of`` — as the
    #: ``knowability_chain`` stream event carried it, frozen at run time. The
    #: chain is the run's own depth (the deepened sources); FullCheck extends
    #: it client-side as it expands. Describes, never judges. None for a
    #: payload recorded before this field existed.
    knowability_chain: dict[str, Any] | None = None
    #: Integrated ownership along the path (Phase 339): for every party
    #: above the subject, how much of it that party holds directly and
    #: through companies it holds, one figure per source, never added across
    #: sources (``opencheck.integrated_ownership``). ``holders[]`` with
    #: ``status`` (current / voting_rights_only / formerly) and ``figures[]``,
    #: plus ``method``, ``description``, ``credit`` and ``as_of`` — frozen at
    #: run time. ``matched_by`` "name" marks a holder two sources name with no
    #: shared identifier: one row, each figure with its own ``party``. Context only: no threshold, never a signal. None for a
    #: payload recorded before this field existed.
    integrated_ownership: dict[str, Any] | None = None
    #: What each source says about the subject's owners — one normalised
    #: value per source (``opencheck.disclosure``): ``sources[<id>]`` with
    #: ``values`` and ``entries`` (``value``, ``covers``, ``count``,
    #: ``details``, ``reasons``), ``not_covered`` and ``as_of``. Folded from
    #: the ``disclosure_status`` event as recorded. Describes; raises nothing.
    disclosure_status: dict[str, Any] | None = None
    #: "Who owns and controls it?" as one fixed-template sentence, with the
    #: holders, the bar, a small diagram, how far the chain goes and what
    #: another source says (``opencheck.ownership_answer``). ``comparison``
    #: sets the sources side by side: a row per owner, a cell per source, and
    #: the BODS statements behind the cells (``opencheck.owner_comparison``).
    #: Two figures that differ are marked, never averaged or chosen between.
    #: None when no source names an owner. The
    #: ``ownership_answer`` event as recorded. Never a model call; raises
    #: nothing. ``paths`` is the path to the top: one route per last known
    #: owner, that owner first and the company last, with what each step holds
    #: in the next, who says so and why the path ends there
    #: (``opencheck.ownership_paths``). Absent from runs recorded before
    #: 23 Dec 2026. A name filed in another script is followed by its Latin
    #: form in brackets; ``latin_note`` says when one is a transliteration.
    #: ``amlr`` is what the EU AML Regulation's tests find, for a company in an
    #: EU member state: groups of people under one article each
    #: (``opencheck.amlr_answer``). None elsewhere.
    ownership_answer: dict[str, Any] | None = None
    #: The subject's primary stock-exchange listing (Phase 236), from LSEG
    #: PermID: ``status`` ("listed" / "not_listed" / "unavailable"),
    #: ``quote`` (ticker, MIC, RIC, security name, PermID ids), ``exchange``
    #: (name + country, or None for a venue OpenCheck has no name for),
    #: ``link`` (a verified venue page, or None) and ``as_of`` — as the
    #: ``listing`` stream event carried it, frozen at run time
    #: (``opencheck.listing``). "unavailable" carries ``reason`` and a
    #: secret-scrubbed ``detail`` and is never "not listed" nor a degraded
    #: source. None when no PermID key is configured, or for a payload
    #: recorded before this field existed.
    listing: dict[str, Any] | None = None
    #: Institutional shareholders from SEC Form 13F (Phase 334): the positions
    #: investment managers reported in the company's securities, as the
    #: ``form13f`` stream event carried them, frozen at run time
    #: (``opencheck.form13f``). ``status`` "found" (``securities[]``, each with
    #: its top twenty ``positions``) or "out_of_date". **Not beneficial
    #: ownership**: never in ``bods``, never read by a signal or the verdict,
    #: never totalled. None when there is no index or no matched security.
    form13f: dict[str, Any] | None = None
    #: Production locations on Open Supply Hub (the Open Supply Hub ticket):
    #: the OS IDs GLEIF and Open Supply Hub's monthly file pairs with the LEI,
    #: as the ``production_locations`` stream event carried them, frozen at run
    #: time (``opencheck.production_locations``). Each location is ``site``
    #: (the LEI is its own legal entity) or ``parent`` (the company is named
    #: as its parent company) — **never ownership**: not in ``bods``, never
    #: read by a signal or the verdict. None when the file names no location.
    production_locations: dict[str, Any] | None = None
    #: Links to the group's pages on Taxplorer, which collects public
    #: country-by-country tax reports (the Taxplorer ticket), as the
    #: ``tax_reports`` stream event carried them, frozen at run time
    #: (``opencheck.tax_reports``). ``reports[]`` holds ``group``, ``parent``
    #: and ``url``; no tax figure is copied. OpenCheck matched the parent's
    #: legal name and country, Taxplorer publishes no LEI. Never in ``bods``,
    #: never read by a signal or the verdict. None when no match names the LEI.
    tax_reports: dict[str, Any] | None = None
    #: The subject's own page on its home register (Phase 296): ``source_id``,
    #: ``register``, ``identifier``, ``url`` and, on an LEI run, ``ra_code`` —
    #: as the anchor event carried it, built from the LEI record's
    #: registration authority and number alone (``opencheck.register_links``),
    #: so it is present even when that register's adapter did not answer.
    #: None when OpenCheck has no per-company address for the register, or for
    #: a payload recorded before this field existed.
    register_record: dict[str, Any] | None = None
    #: Proprietary sources that took part in the run but are left out of this
    #: copy — an export, a saved report or an AI summary — because their
    #: licence does not allow passing their data on (``opencheck.proprietary``,
    #: ``OPENCHECK_SHARE_PROPRIETARY``). Empty on the instance's own answers.
    withheld_sources: list[str] = []


class LookupResponse(ReportResponse):
    """Same shape as /report, with the LEI echoed back and the GLEIF
    bundle surfaced separately so the UI doesn't have to dig for it."""

    #: The LEI the run was anchored on.
    lei: str
    #: GLEIF's legal name for it.
    legal_name: str | None = None
    #: The legal name in Latin letters, when it is filed in another script.
    legal_name_latin: str | None = None
    #: Where that reading comes from: ``source_name``, ``gleif_name`` or
    #: ``transliteration``.
    legal_name_latin_basis: str | None = None
    #: GLEIF's jurisdiction code — ISO 3166-1 alpha-2, or 3166-2 for a US
    #: state (``US-DE``).
    jurisdiction: str | None = None
    #: The register numbers derived from the LEI record for dispatching the
    #: national adapters, keyed by the adapter's lookup key (``gb_coh``,
    #: ``no_orgnr`` …). Dispatch keys, not corroborated identifiers.
    derived_identifiers: dict[str, str] = {}
    #: True when served from the short-lived replay cache rather than a fresh
    #: run. ``?refresh=true`` always yields a fresh run.
    replayed: bool = False
    #: The wall-clock completion time of the original run when ``replayed``;
    #: None on a live run, so a live run is never badged as cached.
    fetched_at: str | None = None
    # Phase 164: the source ids the pipeline announced as applicable to this
    # company (the ``sources_applicable`` stream event; the GLEIF anchor is
    # never in it — Phase 126/156). Lets a JSON consumer build the Phase 156
    # coverage sentence without the stream.
    sources_applicable: list[str] = []
    #: The related parties a screen did not read: one row per screen
    #: (``check``) and per ``source_id`` that failed to read them, where
    #: ``opencheck`` is OpenCheck's own per-lookup limit. Each of ``parties``
    #: has the ``statement_ids`` in ``bods`` that describe it, and ``former``.
    #: Ids only: read the name from the statement. ``degraded_sources`` says
    #: how many and why.
    parties_not_screened: list[dict[str, Any]] = []
    #: Sources that apply to this company and were not asked, because this
    #: instance fetches them only when a reader asks (``paid_sources``, Step 6
    #: of the "OpenCheck Out" ticket): each ``source_id`` / ``source_name``.
    #: ``GET /lookup-source?lei=…&source_id=…`` asks one. Not in
    #: ``sources_applicable`` and not counted as answered or failed.
    on_demand_sources: list[dict[str, str]] = []
    # Phase 216: the wall-clock UTC completion time of the run this response
    # was folded from — set for live and replayed runs alike (``fetched_at``
    # stays replay-only, so a live run is never badged as cached). It names
    # the run: a saved report is taken from the replay cache only when the
    # caller's ``run_completed_at`` matches the held run's, and the narrative
    # cache records which run a summary was written from.
    run_completed_at: str | None = None


@router.get("/deepen", response_model=DeepenResponse)
@limiter.limit(default_tier)
async def deepen(
    request: Request,
    response: Response,
    source: str = Query(..., description="Adapter id, e.g. 'companies_house'"),
    hit_id: str = Query(..., description="Adapter-local hit id"),
    legal_name: str | None = Query(
        None,
        max_length=300,
        description=(
            "The company's legal name, as a lookup would pass it from GLEIF. "
            "Used only by registers that take one: KvK, whose open data has no "
            "name, maps nothing without it; others check it against the "
            "register's own name. Applies to this response only."
        ),
    ),
    gb_coh: str | None = Query(
        None,
        pattern=r"^[A-Za-z0-9]{8}$",
        description=(
            "The company's Companies House number, as a lookup derived it. With "
            "it, a role in a Wikidata or OpenCorporates record is read against "
            "the officers Companies House lists, as the lookup reads it: closed "
            "on the resignation date, or marked not confirmed as current."
        ),
    ),
) -> DeepenResponse:
    """Fetch the full record for a single hit and map to BODS v0.4."""

    adapter = REGISTRY.get(source)
    if adapter is None:
        raise HTTPException(status_code=404, detail=f"unknown source {source!r}")

    # Stored OO bundle is canonical — consult it first so a live-fetch failure
    # (e.g. a Companies House outage) still serves the stored graph.
    override = _bods_data_override(source, hit_id)
    # Phase 326: hand on a supplied legal name the way a lookup does, to the
    # registers that take one. A register that remembers names (KvK) is told
    # not to: a caller's name must not reach the next reader of that number.
    fetch_kwargs: dict[str, Any] = _legal_name_kwargs(adapter, legal_name)
    if fetch_kwargs and adapter.remembers_legal_name:
        fetch_kwargs["remember_name"] = False
    try:
        raw, prov = await _fetch_with_provenance(adapter, hit_id, **fetch_kwargs)
    except HTTPException:
        raise
    except Exception as exc:
        if override is None:
            # An upstream that did not answer is a bad gateway, said with the
            # cause — never the app's bare 500. An httpx timeout stringifies
            # to "", which is how Corning's ny_dos read reached the BODS
            # quality sweep of 26 Oct 2026 as "Internal server error: ".
            raise HTTPException(
                status_code=502,
                detail=f"{source} did not answer: {describe_exception(exc)}",
            ) from exc
        raw, prov = {"is_stub": True}, _provenance.STUB_PROVENANCE

    bods: list[dict[str, Any]] = []
    issues: list[str] = []
    if override is not None:
        bods = unique_statements(override)
        issues = validate_shape(bods)
        prov = _stored_bundle_provenance(source, hit_id)
    else:
        mapper = _mapper_for(source)
        if mapper and not raw.get("is_stub"):
            with _provenance.mapping_provenance(prov):
                # Materialised INSIDE the scope (Phase 314). Most mappers are
                # generators: assigned bare, the statements were only built
                # when ``unique_statements`` drained them below, after the
                # scope had closed, so every one was dated today with no
                # ``retrievedAt`` whatever the fetch had recorded.
                bundle: list[dict[str, Any]] = list(mapper(raw))
            # One statement per statementId (Phase 235).
            bods = unique_statements(bundle)
            issues = validate_shape(bods)

    # Phase 240: an owner whose LEI GLEIF files as a government is a state
    # body, whichever source named it — before the risk rules read the types.
    bods = classify_government_entities(bods, source_id=source)
    # The declaration-subject phase: every statement names the bundle's
    # subject. The drawer knows no LEI — the hit id and the bundle's own
    # identifiers are what name it here.
    bods = stamp_bundle(bods, source_id=source, hit_id=hit_id)
    if gb_coh and source in _register_roles.CHECKED_SOURCES:
        bods = _register_roles.reconcile_roles(
            bods, source_id=source, register=await _companies_house_officers(gb_coh)
        )
    info = adapter.info
    license_notice = _license_notice_for(info, raw)
    signals = resolve_signal_references(
        [s.to_dict() for s in assess_bundle(source, raw, bods, hit_id=hit_id)], bods
    )

    # Sources whose licence forbids raw re-publication (OpenCorporates) return a
    # redaction notice in place of the raw bundle; the BODS output is unaffected.
    response_raw = raw if adapter.republish_raw else raw_redaction_notice(source)

    return DeepenResponse(
        source_id=source,
        hit_id=hit_id,
        raw=response_raw,
        bods=bods,
        bods_issues=issues,
        license=info.license,
        license_notice=license_notice,
        risk_signals=signals,
    )


async def _companies_house_officers(number: str) -> _register_roles.OfficerList | None:
    """The register's officers for ``/deepen``'s ``gb_coh``, normally from the
    cache the lookup filled. A register that does not answer changes nothing:
    the drawer then shows the source's record as it is."""
    adapter = REGISTRY.get("companies_house")
    if adapter is None:
        return None
    try:
        raw = await adapter.fetch(number.upper())
    except Exception as exc:  # noqa: BLE001 — a refinement; never fail the drawer
        _LOG.info("deepen: no Companies House officers: %s", describe_exception(exc))
        return None
    return _register_roles.officer_list("companies_house", raw)


@router.get("/report", response_model=ReportResponse)
@limiter.limit(lookup_tier)
async def report(
    request: Request,
    response: Response,
    q: str = Query(..., min_length=1),
    kind: SearchKind = Query(SearchKind.ENTITY),
    deepen_top: int = Query(
        3, ge=0, le=10, description="How many top hits to deepen+map+assess."
    ),
) -> ReportResponse:
    """One-shot synthesis: search, reconcile, deepen top N, assess risk."""
    return await _build_report(q, kind, deepen_top)


async def _build_report(
    q: str, kind: SearchKind, deepen_top: int
) -> ReportResponse:
    """Shared by /report and /export. Same algorithm; same response shape."""
    from .search import _run_adapters  # avoid circular at module level

    # Open the scope BEFORE any adapter runs: a source that could not answer
    # from its own data records that here, and it is collected below alongside
    # the derived screens' degradations.
    _degradation.begin()
    # Likewise the outbound call budgets, for the same reason and with the same
    # lifetime: this function fans out across every adapter and then deepens
    # the top hits, so a rate-capped source can be asked several times in one
    # request and needs a per-request counter to spend from.
    _outbound_rate.begin()
    results, errors = await _run_adapters(q, kind)
    hits = [hit for adapter_hits in results.values() for hit in adapter_hits]
    links = [link.to_dict() for link in reconcile(hits)]
    search_signals = [s.to_dict() for s in assess_hits(hits)]

    deep_hits = [h for h in hits if not h.is_stub][:deepen_top]
    bods_all: list[dict[str, Any]] = []
    bods_issues: list[str] = []
    deepen_signals: list[dict[str, Any]] = []
    license_notices: list[dict[str, str]] = []

    deepen_tasks = {
        (h.source_id, h.hit_id): asyncio.create_task(
            _safe_deepen(h.source_id, h.hit_id)
        )
        for h in deep_hits
    }
    for (source_id, hit_id), task in deepen_tasks.items():
        try:
            bundle = await task
        except Exception as exc:  # noqa: BLE001
            errors.setdefault(source_id, _fmt_source_error(exc))
            continue
        if bundle is None:
            continue
        bods_all.extend(bundle["bods"])
        bods_issues.extend(bundle["bods_issues"])
        deepen_signals.extend(bundle["risk_signals"])
        if bundle.get("license_notice"):
            license_notices.append(
                {
                    "source_id": source_id,
                    "hit_id": hit_id,
                    "notice": bundle["license_notice"],
                }
            )

    bods_all = unique_statements(bods_all)  # one statement per id (Phase 235)

    # Seeded with whatever the source adapters recorded during the fetches
    # above — a source that could not answer from its own data says so there,
    # not only in the server log. The derived screens append to the same list.
    degraded: list[DegradedSource] = _degradation.collect()
    # Phase 241: and every source error, as in the lookup pipeline.
    _degradation.add_source_errors(
        degraded, errors, with_data={h.source_id for h in hits if not h.is_stub}
    )
    # The register fan-out is over, so the call budgets close with it. The
    # derived screens below talk to name-screening services, none of which
    # publish a per-minute quota this module governs.
    _outbound_rate.end()
    oa_screening: list[dict[str, Any]] = []
    cross_signals = [
        s.to_dict()
        for s in await assess_cross_source_names(bods_all, degraded=degraded)
    ]
    icij_signals = [
        s.to_dict() for s in await assess_icij_names(bods_all, degraded=degraded)
    ]
    oa_signals = [
        s.to_dict()
        for s in await assess_openaleph_names(
            bods_all, degraded=degraded, screening=oa_screening
        )
    ]
    # Phase 247: one PEP chip per person per upstream record, and PEPs by
    # virtue of the searched company's own role labelled as context.
    related = await _pep_merge.consolidate_pep_signals(
        cross_signals + oa_signals,
        subject_names=[q] if kind == SearchKind.ENTITY else [],
        subject_record_ids=[
            h.hit_id for h in hits if h.source_id == "opensanctions" and not h.is_stub
        ],
    )
    # The ban's authority, decision, reason and dates (``debarment``).
    related = await _debarment.describe_debarment_signals(related)
    # When each sanctions listing was made and last changed (``sanction_dates``).
    related = await _sanction_dates.describe_sanction_signals(related)
    # AMLA draft risk factor guidelines, Section 6 paras 6-7: co-owners of an
    # entity with a corroborated PEP, as context (``joint_bo``).
    related = related + _joint_bo.joint_bo_with_pep_signals(related, bods_all)

    all_signals = _merge_signals(
        search_signals, deepen_signals, related, icij_signals, bods=bods_all
    )

    return ReportResponse(
        query=q,
        kind=kind,
        hits=hits,
        errors=errors,
        cross_source_links=links,
        risk_signals=all_signals,
        bods=bods_all,
        bods_issues=bods_issues,
        license_notices=_with_signal_notices(license_notices, all_signals),
        possibly_same_entities=[p.to_dict() for p in possibly_same_entities(bods_all)],
        degraded_sources=[d.to_dict() for d in degraded],
        openaleph_screening=oa_screening,
        verdict=build_verdict(all_signals, [d.to_dict() for d in degraded]),
    )


# ---------------------------------------------------------------------------
# LEI-anchored lookup — one pipeline drives both /lookup and /lookup-stream
# ---------------------------------------------------------------------------
#
# ``_lookup_pipeline()`` is the ONLY place that resolves the GLEIF anchor,
# builds derived identifiers, dispatches adapters, converts results to
# SourceHits, deepens, and assesses risk. It yields ``(event, payload)``
# tuples; /lookup-stream serialises them as SSE and /lookup collects them
# into a LookupResponse. Until this refactor the two endpoints were
# hand-synchronised copies of each other — forgetting to edit both was a
# recurring bug (see the Corporations Canada regression fixed in 603c086).
#
# Adapters are self-describing: each national-register adapter declares its
# RA-code derivers (``lookup_derivers``), dispatch keys and legal-name flag
# on its class (see sources/base.py). The deriver table and dispatch specs
# below are built from the REGISTRY at import time, so wiring a new adapter
# into the lookup flow means declaring the spec on the adapter class and
# adding a ``_bh_<id>()`` hit builder here — nothing else.


# RA-code derivers declared by the adapters themselves, collected from the
# registry. GB is special-cased on jurisdiction in _build_derived() because
# UK records reliably carry registeredAs. Normalisers may raise ValueError
# for malformed local IDs — the source is then skipped.
_RA_DERIVERS: list[LookupDeriver] = [
    deriver
    for adapter in REGISTRY.values()
    for deriver in adapter.lookup_derivers
]

# Phase 296: RA code → the derived key its register's number is stored under,
# for the subject header's register link. Read off the same deriver table the
# dispatch uses (first deriver wins, as in _build_derived), plus Companies
# House's three authorities from ra_codes — so no RA code is copied here.
_IDENTIFIER_KEY_BY_RA: dict[str, str] = {}
for _deriver in _RA_DERIVERS:
    for _ra in _deriver.ra_codes:
        _IDENTIFIER_KEY_BY_RA.setdefault(_ra, _deriver.derived_key)
for _ra in (
    _ra_codes.RA_BY_COUNTRY["GB"],
    *(sub.ra_code for sub in _ra_codes.SUB_REGISTRIES["GB"]),
):
    _IDENTIFIER_KEY_BY_RA.setdefault(_ra, "gb_coh")


def _register_record(ctx: "_LookupCtx") -> dict[str, str] | None:
    """The subject's own page on its home register (Phase 296), or None.

    From the anchor's RA code and derived number alone, so the header can link
    to the register whether or not that register's adapter answered.
    """
    return _register_links.register_record_for_anchor(
        ctx.registered_at, ctx.derived, _IDENTIFIER_KEY_BY_RA
    )


def _build_derived(ctx: _LookupCtx, registered_at_id: str) -> None:
    """Populate ctx.derived from the GLEIF anchor record."""
    ctx.registered_at = (registered_at_id or "").strip().upper()
    ctx.derived["lei"] = ctx.lei
    # A GB record's registeredAs is a Companies House number, except under
    # the two Charity Commissions — England and Wales (RA000589) and Northern
    # Ireland (RA000701) — where it is a charity number.
    if (
        ctx.jurisdiction.upper() == "GB"
        and ctx.registered_as
        and ctx.registered_at not in (_CCEW_RA_CODE, _CCNI_RA_CODE)
    ):
        ctx.derived["gb_coh"] = ctx.registered_as
    # US federal EIN. Not on the GLEIF record -- GLEIF publishes a US
    # registeredAs as the *state* file number -- so it comes from the
    # committed EITI crosswalk. Derived here, before dispatch, because the
    # EITI adapter takes us_ein as a dispatch argument; the CIK-carrying
    # OpenCorporates result arrives long after that point.
    # startswith, not ==: GLEIF publishes a US jurisdiction as the ISO 3166-2
    # subdivision ("US-NJ" for Exxon Mobil), which is why the == test shipped
    # in Phase 155 never fired in production. The EDGAR paths further down
    # have always used startswith for the same reason.
    if ctx.jurisdiction.upper().startswith("US"):
        us_ein = eiti_us_ein_for_lei(ctx.lei)
        if us_ein:
            ctx.derived["us_ein"] = us_ein
    # Zambia ZRA TPIN (Phase 306), the same shape as the EIN: EITI's Zambian
    # identifications are TPINs and GLEIF files the PACRA number, so the TPIN
    # comes from the Zambia EITI portal index, which tied each Zambian LEI to
    # its TPIN by name. No key at all when the index has none.
    if ctx.jurisdiction.upper().startswith("ZM"):
        zm_tpin = eiti_zambia_tpin_for_lei(ctx.lei)
        if zm_tpin:
            ctx.derived["zm_tpin"] = zm_tpin
    if ctx.registered_as and registered_at_id:
        for deriver in _RA_DERIVERS:
            if registered_at_id in deriver.ra_codes:
                try:
                    ctx.derived[deriver.derived_key] = deriver.normalise(
                        ctx.registered_as
                    )
                except ValueError:
                    pass  # malformed local ID on the LEI record — skip source
                break
    # A federal corporation registered in Québec (the federal companies
    # ticket, 15 Dec 2026): GLEIF files the Corporations Canada number under
    # RA000072, and the REQ index's bridge — OpenCheck's own match on name
    # and incorporation date — names its NEQ. The dispatch key is
    # ``CA-CORP:<n>``, never a NEQ, so the GLEIF hit asserts nothing
    # (``_build_gleif_hit``) and the Québec cards say how the link was made.
    if ctx.registered_at == _CA_CORP_RA_CODE and "ca_qc_neq" not in ctx.derived:
        corp = str(ctx.derived.get("ca_corp_id") or "")
        if corp.isdigit():
            key = _req_quebec_federal_key(corp)
            if key:
                ctx.derived["ca_qc_neq"] = key
    # A company filed under a province's or territory's own register (not
    # Québec's, which the REQ deriver reads): FINTRAC's MSB registry files
    # the province and number (the FINTRAC MSB ticket, 21 Dec 2026). A key,
    # not a deriver: no OpenCheck adapter reads those registers themselves.
    if ctx.registered_as and "ca_prov_reg" not in ctx.derived:
        prov = _fintrac_provincial_key(ctx.registered_at, ctx.registered_as)
        if prov:
            ctx.derived["ca_prov_reg"] = prov
    # A charitable company files its Companies House number with GLEIF; the
    # charity register maps it back to its charity (the CCEW charities
    # wiring), so the charity's record is read as well. The GLEIF hit does
    # not assert the charity number it did not file (``_build_gleif_hit``).
    if "gb_chc" not in ctx.derived and ctx.derived.get("gb_coh"):
        charity = _ccew_charity_for_company(ctx.derived["gb_coh"])
        if charity:
            ctx.derived["gb_chc"] = charity


def _edgar_hit(cik: str, legal_name: str) -> SourceHit:
    return _hit(
        "sec_edgar", cik,
        name=legal_name or "",
        summary=f"CIK {cik} · US listed company",
        identifiers={"edgar_cik": cik},
        raw={"cik": cik, "name": legal_name or ""},
    )


def _build_gleif_hit(ctx: _LookupCtx, gleif_bundle: dict[str, Any]) -> SourceHit:
    # wikidata_qid (and ocid / edgar_cik) are intentionally omitted from the
    # GLEIF hit identifiers: they are sourced from Wikidata / OpenCorporates,
    # not GLEIF. Including them would make the reconciler show "gleif" as a
    # confirmer of identifiers it does not actually publish.
    identifiers = {"lei": ctx.lei}
    for key, value in ctx.derived.items():
        if key not in ("lei", "ocid", "wikidata_qid", "edgar_cik"):
            identifiers[key] = value
    # A Business Number GLEIF filed under the federal authority derives the
    # dispatch key ``BN<9 digits>`` — not a corporation number, and not a
    # spelling GLEIF publishes. The Corporations Canada hit asserts the
    # corporation it resolves to; GLEIF asserts nothing here.
    # A charity number reached through a charitable company's Companies
    # House number is the register's, not GLEIF's.
    if "gb_chc" in identifiers and ctx.registered_at != _CCEW_RA_CODE:
        del identifiers["gb_chc"]
    if str(identifiers.get("ca_corp_id") or "").startswith("BN"):
        del identifiers["ca_corp_id"]
    if str(identifiers.get("ca_qc_neq") or "").upper().startswith(_REQ_FEDERAL_KEY_PREFIX):
        del identifiers["ca_qc_neq"]
    # The same for an IGJ number GLEIF filed under RA000010 (the Argentina
    # wiring): ``IGJ:<n>`` is a dispatch key, not a CUIT; the register hit
    # asserts the CUIT the IGJ entry carries, if any.
    if str(identifiers.get("ar_cuit") or "").startswith("IGJ:"):
        del identifiers["ar_cuit"]
    return _hit(
        "gleif", ctx.lei,
        name=ctx.legal_name or f"LEI {ctx.lei}",
        summary=f"LEI {ctx.lei} · {ctx.jurisdiction}",
        # Reads the whole bundle (Level 2 parents, reporting exceptions,
        # children count), not just the Level 1 record that becomes ``raw``.
        finding=finding_gleif(gleif_bundle),
        identifiers=identifiers,
        raw={
            **(gleif_bundle.get("record") or {}),
            # Children metadata — read by the frontend to display
            # "Showing X of N direct subsidiaries (GLEIF)".
            "direct_children_total": gleif_bundle.get("direct_children_total", 0),
            "direct_children_fetched": len(gleif_bundle.get("direct_children") or []),
        },
    )


async def _openaleph_strategies(ctx: _LookupCtx) -> list[SourceHit]:
    """OpenAleph cascade: LEI → OC URL → registration numbers →
    FtM match → percolate name → q= name fallback."""
    oa_adapter = REGISTRY.get("openaleph")
    if oa_adapter is None:
        return []
    oa: list[SourceHit] = await oa_adapter.fetch_by_lei(ctx.lei)  # type: ignore[attr-defined]
    # Whether the hits came from a name step (FtM match, percolation, q=)
    # rather than an identifier filter — read by ``_mark_name_only``.
    found_by_name = False
    if not oa and "ocid" in ctx.derived:
        oa = await oa_adapter.fetch_by_oc_url(ctx.derived["ocid"])  # type: ignore[attr-defined]
    if not oa:
        for jur, reg in [
            ("gb", ctx.derived.get("gb_coh")),
            ("fr", ctx.derived.get("siren")),
            ("nl", ctx.derived.get("kvk_number")),
            ("se", ctx.derived.get("se_org_number")),
            ("ch", ctx.derived.get("che_uid")),
        ]:
            if reg:
                oa = await oa_adapter.fetch_by_registration(jur, reg)  # type: ignore[attr-defined]
                if oa:
                    break
    if not oa and ctx.legal_name:
        # Before falling back to free-text name search, try native FtM
        # matching — POST /api/2/match with the subject converted to an FtM
        # entity (bods-ftm when installed, equivalent built-in shape
        # otherwise). Identifier-aware (leiCode / registrationNumber /
        # jurisdiction participate), so precision is far better than the
        # Lucene q= fallback. Needs OPENALEPH_API_KEY; degrades to []
        # without one, and the q= fallback still runs after it.
        ftm_entity = subject_to_ftm_entity(
            ctx.lei, ctx.legal_name, ctx.jurisdiction, ctx.registered_as
        )
        if ftm_entity and hasattr(oa_adapter, "match_entity"):
            oa = await oa_adapter.match_entity(ftm_entity)  # type: ignore[attr-defined]
        found_by_name = bool(oa)
    if not oa and ctx.legal_name and hasattr(oa_adapter, "fetch_by_name_percolate"):
        # Percolation-based reverse name lookup (OpenAleph 5.3.1,
        # POST /api/2/beta/percolate — the endpoint requested in
        # openaleph/openaleph#105). The legal name travels as raw JSON
        # body text, never through the Lucene query_string parser, so
        # the reserved-syntax bug class (quotes, A/S, dangling +)
        # cannot occur on this path, and only entities whose own stored
        # names fire on the text come back (still _bears_name-gated).
        # Key-gated like /match; degrades to no hits without one, and
        # the q= fallback below still runs.
        oa = await oa_adapter.fetch_by_name_percolate(ctx.legal_name)
        found_by_name = found_by_name or bool(oa)
    if not oa and ctx.legal_name:
        oa = await oa_adapter.fetch_by_name(ctx.legal_name)  # type: ignore[attr-defined]
        found_by_name = found_by_name or bool(oa)
    if found_by_name:
        _mark_name_only(oa)
    # OpenAleph can index the same entity under multiple collection aliases,
    # causing duplicate hit_ids — deduplicate before returning.
    seen: set[str] = set()
    deduped: list[SourceHit] = []
    for h in oa:
        if h.hit_id not in seen:
            seen.add(h.hit_id)
            deduped.append(h)

    # Informational enrichment (OpenAleph 5.3): count the documents in the
    # instance that mention each matched entity, via the /mentions endpoint
    # (the inverse of percolation/Screening). Name-derived — never treated
    # as identifier corroboration. Failures degrade silently.
    #
    # Phase 158: fetched once per distinct *name*, and applied to every hit
    # that carries it. Mentions are name-derived, so two records for the same
    # name get the same documents (Shell plc's GLEIF and Companies House
    # records both read "mentioned in 110 documents"); fetching for the top
    # two *hits* meant the third record of the same name rendered without the
    # mentions line and so could not group with the two above it — three rows
    # where the reader could tell apart one. At most two fetches still, to
    # stay inside the adapter's lookup time budget.
    if hasattr(oa_adapter, "fetch_mentions"):
        by_name: dict[str, list[SourceHit]] = {}
        for h in deduped:
            by_name.setdefault(normalise_name(h.name) or h.hit_id, []).append(h)
        fetched = 0
        for same_name in by_name.values():
            if fetched >= 2:
                break
            fetched += 1
            try:
                mentions = await oa_adapter.fetch_mentions(same_name[0].hit_id)  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                continue
            if not mentions or not mentions.get("total"):
                continue
            total = mentions["total"]
            for h in same_name:
                h.raw["openaleph_mentions"] = mentions
                h.summary = (
                    f"{h.summary} · mentioned in {total} "
                    f"document{'s' if total != 1 else ''}"
                )
                # The adapter built the finding without mentions (it fetches
                # them here, after the hit exists) — rebuild so the sentence
                # leads with the document count.
                h.finding = finding_openaleph(h.raw, mentions)
    return deduped


#: ``SourceHit.raw`` key set on an OpenAleph hit found by name alone.
OPENALEPH_NAME_ONLY = "name_only_match"


def _mark_name_only(hits: list[SourceHit]) -> None:
    """Flag the OpenAleph hits a name step found that carry nothing to join on.

    A record the FtM match, percolation or ``q=`` step returned, with no
    identifier beyond its own OpenAleph id (no LEI, no registration number,
    no Wikidata id) and no identifier corroboration, is a name match only. It
    keeps its row on the card, but is not mapped into the subject's BODS:
    nothing ties it to the subject's referent group, so it could only stand as
    a second subject of the same source (the BODS quality sweep's
    ``declaration_subject_not_subject``; Regulatory DataCorp and Equinor's
    OCDS procurement records). Stephen's option 3 on the ticket "OpenAleph
    records of Equinor that join no referent group".
    """
    for h in hits:
        if h.raw.get("identifier_corroborated"):
            continue
        if set(h.identifiers or {}) - {"aleph_id"}:
            continue
        h.raw[OPENALEPH_NAME_ONLY] = True


def _corroborated_hit_ids(hits: list[SourceHit]) -> dict[str, list[str]]:
    """Source id → the hit ids an adapter accepted on a shared identifier
    (``raw["identifier_corroborated"]``, OpenAleph's FtM match), for
    ``network_subjects``."""
    out: dict[str, list[str]] = {}
    for h in hits:
        if (h.raw or {}).get("identifier_corroborated") and h.hit_id:
            out.setdefault(h.source_id, []).append(h.hit_id)
    return out


def _name_screen_can_run() -> bool:
    """Whether the related-party name screen will actually query anything.

    The same two conditions ``assess_cross_source_names`` checks before it
    runs: live mode, and the OpenSanctions key that the EveryPolitician
    adapter shares. Announcing the source when neither holds would put a
    source in "N of N answered" that was never going to be asked — the
    failure mode this whole applicability idea exists to prevent.
    """
    settings = get_settings()
    # A switched-off EveryPolitician (OPENCHECK_SOURCES_OFF) is never announced.
    return bool(
        settings.allow_live and settings.opensanctions_api_key
        and "everypolitician" in REGISTRY
    )


def _offline_index_covers(adapter: Any, lei: str) -> bool:
    """Whether an offline LEI-keyed adapter's committed index holds this LEI.

    These three adapters — the CAC BOR example set, the EITI SOE database, the
    pooled EITI BO registers — answer from a file in the repository rather than
    from a call. Dispatching them regardless meant every lookup announced them
    as sources being queried and counted them in "N of N sources answered":
    a British oil major and a Russian one both listed the Nigerian beneficial
    ownership register among the registers consulted, which is not a claim
    anyone can defend. Membership in the index is exactly the applicability
    test the RA-derived adapters get for free from a jurisdiction code.

    Reads the index directly rather than through the adapter's declare-and-load
    path: this is a question about the file, not a fetch, and recording curated
    provenance for a source that never ran would put a freshness note on
    nothing.

    Fails **open**. An unreadable index is a fault worth surfacing through the
    normal source-error path, not a reason to quietly drop a source.
    """
    covers = getattr(adapter, "covers_lei", None)
    if covers is None:
        return True
    try:
        return bool(covers(lei))
    except Exception:  # pragma: no cover - defensive
        _LOG.warning("%s: index membership check failed; dispatching anyway", adapter)
        return True


async def _reraise(exc: Exception) -> Any:
    """An awaitable that fails with ``exc`` — a failure found before dispatch,
    replayed through the dispatch loop so it is reported like any other."""
    raise exc


async def _os_subject_screen(adapter: Any, lei: str) -> Any:
    """The OpenSanctions subject screen: the bulk-file LEI table where it can
    answer (``OpenSanctionsAdapter.screen_lei``), else ``/search`` on the
    LEI. A test double that only answers ``search`` keeps the old path."""
    from .. import opensanctionsstats

    with opensanctionsstats.purpose("subject_screen"):
        screen = getattr(adapter, "screen_lei", None)
        if screen is not None:
            return await screen(lei)
        return await adapter.search(lei, SearchKind.ENTITY)


def _dispatch(ctx: _LookupCtx, only: str | None = None) -> list[tuple[str, Any]]:
    """Build the (source_id, awaitable) dispatch list for this lookup.

    ``only`` restricts dispatch to a single source — used by the
    /lookup-source per-source retry endpoint.
    """
    tasks: list[tuple[str, Any]] = []

    def _want(source_id: str) -> bool:
        return only is None or source_id == only

    for spec in _REGISTRY_SOURCES:
        if not _want(spec.source_id):
            continue
        local_id = _local_id_for(spec, ctx.derived)
        if not local_id:
            continue
        adapter = REGISTRY[spec.source_id]
        # Phase 280: an index-backed register adapter that declares
        # ``covers_lei`` is not announced when its index is absent. Read
        # through the same helper as the LEI-keyed offline adapters.
        if not _offline_index_covers(adapter, ctx.lei):
            continue
        if spec.pass_legal_name:
            tasks.append((spec.source_id, adapter.fetch(local_id, legal_name=ctx.legal_name)))
        else:
            tasks.append((spec.source_id, adapter.fetch(local_id)))
    # A provider that answers for any country on a country and a register
    # number (``lookup_by_registration``, Step 4 of the "OpenCheck Out"
    # ticket): one key built from the anchor, carrying every derived number.
    for spec in _REGISTRATION_SOURCES:
        if not _want(spec.source_id):
            continue
        reg_adapter: Any = REGISTRY.get(spec.source_id)
        key = _registration_key(ctx, reg_adapter) if reg_adapter is not None else None
        if key is None:
            continue
        tasks.append((
            spec.source_id,
            reg_adapter.fetch(
                key.local_id,
                registration=key,
                **_legal_name_kwargs(reg_adapter, ctx.legal_name),
            ),
        ))
    oc_adapter = REGISTRY.get("opencorporates")
    if ctx.ocid and oc_adapter is not None and _want("opencorporates"):
        tasks.append(("opencorporates", oc_adapter.fetch(
            ctx.ocid, **_legal_name_kwargs(oc_adapter, ctx.legal_name)
        )))
    wd_adapter = REGISTRY.get("wikidata")
    if wd_adapter is None:
        pass  # switched off on this instance (OPENCHECK_SOURCES_OFF)
    elif ctx.qid and _want("wikidata"):
        tasks.append(("wikidata", wd_adapter.fetch(ctx.qid)))
    elif ctx.qid_error is not None and _want("wikidata"):
        # Phase 244: the QID lookup itself failed. Wikidata is applicable —
        # we asked and it did not answer — so it is dispatched as a task that
        # re-raises that failure, and the ordinary path turns it into a
        # `source_error` (and, through `add_source_errors`, a degradation).
        tasks.append(("wikidata", _reraise(ctx.qid_error)))
    os_adapter = REGISTRY.get("opensanctions")
    if os_adapter and SearchKind.ENTITY in os_adapter.info.supports and _want("opensanctions"):
        tasks.append(("opensanctions", _os_subject_screen(os_adapter, ctx.lei)))
    if REGISTRY.get("openaleph") is not None and _want("openaleph"):
        tasks.append(("openaleph", _openaleph_strategies(ctx)))
    ct_adapter = REGISTRY.get("climatetrace")
    if ct_adapter is not None and hasattr(ct_adapter, "fetch_by_lei") and _want("climatetrace"):
        tasks.append(("climatetrace", ct_adapter.fetch_by_lei(ctx.lei)))
    # Wikirate keys on LEI with a Wikidata-QID fallback, on its REST API when
    # WIKIRATE_PUBLISHABLE_KEY + WIKIRATE_API_TOKEN are set and on the legacy
    # API (WIKIRATE_API_KEY) otherwise. Unconfigured, the adapter returns None.
    wr_adapter = REGISTRY.get("wikirate")
    if wr_adapter is not None and hasattr(wr_adapter, "fetch_by_lei") and _want("wikirate"):
        tasks.append((
            "wikirate",
            wr_adapter.fetch_by_lei(ctx.lei, qid=ctx.qid, legal_name=ctx.legal_name),
        ))
    # EITI keys on the GLEIF anchor's (jurisdiction, registeredAs) pair — the
    # identification numbers EITI publishes are national registry numbers, so
    # this matches any LEI holder in any of EITI's 65 implementing countries,
    # not just those with a dedicated OpenCheck register adapter.
    eiti_adapter = REGISTRY.get("eiti")
    if (
        eiti_adapter is not None
        and hasattr(eiti_adapter, "fetch_by_registration")
        and (
            ctx.registered_as
            or ctx.derived.get("us_ein")
            or ctx.derived.get("zm_tpin")
        )
        and ctx.jurisdiction
        and _want("eiti")
    ):
        tasks.append((
            "eiti",
            eiti_adapter.fetch_by_registration(
                ctx.jurisdiction,
                ctx.registered_as,
                legal_name=ctx.legal_name,
                us_ein=ctx.derived.get("us_ein", ""),
                zm_tpin=ctx.derived.get("zm_tpin", ""),
            ),
        ))
    bg_adapter = REGISTRY.get("bods_gleif")
    if bg_adapter is not None and hasattr(bg_adapter, "fetch_by_lei") and _want("bods_gleif"):
        tasks.append(("bods_gleif", bg_adapter.fetch_by_lei(ctx.lei)))
    # EITI SOE Database — LEI-keyed offline match against the committed index.
    # A hit means the LEI is a state-owned enterprise; its BODS (a stateBody
    # government + control relationship) drives the STATE_CONTROLLED signal.
    soe_adapter = REGISTRY.get("eiti_soe")
    if (
        soe_adapter is not None
        and hasattr(soe_adapter, "fetch_by_lei")
        and _want("eiti_soe")
        and _offline_index_covers(soe_adapter, ctx.lei)
    ):
        tasks.append(("eiti_soe", soe_adapter.fetch_by_lei(ctx.lei)))
    # Nigeria CAC — LEI-keyed offline match against the committed PSC index
    # (curated example set; the CAC's official API is government-only). A hit
    # means the LEI is in the curated set; its BODS carries the CAC-published
    # beneficial ownership.
    cac_adapter = REGISTRY.get("cac_nigeria")
    if (
        cac_adapter is not None
        and hasattr(cac_adapter, "fetch_by_lei")
        and _want("cac_nigeria")
        and _offline_index_covers(cac_adapter, ctx.lei)
    ):
        tasks.append(("cac_nigeria", cac_adapter.fetch_by_lei(ctx.lei)))
    # OECD-UNSD MEIP — LEI-keyed offline match against the register's own
    # BODS release (Phase 208). A hit means the LEI is one of the 500 group
    # heads or a member of one of their groups; its statements are the
    # OECD's, passed through unmodified.
    meip_adapter = REGISTRY.get("meip")
    if (
        meip_adapter is not None
        and hasattr(meip_adapter, "fetch_by_lei")
        and _want("meip")
        and _offline_index_covers(meip_adapter, ctx.lei)
    ):
        tasks.append(("meip", meip_adapter.fetch_by_lei(ctx.lei)))
    # Pooled EITI national BO registers — LEI-keyed offline match against the
    # committed pooled index (DRC ITIE-RDC / Armenia State Register / Nigeria
    # CAC∩NEITI). A hit means the LEI is an extractive company with register-
    # published beneficial ownership; its BODS carries that ownership.
    eiti_bo_adapter = REGISTRY.get("eiti_bo")
    if (
        eiti_bo_adapter is not None
        and hasattr(eiti_bo_adapter, "fetch_by_lei")
        and _want("eiti_bo")
        and _offline_index_covers(eiti_bo_adapter, ctx.lei)
    ):
        tasks.append(("eiti_bo", eiti_bo_adapter.fetch_by_lei(ctx.lei)))
    # Zambia EITI portal — LEI-keyed offline index, name-matched at build time
    # (the portal keys on the ZRA TPIN, GLEIF on the PACRA number).
    zm_adapter = REGISTRY.get("eiti_zambia")
    if (
        zm_adapter is not None
        and hasattr(zm_adapter, "fetch_by_lei")
        and _want("eiti_zambia")
        and _offline_index_covers(zm_adapter, ctx.lei)
    ):
        tasks.append(("eiti_zambia", zm_adapter.fetch_by_lei(ctx.lei)))
    # ESTMA — payments to governments reported under Canada's Extractive
    # Sector Transparency Measures Act. LEI-keyed through the reviewed
    # crosswalk (the file carries only the ESTMA ID); dispatched only when the
    # crosswalk names the LEI and the index is present.
    estma_adapter = REGISTRY.get("estma")
    if (
        estma_adapter is not None
        and hasattr(estma_adapter, "fetch_by_lei")
        and _want("estma")
        and _offline_index_covers(estma_adapter, ctx.lei)
    ):
        tasks.append(("estma", estma_adapter.fetch_by_lei(ctx.lei)))
    # NRGI National Oil Company Database — national oil companies' finances
    # and transfers to government. LEI-keyed through the reviewed crosswalk
    # (NRGI names companies by a short name); the extract is committed.
    nrgi_adapter = REGISTRY.get("nrgi_noc")
    if (
        nrgi_adapter is not None
        and hasattr(nrgi_adapter, "fetch_by_lei")
        and _want("nrgi_noc")
        and _offline_index_covers(nrgi_adapter, ctx.lei)
    ):
        tasks.append(("nrgi_noc", nrgi_adapter.fetch_by_lei(ctx.lei)))
    # EITI Company Assessment — LEI-keyed offline match against the committed
    # snapshot of EITI's assessment of its supporting companies. A hit means
    # the LEI is one of the ~99 companies EITI assesses; the bundle carries
    # its beneficial ownership DISCLOSURE assessment and its declared
    # subsidiary list. Neither is ownership data and neither raises a signal.
    eiti_assess_adapter = REGISTRY.get("eiti_assessment")
    if (
        eiti_assess_adapter is not None
        and hasattr(eiti_assess_adapter, "fetch_by_lei")
        and _want("eiti_assessment")
        and _offline_index_covers(eiti_assess_adapter, ctx.lei)
    ):
        tasks.append(("eiti_assessment", eiti_assess_adapter.fetch_by_lei(ctx.lei)))
    # TED keys on the GLEIF anchor's identifiers (LEI + registeredAs + derived
    # national numbers) — eForms BT-501 values are national registration
    # numbers today (LEI fill rate is zero as of 2026-08), so this matches any
    # LEI holder in a TED-relevant jurisdiction, not just those with a
    # dedicated register adapter. The jurisdiction and live-mode gate is the
    # adapter's ``applies_to``, asked here before dispatch: asked only inside
    # ``fetch_by_identifiers`` it ran after the source had been announced, so
    # an American or Chilean company listed TED as consulted.
    ted_adapter = REGISTRY.get("ted_eu")
    if (
        ted_adapter is not None
        and hasattr(ted_adapter, "fetch_by_identifiers")
        and hasattr(ted_adapter, "applies_to")
        and ted_adapter.applies_to(
            ctx.lei, ctx.registered_as, ctx.jurisdiction, derived=ctx.derived
        )
        and _want("ted_eu")
    ):
        tasks.append((
            "ted_eu",
            ted_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.jurisdiction,
                derived=ctx.derived,
                legal_name=ctx.legal_name,
            ),
        ))
    # ChileCompra (Phase 281) — Chilean public procurement, reached the TED way:
    # from the anchor's (registeredAt, registeredAs) pair, not as a register.
    # Gated on a Chilean RA and a company RUT *here*, before dispatch — the
    # adapter's own check ran only after the source had been announced, so
    # every LEI with a registeredAs listed ChileCompra as consulted — and on
    # its index being present, so a deployment without the release asset
    # never announces it.
    cc_adapter = REGISTRY.get("chilecompra")
    if (
        cc_adapter is not None
        and hasattr(cc_adapter, "fetch_by_identifiers")
        and hasattr(cc_adapter, "applies_to")
        and cc_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("chilecompra")
        and _offline_index_covers(cc_adapter, ctx.lei)
    ):
        tasks.append((
            "chilecompra",
            cc_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # Find a Tender — UK public procurement, the ChileCompra shape: gated on a
    # Companies House registration authority and a CH-shaped registeredAs
    # here, before dispatch, and on the index being present.
    fts_adapter = REGISTRY.get("find_tender_uk")
    if (
        fts_adapter is not None
        and hasattr(fts_adapter, "fetch_by_identifiers")
        and hasattr(fts_adapter, "applies_to")
        and fts_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("find_tender_uk")
        and _offline_index_covers(fts_adapter, ctx.lei)
    ):
        tasks.append((
            "find_tender_uk",
            fts_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # AusTender — Australian Government contracts, the ChileCompra shape:
    # gated on an ABN (RA000013) or an ACN (RA000014) that yields a valid
    # ABN, and on the index being present.
    au_adapter = REGISTRY.get("austender")
    if (
        au_adapter is not None
        and hasattr(au_adapter, "fetch_by_identifiers")
        and hasattr(au_adapter, "applies_to")
        and au_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("austender")
        and _offline_index_covers(au_adapter, ctx.lei)
    ):
        tasks.append((
            "austender",
            au_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # MTender — Moldovan public procurement awards, the AusTender shape:
    # gated on a legal person's IDNO filed under a Moldovan authority, and on
    # the index being present.
    md_adapter = REGISTRY.get("mtender_moldova")
    if (
        md_adapter is not None
        and hasattr(md_adapter, "fetch_by_identifiers")
        and hasattr(md_adapter, "applies_to")
        and md_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("mtender_moldova")
        and _offline_index_covers(md_adapter, ctx.lei)
    ):
        tasks.append((
            "mtender_moldova",
            md_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # Prozorro — Ukrainian public contracts, the MTender shape: gated on an
    # eight-digit EDRPOU filed under a Ukrainian authority, and on the index
    # being present.
    ua_adapter = REGISTRY.get("prozorro_ukraine")
    if (
        ua_adapter is not None
        and hasattr(ua_adapter, "fetch_by_identifiers")
        and hasattr(ua_adapter, "applies_to")
        and ua_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("prozorro_ukraine")
        and _offline_index_covers(ua_adapter, ctx.lei)
    ):
        tasks.append((
            "prozorro_ukraine",
            ua_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # ΚΗΜΔΗΣ — Greek public contracts, read live: gated on a ΓΕΜΗ number
    # under RA000685 / RA000376 and on live reads with a ΓΕΜΗ key (the ΑΦΜ
    # it searches by comes from ΓΕΜΗ).
    kimdis_adapter = REGISTRY.get("kimdis_greece")
    if (
        kimdis_adapter is not None
        and hasattr(kimdis_adapter, "fetch_by_identifiers")
        and hasattr(kimdis_adapter, "applies_to")
        and kimdis_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and kimdis_adapter.info.live_available
        and _want("kimdis_greece")
    ):
        tasks.append((
            "kimdis_greece",
            kimdis_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # Compras.gov.br — Brazilian public procurement awards, the AusTender
    # shape: gated on a Brazilian registration authority filing a valid CNPJ
    # (decision B: the Receita Federal, the Juntas Comerciais, the CVM or the
    # Central Bank), and on the index being present.
    br_adapter = REGISTRY.get("compras_gov_br")
    if (
        br_adapter is not None
        and hasattr(br_adapter, "fetch_by_identifiers")
        and hasattr(br_adapter, "applies_to")
        and br_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("compras_gov_br")
        and _offline_index_covers(br_adapter, ctx.lei)
    ):
        tasks.append((
            "compras_gov_br",
            br_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # CAIS EOP — Bulgarian public contracts, the Compras.gov.br shape: gated
    # on a Bulgarian registration authority filing a valid ЕИК, and on the
    # index being present.
    bg_ppa_adapter = REGISTRY.get("bg_ppa")
    if (
        bg_ppa_adapter is not None
        and hasattr(bg_ppa_adapter, "fetch_by_identifiers")
        and hasattr(bg_ppa_adapter, "applies_to")
        and bg_ppa_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("bg_ppa")
        and _offline_index_covers(bg_ppa_adapter, ctx.lei)
    ):
        tasks.append((
            "bg_ppa",
            bg_ppa_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # SEAO — Québec public contracts, the Compras.gov.br shape: gated on the
    # REQ (RA000081) filing a valid NEQ, and on the index being present.
    qc_adapter = REGISTRY.get("seao_quebec")
    if (
        qc_adapter is not None
        and hasattr(qc_adapter, "fetch_by_identifiers")
        and hasattr(qc_adapter, "applies_to")
        and qc_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("seao_quebec")
        and _offline_index_covers(qc_adapter, ctx.lei)
    ):
        tasks.append((
            "seao_quebec",
            qc_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # Canada's federal grants and contributions, the SEAO shape: gated on a
    # Corporations Canada (RA000072) or CRA charity (RA001121) filing, and on
    # the index being present.
    gc_adapter = REGISTRY.get("grants_canada")
    if (
        gc_adapter is not None
        and hasattr(gc_adapter, "fetch_by_identifiers")
        and hasattr(gc_adapter, "applies_to")
        and gc_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and _want("grants_canada")
        and _offline_index_covers(gc_adapter, ctx.lei)
    ):
        tasks.append((
            "grants_canada",
            gc_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    # DGCP — Dominican public contracts and supplier-register standing, read
    # live: gated on an RNC or a Registro Mercantil number filed under a
    # Dominican authority, and on live reads. The register-number route needs
    # the index; the adapter says so itself when it is missing.
    do_adapter = REGISTRY.get("dgcp_dominican")
    if (
        do_adapter is not None
        and hasattr(do_adapter, "fetch_by_identifiers")
        and hasattr(do_adapter, "applies_to")
        and do_adapter.applies_to(ctx.registered_at, ctx.registered_as)
        and do_adapter.info.live_available
        and _want("dgcp_dominican")
    ):
        tasks.append((
            "dgcp_dominican",
            do_adapter.fetch_by_identifiers(
                ctx.lei,
                ctx.registered_as,
                ctx.registered_at,
                legal_name=ctx.legal_name,
            ),
        ))
    if only is None:
        return _hold_on_demand(ctx, tasks)
    return tasks


def _hold_on_demand(ctx: _LookupCtx, tasks: list[tuple[str, Any]]) -> list[tuple[str, Any]]:
    """Leave out the sources asked only when a reader presses Fetch.

    Step 6 of the "OpenCheck Out" ticket (``paid_sources``): a paid source's
    coroutine is closed unawaited — no request is made — and the source is
    noted on ``ctx.on_demand`` for the ``on_demand_sources`` event. Only
    sources the run would have asked are noted, so the card appears where the
    source applies and nowhere else. ``/lookup-source`` (``only=``) runs it.
    """
    held = _paid.on_demand_sources()
    if not held:
        return tasks
    kept: list[tuple[str, Any]] = []
    for sid, coro in tasks:
        if sid in held:
            close = getattr(coro, "close", None)
            if close is not None:
                close()
            if sid not in ctx.on_demand:
                ctx.on_demand.append(sid)
        else:
            kept.append((sid, coro))
    return kept


def _build_result_hit(source_id: str, result: Any, ctx: _LookupCtx) -> SourceHit | None:
    """Convert one adapter result to a SourceHit (None → no hit)."""
    if not isinstance(result, dict) or not result:
        return None
    if source_id == "climatetrace":
        # Climate TRACE stubs still carry GEM CSV data worth showing.
        return _bh_climatetrace(result, ctx) if result.get("entity_id") else None
    if source_id == "eiti":
        return _bh_eiti(result, ctx) if result.get("identification") else None
    if source_id == "eiti_soe":
        return _bh_eiti_soe(result, ctx) if result.get("is_state_owned") else None
    if source_id == "cac_nigeria":
        return _bh_cac_nigeria(result, ctx) if result.get("record") else None
    if source_id == "meip":
        return _bh_meip(result, ctx) if result.get("records") else None
    if source_id == "eiti_assessment":
        # A bundle with no assessment years is not a hit: the company is in
        # the index but EITI recorded nothing about it.
        return _bh_eiti_assessment(result, ctx) if result.get("assessments") else None
    if source_id == "eiti_bo":
        return _bh_eiti_bo(result, ctx) if result.get("record") else None
    if source_id == "eiti_zambia":
        return _bh_eiti_zambia(result, ctx) if result.get("lei") else None
    if source_id == "estma":
        return _bh_estma(result, ctx) if result.get("entities") else None
    if source_id == "nrgi_noc":
        return _bh_nrgi_noc(result, ctx) if result.get("companies") else None
    if source_id == "wikirate":
        return _bh_wikirate(result, ctx) if result.get("card_id") else None
    if source_id == "ted_eu":
        # A zero-notice result is a legitimate absence, not a hit.
        return _bh_ted_eu(result, ctx) if result.get("total_notice_count") else None
    if source_id == "find_tender_uk":
        # A company with no award is no hit (absence of procurement is not a
        # finding — the TED / ChileCompra rule).
        return _bh_find_tender_uk(result, ctx) if result.get("supplier") else None
    if source_id == "chilecompra":
        # The same rule (Phase 280): a company that sold nothing to the
        # Chilean state in the window answered, and has no card.
        return _bh_chilecompra(result, ctx) if result.get("supplier") else None
    if source_id == "austender":
        # No contracts on AusTender is an answer with no card, not a finding.
        return _bh_austender(result, ctx) if result.get("supplier") else None
    if source_id == "kimdis_greece":
        # No contracts on ΚΗΜΔΗΣ (or no ΑΦΜ on the ΓΕΜΗ record) is an answer
        # with no card, not a finding.
        return _bh_kimdis_greece(result, ctx) if result.get("supplier") else None
    if source_id == "mtender_moldova":
        # No awards on MTender is an answer with no card, not a finding.
        return _bh_mtender_moldova(result, ctx) if result.get("supplier") else None
    if source_id == "prozorro_ukraine":
        # No contracts on Prozorro is an answer with no card, not a finding.
        return _bh_prozorro_ukraine(result, ctx) if result.get("supplier") else None
    if source_id == "compras_gov_br":
        # No awards on Compras.gov.br is an answer with no card, not a finding.
        return _bh_compras_gov_br(result, ctx) if result.get("supplier") else None
    if source_id == "bg_ppa":
        # No contracts on CAIS EOP is an answer with no card, not a finding.
        return _bh_bg_ppa(result, ctx) if result.get("supplier") else None
    if source_id == "seao_quebec":
        # No awards on SEAO is an answer with no card, not a finding.
        return _bh_seao_quebec(result, ctx) if result.get("supplier") else None
    if source_id == "grants_canada":
        # No federal agreements is an answer with no card, not a finding.
        return _bh_grants_canada(result, ctx) if result.get("recipient") else None
    if source_id == "dgcp_dominican":
        # A supplier with no contracts and an active registration answered
        # and has no card (the TED / ChileCompra rule); one whose registration
        # is suspended or debarred has, because that standing is the finding.
        supplier = result.get("supplier") or {}
        status = str(supplier.get("status") or "").strip().lower()
        shown = bool(result.get("totals")) or bool(status and status != "activo")
        return _bh_dgcp_dominican(result, ctx) if supplier and shown else None
    if result.get("is_stub"):
        return None
    if source_id == "opencorporates":
        # A 404 is "answered, no record": no hit, no error (the INPI shape
        # without the card — OpenCorporates covers every jurisdiction, so its
        # absence needs no coverage explanation beyond the no-record row).
        # A number that names a differently named company is a note card
        # (the dlcp_dc / ny_dos name gate): the reader sees that GLEIF's
        # link was refused and why, and nothing of the other company.
        if result.get("name_mismatch"):
            return _bh_opencorporates_mismatch(result, ctx) if ctx.ocid else None
        if result.get("not_found"):
            return None
        return _bh_opencorporates(result, ctx) if ctx.ocid else None
    if source_id == "wikidata":
        return _bh_wikidata(result, ctx) if ctx.qid else None
    if source_id == "bods_gleif":
        return _bh_bods_gleif(result, ctx)
    reg_spec = _REGISTRATION_SOURCE_INDEX.get(source_id)
    if reg_spec is not None:
        key = _registration_key(ctx, REGISTRY.get(source_id))
        return reg_spec.build(result, key.local_id, ctx) if key is not None else None
    spec = _REGISTRY_SOURCE_INDEX.get(source_id)
    if spec is None:
        return None
    local_id = _local_id_for(spec, ctx.derived)
    if not local_id:
        return None
    hit = spec.build(result, local_id, ctx)
    # The shared-address ticket: one line for the nine registers with counts,
    # after the card's own sentence and outside its length cap.
    shared = _shared_address.card_sentence(source_id, result) if hit is not None else None
    if shared:
        hit.finding = f"{hit.finding} {shared}" if hit.finding else shared
    return hit


#: Resolvers for globally-collapsing codes where "last source wins" is
#: wrong. Called as ``resolver(incumbent, candidate) -> winner``.
#:
#: COMPLEX_OWNERSHIP_LAYERS is the case that needs one. Statement ids are
#: namespaced per source (``_stable_id(source_id, ...)``), so no ownership
#: edge ever bridges two sources and ``bods_all`` is a concatenation of
#: disjoint subgraphs rather than one connected graph. Computing the depth
#: over the merged bundle is therefore *exactly* the maximum of the
#: per-source depths — verified — which means the correct merged answer is
#: reachable here without restructuring the per-source pipeline.
#:
#: Without this, the depth reported is whichever source happened to be
#: processed last: a lookup where one source finds a 5-layer chain and
#: another finds 3 reports 3 or 5 depending purely on ordering, and the
#: surviving ``longest_path`` is not the chain that justifies the number.
def _prefer_deeper_chain(
    incumbent: dict[str, Any], candidate: dict[str, Any]
) -> dict[str, Any]:
    inc = (incumbent.get("evidence") or {}).get("layers") or 0
    cand = (candidate.get("evidence") or {}).get("layers") or 0
    return candidate if cand > inc else incumbent


_COLLAPSE_RESOLVERS = {
    "COMPLEX_OWNERSHIP_LAYERS": _prefer_deeper_chain,
    # Phase 259: one "outside the EU/EEA" note per lookup, pooling every
    # source's jurisdictions (so every graph badge stays) and naming the
    # sources in ``evidence.reported_by``.
    "NON_EU_JURISDICTION": _risk_merge_non_eu,
    # Phase 273: one "subsidiaries in listed jurisdictions" note per lookup,
    # pooled per node on the same terms as NON_EU_JURISDICTION.
    "SUBSIDIARY_LISTED_JURISDICTION": _risk_merge_subsidiary_listed,
    # The four list signals, one per code per lookup, pooled per
    # node on the same terms — Rosneft carried each EU list five times.
    "FATF_BLACK_LIST": _risk_merge_listed,
    "FATF_GREY_LIST": _risk_merge_listed,
    "EU_HIGH_RISK_THIRD_COUNTRY": _risk_merge_listed,
    "EU_TAX_NON_COOPERATIVE": _risk_merge_listed,
}


# Codes that collapse GLOBALLY, on ``(code,)`` alone.
#
# Membership is not "is this a structural claim?" but a narrower test:
# **does the signal's evidence identify particular nodes?** The merge below
# assigns rather than combines, so a globally-collapsed code keeps only the
# last-processed source's evidence — and every node named by an earlier
# source loses the graph badge that ``buildSignalMap`` would have drawn from
# it. A code may therefore only live here if losing the other sources'
# evidence costs nothing.
#
# TRUST_OR_ARRANGEMENT and NOMINEE were moved OUT for that reason: both carry
# per-node ``statement_id``s in ``evidence.matches[]``, so GLEIF finding a
# Stiftung at E1 and Companies House finding a nominee at E7 collapsed to E7
# alone. They now dedup per source, like the jurisdiction signals.
#
# The three that remain are whole-structure claims and must NOT be moved
# out: per source they would fire once per source with conflicting values
# (different layer counts), and the chip strip picks its winner by
# confidence rather than depth, so the number shown would be arbitrary.
# COMPLEX_OWNERSHIP_LAYERS keeps its global collapse and resolves the
# conflict with ``_prefer_deeper_chain`` above instead.
#
# The three state-ownership codes (Phase 240, split 24 Dec 2026) collapse
# globally too, but together: ``merge_state_signals`` pools every source's
# ``evidence.matches``, so no node loses its badge, and only then decides which
# code each state is. ``_merge_signals`` calls it, so they are not listed here.
#
# NON_EU_JURISDICTION (Phase 259) joins on the same terms:
# ``merge_non_eu_jurisdiction`` pools every source's
# ``evidence.jurisdictions`` (per node), so a US company reads the note once
# rather than once per source, and every badge stays.
#
# The four list signals (FATF black / grey, EU high-risk, EU tax) join on
# the same terms via ``merge_listed_jurisdiction``: each is one claim about
# where the chain sits, pooled per node, never one copy per source.
_STRUCTURAL_SIGNAL_CODES = {
    "COMPLEX_OWNERSHIP_LAYERS",
    "NON_EU_JURISDICTION",
    "FATF_BLACK_LIST",
    "FATF_GREY_LIST",
    "EU_HIGH_RISK_THIRD_COUNTRY",
    "EU_TAX_NON_COOPERATIVE",
    "SUBSIDIARY_LISTED_JURISDICTION",
    "COMPLEX_CORPORATE_STRUCTURE",
    "POSSIBLE_OBFUSCATION",
    "SANCTIONED_SECURITY",
}
_STATEMENT_SCOPED_SIGNAL_CODES = {
    "RELATED_PEP",
    "RELATED_PEP_SUBJECT_ROLE",
    "RELATED_PEP_NOT_CURRENT",
    "JOINT_BO_WITH_PEP",
    "RELATED_SANCTIONED",
    "RELATED_COUNTER_SANCTIONED",
    "RELATED_SANCTIONS_CONTROLLED",
    "RELATED_SANCTIONS_LINKED",
    "RELATED_DEBARMENT",
    "RELATED_INVESTOR_EXCLUSION",
    "RELATED_EXPORT_CONTROLLED",
    "RELATED_EXPORT_CONTROL_LINKED",
    "RELATED_EXPORT_RISK",
    "RELATED_TRADE_RISK_REPORTED",
}


def _source_budget(source_id: str) -> float:
    """Wall-clock budget for one source inside a lookup (adapter-declared)."""
    adapter = REGISTRY.get(source_id)
    return getattr(adapter, "lookup_timeout_s", 30.0) if adapter else 30.0


def _merge_signals(
    *signal_lists: list[dict[str, Any]],
    record_as: str | None = None,
    bods: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Deduplicate risk signals: structural codes collapse globally,
    statement-scoped codes key on the subject statement, the rest on
    (code, source, hit). Then one related party's matches to one record,
    under several names or through several sources, fold into one signal.

    ``record_as`` opts this call into the ``signalstats`` instrumentation.
    Counting happens *here* rather than at the call site so that "count
    after dedup" is true by construction: the rules deciding what a
    distinct signal even is live in this function, and related-party paths
    now emit several signals per hit, so pre-dedup numbers would overstate.

    It defaults to ``None`` (don't count) rather than always counting
    because this helper has two callers — the lookup pipeline, which is the
    traffic worth measuring, and ``/report``, a hand-run free-text
    debugging endpoint. Counting both would inflate the per-lookup
    denominator with debugging runs and quietly corrupt the one ratio the
    instrumentation exists to produce. An opt-in default also means a
    future caller cannot skew the numbers merely by existing.

    ``bods`` is the graph the signals are about: every evidence reference
    is resolved to a statementId through ``resolve_signal_references``
    before the keys are built, so a finding the engine anchored on a
    predicted recordId dedupes with one anchored on the statement itself.
    """
    merged: dict[tuple, dict[str, Any]] = {}
    state_key = ("STATE_OWNERSHIP",)
    state_signals: list[dict[str, Any]] = []
    for signals in signal_lists:
        if bods is not None:
            signals = resolve_signal_references(signals, bods)
        for sig in signals:
            if sig["code"] in STATE_OWNERSHIP_CODES:
                state_signals.append(sig)
                merged[state_key] = sig  # holds their place in the list
                continue
            if sig["code"] in _STRUCTURAL_SIGNAL_CODES:
                key: tuple = (sig["code"],)
            elif sig["code"] in _STATEMENT_SCOPED_SIGNAL_CODES or (
                sig["code"] == "OFFSHORE_LEAKS" and sig.get("source_id") == "icij"
            ):
                key = (
                    sig["code"],
                    sig["source_id"],
                    sig["hit_id"],
                    # A subject-level ICIJ match (Phase 235) is anchored on
                    # ``statement_id``; a related party's on ``subject_statement_id``.
                    sig.get("evidence", {}).get("subject_statement_id")
                    or sig.get("evidence", {}).get("statement_id", ""),
                )
            else:
                key = (sig["code"], sig["source_id"], sig["hit_id"])
            incumbent = merged.get(key)
            resolver = _COLLAPSE_RESOLVERS.get(sig["code"])
            merged[key] = (
                resolver(incumbent, sig) if incumbent is not None and resolver else sig
            )
    out: list[dict[str, Any]] = []
    for key, sig in merged.items():
        out.extend(merge_state_signals(state_signals) if key == state_key else [sig])
    # One record reached under two names, or through a copy of it, is one
    # signal (``signal_fold``).
    out = fold_same_record(out, bods)
    if record_as:
        signalstats.record_signals(out)
    return out


# --- signals as they are found ------------------------------------------------
#
# The risk stage used to be one ``asyncio.gather`` over three screens, then the
# steps that describe their findings, then one ``risk_signals`` event: a
# sanctioned company's own listing, known in the first second, waited for the
# slowest screen (Offshore Leaks, 6 to 10 s for a large group, because its
# batches run one after another). ``signals_found`` events now carry what is
# known so far. ``risk_signals`` is unchanged: it is the answer, with the
# verdict and the checks that did not run, and it is the only one counted,
# cached or saved (``lookup_replay._TRANSIENT_EVENTS``).

#: What each related-party screen reads, as the page names it while it waits.
_SCREEN_SOURCES = {
    _CROSS_CHECK: ("opensanctions", "everypolitician"),
    _ICIJ_CHECK: ("icij",),
    _OPENALEPH_CHECK: ("openaleph",),
}


def _signals_found(
    signals: list[dict[str, Any]], pending: list[dict[str, Any]] | None = None
) -> LookupEvent:
    """What the run has found so far: the whole list each time, never a delta.

    ``pending`` names the related-party screens still running, each with the
    sources it reads and how many connected parties it is reading. It never
    names a party.
    """
    return ("signals_found", {"signals": signals, "pending": pending or []})


def _signal_keys(signals: list[dict[str, Any]]) -> set[tuple[str, str, str]]:
    return {(s["code"], s["source_id"], s["hit_id"]) for s in signals}


def _search_signals(
    hits: list[SourceHit], lei: str | None = None, legal_name: str | None = None
) -> list[dict[str, Any]]:
    """The signals the sources' own answers raise, before any is deepened."""
    signals = [s.to_dict() for s in assess_hits(hits)]
    if lei:
        # The subject's own OpenSanctions record — crime and regulatory topics,
        # on an exact LEI match only (never a name match, never a branch).
        signals += [
            s.to_dict() for s in assess_subject_record(hits, lei, [legal_name or ""])
        ]
    return signals


@dataclass
class _Screened:
    """What ``_screen_related_parties`` leaves for the end of the run."""

    #: OpenSanctions, EveryPolitician and OpenAleph findings, merged and described.
    related: list[dict[str, Any]] = dc_field(default_factory=list)
    icij: list[dict[str, Any]] = dc_field(default_factory=list)
    oa_screening: list[dict[str, Any]] = dc_field(default_factory=list)
    #: The related parties a screen did not read (``unread_parties``).
    unread: list[dict[str, Any]] = dc_field(default_factory=list)


async def _screen_related_parties(
    out: _Screened,
    bods: list[dict[str, Any]],
    *,
    subject: str,
    own_signals: list[dict[str, Any]],
    degraded: list[DegradedSource],
    subject_names: list[str],
    subject_record_ids: list[str],
    ep_applicable: bool,
    screen_subject: bool = False,
    label_departed: bool = True,
) -> AsyncIterator[LookupEvent]:
    """The three related-party screens, yielding each one's findings as it ends.

    Both pipelines run this. The name screens (OpenSanctions with
    EveryPolitician, and OpenAleph) report the same people from copies of the
    same records, so their findings are merged and described together, beside
    the Offshore Leaks screen rather than after it: nothing in that chain reads
    an Offshore Leaks finding.

    **A finding shown early never softens.** Merging decides whether a
    ``RELATED_PEP`` is a finding or context (a PEP only by a role at this
    company, or a role the register has ended), so PEPs are held until that is
    known. Every other code is settled when its screen returns; what is added
    later is wording (a ban's terms, a listing's dates).
    """

    def departed(signals: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not label_departed:
            return signals
        return _register_roles.label_departed_signals(signals, bods)

    async def timed(name: str, coro: Any) -> Any:
        started = time.monotonic()
        try:
            return await coro
        finally:
            _pipelinestats.record_stage(name, time.monotonic() - started)

    async def describe(raw: list[dict[str, Any]]) -> list[dict[str, Any]]:
        # Phase 247: the related-party PEP signals from OpenSanctions,
        # EveryPolitician and OpenAleph are one observation per upstream record —
        # merged here, before the counters see them — and a PEP whose only
        # position is at this company is labelled as context (see pep_merge).
        related = await _pep_merge.consolidate_pep_signals(
            raw, subject_names=subject_names, subject_record_ids=subject_record_ids
        )
        # People the register no longer has as officers: said on every signal,
        # and a PEP match on one is context (``register_roles``).
        related = departed(related)
        # The ban's authority, decision, reason and dates (``debarment``).
        related = await _debarment.describe_debarment_signals(related)
        # When each sanctions listing was made and last changed
        # (``sanction_dates``).
        related = await _sanction_dates.describe_sanction_signals(related)
        # AMLA draft risk factor guidelines, Section 6 paras 6-7: co-owners of an
        # entity with a corroborated PEP, as context (``joint_bo``).
        return related + _joint_bo.joint_bo_with_pep_signals(related, bods)

    screens = {
        _CROSS_CHECK: NameScreen(), _ICIJ_CHECK: NameScreen(), _OPENALEPH_CHECK: NameScreen(),
    }
    tasks: dict[str, asyncio.Task[Any]] = {
        _CROSS_CHECK: asyncio.create_task(timed(_CROSS_CHECK, assess_cross_source_names(
            # Phase 235: the looked-up company is never its own related party.
            bods, degraded=degraded, screen=screens[_CROSS_CHECK], subject_lei=subject,
            screen_subject=screen_subject,
        ))),
        _ICIJ_CHECK: asyncio.create_task(timed(_ICIJ_CHECK, assess_icij_names(
            bods, degraded=degraded, screen=screens[_ICIJ_CHECK], subject_lei=subject
        ))),
        _OPENALEPH_CHECK: asyncio.create_task(timed(_OPENALEPH_CHECK, assess_openaleph_names(
            bods, degraded=degraded, screen=screens[_OPENALEPH_CHECK],
            screening=out.oa_screening, subject_lei=subject,
        ))),
    }
    raw: dict[str, list[dict[str, Any]]] = {}
    described: asyncio.Task[Any] | None = None

    def so_far() -> LookupEvent:
        if described is not None and described.done():
            names = out.related
            waiting = set(tasks) - set(raw)
        else:
            names = departed([
                s for check in (_CROSS_CHECK, _OPENALEPH_CHECK) for s in raw.get(check, [])
                if s["code"] != RELATED_PEP
            ])
            # Their PEPs are still held, so neither name screen has finished.
            waiting = {_CROSS_CHECK, _OPENALEPH_CHECK} | (set(tasks) - set(raw))
        return _signals_found(
            _merge_signals(own_signals, names, out.icij, bods=bods),
            [
                {
                    "check": check,
                    "source_ids": [
                        sid for sid in _SCREEN_SOURCES[check]
                        if sid != "everypolitician" or ep_applicable
                    ],
                    "names": screens[check].names_screened,
                }
                for check in _SCREEN_SOURCES if check in waiting
            ],
        )

    # Insertion-ordered: the rows' hit ids, counted for the diagram button
    # once the PEP role check has read their records.
    ep_hit_ids: list[str] = []
    pending: set[asyncio.Task[Any]] = set(tasks.values())
    try:
        # One turn of the loop: each screen picks who it will read before its
        # first request, so the first event can already say how many.
        await asyncio.sleep(0)
        if not all(t.done() for t in pending):
            yield so_far()
        while pending:
            _, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for check, task in tasks.items():
                if check in raw or not task.done():
                    continue
                raw[check] = [s.to_dict() for s in task.result()]
                if check == _ICIJ_CHECK:
                    out.icij = departed(raw[check])
                if check == _CROSS_CHECK and ep_applicable:
                    # EveryPolitician's terminal event, and its rows.
                    #
                    # The screen queried it once per related person; the report
                    # can now say so. A row is a *name match on a related party*,
                    # not a fact about the subject — ``finding_everypolitician``
                    # says exactly that on every row, because a card headed with
                    # the subject's name is otherwise an invitation to read it as
                    # one. Deduplicated by hit id: two related parties sharing a
                    # name match the same record, and the same politician twice is
                    # not two findings.
                    for match in screens[check].matches:
                        if (
                            match.source_id != "everypolitician"
                            or match.hit.hit_id in ep_hit_ids
                        ):
                            continue
                        ep_hit_ids.append(match.hit.hit_id)
                        yield ("hit", match.hit.model_copy(update={
                            "finding": finding_everypolitician(
                                match.hit.summary, match.target_name, former=match.former
                            ),
                        }))
                    yield ("source_completed", {
                        "source_id": "everypolitician",
                        "hit_count": len(ep_hit_ids),
                        "names_screened": screens[check].names_screened,
                    })
            if described is None and _CROSS_CHECK in raw and _OPENALEPH_CHECK in raw:
                described = asyncio.create_task(timed(
                    "describe_related", describe(raw[_CROSS_CHECK] + raw[_OPENALEPH_CHECK])
                ))
                pending.add(described)
            elif described is not None and described.done():
                out.related = described.result()
            if pending:
                yield so_far()
        out.unread = _unread_parties.for_event(screens)
    finally:
        # A screen that raised, or a run that was dropped, leaves nothing running.
        for task in pending:
            task.cancel()

    # The EveryPolitician rows' statement counts, as a second ``bods_counts``
    # event (the UI merges it into the first). A row whose record maps to a
    # single person statement has no diagram to open, so its button is not
    # shown (see ``_everypolitician_row_counts``).
    if ep_hit_ids:
        ep_counts, ep_breakdown = await _everypolitician_row_counts(ep_hit_ids)
        if ep_counts:
            yield ("bods_counts", {"counts": ep_counts, "breakdown": ep_breakdown})


# --- anchor resolution --------------------------------------------------------


class _LookupAbort(Exception):
    """Fatal lookup failure: HTTP status for /lookup, error event for SSE."""

    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


#: The degradation detail when the GLEIF anchor came without GLEIF's
#: cross-reference ids (the mapping-file ``ocid``, ``spglobal``, ``bic``,
#: ``mic``, ``qcc``). A fixed sentence: it reads after the source's name.
GLEIF_CROSSREFS_DETAIL = (
    "could not supply its cross-reference identifiers (OpenCorporates, S&P, "
    "BIC, MIC), so OpenCorporates was not consulted"
)


def _crossrefs_failure_reason(exc: BaseException) -> str:
    if isinstance(exc, GleifRateLimitedError):
        return _degradation.REASON_RATE_LIMITED
    if isinstance(exc, TimeoutError | httpx.TimeoutException):
        return _degradation.REASON_TIMEOUT
    if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 429:
        return _degradation.REASON_RATE_LIMITED
    return _degradation.REASON_UPSTREAM_ERROR


async def _resolve_ctx(lei: str) -> tuple[_LookupCtx, dict[str, Any]]:
    """Resolve the GLEIF anchor and build the lookup context.

    Returns ``(ctx, gleif_bundle)`` with derived identifiers, OpenCorporates
    ID and Wikidata QID populated. Raises :class:`_LookupAbort` when the LEI
    cannot be resolved. Shared by the pipeline and /lookup-source.

    The anchor fetch runs inside a provenance scope and the result is stashed
    on ``ctx.provenance``. Every other source gets one via ``_run_source()``; GLEIF
    is resolved here, before that loop exists, which is why it needs its own.
    """
    gleif = REGISTRY["gleif"]
    ctx = _LookupCtx(lei=lei)
    registered_at_id = ""
    gleif_bundle: dict[str, Any] = {}
    override_bundle = bods_data.gleif_bundle_for_lei(lei)
    try:
        if override_bundle:
            ctx.legal_name, ctx.jurisdiction, ctx.registered_as = (
                _subject_metadata_from_bundle(override_bundle, lei)
            )
            ctx.legal_name_latin = _latin_names.legal_name_fields(
                ctx.legal_name,
                subject=next(iter(_subject_statements_for(lei, override_bundle)), None),
            )
            if not ctx.legal_name:
                raise _LookupAbort(
                    404,
                    (
                        f"Found a BODS bundle for {lei} but couldn't locate "
                        "the subject entity statement. Re-run the extraction "
                        "script."
                    ),
                )
            gleif_bundle = {"source_id": "gleif", "lei": lei, "_from_bundle": True}
            # The same helper every other stored-bundle row uses, keyed, so the
            # anchor states Open Ownership's own publicationDate. A first pass
            # hardcoded `curated` here as "the same claim the stored-bundle
            # hits make" — it is not: `curated` describes a fixture committed
            # to the repo, and the row then showed no date at all next to
            # sibling rows reading "Snapshot, published <date>" off the very
            # same dataset.
            ctx.provenance = _stored_bundle_provenance("gleif", lei)
        else:
            # Only this line observes the cache or the network, so it is the
            # only part that needs the scope; the bundle branch above never
            # contacts GLEIF at all.
            with _provenance.recording() as recorder:
                gleif_bundle = await gleif.fetch(lei)
            ctx.provenance = recorder.resolve(
                is_stub=bool(gleif_bundle.get("is_stub"))
            )
            if gleif_bundle.get("is_stub") or not gleif_bundle.get("record"):
                raise _LookupAbort(
                    404,
                    (
                        f"No GLEIF record found for {lei}. Either the LEI is "
                        "not registered, live mode is disabled, or no Open "
                        "Ownership bundle has been extracted for this LEI "
                        "(see backend/scripts/extract_bods_subgraphs.py)."
                    ),
                )
            record_attrs = (gleif_bundle.get("record") or {}).get("attributes") or {}
            entity_block = record_attrs.get("entity") or {}
            ctx.legal_name = (entity_block.get("legalName") or {}).get("name") or ""
            ctx.legal_name_latin = _latin_names.legal_name_fields(
                ctx.legal_name, gleif_entity=entity_block
            )
            ctx.jurisdiction = entity_block.get("jurisdiction") or ""
            ctx.registered_as = entity_block.get("registeredAs") or ""
            registered_at_id = (entity_block.get("registeredAt") or {}).get("id") or ""
            ctx.lei_registration = _lei_registration.from_gleif_record(
                gleif_bundle.get("record")
            )
            # Phase 307: the successor GLEIF names, followed through the
            # mirror (a local read) — None for the ordinary dissolved company.
            ctx.lei_successor = _lei_successor.follow(
                _lei_successor.from_gleif_record(gleif_bundle.get("record"))
            )
    except _LookupAbort:
        raise
    except GleifRateLimitedError as exc:
        # Phase 143: the throttle refused to send (or GLEIF answered 429 twice)
        # and every fallback — stale cache, Golden Copy snapshot — came up
        # empty. A 503 with retry advice, not a 502: nothing is broken, the
        # shared upstream budget is momentarily spent.
        raise _LookupAbort(
            503,
            (
                "GLEIF is rate-limiting OpenCheck's shared connection and no "
                f"cached or snapshot copy of {lei} is available yet. "
                "Please retry in about a minute."
            ),
        ) from exc
    except Exception as exc:  # noqa: BLE001
        raise _LookupAbort(
            502, f"GLEIF fetch failed: {describe_exception(exc)}"
        ) from exc

    _build_derived(ctx, registered_at_id)

    # OpenCorporates ID from the GLEIF Level-1 record. When the anchor came
    # from a curated Open Ownership bundle (`_from_bundle`), this is also the
    # only live GLEIF call the anchor makes — so when it succeeds, its
    # provenance replaces the bundle's "Snapshot, published <date>" claim on
    # the GLEIF source card: the card is now honestly describing the live
    # fetch that actually produced ocid/spglobal, rather than the date Open
    # Ownership harvested its bulk dataset. The curated bundle's own BODS
    # ownership statements — the richer multi-layer chain GLEIF's live API
    # can't produce (see bods_data.py) — are untouched; only this one badge
    # changes. A failed or unavailable live call leaves the bundle's snapshot
    # provenance in place, same as before.
    if gleif.info.live_available:
        try:
            if gleif_bundle.get("_from_bundle"):
                with _provenance.recording() as live_recorder:
                    gleif_src = await gleif.fetch(lei)
                if not gleif_src.get("is_stub"):
                    ctx.provenance = live_recorder.resolve(is_stub=False)
            else:
                gleif_src = gleif_bundle
            if not gleif_src.get("is_stub"):
                if ctx.lei_registration is None:
                    # A curated Open Ownership bundle holds no registration
                    # block; the live call is the one place it can come from.
                    ctx.lei_registration = _lei_registration.from_gleif_record(
                        gleif_src.get("record")
                    )
                if ctx.lei_successor is None:
                    ctx.lei_successor = _lei_successor.follow(
                        _lei_successor.from_gleif_record(gleif_src.get("record"))
                    )
                attrs = (gleif_src.get("record") or {}).get("attributes") or {}
                raw_ocid = attrs.get("ocid") or None
                ctx.ocid = repair_ocid(raw_ocid, ctx.registered_as)
                if raw_ocid and ctx.ocid != raw_ocid:
                    _LOG.warning(
                        "GLEIF ocid %r for %s is not a usable company number; %s",
                        raw_ocid,
                        lei,
                        f"repaired to {ctx.ocid!r} from registeredAs"
                        if ctx.ocid
                        else "OpenCorporates will not be asked",
                    )
                sp = attrs.get("spglobal")
                ctx.spglobal = (sp[0] if isinstance(sp, list) and sp else sp) or None
                missing = gleif_src.get("crossrefs_unavailable_reason")
                if gleif_src.get("crossrefs_available") is False and missing:
                    # A store-served anchor (rate-limit fallback, or the
                    # mirror when its one live top-up could not run) holds
                    # no ocid, so OpenCorporates is not dispatched at all —
                    # it is not even in sources_applicable. Say so, or the
                    # report reads as if the company had no record there.
                    _degradation.record(
                        "gleif",
                        GLEIF_CROSSREFS_DETAIL,
                        check=_degradation.CHECK_SOURCE_READ,
                        reason=missing,
                    )
        except Exception as exc:  # noqa: BLE001
            # Non-fatal, but not free: without ocid the OpenCorporates
            # dispatch is skipped. Say so on the report, not only in the
            # log, so a GLEIF outage doesn't read as "this entity has no
            # OpenCorporates record".
            _degradation.record(
                "gleif",
                GLEIF_CROSSREFS_DETAIL,
                check=_degradation.CHECK_SOURCE_READ,
                reason=_crossrefs_failure_reason(exc),
            )
            _LOG.warning(
                "GLEIF identifier extraction failed for %s: %s: %s — "
                "OpenCorporates dispatch will be skipped for this lookup.",
                lei,
                type(exc).__name__,
                exc,
            )
    if ctx.ocid:
        ctx.derived["ocid"] = ctx.ocid

    wikidata_adapter = REGISTRY.get("wikidata")  # None when switched off
    if wikidata_adapter is not None and hasattr(wikidata_adapter, "find_qid_by_lei"):
        # Phase 244: the QID is optional enrichment, so a slow or failing
        # Wikidata Query Service must never fail the lookup. Unguarded, a WDQS
        # ReadTimeout escaped the pipeline and every fresh /lookup answered
        # HTTP 500 (Equinor and Rosneft, 24 Sept 2026). The failure is kept on
        # the context, not swallowed: `_dispatch` reports it as Wikidata's
        # `source_error`, so the report says Wikidata did not answer instead
        # of implying the company has no Wikidata record.
        try:
            ctx.qid = await wikidata_adapter.find_qid_by_lei(lei)  # type: ignore[attr-defined]
        except Exception as exc:  # noqa: BLE001
            ctx.qid = None
            ctx.qid_error = exc
            _LOG.warning(
                "Wikidata QID lookup failed for %s: %s — Wikidata will be "
                "reported as not answering for this lookup.",
                lei,
                describe_exception(exc),
            )
    if ctx.qid:
        ctx.derived["wikidata_qid"] = ctx.qid

    return ctx, gleif_bundle


# --- the pipeline -----------------------------------------------------------


async def _lookup_pipeline(
    lei: str, deepen_top: int = 5
) -> AsyncIterator[LookupEvent]:
    """Single source of truth for the LEI-anchored lookup.

    Yields ``(event, payload)`` tuples. Events mirror the SSE vocabulary
    (source_started, gleif_done, hit, source_completed, source_error,
    sources_applicable, signals_found, cross_source_links, bods_counts,
    risk_signals, done, error) plus two internal events consumed only by the sync
    collector: deepen_result and deepen_error. ``hit`` payloads are
    SourceHit objects; everything else is JSON-serialisable dicts.
    """
    _degradation.begin()
    # One outbound call budget per lookup, opened here because this is the
    # outermost frame of the fan-out: the source tasks below copy this context
    # on creation, so all of them — the subject's sources and every deepened
    # related party — spend from one counter per rate-capped source. Without
    # this call the budgets in gemi_greece.py are inert (see outbound_rate).
    _outbound_rate.begin()
    lei = lei.strip().upper()
    if not _LEI_SHAPE.match(lei):
        yield ("error", {
            "status": 400,
            "detail": (
                f"{lei!r} is not a valid LEI. ISO 17442 LEIs are "
                "20-character alphanumeric strings (e.g. "
                "213800LH1BZH3DI6G760)."
            ),
        })
        return
    check_digit_error = identifiers.lei_check_digit_error(lei)
    if check_digit_error:
        yield ("error", {"status": 400, "detail": check_digit_error})
        return

    gleif = REGISTRY["gleif"]
    yield ("source_started", {"source_id": "gleif", "source_name": gleif.info.name})

    try:
        ctx, gleif_bundle = await _resolve_ctx(lei)
    except _LookupAbort as abort:
        yield ("error", {"status": abort.status, "detail": abort.detail})
        return

    yield ("gleif_done", {
        "lei": lei,
        "legal_name": ctx.legal_name or None,
        **ctx.legal_name_latin,
        "jurisdiction": ctx.jurisdiction or None,
        "derived_identifiers": ctx.derived,
        # Phase 296: frozen into the event, so a saved report replays the link
        # it showed on the day.
        "register_record": _register_record(ctx),
    })

    # Phase 224: what is knowable about a company *here*, as soon as "here" is
    # known. Pure (reads data/jurisdictions.json, never a source), so it costs
    # nothing to emit before the fan-out; frozen into the event so a saved
    # report replays the sentence that was true on the day it ran — the
    # sentence is dated (``next_change_expected``) and a saved render reads
    # no clock (Phase 218). No jurisdiction → no event: there is nothing to
    # make a statement about, and the strip says nothing rather than guessing.
    knowability_payload = (
        _knowability_payload(ctx.jurisdiction) if ctx.jurisdiction else None
    )
    if knowability_payload is not None:
        yield ("knowability", knowability_payload)

    # Phase 236: the subject's primary stock-exchange listing, from PermID.
    # Started here so its three requests overlap the fan-out, and awaited
    # just before `subject_profile`. A PermID failure rides the same event
    # as `status: "unavailable"` — said on the listing line, never in
    # `degraded_sources`, which every reader treats as a screen that did not
    # run. No key → no task and no event.
    listing_task: asyncio.Task[dict[str, Any] | None] | None = (
        asyncio.create_task(
            _listing.fetch_listing(ctx.lei, gleif_permid=_listing.gleif_permid_of(gleif_bundle))
        )
        if _listing.available()
        else None
    )

    gleif_hit = _build_gleif_hit(ctx, gleif_bundle)
    _stamp(gleif_hit, ctx.provenance)
    hits: list[SourceHit] = [gleif_hit]
    deepened_bundles: list[tuple[str, str]] = [("gleif", lei)]
    yield ("hit", gleif_hit)
    yield ("source_completed", {"source_id": "gleif", "hit_count": 1})

    dispatch = _dispatch(ctx)
    if ctx.on_demand:
        # Step 6 (``paid_sources``): what the run did not ask, and why — the
        # page shows each with a Fetch button that calls ``/lookup-source``.
        yield ("on_demand_sources", {"sources": [
            {"source_id": sid, "source_name": REGISTRY[sid].info.name}
            for sid in ctx.on_demand
        ]})
    se_adapter = REGISTRY.get("sec_edgar")
    sec_applicable = bool(
        ctx.jurisdiction.upper().startswith("US")
        and (ctx.derived.get("edgar_cik") or ctx.legal_name)
        and se_adapter
        and se_adapter.info.live_available
    )
    # EveryPolitician is screened from the risk stage rather than the dispatch
    # loop — it is keyed on the *names* of related parties, which do not exist
    # until the BODS bundle is assembled. It was therefore queried on every
    # lookup and announced on none of them, so the report listed OpenSanctions
    # among the sources checked and not the PEP dataset checked beside it.
    # It is applicable exactly when the screen can run; the terminal event
    # comes late, which is honest — it is still running.
    ep_applicable = _name_screen_can_run()
    applicable_ids = (
        [sid for sid, _ in dispatch]
        + (["sec_edgar"] if sec_applicable else [])
        + (["everypolitician"] if ep_applicable else [])
    )
    yield ("sources_applicable", {"source_ids": applicable_ids})
    for sid in applicable_ids:
        if sid == "sec_edgar":
            continue  # announced only once a CIK has actually been resolved
        src_name = REGISTRY[sid].info.name if sid in REGISTRY else sid
        yield ("source_started", {"source_id": sid, "source_name": src_name})

    errors: dict[str, str] = {}
    # Seeded with the anchor, which was resolved before this loop existed.
    provenances: dict[str, Provenance] = (
        {"gleif": ctx.provenance} if ctx.provenance is not None else {}
    )
    oc_result_processed = False
    shown: set[tuple[str, str, str]] = set()
    pending = {asyncio.create_task(_run_source(sid, coro)) for sid, coro in dispatch}
    while pending:
        done_set, pending = await asyncio.wait(
            pending, return_when=asyncio.FIRST_COMPLETED
        )
        for task in done_set:
            source_id, result, source_prov = task.result()
            outcome = _source_outcome(source_id, result, source_prov, ctx)
            provenances[source_id] = outcome.provenance

            if outcome.error is not None:
                errors[source_id] = outcome.error
                error_event: dict[str, Any] = {
                    "source_id": source_id,
                    "error": outcome.error,
                    "error_type": outcome.error_type,
                }
                if outcome.retry_after_s is not None:
                    error_event["retry_after_s"] = outcome.retry_after_s
                yield ("source_error", error_event)
                continue

            for sh in outcome.hits:
                hits.append(sh)
                # An OpenAleph name-only match is shown, never mapped into the
                # subject's BODS (``_mark_name_only``).
                if not (sh.raw or {}).get(OPENALEPH_NAME_ONLY):
                    deepened_bundles.append((source_id, sh.hit_id))
                yield ("hit", sh)
            yield ("source_completed", {
                "source_id": source_id, "hit_count": len(outcome.hits),
            })
            # What this answer says about the company, as soon as it is in.
            early = _merge_signals(_search_signals(hits, ctx.lei, ctx.legal_name))
            if _signal_keys(early) - shown:
                shown = _signal_keys(early)
                yield _signals_found(early)
            if isinstance(result, Exception) or source_id in _LIST_RESULT_SOURCES:
                continue
            hit = outcome.hits[0] if outcome.hits else None

            # OpenCorporates may reveal a SEC EDGAR CIK — surface immediately.
            if (
                source_id == "opencorporates"
                and hit is not None
                and not oc_result_processed
            ):
                cik = _extract_edgar_cik(result.get("company") or {})
                if cik:
                    ctx.derived["edgar_cik"] = cik
                if ctx.jurisdiction.upper().startswith("US"):
                    oc_result_processed = True
                    if cik and se_adapter and se_adapter.info.live_available:
                        edgar_hit = _edgar_hit(cik, ctx.legal_name)
                        hits.append(edgar_hit)
                        deepened_bundles.append(("sec_edgar", cik))
                        yield ("source_started", {
                            "source_id": "sec_edgar",
                            "source_name": se_adapter.info.name,
                        })
                        yield ("hit", edgar_hit)
                        yield ("source_completed", {
                            "source_id": "sec_edgar", "hit_count": 1,
                        })

    # SEC EDGAR fallback: resolve the CIK from the legal name.
    edgar_cik_by_name: str | None = None
    if (
        ctx.jurisdiction.upper().startswith("US")
        and not ctx.derived.get("edgar_cik")
        and ctx.legal_name
        and se_adapter
        and se_adapter.info.live_available
    ):
        try:
            cik2 = await asyncio.wait_for(
                se_adapter.resolve_cik(ctx.legal_name),  # type: ignore[attr-defined]
                timeout=_source_budget("sec_edgar"),
            )
            if cik2:
                # Kept for the 13F percentage only (Phase 335); not put in
                # ``ctx.derived``, which is the response's derived identifiers.
                edgar_cik_by_name = cik2
                edgar_hit = _edgar_hit(cik2, ctx.legal_name)
                hits.append(edgar_hit)
                deepened_bundles.append(("sec_edgar", cik2))
                yield ("source_started", {
                    "source_id": "sec_edgar",
                    "source_name": se_adapter.info.name,
                })
                yield ("hit", edgar_hit)
                yield ("source_completed", {"source_id": "sec_edgar", "hit_count": 1})
            else:
                # A name that resolves to no CIK is a completed search with no
                # result, not an unfinished one. Announcing it matters because
                # ``sec_edgar`` is in ``sources_applicable`` from the moment a
                # US jurisdiction and a legal name exist: without this the
                # client's progress counter can never reach its own total, and
                # a finished lookup ends reading "11 of 12 sources answered".
                yield ("source_started", {
                    "source_id": "sec_edgar",
                    "source_name": se_adapter.info.name,
                })
                yield ("source_completed", {"source_id": "sec_edgar", "hit_count": 0})
        except Exception as exc:  # noqa: BLE001
            errors["sec_edgar"] = _fmt_source_error(exc)
            yield ("source_error", {
                "source_id": "sec_edgar",
                "error": errors["sec_edgar"],
                "error_type": (
                    "schema_changed"
                    if isinstance(exc, SourceSchemaError)
                    else "fetch_error"
                ),
            })

    # Reconcile + search-time risk.
    links = [link.to_dict() for link in reconcile(hits)]
    search_signals = _search_signals(hits, ctx.lei, ctx.legal_name)
    yield ("cross_source_links", {"links": links})

    # Deepen the top N bundles (BODS mapping + per-bundle risk).
    bods_all: list[dict[str, Any]] = []
    # What a source's raw bundle says about disclosure and its statements
    # cannot (Estonia's "need not file") — read while the raw is in hand.
    disclosure_hints: dict[str, list[dict[str, Any]]] = {}
    bods_issues: list[str] = []
    deepen_signals: list[dict[str, Any]] = []
    license_notices: list[dict[str, str]] = []
    bods_counts: dict[str, int] = {}
    # Per-hit entity / relationship split, so the UI can show the graph shape
    # ("N entities · M relationships") before the source is deepened on demand.
    bods_breakdown: dict[str, dict[str, int]] = {}

    # Person-capable registers + stored OO bundles are always deepened, even
    # past the top-N cap, so the connected-people list and canonical graphs
    # don't depend on a nondeterministic completion-order race (issue #73).
    deepen_pairs = _select_deepen_pairs(deepened_bundles, deepen_top, ctx)
    # Phase 241: a read that failed after the source answered is a partial
    # answer, recorded as a degradation below (``add_source_errors``).
    deepen_errors: dict[str, str] = {}
    deepen_raw = await asyncio.gather(
        *[
            # Deepen usually replays the adapter's cached fetch, but give it
            # the same wall-clock protection as dispatch (+ mapping headroom).
            asyncio.wait_for(
                _safe_deepen(
                    dsrc, dhit, subject=ctx.lei, legal_name=ctx.legal_name
                ),
                timeout=_source_budget(dsrc) + 15.0,
            )
            for dsrc, dhit in deepen_pairs
        ],
        return_exceptions=True,
    )
    # A role the company's register has ended is not current, whoever else
    # lists it (``register_roles``). Done before a bundle is read or recorded,
    # so the screens, the export and a saved report all see the same role.
    register_officers = next(
        (
            _register_roles.officer_list(dsrc, deep.get("raw"))
            for (dsrc, dhit), deep in zip(deepen_pairs, deepen_raw)
            if isinstance(deep, dict)
            and dsrc == "companies_house"
            and dhit == ctx.derived.get("gb_coh")
        ),
        None,
    )
    for (dsrc, _), deep in zip(deepen_pairs, deepen_raw):
        if isinstance(deep, dict):
            deep["bods"] = _register_roles.reconcile_roles(
                deep["bods"], source_id=dsrc, register=register_officers
            )
    # A Wikidata role with no end date, for someone no register read here
    # names as a current officer, says so.
    read_bundles = [
        (dsrc, deep["bods"])
        for (dsrc, _), deep in zip(deepen_pairs, deepen_raw)
        if isinstance(deep, dict)
    ]
    for (dsrc, _), deep in zip(deepen_pairs, deepen_raw):
        if isinstance(deep, dict):
            deep["bods"] = _register_roles.mark_no_end_date(
                deep["bods"], source_id=dsrc, others=read_bundles
            )
    for (dsrc, dhit), deep in zip(deepen_pairs, deepen_raw):
        if isinstance(deep, Exception):
            deepen_errors.setdefault(dsrc, _fmt_source_error(deep))
            yield ("deepen_error", {
                "source_id": dsrc,
                "error": deepen_errors[dsrc],
            })
            continue
        if deep is None:
            continue
        bods_all.extend(deep["bods"])
        bods_issues.extend(deep["bods_issues"])
        deepen_signals.extend(deep["risk_signals"])
        disclosure_hints.setdefault(dsrc, []).extend(
            _disclosure.bundle_hints(dsrc, deep.get("raw") if isinstance(deep, dict) else None)
        )
        if deep.get("license_notice"):
            license_notices.append({
                "source_id": dsrc, "hit_id": dhit, "notice": deep["license_notice"],
            })
        stmts = deep["bods"]
        # Only for a source the dispatch loop never saw: a dispatched source's
        # own fetch is the better claim, and a deepen usually replays it from
        # cache, which would downgrade a live row to "cached".
        deep_prov = deep.get("provenance")
        if dsrc not in provenances and isinstance(deep_prov, Provenance):
            provenances[dsrc] = deep_prov
        bods_counts[f"{dsrc}:{dhit}"] = len(stmts)
        bods_breakdown[f"{dsrc}:{dhit}"] = {
            "entities": sum(1 for s in stmts if s.get("recordType") == "entity"),
            # Counted separately because the row chip is labelled by the
            # entity figure alone: calling that total "parties" hid every
            # natural person the source disclosed behind a number that
            # excluded them.
            "persons": sum(1 for s in stmts if s.get("recordType") == "person"),
            "relationships": sum(1 for s in stmts if s.get("recordType") == "relationship"),
        }
        # Phase 217: the rest of what /deepen would answer for this pair,
        # minus the raw record. The stream skips this event; it rides in the
        # replay cache and so in a saved report, whose source drawers render
        # from it instead of calling /deepen for today's record.
        _dinfo = REGISTRY[dsrc].info if dsrc in REGISTRY else None
        yield ("deepen_result", {
            "source_id": dsrc, "hit_id": dhit, "bods": deep["bods"],
            "bods_issues": deep["bods_issues"],
            "risk_signals": deep["risk_signals"],
            "license": _dinfo.license if _dinfo is not None else "",
            "license_notice": deep.get("license_notice"),
        })

    # Lightweight counts for the remaining (non-deepened) sources, so every
    # source can show its entity/relationship split up front — map-only on the
    # cached bundle, decoupled from the deepen_top cap on full deepens.
    _counted = set(bods_counts)
    _remaining = [
        pair for pair in deepened_bundles if f"{pair[0]}:{pair[1]}" not in _counted
    ]
    if _remaining:
        count_raw = await asyncio.gather(
            *[
                _count_only(dsrc, dhit, legal_name=ctx.legal_name)
                for dsrc, dhit in _remaining
            ],
            return_exceptions=True,
        )
        for (dsrc, dhit), cnt in zip(_remaining, count_raw):
            if isinstance(cnt, BaseException) or not cnt:
                continue
            key = f"{dsrc}:{dhit}"
            count_prov = cnt.get("provenance")
            if dsrc not in provenances and isinstance(count_prov, Provenance):
                provenances[dsrc] = count_prov
            bods_counts[key] = cnt["total"]
            bods_breakdown[key] = {
                "entities": cnt["entities"],
                "persons": cnt.get("persons", 0),
                "relationships": cnt["relationships"],
            }

    yield ("bods_counts", {"counts": bods_counts, "breakdown": bods_breakdown})

    # Two deepened results from one source can carry the same party (two
    # OpenSanctions records naming one subsidiary): every consumer below —
    # the profile, the screens, the risk engine — reads one statement per id.
    bods_all = unique_statements(bods_all)
    # The declaration-subject phase, second pass: the reconciler's referent
    # group names every source's subject statement at once, so a source the
    # single-bundle pass could not resolve alone (a register bundle carries
    # no LEI) is stamped to its own subject here. Per source, by decision.
    # The mapping rides on its own event so ``fold_lookup_events`` applies it
    # to the response's bundle too — the response is rebuilt from the
    # ``deepen_result`` payloads, which carry the first pass only.
    # A record the lookup accepted on a shared identifier is that source's
    # subject even when its number carries no country and so joins no
    # referent group (Bank Saderat PLC's sanctions-list records in
    # OpenAleph, the BODS quality sweep of 23 Nov 2026).
    declaration_subjects = network_subjects(
        bods_all, ctx.lei, corroborated=_corroborated_hit_ids(hits)
    )
    bods_all = apply_network_subjects(bods_all, declaration_subjects)
    yield ("declaration_subjects", {"subjects": declaration_subjects})
    # OpenSanctions' copy of GEM's ownership tracker is GEM's claim: when
    # GEM's own read answered for the subject, the copy's edges about the
    # subject are folded into it (bods.republished), before anything below
    # counts them. Its own event, so the response folds the same way.
    republished_payload = _republished.fold(
        bods_all, subject_identity(ctx.lei, bods_all).statement_ids
    )
    if republished_payload["statement_ids"]:
        bods_all = _republished.apply(bods_all, republished_payload)
        yield ("republished_folded", republished_payload)

    # Sanctioned-securities chip: cheap in-memory lookup of the subject LEI in
    # the OpenSanctions securities index (no network). No-op when the index
    # isn't configured.
    from .. import securities as _securities

    sec_sig = _securities.sanctioned_securities_signal(lei)
    sec_signals = [sec_sig] if sec_sig else []
    # Everything the sources' own records say is known here; the screens of
    # connected people and companies have not started.
    own_signals = search_signals + deepen_signals + sec_signals
    if own_signals:
        yield _signals_found(_merge_signals(own_signals, bods=bods_all))

    if listing_task is not None:
        try:
            listing_payload = await listing_task
        except Exception:  # noqa: BLE001 — fetch_listing reports its own failures
            listing_payload = None
        if listing_payload is not None:
            yield ("listing", listing_payload)

    # Phase 334: institutional shareholders from Form 13F — a local index read,
    # after the sources settle because SEC EDGAR's own statements carry the
    # issuer's CUSIP. Its own event and never a source: nothing below (the
    # profile, the screens, the risk engine, the verdict) reads it.
    try:
        form13f_payload = await asyncio.to_thread(
            _form13f.build_payload,
            ctx.lei,
            bods_all,
            issuer_cik=ctx.derived.get("edgar_cik") or edgar_cik_by_name,
            legal_name=ctx.legal_name,
        )
    except Exception as exc:  # noqa: BLE001 — never fails a lookup
        _LOG.warning("form13f: payload failed for %s: %s", ctx.lei, exc)
        form13f_payload = None
    if form13f_payload is not None:
        yield ("form13f", form13f_payload)

    # Production locations on Open Supply Hub, from GLEIF's OS ID to LEI file
    # (the Open Supply Hub ticket): a local table read, its own event, read by
    # the Climate & ESG tab and never by the profile, screens or verdict.
    try:
        locations_payload = await asyncio.to_thread(_production_locations.build_payload, ctx.lei)
    except Exception as exc:  # noqa: BLE001 — never fails a lookup
        _LOG.warning("production_locations: payload failed for %s: %s", ctx.lei, exc)
        locations_payload = None
    if locations_payload is not None:
        yield ("production_locations", locations_payload)

    # Links to public country-by-country tax reports on Taxplorer (the
    # Taxplorer ticket): a committed crosswalk, its own event, read by the
    # Climate & ESG tab and never by the profile, screens or verdict.
    try:
        tax_reports_payload = await asyncio.to_thread(_tax_reports.build_payload, ctx.lei)
    except Exception as exc:  # noqa: BLE001 — never fails a lookup
        _LOG.warning("tax_reports: payload failed for %s: %s", ctx.lei, exc)
        tax_reports_payload = None
    if tax_reports_payload is not None:
        yield ("tax_reports", tax_reports_payload)

    # The subject's profile, from its own statements across the deepened
    # sources. Its own event rather than a rider on `risk_signals`: it is
    # identity, and the verdict event is the answer.
    subject_profile = build_subject_profile(
        ctx.lei,
        bods_all,
        lei_registration=ctx.lei_registration,
        lei_successor=ctx.lei_successor,
    )
    # AMLA draft risk factor guidelines, para 23(b): the procurement and
    # extractives sources that hold the company, gathered (``sector_exposure``).
    if subject_profile is not None:
        subject_profile["sector_exposure"] = _sector_exposure.sector_exposure(hits)
        subject_profile["eu_contract_note"] = _sector_exposure.eu_contract_note(ctx.jurisdiction, hits)
    yield ("subject_profile", {"profile": subject_profile})

    # Phase 226: what is knowable along the ownership path — one statement
    # per jurisdiction on the upward walk from the subject's own statements,
    # in path order. The subject's statement already rode the `knowability`
    # event right after gleif_done; this one needs the deepened graph, so it
    # comes here. Pure (reads jurisdictions.json), frozen into the event so a
    # saved report replays the chain that was true on the day it ran. The
    # FullCheck view extends it client-side after each /expand-layer through
    # GET /knowability; a saved report shows this, the run's own depth.
    yield ("knowability_chain", knowability_chain_for_lei(ctx.lei, bods_all))
    # Phase 339: integrated ownership of each party above the subject, per
    # source — a context figure, never read by the risk engine. Frozen with
    # its ``as_of`` so a saved report replays the figures of the day it ran.
    integrated_payload = _integrated_ownership.for_lookup(ctx.lei, bods_all, _today_iso())
    yield ("integrated_ownership", integrated_payload)

    yield (
        "possibly_same_entities",
        {"pairs": [p.to_dict() for p in possibly_same_entities(bods_all)]},
    )

    # Seeded with whatever the source adapters recorded during the fetches
    # above — a source that could not answer from its own data says so there,
    # not only in the server log. The derived screens append to the same list.
    degraded: list[DegradedSource] = _degradation.collect()
    # Phase 241: every source error is a degradation — one that returned
    # nothing, and one that returned a record and then failed to be read.
    _degradation.add_source_errors(
        degraded,
        {**deepen_errors, **errors},
        with_data={h.source_id for h in hits if not h.is_stub},
    )
    # As in _build_report: the fan-out is done, so the budgets close with the
    # degradation scope and the derived screens run outside both.
    _outbound_rate.end()
    identity = subject_identity(ctx.lei, bods_all)
    screened = _Screened()
    async for found_event in _screen_related_parties(
        screened,
        bods_all,
        subject=ctx.lei,
        own_signals=own_signals,
        degraded=degraded,
        subject_names=_pep_merge.subject_names_from(
            bods_all, identity.statement_ids, ctx.legal_name
        ),
        subject_record_ids=[
            h.hit_id for h in hits if h.source_id == "opensanctions" and not h.is_stub
        ],
        ep_applicable=ep_applicable,
    ):
        yield found_event
    related = screened.related

    degraded_dicts = [d.to_dict() for d in degraded]
    # Record consistency (Phase 152, shadow; Phase 337, shown): compare what
    # independent sources said about the same entity, count every outcome at
    # /consistencystats, and say the comparisons that passed the measured
    # gate as ONE context signal for the subject (see opencheck/consistency.py
    # and consistency_allowlist.py). CPU-only, after the network stage.
    consistency_result = consistency.assess_consistency(bods_all)
    consistencystats.record(consistency_result)
    consistency_signal = consistency.build_signal(
        consistency_result,
        bods_all,
        subject=ctx.lei,
        subject_statement_ids=identity.statement_ids,
        degraded=degraded_dicts,
    )
    # Phase 342: the sanctions 50% rule, computed per regime from the stated
    # shareholdings of the parties the screens above found designated.
    sanctions_ownership_signal = _sanctions_ownership.for_lookup(
        search_signals + deepen_signals + related,
        bods_all,
        identity.statement_ids,
        subject=ctx.lei,
        as_of=_today_iso(),
    )
    merged = _merge_signals(
        search_signals,
        deepen_signals,
        related,
        screened.icij,
        sec_signals,
        [consistency_signal] if consistency_signal else [],
        [sanctions_ownership_signal] if sanctions_ownership_signal else [],
        record_as="lookup",
        bods=bods_all,
    )
    # The degradation counters are recorded next to the signal counters for
    # the same reason degraded_sources rides on the same event as the
    # signals: a signal count without the count of screens that failed to
    # run is not a low number, it is an unknown one.
    signalstats.record_degraded(degraded_dicts)
    signalstats.record_lookup()
    # degraded_sources rides on the same event as the signals so every
    # consumer (SSE UI, sync /lookup, replay cache, narrative, exports)
    # sees the two together — an empty signals list plus a non-empty
    # degraded list must never be split apart into "clean screen".
    # openaleph_screening rides here too: the informational (sub-signal)
    # percolation matches belong with the signals they didn't become.
    # The verdict rides the same event as the signals and the degradations
    # for the same reason they ride together: a sentence about what was
    # found is only honest next to the count of screens that did not run,
    # and this way a replayed run replays the sentence too.
    # What each source says about the subject's owners — one normalised value
    # per source (opencheck.disclosure). Describes only: nothing above reads
    # it, and it rides its own event so a saved report replays it.
    disclosure_payload = _disclosure_payload(
        bods=bods_all,
        hits=hits,
        errors={**deepen_errors, **errors},
        applicable=applicable_ids,
        degraded=degraded_dicts,
        knowability=knowability_payload,
        hints=disclosure_hints,
        subject_ids=identity.statement_ids,
    )
    if disclosure_payload is not None:
        yield ("disclosure_status", disclosure_payload)
    answer = _ownership_answer.for_lookup(
        bods_all, jurisdiction=ctx.jurisdiction,
        integrated=integrated_payload, disclosure=disclosure_payload,
    )
    if answer is not None:
        yield ("ownership_answer", answer)
    yield (
        "risk_signals",
        {
            "signals": merged,
            "degraded_sources": degraded_dicts,
            "verdict": build_verdict(
                merged, degraded_dicts,
                register_status=(subject_profile or {}).get("register_status"),
            ),
            "openaleph_screening": screened.oa_screening,
            "parties_not_screened": screened.unread,
            "source_liveness": {
                sid: prov.to_dict() for sid, prov in sorted(provenances.items())
            },
            "graph_shape": _graph_shape(bods_all, merged),
        },
    )

    yield ("done", {
        "lei": lei,
        "bods_issues": bods_issues,
        "license_notices": _with_signal_notices(license_notices, merged),
    })


# --- register-anchored lookup (Phase 290) ------------------------------------
#
# ``opencheck_search("Metastar Invest")`` returns the exact Companies House
# match — METASTAR INVEST LLP, OC346224 — with ``lei: null``, and the tool
# hint then says "pass a candidate's lei to opencheck_lookup": a dead end.
# Most UK LLPs, and most laundromat vehicles anywhere, have no LEI. The
# backend could already read such a company — Phase 182's register hop
# fetches the register bundle, maps it, assesses it and screens it — but only
# as a *neighbour* of an LEI-anchored subject in FullCheck. This section makes
# the register number an anchor in its own right.
#
# The run is deliberately the *register* lookup, not the forty-source one: the
# register that owns the scheme is the only source dispatched (Companies House
# for ``GB-COH``: profile, officers, PSCs, PSC statements and its own PSC
# walk), then the same derived screens the LEI pipeline runs over its bundle
# — OpenSanctions and EveryPolitician by name, ICIJ Offshore Leaks, OpenAleph
# percolation — and the risk engine, the verdict, the profile and the
# knowability statements. What a GLEIF anchor would add and this cannot is
# said rather than faked: no LEI, so ``derived_identifiers`` carries no
# ``lei``; no ``listing`` line (PermID is keyed on the LEI); no LEI-keyed
# OpenSanctions or OpenAleph record of the subject, so the subject's own name
# is screened by name (``screen_subject=True``) and the summary says so.
#
# Events use the LEI pipeline's vocabulary — the replay cache, the flights and
# the gate (``lookup_replay``), the budget (Phase 234), ``fold_lookup_events``
# and the SSE serialiser all run unchanged — with one new event,
# ``register_done``, in place of ``gleif_done``.

#: The replay-cache / flight key of a register-anchored run: ``SCHEME:id``.
#: An LEI has no colon, so the two kinds of subject can never collide, and
#: ``lookup_replay`` tells them apart by the colon.
_REGISTER_SUBJECT = re.compile(r"^([A-Z][A-Z0-9_]*(?:-[A-Z0-9_]+)*):(.+)$")


def register_subject(scheme: str, ident: str) -> str:
    """The subject reference of a register-anchored lookup — the canonical
    scheme and the register's own canonical number, joined by a colon. This
    is the replay key, and the ``subject_lei`` the screens and the profile
    read (``subject_profile.subject_keys``)."""
    return f"{scheme.strip().upper()}:{ident.strip()}"


class RegisterLookupResponse(LookupResponse):
    """``/lookup-register``: the ``/lookup`` shape for a subject anchored on a
    register number (Phase 290). ``lei`` is ``None`` — the whole point is
    that there is none — and ``scheme`` / ``id`` say what the anchor was.
    Everything else is as ``/lookup`` returns it, so every reader of a
    ``LookupResponse`` (exports, the MCP shaping, saved reports) reads this
    one unchanged."""

    #: Always None: a register-anchored subject has no LEI.
    lei: str | None = None  # type: ignore[assignment]
    #: The register scheme the subject was anchored on (``GB-COH``, ``LT-JAR``).
    scheme: str
    #: The subject's number on that register, in the register's canonical form.
    id: str


def _register_anchor(scheme: str, ident: str) -> tuple[Any, str]:
    """Resolve ``(scheme, ident)`` to ``(hop, canonical id)`` or raise the
    400 that says why not. Pure — no network, so nothing is charged for a
    request that can never run."""
    from .. import register_hops

    hop = register_hops.hop_for(scheme)
    if hop is None:
        known = ", ".join(sorted(register_hops.hop_schemes()))
        raise HTTPException(
            status_code=400,
            detail=(
                f"{scheme!r} is not a register scheme OpenCheck can look up. "
                f"Known schemes (see GET /expand-schemes): {known}."
            ),
        )
    try:
        local_id = hop.normalise(ident)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"{ident!r} is not a valid {hop.scheme} number: {exc}",
        ) from exc
    return hop, local_id


#: Separates the caller's ``name`` from the number inside a flight key
#: (``GB-COH:OC346224#Metastar Invest LLP``): the name is a hint to the
#: register, never part of the subject reference the screens and the profile
#: read, but a run made with it can map what a nameless run could not, so the
#: two must not replay each other. An LEI or a register number never carries
#: ``#``.
_NAME_SEP = "#"


def _split_subject_key(key: str) -> tuple[str, str, str]:
    """``SCHEME:id[#name]`` → ``(scheme, ident, name)``."""
    scheme, rest = key.split(":", 1)
    ident, _, name = rest.partition(_NAME_SEP)
    return scheme, ident, name


def _register_procurement(scheme: str, local_id: str, legal_name: str) -> list[tuple[str, Any]]:
    """Procurement sources a register-anchored lookup can ask by the number.

    Find a Tender for a Companies House number, MTender for a Moldovan IDNO,
    Prozorro for a Ukrainian EDRPOU, Compras.gov.br for a CNPJ, SEAO for a
    Québec NEQ, CAIS EOP for a Bulgarian ЕИК and the federal grants and
    contributions for a Corporations Canada number, each when its index is
    present (a source that cannot answer is never announced).
    """
    from ..sources.bg_ppa import BgPpaAdapter
    from ..sources.compras_gov_br import ComprasGovBrAdapter
    from ..sources.corporations_canada import CA_CORP_RA_CODE
    from ..sources.grants_canada import GrantsCanadaAdapter
    from ..sources.seao_quebec import REQ_RA_CODE, SeaoQuebecAdapter
    from ..sources.find_tender_uk import FindTenderUkAdapter
    from ..sources.mtender_moldova import MTenderMoldovaAdapter
    from ..sources.prozorro_ukraine import ProzorroUkraineAdapter

    if scheme == "MD-IDNO":
        md = REGISTRY.get("mtender_moldova")
        if not isinstance(md, MTenderMoldovaAdapter) or not md.covers_lei(""):
            return []
        # Any Moldovan authority will do: the adapter reads the number.
        if not md.applies_to("RA000451", local_id):
            return []
        return [(
            "mtender_moldova",
            md.fetch_by_identifiers("", local_id, "RA000451", legal_name=legal_name),
        )]
    if scheme == "UA-EDR":
        ua = REGISTRY.get("prozorro_ukraine")
        if not isinstance(ua, ProzorroUkraineAdapter) or not ua.covers_lei(""):
            return []
        # Any Ukrainian authority will do: the adapter reads the number.
        if not ua.applies_to("RA000567", local_id):
            return []
        return [(
            "prozorro_ukraine",
            ua.fetch_by_identifiers("", local_id, "RA000567", legal_name=legal_name),
        )]
    if scheme == "BG-EIK":
        bg = REGISTRY.get("bg_ppa")
        if not isinstance(bg, BgPpaAdapter) or not bg.covers_lei(""):
            return []
        if not bg.applies_to(_ra_codes.RA_BY_COUNTRY["BG"], local_id):
            return []
        return [(
            "bg_ppa",
            bg.fetch_by_identifiers(
                "", local_id, _ra_codes.RA_BY_COUNTRY["BG"], legal_name=legal_name,
            ),
        )]
    if scheme == "BR-CNPJ":
        br = REGISTRY.get("compras_gov_br")
        if not isinstance(br, ComprasGovBrAdapter) or not br.covers_lei(""):
            return []
        if not br.applies_to(_ra_codes.RA_BY_COUNTRY["BR"], local_id):
            return []
        return [(
            "compras_gov_br",
            br.fetch_by_identifiers(
                "", local_id, _ra_codes.RA_BY_COUNTRY["BR"], legal_name=legal_name,
            ),
        )]
    if scheme == "CA-QC":
        qc = REGISTRY.get("seao_quebec")
        if not isinstance(qc, SeaoQuebecAdapter) or not qc.covers_lei(""):
            return []
        if not qc.applies_to(REQ_RA_CODE, local_id):
            return []
        return [(
            "seao_quebec",
            qc.fetch_by_identifiers("", local_id, REQ_RA_CODE, legal_name=legal_name),
        )]
    if scheme == "CA-CC":
        ca = REGISTRY.get("grants_canada")
        if not isinstance(ca, GrantsCanadaAdapter) or not ca.covers_lei(""):
            return []
        if not ca.applies_to(CA_CORP_RA_CODE, local_id):
            return []
        return [(
            "grants_canada",
            ca.fetch_by_identifiers("", local_id, CA_CORP_RA_CODE, legal_name=legal_name),
        )]
    adapter = REGISTRY.get("find_tender_uk")
    if scheme != "GB-COH" or not isinstance(adapter, FindTenderUkAdapter):
        return []
    if not adapter.covers_lei(""):
        return []
    return [(
        "find_tender_uk",
        adapter.fetch_by_identifiers(
            "", local_id, _ra_codes.RA_BY_COUNTRY["GB"], legal_name=legal_name,
        ),
    )]


async def _register_lookup_pipeline(
    scheme: str, ident: str, deepen_top: int = 5, *, name: str = ""
) -> AsyncIterator[LookupEvent]:
    """The register-anchored lookup (Phase 290), as a stream of the same
    events ``_lookup_pipeline`` yields — ``register_done`` where the LEI
    pipeline says ``gleif_done``.

    ``scheme`` is a canonical hop scheme and ``ident`` the register's
    canonical number (``_register_anchor`` has already resolved both), so a
    replay key is one subject, however the caller spelled it. ``name`` is
    the company's name as the caller knows it (a search candidate's, say),
    handed to a register whose ``fetch`` takes ``legal_name=`` exactly as the
    FullCheck hop hands it the PSC filing's: KvK's open data publishes no
    names at all, so without one its record maps to nothing.
    """
    from .. import register_hops

    _degradation.begin()
    _outbound_rate.begin()
    hop = register_hops.hop_for(scheme)
    if hop is None:
        yield ("error", {"status": 400, "detail": f"{scheme!r} is not a register scheme."})
        return
    local_id = ident
    adapter = REGISTRY.get(hop.source_id)
    if adapter is None:
        yield ("error", {
            "status": 503,
            "detail": f"The {hop.scheme} register ({hop.source_id}) is not available.",
        })
        return
    subject = register_subject(hop.scheme, local_id)

    # Phase 184: the register's walk counters file this under "lookup" — this
    # is the subject's own lookup, not a hop from someone else's.
    hits: list[SourceHit] = []
    errors: dict[str, str] = {}
    provenances: dict[str, Provenance] = {}
    raw: Any = None
    asked: list[str] = []
    # A hop with a fallback (FR-INSEE: INPI, then Sirene — the France Sirene
    # + RNA ticket, decision F) asks the second register only when the first
    # answered that it holds no record. The first is then closed with no hit,
    # so the progress grid never waits on it.
    while True:
        src_name = adapter.info.name
        asked.append(hop.source_id)
        yield ("source_started", {"source_id": hop.source_id, "source_name": src_name})
        kwargs = {"legal_name": name} if hop.pass_legal_name and name else {}
        try:
            raw, prov = await asyncio.wait_for(
                _fetch_with_provenance(adapter, local_id, **kwargs),
                timeout=_source_budget(hop.source_id),
            )
        except asyncio.TimeoutError:
            yield ("error", {
                "status": 504,
                "detail": (
                    f"{src_name} exceeded its {_source_budget(hop.source_id):.0f}s time "
                    f"budget answering {hop.scheme} {local_id}."
                ),
            })
            return
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                # The register said so itself: no company under that number. Its
                # answer, not a failure of ours — a 404, never a 502.
                yield ("error", {
                    "status": 404,
                    "detail": f"No {src_name} record found for {hop.scheme} {local_id}.",
                })
                return
            yield ("error", {
                "status": 502,
                "detail": f"{src_name} fetch failed for {hop.scheme} {local_id}: {describe_exception(exc)}",
            })
            return
        except Exception as exc:  # noqa: BLE001
            yield ("error", {
                "status": 502,
                "detail": f"{src_name} fetch failed for {hop.scheme} {local_id}: {describe_exception(exc)}",
            })
            return
        fallback = hop.fallback
        if (
            isinstance(raw, dict) and raw.get("not_found")
            and fallback is not None and REGISTRY.get(fallback.source_id) is not None
        ):
            yield ("source_completed", {"source_id": hop.source_id, "hit_count": 0})
            hop = fallback
            adapter = REGISTRY[hop.source_id]
            continue
        break
    if not isinstance(raw, dict) or raw.get("is_stub") or not raw or raw.get("not_found"):
        yield ("error", {
            "status": 404,
            "detail": (
                f"No {src_name} record found for {hop.scheme} {local_id}. Either the "
                "number is not on the register, the register did not answer, or "
                "live mode is disabled."
            ),
        })
        return
    if isinstance(prov, Provenance):
        provenances[hop.source_id] = prov

    # The subject's identity from the register's own bundle — the mapper is
    # the one reading of it OpenCheck has, and the same one FullCheck's hop
    # and the LEI pipeline's deepen use.
    ctx = _LookupCtx(lei="")
    ctx.derived = {hop.derived_key: local_id} if hop.derived_key else {}
    ctx.provenance = prov
    deep = await _safe_deepen(
        hop.source_id, local_id, fetched=(raw, prov), subject=subject
    )
    bods_all: list[dict[str, Any]] = unique_statements(deep["bods"]) if deep else []
    subject_stmts = _subject_statements_for(subject, bods_all)
    ctx.legal_name, ctx.jurisdiction = _subject_name_and_jurisdiction(
        subject_stmts, raw, hop.country,
        infer_country=not _registers_foreign_entities(hop.scheme),
    )
    if not ctx.legal_name and name:
        ctx.legal_name = name.strip()
    ctx.legal_name_latin = _latin_names.legal_name_fields(
        ctx.legal_name, subject=next(iter(subject_stmts), None)
    )
    if not subject_stmts and not ctx.legal_name:
        # The register answered — a legal form, a founding date — but
        # published no name, and the mapper emits nothing without one (KvK's
        # open data is the case). Nothing was screened, so the verdict must
        # not read "nothing surfaced": a source_read degradation says the
        # record could not be read as a subject, and the detail says what
        # would let it be.
        _degradation.record(
            hop.source_id,
            (
                f"{src_name} answered for this {hop.scheme} number but publishes no "
                "company name, so its record could not be mapped or screened. "
                "Pass name= (a search candidate's name, say) to map it."
            ),
            check=_degradation.CHECK_SOURCE_READ,
        )

    hit = _build_result_hit(hop.source_id, raw, ctx)
    if hit is None:
        # The builder saw nothing it recognised as a record — a stub in all
        # but name. Said as the register's answer, not as a crash.
        yield ("error", {
            "status": 404,
            "detail": f"No {src_name} record found for {hop.scheme} {local_id}.",
        })
        return
    _stamp(hit, prov)
    hits.append(hit)
    yield ("register_done", {
        "scheme": hop.scheme,
        "id": local_id,
        "legal_name": ctx.legal_name or None,
        **ctx.legal_name_latin,
        "jurisdiction": ctx.jurisdiction or None,
        "derived_identifiers": dict(ctx.derived),
        # Phase 296: the register was named by the caller, so no RA code.
        "register_record": _register_links.register_record(hop.source_id, local_id),
    })
    knowability_payload = (
        _knowability_payload(ctx.jurisdiction) if ctx.jurisdiction else None
    )
    if knowability_payload is not None:
        yield ("knowability", knowability_payload)
    yield ("hit", hit)
    yield ("source_completed", {"source_id": hop.source_id, "hit_count": 1})

    # Procurement keyed on the register number itself: a Companies House
    # number reaches Find a Tender as a GB LEI's registeredAs does (an IDNO
    # MTender, a CNPJ Compras.gov.br, a NEQ SEAO), so a company with no LEI is checked
    # against public contracts too. The
    # card is the hit (raw.records); its one-entity BODS is left out here.
    for proc_id, proc_coro in _register_procurement(hop.scheme, local_id, ctx.legal_name):
        asked.append(proc_id)
        yield ("source_started", {
            "source_id": proc_id, "source_name": REGISTRY[proc_id].info.name,
        })
        _psid, presult, pprov = await _run_source(proc_id, proc_coro)
        provenances[proc_id] = pprov
        outcome = _source_outcome(proc_id, presult, pprov, ctx)
        if outcome.error:
            errors[proc_id] = outcome.error
            yield ("source_error", {
                "source_id": proc_id,
                "error": outcome.error,
                "error_type": outcome.error_type,
            })
            continue
        for sh in outcome.hits:
            hits.append(sh)
            yield ("hit", sh)
        yield ("source_completed", {"source_id": proc_id, "hit_count": len(outcome.hits)})

    ep_applicable = _name_screen_can_run()
    # Every register asked: one that answered "no record" before the fallback
    # answered is named as such in the coverage line, never dropped.
    applicable_ids = asked + (["everypolitician"] if ep_applicable else [])
    yield ("sources_applicable", {"source_ids": applicable_ids})
    if ep_applicable:
        yield ("source_started", {
            "source_id": "everypolitician",
            "source_name": REGISTRY["everypolitician"].info.name,
        })

    yield ("cross_source_links", {"links": [link.to_dict() for link in reconcile(hits)]})
    search_signals = _search_signals(hits)

    bods_issues: list[str] = list(deep["bods_issues"]) if deep else []
    deepen_signals: list[dict[str, Any]] = list(deep["risk_signals"]) if deep else []
    license_notices: list[dict[str, str]] = []
    if deep and deep.get("license_notice"):
        license_notices.append({
            "source_id": hop.source_id, "hit_id": local_id, "notice": deep["license_notice"],
        })
    key = f"{hop.source_id}:{local_id}"
    bods_counts = {key: len(bods_all)}
    bods_breakdown = {
        key: {
            "entities": sum(1 for s in bods_all if s.get("recordType") == "entity"),
            "persons": sum(1 for s in bods_all if s.get("recordType") == "person"),
            "relationships": sum(1 for s in bods_all if s.get("recordType") == "relationship"),
        }
    }
    _dinfo = adapter.info
    yield ("deepen_result", {
        "source_id": hop.source_id, "hit_id": local_id, "bods": bods_all,
        "bods_issues": bods_issues,
        "risk_signals": deepen_signals,
        "license": _dinfo.license,
        "license_notice": deep.get("license_notice") if deep else None,
    })
    yield ("bods_counts", {"counts": bods_counts, "breakdown": bods_breakdown})

    own_signals = search_signals + deepen_signals
    if own_signals:
        yield _signals_found(_merge_signals(own_signals, bods=bods_all))

    # No ``listing`` event: PermID is keyed on the LEI, and there is none.
    subject_profile = build_subject_profile(subject, bods_all)
    if subject_profile is not None:
        subject_profile["sector_exposure"] = _sector_exposure.sector_exposure(hits)
        subject_profile["eu_contract_note"] = _sector_exposure.eu_contract_note(ctx.jurisdiction, hits)
    yield ("subject_profile", {"profile": subject_profile})
    yield ("knowability_chain", knowability_chain_for_lei(subject, bods_all))
    integrated_payload = _integrated_ownership.for_lookup(subject, bods_all, _today_iso())
    yield ("integrated_ownership", integrated_payload)
    yield (
        "possibly_same_entities",
        {"pairs": [p.to_dict() for p in possibly_same_entities(bods_all)]},
    )

    degraded: list[DegradedSource] = _degradation.collect()
    _degradation.add_source_errors(
        degraded, errors, with_data={h.source_id for h in hits if not h.is_stub}
    )
    _outbound_rate.end()
    identity = subject_identity(subject, bods_all)
    screened = _Screened()
    async for found_event in _screen_related_parties(
        screened,
        bods_all,
        subject=subject,
        own_signals=own_signals,
        degraded=degraded,
        subject_names=_pep_merge.subject_names_from(
            bods_all, identity.statement_ids, ctx.legal_name
        ),
        subject_record_ids=[],
        ep_applicable=ep_applicable,
        # The subject's own statements are not related parties (Phase 235) —
        # and, having no LEI, the subject is screened by name here, once,
        # worded as the company's own (Phase 290).
        screen_subject=True,
        label_departed=False,
    ):
        yield found_event
    related = screened.related

    degraded_dicts = [d.to_dict() for d in degraded]
    consistency_result = consistency.assess_consistency(bods_all)
    consistencystats.record(consistency_result)
    consistency_signal = consistency.build_signal(
        consistency_result,
        bods_all,
        subject=subject,
        subject_statement_ids=identity.statement_ids,
        degraded=degraded_dicts,
    )
    sanctions_ownership_signal = _sanctions_ownership.for_lookup(
        search_signals + deepen_signals + related,
        bods_all,
        identity.statement_ids,
        subject=subject,
        as_of=_today_iso(),
    )
    merged = _merge_signals(
        search_signals,
        deepen_signals,
        related,
        screened.icij,
        [consistency_signal] if consistency_signal else [],
        [sanctions_ownership_signal] if sanctions_ownership_signal else [],
        record_as="lookup",
        bods=bods_all,
    )
    signalstats.record_degraded(degraded_dicts)
    signalstats.record_lookup()
    disclosure_payload = _disclosure_payload(
        bods=bods_all,
        hits=hits,
        errors=errors,
        applicable=applicable_ids,
        degraded=degraded_dicts,
        knowability=knowability_payload,
        hints={hop.source_id: _disclosure.bundle_hints(hop.source_id, raw)},
        subject_ids=identity.statement_ids,
        anchored=False,
    )
    if disclosure_payload is not None:
        yield ("disclosure_status", disclosure_payload)
    answer = _ownership_answer.for_lookup(
        bods_all, jurisdiction=ctx.jurisdiction,
        integrated=integrated_payload, disclosure=disclosure_payload,
    )
    if answer is not None:
        yield ("ownership_answer", answer)
    yield (
        "risk_signals",
        {
            "signals": merged,
            "degraded_sources": degraded_dicts,
            "verdict": build_verdict(
                merged, degraded_dicts,
                register_status=(subject_profile or {}).get("register_status"),
            ),
            "openaleph_screening": screened.oa_screening,
            "parties_not_screened": screened.unread,
            "source_liveness": {
                sid: p.to_dict() for sid, p in sorted(provenances.items())
            },
            "graph_shape": _graph_shape(bods_all, merged),
        },
    )
    yield ("done", {
        "lei": None,
        "scheme": hop.scheme,
        "id": local_id,
        "bods_issues": bods_issues,
        "license_notices": _with_signal_notices(license_notices, merged),
    })


def _subject_statements_for(subject: str, bods: list[dict[str, Any]]) -> list[dict[str, Any]]:
    from ..subject_profile import subject_statements

    return subject_statements(subject, bods)


def _registers_foreign_entities(scheme: str) -> bool:
    """A US state register (``US-PA``, ``US-NY`` …) or Quebec's (``CA-QC``):
    its scheme is an ISO 3166-2 subdivision, and it records foreign
    businesses authorised in the state beside its own. Its country says nothing about where one of those
    was formed — UBS AG is on Connecticut's register."""
    import pycountry

    return pycountry.subdivisions.get(code=scheme) is not None


def _subject_name_and_jurisdiction(
    stmts: list[dict[str, Any]],
    raw: dict[str, Any],
    country: str,
    *,
    infer_country: bool = True,
) -> tuple[str, str]:
    """The subject's legal name and jurisdiction: from its own entity
    statement when the mapper produced one, else from the register's raw
    profile, else the scheme's country. The jurisdiction falls back to the
    scheme's country because a number on the GB register is a GB company
    whatever the statement says — and the knowability strip needs a code.

    ``infer_country=False`` (a register of foreign registrations, see
    ``_registers_foreign_entities``): when the subject's own statement
    exists and states no jurisdiction, the mapper has said the register
    does not publish one (a foreign registration), and no country is
    inferred from the scheme. With no statement at all the fallback holds."""
    name = ""
    jurisdiction = ""
    for stmt in stmts:
        rd = stmt.get("recordDetails") or {}
        if not name:
            name = str(rd.get("name") or "").strip()
        if not jurisdiction:
            jur = rd.get("jurisdiction") or rd.get("incorporatedInJurisdiction") or {}
            if isinstance(jur, dict):
                jurisdiction = str(jur.get("code") or "").strip().upper()
            elif isinstance(jur, str):
                jurisdiction = jur.strip().upper()
    if not name:
        profile = raw.get("profile") if isinstance(raw.get("profile"), dict) else raw
        for k in ("company_name", "legal_name", "name", "naam", "denomination"):
            v = profile.get(k) if isinstance(profile, dict) else None
            if isinstance(v, str) and v.strip():
                name = v.strip()
                break
    if not jurisdiction and stmts and not infer_country:
        return name, ""
    return name, jurisdiction or country


def _register_flight_key(scheme: str, ident: str, name: str = "") -> str:
    """The replay / flight key: the subject reference, plus the caller's
    name when there is one (see ``_NAME_SEP``)."""
    key = register_subject(scheme, ident)
    name = (name or "").strip()
    return f"{key}{_NAME_SEP}{name}" if name else key


async def _register_lookup_impl(
    scheme: str,
    ident: str,
    deepen_top: int = 5,
    refresh: bool = False,
    name: str = "",
    *,
    withhold: bool = False,
) -> RegisterLookupResponse:
    """Body of ``/lookup-register``, callable in-process (the MCP tool)
    without the rate-limited route — and, like ``_lookup_impl``, charged to
    the caller's lookup budget (Phase 234) when the run is fresh."""
    hop, local_id = _register_anchor(scheme, ident)
    events: list[LookupEvent] = []
    async for event in _lookup_pipeline_cached(
        _register_flight_key(hop.scheme, local_id, name),
        deepen_top=deepen_top,
        refresh=refresh,
    ):
        if event[0] == "error":
            retry = event[1].get("retry_after_s")
            raise HTTPException(
                status_code=event[1]["status"],
                detail=event[1]["detail"],
                headers={"Retry-After": str(retry)} if retry else None,
            )
        events.append(event)
    if withhold or _proprietary.is_making_copy():
        # A copy that leaves the instance (opencheck.proprietary).
        events = _proprietary.withhold_events(register_subject(hop.scheme, local_id), events)
    return fold_register_lookup_events(hop.scheme, local_id, events)


def fold_register_lookup_events(
    scheme: str, ident: str, events: list[LookupEvent]
) -> RegisterLookupResponse:
    """``fold_lookup_events`` for a register-anchored run: the same fold,
    then the ``/lookup`` response re-stamped as a ``RegisterLookupResponse``
    with no LEI."""
    folded = fold_lookup_events(register_subject(scheme, ident), events)
    data = folded.model_dump()
    data.update({"lei": None, "scheme": scheme, "id": ident, "query": f"{scheme} {ident}"})
    return RegisterLookupResponse(**data)


@router.get("/lookup-register", response_model=RegisterLookupResponse)
@limiter.limit(lookup_tier)
async def lookup_register(
    request: Request,
    response: Response,
    scheme: str = Query(
        ...,
        description=(
            "Register identifier scheme — one of GET /expand-schemes "
            "(e.g. GB-COH, NL-KVK, REG-GB)."
        ),
    ),
    id: str = Query(..., description="The company's number on that register (e.g. OC346224)."),
    deepen_top: int = Query(5, ge=0, le=10),
    refresh: bool = Query(False, description="Bypass the short-lived replay cache."),
    name: str = Query(
        "",
        description=(
            "The company's name as you know it (optional). Handed to registers "
            "that search by name behind the number — KvK's open data publishes "
            "no names, so without one its record cannot be mapped."
        ),
    ),
) -> RegisterLookupResponse:
    """Due diligence on a company by its register number, for a subject
    with no LEI (Phase 290). The register that owns the scheme is the one
    source read; its bundle is then screened and assessed as a ``/lookup``
    bundle is. Same rate tier and lookup budget as ``/lookup``; replay cache
    keyed on ``scheme:id`` (plus ``name`` when given).
    """
    return await _register_lookup_impl(
        scheme=scheme, ident=id, deepen_top=deepen_top, refresh=refresh, name=name
    )


@router.get("/lookup-register-stream")
@limiter.limit(lookup_tier)
async def lookup_register_stream(
    request: Request,
    scheme: str = Query(..., description="Register identifier scheme (see /expand-schemes)."),
    id: str = Query(..., description="The company's number on that register."),
    deepen_top: int = Query(5, ge=0, le=10),
    refresh: bool = Query(False, description="Bypass the short-lived replay cache."),
    name: str = Query("", description="The company's name as you know it (optional)."),
) -> Response:
    """``/lookup-register`` streamed as SSE — same pipeline, same events as
    ``/lookup-stream`` with ``register_done`` for ``gleif_done``. Gated against
    declared automated clients exactly as ``/lookup-stream`` is (Phase 144):
    the JSON route is the one for scripts and agents."""
    if bot_gate.refuses(request):
        raise HTTPException(
            status_code=403,
            detail=(
                "/lookup-register-stream serves the interactive OpenCheck app and "
                "is disallowed for automated clients (see /robots.txt). Use the "
                "JSON API at /lookup-register?scheme=<SCHEME>&id=<number> "
                "(rate-limited)."
            ),
        )
    hop, local_id = _register_anchor(scheme, id)
    return EventSourceResponse(
        _lookup_sse_events(
            _register_flight_key(hop.scheme, local_id, name),
            deepen_top=deepen_top,
            refresh=refresh,
        )
    )

# --- endpoints ---------------------------------------------------------------


async def _lookup_impl(
    lei: str, deepen_top: int = 5, refresh: bool = False, *, withhold: bool = False
) -> LookupResponse:
    """Body of ``/lookup``, callable in-process (MCP tools, /narrative,
    /export, layer expansion) without going through the rate-limited route.

    Not free, though: a fresh run is charged to the current client's lookup
    budget (Phase 234) wherever it is called from, and a spent budget raises
    429 with ``Retry-After``."""
    norm_lei = lei.strip().upper()
    events: list[LookupEvent] = []
    async for event in _lookup_pipeline_cached(
        norm_lei, deepen_top=deepen_top, refresh=refresh
    ):
        if event[0] == "error":
            # Raise at once, exactly as before the fold was factored out.
            retry = event[1].get("retry_after_s")
            raise HTTPException(
                status_code=event[1]["status"],
                detail=event[1]["detail"],
                headers={"Retry-After": str(retry)} if retry else None,
            )
        events.append(event)
    if withhold or _proprietary.is_making_copy():
        # ``withhold=True``, or ``proprietary.making_copy()``, for a copy that leaves the instance — an export,
        # a report file, the AI summary — so proprietary sources are left
        # out of it (opencheck.proprietary). The held run is not touched.
        events = _proprietary.withhold_events(norm_lei, events)
    return fold_lookup_events(norm_lei, events)


@router.get("/lookup", response_model=LookupResponse)
@limiter.limit(lookup_tier)
async def lookup(
    request: Request,
    response: Response,
    lei: str = Query(..., description="ISO 17442 Legal Entity Identifier (20 chars)."),
    deepen_top: int = Query(5, ge=0, le=10),
    refresh: bool = Query(False, description="Bypass the short-lived replay cache."),
) -> LookupResponse:
    """Driver endpoint: LEI in, full cross-source synthesis out.

    Collects the events of :func:`_lookup_pipeline` into one response —
    identical data to /lookup-stream, without the streaming.
    """
    return await _lookup_impl(lei=lei, deepen_top=deepen_top, refresh=refresh)


@router.get("/lookup-stream")
@limiter.limit(lookup_tier)
async def lookup_stream(
    request: Request,
    lei: str = Query(..., description="ISO 17442 Legal Entity Identifier (20 chars)."),
    deepen_top: int = Query(5, ge=0, le=10),
    refresh: bool = Query(False, description="Bypass the short-lived replay cache."),
) -> Response:
    """LEI-anchored lookup streamed as SSE — same pipeline as /lookup.

    Phase 144: declared automated clients are refused here. This endpoint
    exists for the interactive app; robots.txt has always disallowed it, and
    a crawler running it anyway triggers the full adapter fan-out and drains
    the shared upstream budgets (GLEIF's 60 req/min IP cap first among them)
    that human lookups queue behind — measured live on 2026-08-29, bots were
    ~19 lookup-streams/min while human cold anchors stalled ~15–21s. The
    per-IP slowapi limit cannot catch a distributed crawler fleet; the
    User-Agent gate at least removes every honest bot. The plain ``/lookup``
    JSON API is deliberately NOT gated — `python`/`curl`/`httpx` UAs are its
    legitimate callers — and the ``/entity`` pages serve crawlers from bulk
    data at any volume.
    """
    if bot_gate.refuses(request):
        raise HTTPException(
            status_code=403,
            detail=(
                "/lookup-stream serves the interactive OpenCheck app and is "
                "disallowed for automated clients (see /robots.txt). Use the "
                "JSON API at /lookup?lei=<LEI> (rate-limited), or the "
                "crawlable per-entity pages at /entity/<LEI>."
            ),
        )
    return EventSourceResponse(
        _lookup_sse_events(lei, deepen_top=deepen_top, refresh=refresh)
    )


async def _lookup_sse_events(
    lei: str, deepen_top: int = 5, refresh: bool = False
) -> AsyncIterator[dict[str, Any]]:
    """Serialise pipeline events as SSE frames."""
    async for event, payload in _lookup_pipeline_cached(
        lei, deepen_top=deepen_top, refresh=refresh
    ):
        if event in ("deepen_result", "deepen_error"):
            continue  # internal events for the sync collector only
        if event == "hit":
            yield {"event": "hit", "data": payload.model_dump_json()}
        else:
            yield {"event": event, "data": json.dumps(payload)}


class LookupSourceResponse(BaseModel):
    """Result of re-running a single source within an existing lookup."""

    #: The LEI of the run the source was retried in.
    lei: str
    #: The adapter id retried.
    source_id: str
    #: The hits the retry produced — the same shape the run's ``hits[]`` carry.
    hits: list[SourceHit]
    #: A secret-scrubbed one-line error when the retry failed, else None.
    error: str | None = None
    #: ``schema_changed`` / ``timeout`` / ``fetch_error`` when ``error`` is set
    #: — the same words a ``source_error`` event carries (Phase 331) — plus
    #: ``budget_spent`` and ``pending`` for a paid source (``paid_sources``).
    error_type: str | None = None
    #: With ``error_type`` ``pending``: the seconds to wait before asking
    #: again for the report the source has been ordered to produce.
    retry_after_s: int | None = None
    #: What the retry actually read, per source it dispatched — the entry the
    #: run's own ``source_liveness`` would carry (Phase 331). A client merges it
    #: over the run's map so the freshness chip describes the retry, not the
    #: attempt that failed.
    source_liveness: dict[str, dict[str, Any]] = Field(default_factory=dict)


@router.get("/lookup-source", response_model=LookupSourceResponse)
@limiter.limit(default_tier)
async def lookup_source(
    request: Request,
    response: Response,
    lei: str = Query(..., description="ISO 17442 Legal Entity Identifier (20 chars)."),
    source_id: str = Query(..., description="Adapter id to re-run, e.g. 'kvk'."),
) -> LookupSourceResponse:
    """Re-run one source for a LEI — powers the per-source retry button.

    Resolves the GLEIF anchor (cheap — adapter-cached), dispatches just the
    requested source, and invalidates the replay cache so the next full
    lookup reflects the fresh result.
    """
    norm_lei = lei.strip().upper()
    if not _LEI_SHAPE.match(norm_lei):
        raise HTTPException(
            status_code=400,
            detail=(
                f"{norm_lei!r} is not a valid LEI. ISO 17442 LEIs are "
                "20-character alphanumeric strings (e.g. "
                "213800LH1BZH3DI6G760)."
            ),
        )
    check_digit_error = identifiers.lei_check_digit_error(norm_lei)
    if check_digit_error:
        raise HTTPException(status_code=400, detail=check_digit_error)

    try:
        ctx, _gleif_bundle = await _resolve_ctx(norm_lei)
    except _LookupAbort as abort:
        raise HTTPException(status_code=abort.status, detail=abort.detail)

    tasks = _dispatch(ctx, only=source_id)
    if not tasks:
        raise HTTPException(
            status_code=404,
            detail=(
                f"source {source_id!r} is not applicable to {norm_lei} "
                "(no derived identifier for it on this LEI record)"
            ),
        )

    # The pipeline's own run-and-read (Phase 331): each source in its own
    # provenance scope, the result read by `_source_outcome`. Before this the
    # retry awaited the coroutines bare and never stamped a hit, so every
    # retried result read "stub" with no retrieval date, and a source with a
    # stored Open Ownership bundle answered a failed retry with the error
    # instead of the bundle the run had shown.
    # A scope of its own, so an adapter that degrades instead of raising is
    # read as not answering here too, exactly as in the run it retries.
    _degradation.begin()
    try:
        ran = await asyncio.gather(*(_run_source(sid, coro) for sid, coro in tasks))
        outcomes = [_source_outcome(sid, result, prov, ctx) for sid, result, prov in ran]
    finally:
        _degradation.collect()
    hits: list[SourceHit] = []
    error: str | None = None
    error_type: str | None = None
    retry_after_s: int | None = None
    liveness: dict[str, dict[str, Any]] = {}
    for outcome in outcomes:
        sid = outcome.source_id
        liveness[sid] = outcome.provenance.to_dict()
        hits.extend(outcome.hits)
        if outcome.error is not None:
            error, error_type = outcome.error, outcome.error_type
            retry_after_s = outcome.retry_after_s

    _invalidate_replay(norm_lei)
    return LookupSourceResponse(
        lei=norm_lei,
        source_id=source_id,
        hits=hits,
        error=error,
        error_type=error_type,
        retry_after_s=retry_after_s,
        source_liveness=liveness,
    )


def _subject_metadata_from_bundle(
    bundle: list[dict[str, Any]], lei: str
) -> tuple[str, str, str]:
    """Extract ``(legal_name, jurisdiction_code, registered_as)`` from the entity statement."""
    target = lei.strip().upper()
    for stmt in bundle:
        if (stmt.get("recordType") or "") != "entity":
            continue
        rd = stmt.get("recordDetails") or {}
        ids = rd.get("identifiers") or []
        has_lei = any(
            (i.get("scheme") == "XI-LEI" and (i.get("id") or "").upper() == target)
            for i in ids
            if isinstance(i, dict)
        )
        if not has_lei:
            continue
        legal_name = rd.get("name") or ""
        # v0.4 field is "jurisdiction"; OO bulk BODS pass-through still uses
        # the legacy "incorporatedInJurisdiction" — accept both.
        jur = rd.get("jurisdiction") or rd.get("incorporatedInJurisdiction") or {}
        jurisdiction = (jur.get("code") or "").upper() if isinstance(jur, dict) else ""
        registered_as = ""
        for i in ids:
            if not isinstance(i, dict):
                continue
            scheme = (i.get("scheme") or "").upper()
            if scheme == "GB-COH":
                registered_as = i.get("id") or ""
                break
        return legal_name, jurisdiction, registered_as
    return "", "", ""


def _bods_data_override(source_id: str, hit_id: str) -> list[dict[str, Any]] | None:
    """Return the Open Ownership canonical BODS bundle for this (source_id, hit_id) pair."""
    if source_id == "gleif":
        return bods_data.gleif_bundle_for_lei(hit_id)
    if source_id == "companies_house":
        if hit_id.isalnum() and len(hit_id) == 8:
            return bods_data.uk_bundle_for_company_number(hit_id)
    return None


# Sources that ship pre-extracted Open Ownership BODS bundles, keyed by their
# derived id: (bundle subdir under data/cache/bods_data, key extractor). These
# must surface from the stored bundle regardless of the *live* source's health
# — the bundle is canonical, not a fallback — so a Companies House outage can't
# blank out a curated example's UK-PSC graph.
_STORED_BUNDLE_SOURCES: dict[str, tuple[str, Any]] = {
    "gleif": ("gleif", lambda ctx: ctx.lei),
    "companies_house": ("uk", lambda ctx: ctx.derived.get("gb_coh")),
}


def _stored_bundle_key(source_id: str, ctx: "_LookupCtx") -> str | None:
    """The deepen hit_id for *source_id* iff a stored OO bundle exists for it."""
    spec = _STORED_BUNDLE_SOURCES.get(source_id)
    if spec is None:
        return None
    subdir, key_fn = spec
    key = key_fn(ctx)
    if key and bods_data.has_bundle(subdir, key):
        return key
    return None


def _stored_bundle_hit(source_id: str, key: str, ctx: "_LookupCtx") -> SourceHit:
    """Minimal hit so a stored-bundle source still shows a card when its live
    fetch failed; the deepen step serves the OO bundle for the graph."""
    summary, ids = key, {}
    if source_id == "companies_house":
        summary, ids = f"GB-COH {key}", {"gb_coh": key}
    hit = _hit(source_id, key, name=ctx.legal_name or "",
               summary=summary, identifiers=ids, raw={})
    return _stamp(hit, _stored_bundle_provenance(source_id, key)) or hit


def _stored_bundle_provenance(source_id: str, key: str | None = None) -> Provenance:
    """Provenance for a pre-extracted Open Ownership bundle.

    These are a bulk snapshot, not a live call, and they carry Open Ownership's
    own ``publicationDetails.publicationDate`` — the date that dataset was
    published, which is a far better statement of currency than the date we
    happen to serve it. The latest publication date across the bundle is used.
    """
    spec = _STORED_BUNDLE_SOURCES.get(source_id)
    if spec is None or not key:
        return Provenance(liveness="snapshot", detail="Open Ownership bulk dataset")
    subdir, _ = spec
    published: str | None = None
    try:
        for statement in bods_data.load_bundle(subdir, key) or []:
            candidate = (statement.get("publicationDetails") or {}).get(
                "publicationDate"
            )
            if isinstance(candidate, str) and (
                published is None or candidate > published
            ):
                published = candidate
    except Exception:  # noqa: BLE001 - provenance must never sink a lookup
        published = None
    # Open Ownership's publication date is the dataset's cut, not a moment
    # OpenCheck downloaded anything (Phase 314): it is ``source_as_of``. No
    # ``retrieved_at`` is claimed — the bundle was extracted offline and
    # committed, and a checked-out file's mtime says nothing about either.
    return Provenance(
        liveness="snapshot",
        source_as_of=_provenance.parse_moment(published),
        detail="Open Ownership bulk dataset"
        + (f", published {published}" if published else ""),
    )


def _disclosure_payload(
    *,
    bods: list[dict[str, Any]],
    hits: list[Any],
    errors: dict[str, str],
    applicable: list[str],
    degraded: list[dict[str, Any]],
    knowability: dict[str, Any] | None,
    hints: dict[str, list[dict[str, Any]]],
    subject_ids: Any,
    anchored: bool = True,
) -> dict[str, Any] | None:
    """The ``disclosure_status`` event payload, or None if it could not be
    built — a description must never fail a lookup."""
    try:
        cov = _source_coverage(hits, errors, applicable, anchored=anchored)
        payload = _disclosure.for_lookup(
            bods=bods,
            coverage=cov,
            degraded=degraded,
            knowability=knowability,
            hints=hints,
            as_of=_today_iso(),
            subject_ids=list(subject_ids or []),
        )
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("disclosure_status: payload failed: %s", exc)
        return None
    payload["subject_ids"] = sorted(subject_ids or [])
    return payload


#: Sources whose bundle raises a risk signal of its own, deepened past the cap.
_ALWAYS_DEEPENED: frozenset[str] = frozenset({"dgcp_dominican"})


def _select_deepen_pairs(
    deepened_bundles: list[tuple[str, str]],
    deepen_top: int,
    ctx: "_LookupCtx",
) -> list[tuple[str, str]]:
    """Choose which (source_id, hit_id) bundles to deepen (map + risk-assess).

    The top ``deepen_top`` by arrival order, plus two carve-outs that are always
    deepened even past the cap so results don't depend on a nondeterministic
    completion-order race (issue #73):

    * person-capable sources — official company registers + OpenCorporates,
      which emit the officers / PSCs / beneficial owners the people list is
      built from;
    * stored OO bundles (GLEIF, UK PSC), whose canonical graph must never drop
      behind other hits;
    * the GLEIF anchor itself (Phase 331). It is the subject's own identity
      record: without it a ``deepen_top=0`` lookup of a company with no
      register adapter had no subject statement at all, so ``subject_profile``
      came back empty and the jurisdiction checks (FATF, EU high-risk, non-EU)
      read the subject's country as absent — a clean screen nobody ran. The
      anchor's fetch is the one the lookup already made, so this costs a map.

    Arrival order is preserved and duplicates are removed, so the selection is a
    deterministic function of the (deduplicated) input.
    """
    anchor = ("gleif", getattr(ctx, "lei", None))
    deepen_pairs = list(deepened_bundles[:deepen_top])
    seen = set(deepen_pairs)
    for pair in deepened_bundles[deepen_top:]:
        if pair in seen:
            continue
        if (
            pair == anchor
            or pair[0] in _PERSON_CAPABLE_SOURCES
            # Every ownership source is read, so its disclosure status is
            # read from its statements and never from absence of a deepen.
            # GLEIF is the anchor rule's alone: another LEI's GLEIF pair is not
            # the subject's record.
            or (pair[0] in _disclosure.DISCLOSES and pair[0] != "gleif")
            or _stored_bundle_key(pair[0], ctx) == pair[1]
            # The DGCP's debarment is a signal raised from its bundle, so it
            # must never depend on arrival order (issue #73's rule).
            or pair[0] in _ALWAYS_DEEPENED
        ):
            deepen_pairs.append(pair)
            seen.add(pair)
    return deepen_pairs


async def _count_only(
    source_id: str, hit_id: str, *, legal_name: str | None = None
) -> dict[str, Any] | None:
    """Map a (cached) bundle just to count BODS statements — no risk/validate.

    Lets every source surface its graph shape ("N entities · M relationships")
    up front, without the cost of a full deepen (which stays capped at
    ``deepen_top``). The fetch is a cache hit from dispatch, so this is map-only."""
    adapter = REGISTRY.get(source_id)
    if adapter is None:
        return None
    override = _bods_data_override(source_id, hit_id)
    if override is not None:
        bods: list[dict[str, Any]] = override
        prov = _stored_bundle_provenance(source_id, hit_id)
    else:
        try:
            raw, prov = await _fetch_with_provenance(
                adapter, hit_id, **_legal_name_kwargs(adapter, legal_name)
            )
        except Exception:  # noqa: BLE001
            return None
        mapper = _mapper_for(source_id)
        if mapper is None or raw.get("is_stub"):
            return None
        with _provenance.mapping_provenance(prov):
            bods = unique_statements(mapper(raw))
    return {
        "total": len(bods),
        "entities": sum(1 for s in bods if s.get("recordType") == "entity"),
        "persons": sum(1 for s in bods if s.get("recordType") == "person"),
        "relationships": sum(1 for s in bods if s.get("recordType") == "relationship"),
        # Carried for the same reason `_safe_deepen` carries it: a source the
        # dispatch loop never saw (sec_edgar, resolved from a CIK) has no other
        # route into `provenances`, and past `deepen_top` this is the only pass
        # that touches it at all. Without this its row was the one with no
        # freshness note, next to rows reading "Checked today".
        "provenance": prov,
    }


async def _everypolitician_row_counts(
    hit_ids: list[str],
) -> tuple[dict[str, int], dict[str, dict[str, int]]]:
    """BODS statement counts for EveryPolitician rows, for the ``bods_counts`` event.

    EveryPolitician rows come from the related-party name screen, which runs
    after the dispatch-stage ``bods_counts`` event, so the rows reached the UI
    with no count and every one showed a Diagram button. Almost every
    politician maps to one person statement and no relationships, so the
    button opened onto nothing and then vanished.

    Counted, not assumed: ``map_everypolitician`` is ``map_ftm``, which does
    emit ownership and directorship edges when the record carries them, and a
    politician who owns a company should keep the diagram. The record is read
    through the OpenSanctions adapter's cached ``fetch`` — the same
    ``/entities/{id}`` record EveryPolitician's own fetch returns (same API,
    same canonical ids), and the one the PEP role check
    (``pep_merge.label_subject_role_peps``) has just read for every PEP match,
    so this is normally a cache hit. A record that cannot be read gets no count,
    which leaves the row as it was before: the button shown until opened.
    """
    adapter = REGISTRY.get("opensanctions")
    mapper = _mapper_for("everypolitician")
    if adapter is None or mapper is None or not hit_ids:
        return {}, {}
    # The role check's own concurrency, for the same upstream service.
    gate = asyncio.Semaphore(_pep_merge._ROLE_CHECK_CONCURRENCY)

    async def read(hit_id: str) -> Any:
        async with gate:
            return await adapter.fetch(hit_id)

    raws = await asyncio.gather(*[read(h) for h in hit_ids], return_exceptions=True)
    counts: dict[str, int] = {}
    breakdown: dict[str, dict[str, int]] = {}
    for hit_id, raw in zip(hit_ids, raws):
        if isinstance(raw, BaseException) or not isinstance(raw, dict):
            continue
        if raw.get("is_stub") or not isinstance(raw.get("entity"), dict):
            continue
        try:
            stmts = unique_statements(mapper(raw))
        except Exception:  # noqa: BLE001 — a display hint; never fail the lookup
            continue
        key = f"everypolitician:{hit_id}"
        counts[key] = len(stmts)
        breakdown[key] = {
            "entities": sum(1 for s in stmts if s.get("recordType") == "entity"),
            "persons": sum(1 for s in stmts if s.get("recordType") == "person"),
            "relationships": sum(
                1 for s in stmts if s.get("recordType") == "relationship"
            ),
        }
    return counts, breakdown


def _legal_name_kwargs(adapter: Any, legal_name: str | None) -> dict[str, Any]:
    """The ``legal_name=`` a lookup hands a register's ``fetch``, for the
    registers that take one (``lookup_pass_legal_name``), else nothing.

    The deepen and count passes re-fetch a dispatched hit by its id. A
    register that name-gates its number (``pa_dos``, ``ny_dos``, ``ct_sots``,
    ``dlcp_dc``, ``sunbiz_florida``, ``rues_colombia``) gates only when it is
    given the name, so a re-fetch without one mapped the very record the
    dispatch had refused: Everett Cash's lookup of 12 Nov 2026 carried the
    officers of the Pennsylvania business its wrong filing number named, and
    screened them. Every re-fetch of a dispatched hit passes the name the
    dispatch passed."""
    name = (legal_name or "").strip()
    if name and getattr(adapter, "lookup_pass_legal_name", False):
        return {"legal_name": name}
    return {}


async def _safe_deepen(
    source_id: str,
    hit_id: str,
    *,
    fetched: tuple[Any, Provenance | None] | None = None,
    subject: str | None = None,
    legal_name: str | None = None,
) -> dict[str, Any] | None:
    """Internal helper — does what /deepen does, returns plain dict.

    ``subject`` (the declaration-subject phase) is the lookup's subject
    reference — an LEI, or Phase 290's ``SCHEME:id`` — so the bundle's
    ``declarationSubject`` can be found by it; without one the hit id and
    the bundle's own identifiers are tried (``bods.declaration``).

    ``fetched`` (Phase 290) is a ``(raw, provenance)`` pair the caller has
    already fetched: the register-anchored lookup reads its one register
    once and maps that, rather than fetching again (a replay from the
    adapter cache in production, a second real call in anything without
    one).

    ``legal_name`` is the name the dispatch handed the register, passed
    again so a name-gated register refuses here what it refused there
    (``_legal_name_kwargs``)."""
    adapter = REGISTRY.get(source_id)
    if adapter is None:
        return None

    # Consult the stored OO bundle FIRST. When one exists it is the canonical
    # output, so a live-fetch failure must not sink the deepen — the bundle
    # stands in for the (unavailable) live record.
    override = _bods_data_override(source_id, hit_id)
    if fetched is not None:
        raw, prov = fetched
    else:
        try:
            raw, prov = await _fetch_with_provenance(
                adapter, hit_id, **_legal_name_kwargs(adapter, legal_name)
            )
        except Exception:
            if override is None:
                raise
            raw, prov = {"is_stub": True}, _provenance.STUB_PROVENANCE

    bods: list[dict[str, Any]] = []
    issues: list[str] = []
    if override is not None:
        bods = unique_statements(override)
        issues = validate_shape(bods)
        prov = _stored_bundle_provenance(source_id, hit_id)
    else:
        mapper = _mapper_for(source_id)
        if mapper and not raw.get("is_stub"):
            with _provenance.mapping_provenance(prov):
                # Materialised INSIDE the scope (Phase 314). Most mappers are
                # generators: assigned bare, the statements were only built
                # when ``unique_statements`` drained them below, after the
                # scope had closed, so every one was dated today with no
                # ``retrievedAt`` whatever the fetch had recorded.
                bundle: list[dict[str, Any]] = list(mapper(raw))
            # One statement per statementId (Phase 235).
            bods = unique_statements(bundle)
            issues = validate_shape(bods)

    bods = classify_government_entities(bods, source_id=source_id)  # Phase 240, as in _deepen
    bods = stamp_bundle(bods, source_id=source_id, ref=subject, hit_id=hit_id)
    license_notice = _license_notice_for(adapter.info, raw)
    signals = resolve_signal_references(
        [s.to_dict() for s in assess_bundle(source_id, raw, bods, hit_id=hit_id)], bods
    )
    return {
        "raw": raw,
        "bods": bods,
        "bods_issues": issues,
        "license_notice": license_notice,
        "risk_signals": signals,
        # Sources dispatched outside the `_run` loop — sec_edgar, resolved
        # from a CIK rather than from `_dispatch` — never reach the loop that
        # fills `provenances`, so their row is the one with no freshness note.
        # The deepen is a real fetch of the source; carrying its provenance
        # back is the only place that fact exists.
        "provenance": prov,
    }


def _with_signal_notices(
    notices: list[dict[str, str]], signals: list[dict[str, Any]]
) -> list[dict[str, str]]:
    """``license_notices`` with one more for each non-commercial source that
    only the signals quote: a related-party match puts OpenSanctions' record
    in the answer without an OpenSanctions bundle ever being deepened, and
    the deepen is where the other notices come from."""
    have = {n.get("source_id") for n in notices}
    out = list(notices)
    for sid in signal_source_ids(signals):
        notice = None if sid in have else _license_notice_for(REGISTRY[sid].info, {})
        if notice:
            hit_id = next(
                (str(s.get("hit_id") or "") for s in signals if s.get("source_id") == sid), ""
            )
            out.append({"source_id": sid, "hit_id": hit_id, "notice": notice})
    return out


def _license_notice_for(
    info: SourceInfo, raw: dict[str, Any]
) -> str | None:
    """Return a human-readable warning when the payload is NC-licensed."""
    if info.license in _NC_LICENSES:
        return (
            f"{info.name} is licensed under {info.license}. Commercial "
            "re-use of this data is not permitted under the source license."
        )
    if info.id == "openaleph":
        collection = raw.get("collection") or {}
        license_ = (
            collection.get("license")
            or (collection.get("data") or {}).get("license")
            or ""
        ).upper().replace(" ", "-")
        if license_ and any(nc in license_ for nc in ("NC", "NON-COMMERCIAL")):
            label = collection.get("label") or collection.get("foreign_id") or "collection"
            return (
                f"OpenAleph collection '{label}' is licensed under "
                f"{collection.get('license') or license_}. Commercial re-use "
                "is not permitted under the source license."
            )
    return None
