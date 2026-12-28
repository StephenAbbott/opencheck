"""UK Companies House adapter.

Live endpoints (Phase 1):

* ``GET /search/companies?q=<query>`` — entity search
* ``GET /search/officers?q=<query>`` — person search
* ``GET /company/{number}`` — company profile
* ``GET /company/{number}/officers`` — officers list
* ``GET /company/{number}/persons-with-significant-control`` — PSCs
* ``GET /company/{number}/filing-history?category=…`` — the PSC, incorporation
  and confirmation-statement filings, matched to each PSC by
  ``bods/ch_filings.py`` (read only for a company with PSCs)

Authentication: HTTP Basic with the API key as the username and an empty
password (Companies House convention).

Live calls are gated on ``allow_live=true`` AND a configured API key. When
either is missing we fall back to the Phase 0 stub path. Every response is
cached under ``data/cache/live/companies_house/...`` so repeated lookups are
free and deterministic.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

import httpx

from .. import degradation, psc_graph, signalstats
from ..bods.ch_filings import DOCUMENT_CATEGORIES, FILING_CATEGORIES
from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from ..identifiers import ch_identification_is_uk, normalise_ch_company_number
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.companies_house import CHBundle, CHOfficerBundle

_API_BASE = "https://api.company-information.service.gov.uk"
_CACHE_NS = "companies_house"

log = logging.getLogger(__name__)

# Phase 177: an upper bound on how many related companies one lookup will
# pull in, whatever the depth. A holding stack is a chain, so this is rarely
# approached; it exists so a subject with several corporate PSCs per layer
# cannot turn one lookup into an unbounded crawl of the register.
_MAX_RELATED_COMPANIES = 25

# Why a corporate PSC was not followed up the chain. Carried on the bundle
# (``unfollowed_pscs``) so the report can say the chain is truncated by what
# was filed, not by where the structure ends; the two register-side reasons
# are also recorded as degradation so the coverage line reflects them.
_SKIP_NOT_UK = "not_uk_registered"
_SKIP_BAD_NUMBER = "registration_number_not_a_company_number"
_SKIP_DEPTH = "max_depth_reached"
_SKIP_CAP = "related_companies_cap_reached"
_SKIP_FETCH_FAILED = "fetch_failed"

# Phase 188: with OPENCHECK_CH_GRAPH_FIRST on, the chain above a subject is
# found on the local PSC graph first (psc_graph.py, one index walk) and every
# company it names is fetched from the register *concurrently* — this many
# calls in flight at once — before the live walk runs, which then finds each
# record in the cache. The register describes every company as it always
# did; only the serial dependency between hops is gone.
_PREFETCH_CONCURRENCY = 6

# Phase 192: Companies House serves its list endpoints in pages, and the page
# size it picks when asked for none is small — /officers defaults to 35. That
# default was read as a fact about the company: Lloyds Bank PLC (00002065)
# has 116 officers on file and the report said "35 officers listed", which is
# the page size and not a number about the bank. Every list endpoint is now
# asked for a full page and followed to the end of the list. The page cap is
# a bound on a pathological register, not a page size — a list longer than
# _LIST_PAGE_SIZE * _MAX_LIST_PAGES is marked as cut rather than silently
# ending, because an unmarked short list is exactly the defect being fixed.
_LIST_PAGE_SIZE = 100
_MAX_LIST_PAGES = 20

#: Set on a merged list payload whose fetch stopped at the page cap. The key
#: is also what stops a capped list being re-fetched on every walk: it is as
#: whole as this adapter will make it.
_LIST_CAPPED = "opencheck_page_cap_reached"

# How the chain was found — the closed vocabulary ``signalstats`` counts.
_CHAIN_LIVE = "live"  # the flag is off: hop by hop, as before
_CHAIN_GRAPH = "graph"  # the graph proposed the chain; the register confirmed it
_CHAIN_GRAPH_UNAVAILABLE = "graph_unavailable"  # the flag is on but no graph: live


def _list_is_whole(payload: Any) -> bool:
    """Whether a cached list payload holds the whole list.

    A payload cached before Phase 192 holds Companies House's own default
    page — 35 officers of 116 — and is indistinguishable from a complete
    answer except by its own ``total_results``. Rather than expire the whole
    namespace (and re-spend the register calls behind every other record), a
    short list is simply not served from the cache: the next walk fetches it
    whole and overwrites it. A list cut by the page cap counts as whole,
    since fetching it again would cut it in the same place.
    """
    if not isinstance(payload, dict):
        return True
    if payload.get(_LIST_CAPPED):
        return True
    total = _list_total(payload)
    items = payload.get("items")
    if not isinstance(total, int) or not isinstance(items, list):
        return True  # an endpoint that does not count is taken at its word
    return len(items) >= total


def _list_total(payload: dict[str, Any]) -> Any:
    """A list endpoint's own count of its records. Every list endpoint
    says ``total_results`` except filing history, which says ``total_count``."""
    total = payload.get("total_results")
    return total if total is not None else payload.get("total_count")


def _slug(text: str) -> str:
    """Cache-safe slug for a free-text query."""
    digest = hashlib.sha256(text.lower().strip().encode("utf-8")).hexdigest()[:16]
    return digest


def _note_unfollowed(
    unfollowed: list[dict[str, Any]],
    subject_number: str,
    psc: dict[str, Any],
    reason: str,
) -> None:
    """Record a corporate PSC the walk did not follow, with the filed
    particulars and the reason, and log it so the residue is countable."""
    ident = psc.get("identification") or {}
    filed = (ident.get("registration_number") or "").strip()
    unfollowed.append(
        {
            "subject_company_number": subject_number,
            "name": psc.get("name"),
            "registration_number": filed,
            "country_registered": ident.get("country_registered"),
            "place_registered": ident.get("place_registered"),
            "reason": reason,
        }
    )
    log.info(
        "companies_house: corporate PSC of %s not followed (%s): "
        "registration_number=%r country_registered=%r",
        subject_number,
        reason,
        filed,
        ident.get("country_registered"),
    )


@dataclass
class _WalkStats:
    """What one corporate-PSC walk cost and how far it went (Phase 184).

    Counts only — the numbers ``signalstats.record_ch_walk`` aggregates by
    origin. ``depth`` is the deepest hop actually fetched (0 = the subject
    alone); ``calls_live`` / ``calls_cached`` count register calls and the
    ones the cache answered instead.
    """

    started: float = field(default_factory=time.monotonic)
    depth: int = 0
    calls_live: int = 0
    calls_cached: int = 0
    # Phase 188: how the chain was found, how many companies the graph
    # proposed, and the cache keys the prefetch filled — a hit on one of
    # those is the prefetch's own call coming back, not a cached call.
    chain: str = _CHAIN_LIVE
    predicted: int = 0
    prefetched: set[str] = field(default_factory=set)
    prefetch_seconds: float = 0.0


def _filing_history_path(number: str) -> str:
    return f"/company/{number}/filing-history?category={FILING_CATEGORIES}"


def _filing_history_key(number: str) -> str:
    return f"{_CACHE_NS}/company/{number}/filing-history-psc"


def _documents_history_path(number: str) -> str:
    return f"/company/{number}/filing-history?category={DOCUMENT_CATEGORIES}"


def _documents_history_key(number: str) -> str:
    return f"{_CACHE_NS}/company/{number}/filing-history-docs"


def _looks_like_company_number(value: str) -> bool:
    """True for the 8-character alphanumeric Companies House number shape.

    UK company numbers are 8 chars, alphanumeric (e.g. ``00102498``,
    ``SC123456``, ``OC403762``). Officer ids are base64-shaped and
    longer (typically 27 chars) — no overlap.
    """
    return len(value) == 8 and value.replace(" ", "").isalnum()


#: Companies House's own wording for each PSC exemption type, from
#: ``exemption_description`` in companieshouse/api-enumerations
#: (``exemption_descriptions.yml``). A verbatim copy of the file is
#: ``tests/fixtures/companies_house/exemption_descriptions.yml`` and the test
#: fails if the two differ. Each type exempts a company with voting shares on
#: a regulated market from the PSC register (Companies Act 2006 s790B; SI
#: 2016/339 Sch 1); DTR5 is worded "may be exempt" by the register itself.
CH_EXEMPTION_DESCRIPTIONS: dict[str, str] = {
    "disclosure-transparency-rules-chapter-five-applies": (
        "From {exempt_from} this is a traded, DTR5 issuing company. Therefore it "
        "may be exempt from updating its PSC information."
    ),
    "psc-exempt-as-trading-on-regulated-market": (
        "From {exempt_from} the company is exempt from the requirement to obtain "
        "information of its PSC because it has voting shares admitted to trading "
        "on a regulated market other than the UK"
    ),
    "psc-exempt-as-shares-admitted-on-market": (
        "From {exempt_from} the company is exempt from the requirement to obtain "
        "information of its PSC because it has voting shares admitted to trading "
        "on a market listed in the Register of People with Significant Control "
        "Regulations 2016"
    ),
    "psc-exempt-as-trading-on-uk-regulated-market": (
        "From {exempt_from} the company is exempt from the requirement to obtain "
        "information of its PSC because it has voting shares admitted to trading "
        "on a UK regulated market"
    ),
    "psc-exempt-as-trading-on-eu-regulated-market": (
        "From {exempt_from} the company is exempt from the requirement to obtain "
        "information of its PSC because it has voting shares admitted to trading "
        "on an EU regulated market"
    ),
}


def current_exemptions(
    exemptions: dict[str, Any] | None, as_of: str
) -> list[tuple[str, str | None]]:
    """``(exemption_type, exempt_from)`` for every exemption period that has
    not ended by ``as_of`` (no ``exempt_to``, or one on or after it), from a
    ``/company/{n}/exemptions`` answer. A type with only ended periods is not
    current: the company was exempt and no longer is."""
    out: list[tuple[str, str | None]] = []
    for key, block in ((exemptions or {}).get("exemptions") or {}).items():
        if not isinstance(block, dict):
            continue
        kind = str(block.get("exemption_type") or key.replace("_", "-"))
        open_periods = [
            p for p in block.get("items") or []
            if isinstance(p, dict) and (not p.get("exempt_to") or str(p["exempt_to"]) >= as_of)
        ]
        if open_periods:
            starts = sorted(str(p["exempt_from"]) for p in open_periods if p.get("exempt_from"))
            out.append((kind, starts[0] if starts else None))
    return sorted(out)


class CompaniesHouseAdapter(SourceAdapter):
    id = "companies_house"
    supplies = frozenset({"identity", "status", "officers", "beneficial_owners"})

    # Dispatched via the GB jurisdiction special case in the lookup pipeline.
    lookup_dispatch_keys = ("gb_coh",)


    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name="UK Companies House",
            homepage="https://find-and-update.company-information.service.gov.uk/",
            description=(
                "Legal and beneficial ownership information from the UK "
                "corporate registry."
            ),
            license="Crown-Copyright",
            attribution=(
                "Crown copyright, Companies House. Companies House imposes no "
                "rules or requirements on how the information on the public "
                "register is used (https://www.gov.uk/government/publications/"
                "companies-house-accreditation-to-information-fair-traders-scheme/"
                "public-task-copyright-and-crown-copyright)."
            ),
            supports=[SearchKind.ENTITY, SearchKind.PERSON],
            requires_api_key=True,
            live_available=bool(settings.companies_house_api_key and settings.allow_live),
            is_national_register=True,
            country="GB",
        )

    # ------------------------------------------------------------------
    # Search
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        bucket = "companies" if kind == SearchKind.ENTITY else "officers"
        cache_key = f"{_CACHE_NS}/search/{bucket}/{_slug(query)}"
        if not self.info.live_available and not self._cache.has(cache_key):
            return self._stub_search(query, kind)

        if kind == SearchKind.ENTITY:
            payload = await self._get(
                f"/search/companies?q={quote(query)}&items_per_page=10",
                cache_key=cache_key,
            )
            return [self._entity_hit(item) for item in payload.get("items", [])]

        payload = await self._get(
            f"/search/officers?q={quote(query)}&items_per_page=10",
            cache_key=cache_key,
        )
        return [self._officer_hit(item) for item in payload.get("items", [])]

    # ------------------------------------------------------------------
    # Fetch
    # ------------------------------------------------------------------

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        """Return either a company bundle or an officer-appointments bundle.

        Companies House officer ids look like
        ``zS_RY9pRYlJ9XwGJEOFtkJgrf8s`` — base64-shaped, much longer than
        the 8-char company-number space and usually containing characters
        that aren't valid in company numbers (``_``, ``-``). We dispatch
        based on that shape.
        """
        # Pick the primary cache key based on dispatch shape so demo
        # fixtures override the stub path when present.
        if _looks_like_company_number(hit_id):
            primary_key = f"{_CACHE_NS}/company/{hit_id}"
        else:
            primary_key = f"{_CACHE_NS}/officer/{hit_id}/appointments"
        if not self.info.live_available and not self._cache.has(primary_key):
            return {"source_id": self.id, "hit_id": hit_id, "is_stub": True}

        if _looks_like_company_number(hit_id):
            return await self._fetch_company_bundle(hit_id)
        return await self._fetch_officer_bundle(hit_id)

    async def _fetch_company_bundle(self, number: str) -> dict[str, Any]:
        visited: set[str] = set()
        related: dict[str, dict[str, Any]] = {}
        unfollowed: list[dict[str, Any]] = []
        max_depth = max(0, int(get_settings().ch_psc_max_depth))
        stats = _WalkStats()
        predicted: set[str] = set()
        graph_meta: dict[str, Any] = {}
        try:
            # Phase 188: the graph proposes the chain and the register is asked
            # for every company on it at once; the walk below then confirms
            # the chain hop by hop from the cache, going live only where the
            # register disagrees with the graph.
            predicted, graph_meta = await self._prefetch_chain(number, max_depth, stats)
            root = await self._fetch_company_data(
                number,
                visited=visited,
                related=related,
                unfollowed=unfollowed,
                depth=0,
                max_depth=max_depth,
                stats=stats,
            )
        finally:
            # Counted whether or not the subject's own record came back: a
            # walk that failed still spent its calls. Reasons only — the
            # names and numbers stay on the bundle.
            reached = set(related)
            signalstats.record_ch_walk(
                related=len(related),
                depth=stats.depth,
                calls_live=stats.calls_live,
                calls_cached=stats.calls_cached,
                seconds=time.monotonic() - stats.started,
                unfollowed=[u["reason"] for u in unfollowed],
                chain=stats.chain,
                predicted=len(predicted),
                missed=len(reached - predicted),
                extra=len(predicted - reached),
                prefetch_seconds=stats.prefetch_seconds,
            )
        root["related_companies"] = related
        root["unfollowed_pscs"] = unfollowed
        # How the chain was found, for the card's caption and the raw view.
        # Counts and dates only — never a company number or a name. A chain
        # the graph did not propose carries the source and the size and
        # nothing else: there is no proposal to score.
        chain_source: dict[str, Any] = {"source": stats.chain, "related": len(related)}
        if stats.chain == _CHAIN_GRAPH:
            # The graph's accuracy against the register's own chain — only
            # meaningful when the graph was actually asked. Phase 188 emitted
            # these unconditionally, so a live walk reported every company it
            # reached as "missed" by a graph that had never been consulted.
            reached = set(related)
            chain_source.update(
                predicted=len(predicted),
                missed=len(reached - predicted),
                extra=len(predicted - reached),
                **graph_meta,
            )
        root["chain_source"] = chain_source
        self._record_unfollowed(unfollowed, max_depth)
        validate_raw("companies_house", CHBundle, root)
        return root

    @staticmethod
    def _record_unfollowed(unfollowed: list[dict[str, Any]], max_depth: int) -> None:
        """Turn the register-side reasons a chain was cut short into degradation
        notes (count-free, name-free — the bundle carries the particulars).

        A non-UK registrant is not a degradation: Companies House does not hold
        it, and the report's jurisdiction chips already say so. A filed number
        that is not a company number, the depth cap and the fan-out cap are
        OpenCheck's limits, so they are reported as such.
        """
        reasons = {u["reason"] for u in unfollowed}
        if _SKIP_BAD_NUMBER in reasons:
            degradation.record(
                "companies_house",
                (
                    "a corporate PSC filed as UK-registered carries a registration "
                    "number that is not a Companies House number, so the chain "
                    "above it was not followed"
                ),
            )
        if _SKIP_DEPTH in reasons:
            degradation.record(
                "companies_house",
                (
                    f"the UK corporate-PSC chain was followed to the configured "
                    f"depth of {max_depth} hops and further layers exist above it"
                ),
            )
        if _SKIP_CAP in reasons:
            degradation.record(
                "companies_house",
                (
                    f"the UK corporate-PSC chain was capped at "
                    f"{_MAX_RELATED_COMPANIES} related companies per lookup"
                ),
            )
        if _SKIP_FETCH_FAILED in reasons:
            degradation.record(
                "companies_house",
                "a UK corporate PSC's own register record could not be fetched",
            )

    async def _prefetch_chain(
        self, number: str, max_depth: int, stats: _WalkStats
    ) -> tuple[set[str], dict[str, Any]]:
        """Phase 188. With ``OPENCHECK_CH_GRAPH_FIRST`` on and a PSC graph
        open, walk the chain above *number* on the graph (an index lookup
        per hop, no register call) and fetch the register's four records for
        the subject and every company the graph named, all at once. Returns
        the canonical numbers the graph proposed and what to say about the
        graph; an empty set and ``{}`` when the flag is off or no graph is
        available, in which case the live walk runs exactly as before.

        The graph is a proposal, never the answer: the walk that follows
        reads the register's own PSC lists (from the cache the prefetch
        filled) and follows what *they* say. A company the graph did not
        know is fetched live as it always was and counted as ``missed``; one
        the graph named that the register's chain does not reach was a
        wasted prefetch, counted as ``extra``. Both numbers are the
        graph's accuracy, measured in production on ``/signalstats``.
        """
        if not get_settings().ch_graph_first:
            return set(), {}
        if not self.info.live_available:
            return set(), {}
        store = psc_graph.get_store()
        if store is None:
            stats.chain = _CHAIN_GRAPH_UNAVAILABLE
            return set(), {}
        started = time.monotonic()
        try:
            walk = await asyncio.to_thread(
                store.walk, number, max_depth=max_depth, max_related=_MAX_RELATED_COMPANIES
            )
            meta = await asyncio.to_thread(store.meta)
        except Exception as exc:  # noqa: BLE001 — a broken file must never sink a lookup
            log.warning("companies_house: PSC graph walk failed for the subject: %s", exc)
            stats.chain = _CHAIN_GRAPH_UNAVAILABLE
            return set(), {}
        stats.chain = _CHAIN_GRAPH
        predicted = {c for c in walk.companies if c != walk.subject}
        stats.predicted = len(predicted)
        sem = asyncio.Semaphore(_PREFETCH_CONCURRENCY)
        await asyncio.gather(
            *(
                self._prefetch_company(n, stats, sem, subject=n == number)
                for n in [number, *sorted(predicted)]
            )
        )
        stats.prefetch_seconds = time.monotonic() - started
        graph_meta = {
            "snapshot_date": meta.get(psc_graph.META_SNAPSHOT_DATE),
            "stream_published_at": meta.get(psc_graph.META_STREAM_AT),
        }
        return predicted, graph_meta

    async def _prefetch_company(
        self,
        number: str,
        stats: _WalkStats,
        sem: asyncio.Semaphore,
        *,
        subject: bool = False,
    ) -> None:
        """Warm the cache with one company's four register records. A
        failure here is not a failure of the lookup: the walk asks again,
        live, and records the gap the way it always has."""
        # The last member of each row says whether the record is a *list*, and
        # so must be warmed page by page: a prefetch that cached one page
        # would be overwritten by the walk's own paginated fetch, spending the
        # register call twice and saving nothing.
        paths = (
            (f"/company/{number}", f"{_CACHE_NS}/company/{number}", False),
            (f"/company/{number}/officers", f"{_CACHE_NS}/company/{number}/officers", True),
            (
                f"/company/{number}/persons-with-significant-control",
                f"{_CACHE_NS}/company/{number}/pscs",
                True,
            ),
            (
                f"/company/{number}/persons-with-significant-control-statements",
                f"{_CACHE_NS}/company/{number}/psc-statements",
                True,
            ),
        )

        async def one(path: str, cache_key: str, paged: bool) -> None:
            async with sem:
                try:
                    fetch = self._get_list if paged else self._get
                    await fetch(path, cache_key=cache_key, stats=stats)
                except httpx.HTTPStatusError as exc:
                    if exc.response.status_code == 404 and path.endswith("-statements"):
                        # No PSC statements filed: the walk treats the 404 as
                        # an empty list, so cache that and spare the call.
                        self._cache.put(cache_key, {"items": []})
                    else:
                        return
                except httpx.HTTPError:
                    return
                stats.prefetched.add(cache_key)

        await asyncio.gather(*(one(path, key, paged) for path, key, paged in paths))
        # The subject's filing history is read whatever it holds, with its
        # accounts (``_filing_history``); any other company's only when it
        # has PSCs on file, so it waits for the PSC list the gather warmed.
        if subject:
            await one(_documents_history_path(number), _documents_history_key(number), True)
            return
        pscs = self._cache.get_payload(f"{_CACHE_NS}/company/{number}/pscs")
        if pscs is not None and (pscs[0].get("items") or []):
            await one(_filing_history_path(number), _filing_history_key(number), True)

    async def _fetch_company_data(
        self,
        number: str,
        *,
        visited: set[str],
        related: dict[str, dict[str, Any]],
        unfollowed: list[dict[str, Any]],
        depth: int,
        max_depth: int,
        stats: _WalkStats | None = None,
    ) -> dict[str, Any]:
        """Recursively fetch a company bundle, following UK corporate PSC chains.

        Up to *max_depth* hops are followed (``OPENCHECK_CH_PSC_MAX_DEPTH``,
        default 6). Already-visited company numbers are skipped to break
        cycles. Only active (not ``ceased_on``) corporate / legal-person PSCs
        whose identification block says the UK register are followed, and
        their filed ``registration_number`` is normalised to the canonical
        eight-character Companies House number first — PSC filings routinely
        drop leading zeros (``2999029`` for ``02999029``), and until Phase
        177 that shape failed an "exactly 8 characters" gate, so the walk
        silently stopped at the first hop.

        Every corporate PSC that is *not* followed is appended to
        ``unfollowed`` with a reason, so the truncation is visible rather than
        indistinguishable from the top of the structure.
        """
        visited.add(number)
        if stats is not None:
            stats.depth = max(stats.depth, depth)
        profile = await self._get(
            f"/company/{number}",
            cache_key=f"{_CACHE_NS}/company/{number}",
            stats=stats,
        )
        officers = await self._get_list(
            f"/company/{number}/officers",
            cache_key=f"{_CACHE_NS}/company/{number}/officers",
            stats=stats,
        )
        pscs = await self._get_list(
            f"/company/{number}/persons-with-significant-control",
            cache_key=f"{_CACHE_NS}/company/{number}/pscs",
            stats=stats,
        )
        # PSC *statements* ("no PSC exists", "PSC not yet identified", …) are on a
        # separate endpoint that 404s when the company has filed none.
        try:
            psc_statements = await self._get_list(
                f"/company/{number}/persons-with-significant-control-statements",
                cache_key=f"{_CACHE_NS}/company/{number}/psc-statements",
                stats=stats,
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                psc_statements = {"items": []}
                # Phase 188: the other three records are cached for good;
                # "none filed" now is too, so a re-walk spends nothing here.
                self._cache.put(f"{_CACHE_NS}/company/{number}/psc-statements", psc_statements)
            else:
                raise

        exemptions = await self._exemptions(number, pscs, depth=depth, stats=stats)
        filing_history = await self._filing_history(number, pscs, stats, subject=depth == 0)

        for psc in pscs.get("items") or []:
            if psc.get("ceased_on"):
                continue
            kind = (psc.get("kind") or "").lower()
            if "corporate" not in kind and "legal-person" not in kind:
                continue
            ident = psc.get("identification") or {}
            filed = (ident.get("registration_number") or "").strip()

            if not ch_identification_is_uk(ident):
                _note_unfollowed(unfollowed, number, psc, _SKIP_NOT_UK)
                continue
            reg_no = normalise_ch_company_number(filed)
            if reg_no is None:
                _note_unfollowed(unfollowed, number, psc, _SKIP_BAD_NUMBER)
                continue
            if reg_no in visited or reg_no in related:
                continue  # a cycle or a shared parent: already in the bundle
            if depth >= max_depth:
                _note_unfollowed(unfollowed, number, psc, _SKIP_DEPTH)
                continue
            if len(related) >= _MAX_RELATED_COMPANIES:
                _note_unfollowed(unfollowed, number, psc, _SKIP_CAP)
                continue
            # Only recurse if we have cached data or live is available.
            sub_key = f"{_CACHE_NS}/company/{reg_no}"
            if not self.info.live_available and not self._cache.has(sub_key):
                continue
            try:
                sub = await self._fetch_company_data(
                    reg_no,
                    visited=visited,
                    related=related,
                    unfollowed=unfollowed,
                    depth=depth + 1,
                    max_depth=max_depth,
                    stats=stats,
                )
            except httpx.HTTPError as exc:
                # A parent whose record 404s (a mis-filed number that still
                # normalised) or a transient failure must not sink the
                # subject's own bundle; the gap is recorded instead.
                log.warning(
                    "companies_house: could not fetch related company %s (PSC of %s): %s",
                    reg_no,
                    number,
                    exc,
                )
                _note_unfollowed(unfollowed, number, psc, _SKIP_FETCH_FAILED)
                continue
            related[reg_no] = sub

        return {
            "source_id": self.id,
            "company_number": number,
            "profile": profile,
            "officers": officers,
            "pscs": pscs,
            "psc_statements": psc_statements,
            "exemptions": exemptions,
            "filing_history": filing_history,
        }

    async def _filing_history(
        self,
        number: str,
        pscs: dict[str, Any],
        stats: _WalkStats | None,
        *,
        subject: bool = False,
    ) -> dict[str, Any] | None:
        """The company's PSC, incorporation and confirmation-statement filings
        (and, for the subject, its accounts), for matching each PSC to the
        filing that notified it (the
        declarant-and-filing-provenance ticket; ``bods/ch_filings.py``).

        Read only for a company with PSCs on file — a company with none has
        nothing to match. A failure is never a failure of the lookup: the
        bundle carries ``opencheck_unavailable`` and the PSC edges simply
        carry no filing (Stephen, 3 Nov 2026). Never cached when it fails.
        """
        if subject:
            # The subject's history is read whether or not it has PSCs, and
            # with its accounts too: the card links the register's own
            # documents from it (the "Link to registers' own documents"
            # ticket, ``ch_filings.documents``). PSC matching reads the same
            # answer — the three PSC categories are in it.
            path, key = _documents_history_path(number), _documents_history_key(number)
        elif not (pscs.get("items") or []):
            return None
        else:
            path, key = _filing_history_path(number), _filing_history_key(number)
        try:
            return await self._get_list(path, cache_key=key, stats=stats)
        except httpx.HTTPError as exc:
            log.warning("companies_house: filing history for %s not read: %s", number, exc)
            reason = (
                f"HTTP {exc.response.status_code}"
                if isinstance(exc, httpx.HTTPStatusError)
                else type(exc).__name__
            )
            return {"items": [], "opencheck_unavailable": reason}

    async def _exemptions(
        self,
        number: str,
        pscs: dict[str, Any],
        *,
        depth: int,
        stats: _WalkStats | None,
    ) -> dict[str, Any] | None:
        """The company's PSC exemptions (``/company/{n}/exemptions``), read
        only when the PSC list links to them — Companies House adds
        ``links.exemptions`` for a company on a UK or EU regulated market
        (Shell plc, 04366849), so an unlisted company costs no call.

        ``{}`` when there is no link or the register answers 404 (cached: a
        definitive answer). ``None`` when the read failed: never cached, and
        for the subject a ``source_read`` degradation, because "exempt" would
        otherwise read as "none on record" (the disclosure-status ticket).
        """
        if not ((pscs.get("links") or {}).get("exemptions")):
            return {}
        cache_key = f"{_CACHE_NS}/company/{number}/exemptions"
        try:
            return await self._get(
                f"/company/{number}/exemptions", cache_key=cache_key, stats=stats
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                self._cache.put(cache_key, {})
                return {}
            failure = f"HTTP {exc.response.status_code}"
        except httpx.HTTPError as exc:
            failure = type(exc).__name__
        log.warning("companies_house: exemptions for %s not read: %s", number, failure)
        if depth == 0:
            degradation.record(
                self.id,
                "Companies House did not answer for the company's PSC exemptions, "
                "so whether it is exempt from the PSC register was not read",
                check=degradation.CHECK_SOURCE_READ,
                reason=degradation.reason_for_failure(failure),
            )
        return None

    async def _fetch_officer_bundle(self, officer_id: str) -> dict[str, Any]:
        """Return appointments for a Companies House officer id.

        Companies House does not expose a dedicated "officer profile"
        endpoint — instead, ``/officers/{id}/appointments`` returns
        every appointment for that officer along with that officer's
        canonical name, DOB year/month, nationality, occupation, and
        country of residence (encoded once on the appointment block).
        We package that into a neutral bundle the BODS mapper can turn
        into a ``personStatement`` plus one relationship per appointment.
        """
        appointments = await self._get_list(
            f"/officers/{quote(officer_id)}/appointments",
            cache_key=f"{_CACHE_NS}/officer/{officer_id}/appointments",
        )
        bundle = {
            "source_id": self.id,
            "officer_id": officer_id,
            "appointments": appointments,
        }
        validate_raw("companies_house", CHOfficerBundle, bundle)
        return bundle

    # ------------------------------------------------------------------
    # HTTP with caching
    # ------------------------------------------------------------------

    async def _get(
        self, path: str, *, cache_key: str, stats: _WalkStats | None = None
    ) -> dict[str, Any]:
        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            if stats is not None:
                if cache_key in stats.prefetched:
                    stats.prefetched.discard(cache_key)  # the prefetch's own call, counted live
                else:
                    stats.calls_cached += 1
            return cached[0]  # unwrap (payload, tier)

        if stats is not None:
            stats.calls_live += 1
        payload = await self._fetch_json(path)
        self._cache.put(cache_key, payload)
        return payload

    async def _fetch_json(self, path: str) -> dict[str, Any]:
        """One live register call. No cache, no counters — both belong to the
        caller, because a paginated fetch is several calls and one record."""
        settings = get_settings()
        assert settings.companies_house_api_key, "live_available should have been false"
        async with build_client() as client:
            response = await client.get(
                f"{_API_BASE}{path}",
                auth=httpx.BasicAuth(settings.companies_house_api_key, ""),
            )
            response.raise_for_status()
            payload: dict[str, Any] = response.json()
        return payload

    async def _get_list(
        self, path: str, *, cache_key: str, stats: _WalkStats | None = None
    ) -> dict[str, Any]:
        """Fetch a paginated Companies House list endpoint *whole*.

        Companies House answers a list endpoint with its own default page
        size when asked for none — 35 for ``/officers`` — and reports the
        real length in ``total_results``. Before Phase 192 that number was
        fetched and never read, so a company with more officers than a page
        returned a page and looked like a company with a page's worth of
        officers.

        Pages of :data:`_LIST_PAGE_SIZE` are followed on ``start_index``
        until the register's own ``total_results`` is met. The merged payload
        keeps the first page's envelope — ``etag``, ``kind``, ``links``,
        ``active_count``, ``resigned_count`` — so a caller reads the same
        shape it always did, with ``items`` now holding the whole list.
        """
        cached = self._cache.get_payload(cache_key)
        if cached is not None and _list_is_whole(cached[0]):
            if stats is not None:
                if cache_key in stats.prefetched:
                    stats.prefetched.discard(cache_key)  # the prefetch's own call, counted live
                else:
                    stats.calls_cached += 1
            return cached[0]  # unwrap (payload, tier)

        merged: dict[str, Any] | None = None
        items: list[Any] = []
        pages = 0
        while pages < _MAX_LIST_PAGES:
            sep = "&" if "?" in path else "?"
            pages += 1
            # Counted before the call, as ``_get`` counts it: a page the
            # register refuses was still spent against the rate limit.
            if stats is not None:
                stats.calls_live += 1
            payload = await self._fetch_json(
                f"{path}{sep}items_per_page={_LIST_PAGE_SIZE}&start_index={len(items)}"
            )
            if merged is None:
                merged = dict(payload)
            page_items = payload.get("items") or []
            items.extend(page_items)
            total = _list_total(payload)
            if not page_items or not isinstance(total, int) or len(items) >= total:
                break

        assert merged is not None  # the loop runs at least once
        merged["items"] = items
        merged["start_index"] = 0
        merged["items_per_page"] = len(items)
        total = _list_total(merged)
        if isinstance(total, int) and len(items) < total:
            merged[_LIST_CAPPED] = True
            log.warning(
                "companies_house: %s holds %d records; stopped at the %d-page cap with %d",
                path,
                total,
                _MAX_LIST_PAGES,
                len(items),
            )
        self._cache.put(cache_key, merged)
        return merged

    # ------------------------------------------------------------------
    # Hit factories (live)
    # ------------------------------------------------------------------

    @staticmethod
    def _entity_hit(item: dict[str, Any]) -> SourceHit:
        number = str(item.get("company_number", ""))
        name = item.get("title", f"Company {number}")
        status = item.get("company_status", "unknown")
        address = item.get("address_snippet", "")
        summary = f"Company {number} · {status}" + (f" · {address}" if address else "")
        return SourceHit(
            source_id="companies_house",
            hit_id=number,
            kind=SearchKind.ENTITY,
            name=name,
            summary=summary,
            identifiers={"gb_coh": number},
            raw=item,
            is_stub=False,
        )

    @staticmethod
    def _officer_hit(item: dict[str, Any]) -> SourceHit:
        name = item.get("title", "Unknown officer")
        appointment_count = item.get("appointment_count", 0)
        summary = f"{appointment_count} appointment(s)"
        date_of_birth = item.get("date_of_birth")
        if isinstance(date_of_birth, dict) and "year" in date_of_birth:
            summary += f" · born {date_of_birth.get('year')}"
        # Officer self-links look like "/officers/<id>/appointments".
        # Extract the id segment, not the trailing "appointments".
        self_link = item.get("links", {}).get("self", "")
        parts = [p for p in self_link.split("/") if p]
        hit_id = (
            parts[parts.index("officers") + 1]
            if "officers" in parts and parts.index("officers") + 1 < len(parts)
            else f"officer-{_slug(name)}"
        )
        return SourceHit(
            source_id="companies_house",
            hit_id=hit_id,
            kind=SearchKind.PERSON,
            name=name,
            summary=summary,
            identifiers={},
            raw=item,
            is_stub=False,
        )

    # ------------------------------------------------------------------
    # Phase 0 stub path — preserved for allow_live=false
    # ------------------------------------------------------------------

    def _stub_search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind == SearchKind.ENTITY:
            return [
                SourceHit(
                    source_id=self.id,
                    hit_id="00000000",
                    kind=kind,
                    name=f"{query} (stub)",
                    summary=(
                        "Stub company record — set OPENCHECK_ALLOW_LIVE=true + "
                        "COMPANIES_HOUSE_API_KEY to query live."
                    ),
                    identifiers={"gb_coh": "00000000"},
                    raw={"company_number": "00000000", "title": f"{query} (stub)"},
                )
            ]
        return [
            SourceHit(
                source_id=self.id,
                hit_id="officer-stub-0",
                kind=kind,
                name=f"{query} (stub)",
                summary=(
                    "Stub officer record — set OPENCHECK_ALLOW_LIVE=true + "
                    "COMPANIES_HOUSE_API_KEY to query live."
                ),
                identifiers={},
                raw={"name": f"{query} (stub)", "kind": "officer"},
            )
        ]
