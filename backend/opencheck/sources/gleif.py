"""GLEIF adapter.

GLEIF exposes the Level 1 LEI record (legal entity) and Level 2 relationship
records (direct/ultimate parent and direct children) via a JSON:API-formatted
REST endpoint at ``https://api.gleif.org/api/v1``. No authentication is
required and the data is CC0.

Live endpoints used:

* ``GET /lei-records?filter[fulltext]=<query>`` — entity search.
* ``GET /lei-records/{lei}`` — Level 1 record for a single LEI.
* ``GET /lei-records/{lei}/direct-parent`` — Level 2 direct parent (optional).
* ``GET /lei-records/{lei}/ultimate-parent`` — Level 2 ultimate parent (optional).
* ``GET /lei-records/{lei}/direct-children?page[size]=100&page[number]=1`` —
  first page of direct subsidiaries + total count (optional).

The parent calls return 404 when no relationship is on file; we treat that
as "no parent" rather than an error.  The children call returns an empty list
(or 404) when the entity has no subsidiaries in GLEIF.  Only the first page
(≤ 10 records) is fetched; the pagination total is stored in the bundle so
the UI can display "showing X of N".
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

import httpx

from .. import degradation, mirrorstats, provenance
from ..cache import Cache
from ..config import get_settings
from ..gleif_throttle import GleifRateLimitedError, get_throttle
from ..gleif_throttle import discretionary as gleif_discretionary
from ..http import build_client
from ..ra_codes import RA_BY_COUNTRY
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.gleif import GLEIFBundle
from .bolagsverket import BV_RA_CODE as _BV_RA_CODE, normalise_org_number as _normalise_org_number
from .brreg import NO_RA_CODE as _BRREG_RA_CODE, normalise_orgnr as _normalise_orgnr
from .corporations_canada import CA_CORP_RA_CODE as _CA_CORP_RA_CODE, is_bn_filing as _is_bn_filing, normalise_corp_id as _normalise_corp_id
from .cro import IE_RA_CODE as _CRO_RA_CODE, normalise_crn as _normalise_crn
from .malta_mbr import MT_RA_CODE as _MT_RA_CODE, normalise_mt_crn as _normalise_mt_crn
from .asp_moldova import MD_RA_CODES as _MD_RA_CODES, normalise_idno as _normalise_md_idno
from .apr_serbia import RS_RA_CODES as _RS_RA_CODES, normalise_mb as _normalise_rs_mb
from .cr_hongkong import HK_RA_CODES as _HK_RA_CODES, normalise_hk_brn as _normalise_hk_brn
from .acra_singapore import ACRA_RA_CODE as _ACRA_RA_CODE, normalise_uen as _normalise_uen
from .dlcp_dc import (
    DLCP_RA_CODE as _DLCP_RA_CODE,
    normalise_file_number as _normalise_dc_file_number,
)
from ..identifiers import colombian_nit as _colombian_nit
from .rues_colombia import CO_RA_CODES as _CO_RA_CODES
from .burtgel_mongolia import MN_RA_CODES as _MN_RA_CODES
from .burtgel_mongolia import normalise_mn_number as _normalise_mn_number
from .pa_dos import (
    PA_DOS_RA_CODE as _PA_DOS_RA_CODE,
    normalise_filing_number as _normalise_pa_filing_number,
)
from .ny_dos import NY_DOS_RA_CODE as _NY_DOS_RA_CODE, normalise_dos_id as _normalise_ny_dos_id
from .ct_sots import (
    CT_SOTS_RA_CODE as _CT_SOTS_RA_CODE,
    normalise_business_id as _normalise_ct_business_id,
)
from .cnpj_brazil import BR_RA_CODE as _BR_RA_CODE, normalise_cnpj as _normalise_cnpj
from .inpi import (
    INPI_RA_CODES as _INPI_RA_CODES,
    normalise_siren as _normalise_siren,
    siren_spellings as _siren_spellings,
)
from .kvk import KVK_RA_CODE as _KVK_RA_CODE, normalise_kvk as _normalise_kvk
from .prh import FI_RA_CODE as _PRH_RA_CODE, normalise_ytunnus as _normalise_ytunnus
from .ares import CZ_RA_CODES as _CZ_RA_CODES, normalise_ico as _normalise_ico
from .krs_poland import PL_KRS_RA_CODE as _PL_KRS_RA_CODE, normalise_krs as _normalise_krs
from .firmenbuch import AT_FB_RA_CODE as _AT_FB_RA_CODE, normalise_fn as _normalise_fn
from .jar_lithuania import LT_RA_CODE as _LT_RA_CODE, normalise_code as _normalise_lt_code
from .bce_belgium import (
    BCE_RA_CODE as _BCE_RA_CODE,
    enterprise_number_spellings as _enterprise_number_spellings,
    normalise_enterprise_number as _normalise_enterprise_number,
)
from .cyprus_drcor import CY_DRCOR_RA_CODE as _CY_DRCOR_RA_CODE, he_number_spellings as _he_number_spellings
from .rpo_slovakia import SK_RPO_RA_CODE as _SK_RPO_RA_CODE, normalise_ico as _normalise_sk_ico
from .ur_latvia import LV_RA_CODE as _LV_RA_CODE, normalise_regcode as _normalise_lv_regcode
from .edr_ukraine import UA_RA_CODES as _UA_RA_CODES
from .bg_tr import BG_RA_CODES as _BG_RA_CODES
from .registro_sociedades_argentina import AR_RA_CODES as _AR_RA_CODES
from .registro_sociedades_argentina import cuit_spellings as _cuit_spellings
from .oece_rnp import PE_RA_CODES as _PE_RA_CODES
from .nta_japan import JP_RA_CODES as _JP_RA_CODES
from .nta_japan import corporate_number_spellings as _jcn_spellings
from .zefix import CH_RA_CODES as _ZEFIX_RA_CODES, format_uid as _zefix_format_uid
from .cvr_denmark import DK_CVR_RA_CODE as _DK_CVR_RA_CODE, normalise_cvr as _normalise_cvr

_LOG = logging.getLogger(__name__)

_API_BASE = "https://api.gleif.org/api/v1"
_CACHE_NS = "gleif"

#: Provenance detail for a store-served anchor, by why the store answered.
#: Shared with the subsidiary network so the two say the same thing.
SNAPSHOT_DETAIL: dict[str, str] = {
    "fallback": "GLEIF Golden Copy snapshot (live API rate-limited)",
    "mirror": "GLEIF Golden Copy mirror",
}

# Relationship data (parent, ultimate-parent, direct-children) is re-fetched
# when the cached entry is older than this many days.  Ownership structures
# can change at any time; a 1-day TTL ensures stale (or now-inactive)
# relationships are not served indefinitely from cache.
_RELATIONSHIP_CACHE_MAX_AGE_DAYS = 1.0

#: Phase 255: at most this many pages of 100 direct children in the lookup
#: (the subsidiaries network reads the same cap, ``subsidiaries._PAGE_CAP``).
_DIRECT_CHILDREN_PAGE_CAP = 10

#: Level 1 attributes the live API carries that the Golden Copy does not:
#: the cross-reference ids from GLEIF's mapping programmes (Phase 179).
#: ``permid`` (LSEG) and ``gem`` (Global Energy Monitor) joined the record
#: in 2026; every one but ``spglobal`` is also a GLEIF mapping file
#: (``gleif_mappings``).
CROSSREF_ATTRS = ("ocid", "qcc", "bic", "mic", "spglobal", "permid", "gem")

#: Why a store-served anchor holds no cross-reference ids — the closed
#: ``degradation`` reason vocabulary, so the pipeline can record it as is.
CROSSREFS_RATE_LIMITED = "rate_limited"
CROSSREFS_TIMEOUT = "timeout"
CROSSREFS_UPSTREAM_ERROR = "upstream_error"


def _merge_crossrefs(bundle: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    """Copy the mapping-file ids from a live Level 1 ``payload`` (a fresh
    answer or a cached one, any age) into a store-served ``bundle``'s record,
    and mark the bundle as carrying them. Returns the live record.

    Only ids the live record actually holds are copied — an empty value is
    not an id — and nothing else in the store's record changes.
    """
    live = payload.get("data") or payload
    live_attrs = live.get("attributes") or {}
    record_attrs = bundle["record"].setdefault("attributes", {})
    for key in CROSSREF_ATTRS:
        value = live_attrs.get(key)
        if value not in (None, "", []):
            record_attrs[key] = value
    bundle["crossrefs_available"] = True
    bundle.pop("crossrefs_unavailable_reason", None)
    return live


def _fill_crossrefs_from_files(bundle: dict[str, Any], lei: str) -> list[str]:
    """Fill a store-served anchor's mapping-file ids from GLEIF's own mapping
    files (``gleif_mappings``), where the record lacks them.

    The files are GLEIF's official mappings — the same pairs the live record
    inlines — so when the table that holds ``ocid`` is usable, the anchor
    knows whether the company has an OpenCorporates id without a live call,
    and the bundle is marked as carrying its cross-references
    (``crossrefs_source: "gleif_mapping_files"``). S&P's id has no file and
    stays absent. A value the record already carries is never replaced.
    Returns the attributes filled; never raises.
    """
    try:
        from .. import gleif_mappings

        attrs = bundle["record"].setdefault("attributes", {})
        filled = gleif_mappings.fill_attributes(attrs, lei)
        if bundle.get("crossrefs_available") is False and gleif_mappings.covers_attribute("ocid"):
            bundle["crossrefs_available"] = True
            bundle.pop("crossrefs_unavailable_reason", None)
            bundle["crossrefs_source"] = "gleif_mapping_files"
        return filled
    except Exception as exc:  # noqa: BLE001 — never fail an anchor
        _LOG.debug("GLEIF mapping files not read for %s: %s", lei, exc)
        return []


async def _gather_cancelling(*aws: Any) -> list[Any]:
    """``asyncio.gather``, except that the first failure cancels the rest.

    The anchor's four calls are all-or-nothing: one refusal sends the whole
    bundle to the stale cache or the Golden Copy. Plain ``gather`` leaves the
    siblings running, so a lookup that had already lost its live anchor kept
    queueing for — and spending — slots of the shared GLEIF budget it was
    about to throw away, which is what keeps a saturated window saturated.
    """
    tasks = [asyncio.ensure_future(a) for a in aws]
    try:
        return list(await asyncio.gather(*tasks))
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


def _record_lei(record: dict[str, Any] | None) -> str | None:
    """The LEI of a Level 1 record data object, or ``None``."""
    if not isinstance(record, dict):
        return None
    attrs = record.get("attributes") or {}
    return (attrs.get("lei") or record.get("id") or "").strip().upper() or None


def _rr_node(rr: dict[str, Any] | None, node: str) -> str | None:
    rel = ((rr or {}).get("attributes") or {}).get("relationship") or {}
    return ((rel.get(node) or {}).get("id") or "").strip().upper() or None


def _rr_start_lei(rr: dict[str, Any] | None) -> str | None:
    """The reporting child (start node) of a relationship record."""
    return _rr_node(rr, "startNode")


def _rr_end_lei(rr: dict[str, Any] | None) -> str | None:
    """The parent (end node) of a relationship record."""
    return _rr_node(rr, "endNode")


def _store_relationship_records(
    lei: str,
    parents: dict[str, str | None],
    child_leis: list[str],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """``({kind: RR}, {child_lei: RR})`` from the Golden Copy mirror (Phase 313).

    A record is used only when it names the same parent the bundle does and
    still stands — a mirror a few hours behind must not date an edge GLEIF has
    since re-pointed. Empty when no store, or no ``relationships`` table, is
    configured.
    """
    from ..entity_pages import get_store, gleif_relationship_record

    store = get_store()
    if store is None or not getattr(store, "has_relationships", False):
        return {}, {}
    parent_rrs: dict[str, dict[str, Any]] = {}
    for kind, parent in parents.items():
        if not parent:
            continue
        held = store.relationship(lei, kind)
        if held is not None and held.parent_lei == parent and held.standing:
            parent_rrs[kind] = gleif_relationship_record(held)
    child_rrs: dict[str, dict[str, Any]] = {}
    for child in child_leis:
        held = store.relationship(child, "direct")
        if held is not None and held.parent_lei == lei and held.standing:
            child_rrs[child] = gleif_relationship_record(held)
    return parent_rrs, child_rrs

# Main LEI record (entity name, address, registration status).  These change
# less frequently than relationships but can be updated when an entity renews
# its LEI or amends its registered details.  7-day TTL is a reasonable balance
# between freshness and avoiding excessive API load.
_LEI_RECORD_CACHE_MAX_AGE_DAYS = 7.0

# GLEIF Registration Authority codes for Companies House sub-registries.
# Typo-tolerance fallback for name search (issue #33). When the exact fulltext
# query returns zero hits, ``search`` retries with each token dropped in turn
# (leave-one-out) — a single-character typo lives in one token, so the variant
# that drops it matches on the remaining correct tokens. Bounds and marking:
_MAX_RELAX_TOKENS = 12  # skip the per-token fan-out for implausibly long names
_RELAX_RESULT_LIMIT = 10  # cap the relaxed candidate list (mirrors page[size])
# Appended to the summary of any hit that came from the relaxed fallback rather
# than an exact match, so callers / UI can flag it as a typo-tolerant suggestion.
_RELAXED_SUMMARY_SUFFIX = "approximate match"

# GLEIF filter fields for reverse lookup (local-id → LEI).
# Tried in order; the first that returns results wins.
_LOCAL_ID_FILTER_FIELDS = [
    "filter[entity.registeredAs]",
    "filter[registration.validatedAs]",
    "filter[registration.otherValidationAuthorities.validatedAs]",
]


def _slug(text: str) -> str:
    return hashlib.sha256(text.lower().strip().encode("utf-8")).hexdigest()[:16]


# GLEIF files these countries' numbers punctuated, and a caller types the
# digits (sampled live, 400 records an authority, 23 Dec 2026). Each function
# gives every spelling seen, the commonest first, and the input alone when it
# is not a number of that register's shape. Mirrored in the website's
# ``raCodes.ts``; ``nationalNumberCases.json`` beside it pins both.


def _digits_of(value: str) -> str:
    """The digits of a number written with separators; "" if it holds letters."""
    digits = re.sub(r"[\s.\-/]+", "", value)
    return digits if re.fullmatch(r"[0-9]+", digits) else ""


def _no_spellings(value: str) -> tuple[str, ...]:
    d = _digits_of(value)
    return (f"{d[:3]} {d[3:6]} {d[6:]}", d) if len(d) == 9 else (value.strip(),)


def _se_spellings(value: str) -> tuple[str, ...]:
    d = _digits_of(value)
    return (f"{d[:6]}-{d[6:]}", d) if len(d) == 10 else (value.strip(),)


def _br_spellings(value: str) -> tuple[str, ...]:
    d = _digits_of(value)
    if len(d) != 14:
        return (value.strip(),)
    return (f"{d[:2]}.{d[2:5]}.{d[5:8]}/{d[8:12]}-{d[12:]}", d)


def _ca_spellings(value: str) -> tuple[str, ...]:
    """``1020522-2``, and ``035818-5`` with its zero (FCA Canada)."""
    d = _digits_of(value).lstrip("0")
    if not 2 <= len(d) <= 9:
        return (value.strip(),)
    return tuple(dict.fromkeys((f"{d[:-1].zfill(6)}-{d[-1]}", f"{d[:-1]}-{d[-1]}", d)))


def _ie_spellings(value: str) -> tuple[str, ...]:
    d = _digits_of(value).lstrip("0")
    return tuple(dict.fromkeys((d.zfill(6), d))) if d else (value.strip(),)


def _mt_spellings(value: str) -> tuple[str, ...]:
    m = re.fullmatch(r"([A-Z]{1,3})\s*([0-9]+)", value.strip().upper())
    return (f"{m[1]} {m[2]}", f"{m[1]}{m[2]}") if m else (value.strip(),)


def _at_spellings(value: str) -> tuple[str, ...]:
    m = re.fullmatch(r"(?:FN\s*)?([0-9]+)\s*([A-Z])", value.strip().upper())
    return (f"{m[1]}{m[2].lower()}",) if m else (value.strip(),)


_NUMBER_SPELLINGS: dict[str, Callable[[str], tuple[str, ...]]] = {
    _BRREG_RA_CODE: _no_spellings,
    _BV_RA_CODE: _se_spellings,
    _BR_RA_CODE: _br_spellings,
    _CA_CORP_RA_CODE: _ca_spellings,
    _CRO_RA_CODE: _ie_spellings,
    _MT_RA_CODE: _mt_spellings,
    RA_BY_COUNTRY["AT"]: _at_spellings,
}


def local_id_query(local_id: str, ra_code: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """What a reverse lookup sends GLEIF: every spelling of the number, and
    every authority that files it."""
    values: tuple[str, ...] = (local_id,)
    ra_codes: tuple[str, ...] = (ra_code,) if ra_code else ()
    if ra_code in _INPI_RA_CODES:
        values = _siren_spellings(local_id)
        ra_codes = tuple(sorted(_INPI_RA_CODES))
    elif ra_code in _UA_RA_CODES:
        # Three Ukrainian authorities file the EDRPOU (the French shape).
        ra_codes = tuple(sorted(_UA_RA_CODES))
    elif ra_code in _BG_RA_CODES:
        # The Commercial Register, BULSTAT and the public-benefit
        # non-profit register all file the bare 9-digit ЕИК.
        ra_codes = tuple(sorted(_BG_RA_CODES))
    elif ra_code in _AR_RA_CODES:
        # Three Argentine authorities file the CUIT, bare or hyphenated.
        ra_codes = tuple(sorted(_AR_RA_CODES))
        values = _cuit_spellings(local_id)
    elif ra_code in _PE_RA_CODES:
        # Four Peruvian authorities file the RUC, always bare (the Peru
        # RNP wiring, read off all 654 PE records on 12 Nov 2026).
        ra_codes = tuple(sorted(_PE_RA_CODES))
    elif ra_code in _JP_RA_CODES:
        # RA000412 files the 12-digit 会社法人等番号 (mostly hyphenated),
        # RA001075 the 13-digit corporate number: one body, two authorities
        # (the NTA Japan wiring). RA000413 (FSA funds) stays out.
        ra_codes = tuple(sorted(_JP_RA_CODES))
        values = _jcn_spellings(local_id)
    elif ra_code == _BCE_RA_CODE:
        # GLEIF files the Belgian number dotted; the picker asked for digits.
        values = _enterprise_number_spellings(local_id)
    elif ra_code == _CY_DRCOR_RA_CODE:
        # GLEIF files ``ΗΕ 449149`` in Greek letters; a caller types Latin.
        values = _he_number_spellings(local_id)
    elif spell := _NUMBER_SPELLINGS.get(ra_code):
        values = spell(local_id)
    return values, ra_codes


class GleifAdapter(SourceAdapter):
    id = "gleif"
    supplies = frozenset({"identity", "status", "parent"})
    everywhere = True

    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name="GLEIF",
            homepage="https://search.gleif.org/#/search/",
            description=(
                "Legal entity information from the Global Legal Entity "
                "Identifier Foundation."
            ),
            license="CC0-1.0",
            attribution="Contains LEI data from GLEIF, available under CC0 1.0.",
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=settings.allow_live,
        )

    # ------------------------------------------------------------------
    # Search
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY:
            return []

        cache_key = f"{_CACHE_NS}/search/{_slug(query)}"
        if not self.info.live_available and not self._cache.has(cache_key):
            return self._stub_search(query)

        payload = await self._get(
            f"/lei-records?filter[fulltext]={quote(query)}&page[size]=10",
            cache_key=cache_key,
        )
        hits = [self._entity_hit(item) for item in payload.get("data", [])]
        if hits:
            return hits
        # Zero-result trigger (issue #33): the exact fulltext query matched
        # nothing, so fall back to a typo-tolerant relaxed search. Clean queries
        # that already resolve never reach this and pay no extra API calls.
        return await self._relaxed_search(query)

    # The advanced-search-filters ticket: every entity filter is a GLEIF
    # ``lei-records`` filter, so GLEIF applies them all.
    search_filters = frozenset(
        ("jurisdiction", "legal_form", "entity_status", "registration_status", "category")
    )

    async def search_filtered(
        self, query: str, kind: SearchKind, filters: Any
    ) -> list[SourceHit]:
        """Fulltext search narrowed by the entity filters.

        For a clashing jurisdiction (``search_filters.needs_exact_jurisdiction``
        — ``PA`` also returns Pennsylvania) it reads up to
        ``EXACT_SCAN_MAX_PAGES`` pages of ``EXACT_SCAN_PAGE`` and keeps the
        rows whose jurisdiction is exact; every row is checked against the
        filters either way, so nothing that slipped past an upstream filter
        is shown. No typo-tolerant fallback: relaxing the name under a filter
        would show near-misses as filtered matches.
        """
        from .. import search_filters as sf

        if kind != SearchKind.ENTITY or not filters:
            return await self.search(query, kind)
        params = sf.gleif_filter_params(filters)
        fingerprint = hashlib.sha256(repr(params).encode()).hexdigest()[:12]
        base = f"{_CACHE_NS}/search-filtered/{_slug(query)}/{fingerprint}"
        exact = sf.needs_exact_jurisdiction(filters)
        size = sf.EXACT_SCAN_PAGE if exact else 10
        if not self.info.live_available and not self._cache.has(f"{base}/{size}/1"):
            return self._stub_search(query)
        max_pages = sf.EXACT_SCAN_MAX_PAGES if exact else 1
        query_string = "&".join(f"{k}={quote(v, safe=',-')}" for k, v in params)
        hits: list[SourceHit] = []
        for page in range(1, max_pages + 1):
            payload = await self._get(
                f"/lei-records?filter[fulltext]={quote(query)}&{query_string}"
                f"&page[size]={size}&page[number]={page}",
                cache_key=f"{base}/{size}/{page}",
            )
            for item in payload.get("data", []):
                if sf.record_matches(item, filters):
                    hits.append(self._entity_hit(item))
            last = (payload.get("meta") or {}).get("pagination", {}).get("lastPage") or page
            if len(hits) >= 10 or page >= last:
                break
        return hits[:10]

    async def _relaxed_search(self, query: str) -> list[SourceHit]:
        """Typo-tolerant fallback for :meth:`search` (issue #33).

        Runs one fulltext search per token with that single token dropped
        (*leave-one-out*): a one-character typo lives in exactly one token, so
        the variant that drops the typo'd token matches on the remaining
        correct tokens. Candidates are ranked by how many leave-one-out
        variants surfaced them (consensus) — the real entity, whose distinctive
        tokens survive across variants, floats up — breaking ties on the best
        (lowest) rank any variant gave it. Each surfaced hit has its summary
        marked ``approximate match``.

        Returns ``[]`` (no fallback) when live mode is off, or the query has
        fewer than two tokens (nothing to drop) or an implausibly large token
        count (guards the per-token API fan-out).
        """
        if not self.info.live_available:
            return []
        tokens = query.split()
        if not 2 <= len(tokens) <= _MAX_RELAX_TOKENS:
            return []

        relaxed_queries = [
            " ".join(tokens[:i] + tokens[i + 1 :]) for i in range(len(tokens))
        ]
        payloads = await asyncio.gather(
            *(
                self._get(
                    f"/lei-records?filter[fulltext]={quote(rq)}&page[size]=10",
                    cache_key=f"{_CACHE_NS}/search/{_slug(rq)}",
                )
                for rq in relaxed_queries
            )
        )

        votes: dict[str, int] = {}
        best_rank: dict[str, int] = {}
        item_by_lei: dict[str, dict[str, Any]] = {}
        for payload in payloads:
            seen: set[str] = set()
            for rank, item in enumerate(payload.get("data", []), start=1):
                attrs = item.get("attributes") or {}
                lei: str = attrs.get("lei") or item.get("id") or ""
                if not lei or lei in seen:
                    continue
                seen.add(lei)
                votes[lei] = votes.get(lei, 0) + 1
                best_rank[lei] = min(best_rank.get(lei, rank), rank)
                item_by_lei.setdefault(lei, item)

        ranked = sorted(votes, key=lambda lei: (-votes[lei], best_rank[lei]))
        hits: list[SourceHit] = []
        for lei in ranked[:_RELAX_RESULT_LIMIT]:
            hit = self._entity_hit(item_by_lei[lei])
            hits.append(
                hit.model_copy(
                    update={"summary": f"{hit.summary} · {_RELAXED_SUMMARY_SUFFIX}"}
                )
            )
        return hits

    # ------------------------------------------------------------------
    # Fetch
    # ------------------------------------------------------------------

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        """Return Level 1 record + Level 2 relationships / exceptions for an LEI.

        ``hit_id`` is an LEI (20-char alphanumeric). When a parent endpoint
        404s we probe the matching reporting-exception endpoint so that
        ``NATURAL_PERSONS`` / ``NO_LEI`` / ``NON_CONSOLIDATING`` cases can
        be surfaced in the BODS output (as anonymousEntity / unknownPerson
        bridging statements) instead of silently vanishing.
        """
        lei = hit_id.strip().upper()
        cache_key = f"{_CACHE_NS}/lei/{lei}"

        # Phase 179: mirror first. When the flag is on and the entity-pages
        # file is a Phase 178 mirror that holds this LEI, the anchor — record,
        # both parents or the exceptions filed in their place, the children
        # page — is served from it and GLEIF is not called at all. A miss
        # (an LEI issued since the mirror's watermark, or a trimmed file)
        # falls through to the live order below, exactly as before, and the
        # adapter cache keeps that live answer for repeat lookups until the
        # next refresh brings the mirror up to date. With the flag off, or a
        # v1 file, nothing here runs and the order is Phase 143's.
        settings = get_settings()
        if settings.gleif_mirror_first:
            bundle = self._mirror_bundle(lei)
            if bundle is not None:
                await self._crossref_topup(lei, bundle)
                # The files fill what the top-up could not, or what a cached
                # record predates; the live record's values always stand.
                _fill_crossrefs_from_files(bundle, lei)
                await self._attach_head_office(lei, bundle)
                validate_raw("gleif", GLEIFBundle, bundle)
                return bundle

        if not self.info.live_available and not self._cache.has(cache_key):
            return {"source_id": self.id, "hit_id": hit_id, "is_stub": True}

        # Phase 144: when a Golden Copy snapshot exists for this LEI, bound the
        # live attempt — a saturated GLEIF budget otherwise makes the user sit
        # out the throttle's full max wait (~15–21s measured on 2026-08-29)
        # before the very same snapshot is served. No snapshot row (or the
        # early fallback disabled) keeps the unbounded live attempt, so
        # deployments without the entity-pages DB behave exactly as before.
        snapshot_after = settings.gleif_snapshot_after_s
        timeout: float | None = (
            snapshot_after
            if snapshot_after > 0 and self._snapshot_available(lei)
            else None
        )
        try:
            (
                record,
                (direct_parent, direct_exception),
                (ultimate_parent, ultimate_exception),
                (direct_children, direct_children_total),
            ) = await asyncio.wait_for(
                _gather_cancelling(
                    self._get(
                        f"/lei-records/{quote(lei)}",
                        cache_key=cache_key,
                        max_age_days=_LEI_RECORD_CACHE_MAX_AGE_DAYS,
                    ),
                    self._parent_or_exception(lei, "direct"),
                    self._parent_or_exception(lei, "ultimate"),
                    self._fetch_direct_children(lei),
                ),
                timeout=timeout,
            )
        except (GleifRateLimitedError, TimeoutError) as exc:
            # Live GLEIF is rate-limiting (or, with a snapshot in hand, simply
            # not answering within the bound) and no cache entry — fresh or
            # stale — could stand in. Last resort before failing the whole
            # lookup: serve the anchor from the entity-pages Golden Copy
            # snapshot, honestly badged as such (Phase 143; bound added in
            # Phase 144).
            bundle = self._snapshot_bundle(lei)
            if bundle is None:
                if isinstance(exc, TimeoutError):  # store row vanished mid-flight
                    raise GleifRateLimitedError(
                        f"live GLEIF fetch for {lei} exceeded "
                        f"{snapshot_after:.0f}s and no snapshot row was found"
                    ) from exc
                raise
            # The Golden Copy carries no mapping-file ids (ocid, spglobal,
            # bic, mic, qcc). The Level 1 record may still be in the cache —
            # often because it was answered in this very gather before a
            # sibling call was refused — and its ids are as good stale as
            # fresh. Without them the lookup dispatches no OpenCorporates,
            # so when they cannot be had the bundle says why and the
            # pipeline records it.
            cached = self._cache.get_payload(cache_key)
            if cached is not None:
                _merge_crossrefs(bundle, cached[0])
            else:
                bundle["crossrefs_available"] = False
                bundle["crossrefs_unavailable_reason"] = (
                    CROSSREFS_TIMEOUT if isinstance(exc, TimeoutError) else CROSSREFS_RATE_LIMITED
                )
            # GLEIF's mapping files answer for every id but S&P's, and for
            # an id a cached record predates (PermID, GEM).
            _fill_crossrefs_from_files(bundle, lei)
            await self._attach_head_office(lei, bundle)
            validate_raw("gleif", GLEIFBundle, bundle)
            return bundle

        bundle = {
            "source_id": self.id,
            "lei": lei,
            "record": record.get("data") or record,
            "direct_parent": (direct_parent or {}).get("data"),
            "ultimate_parent": (ultimate_parent or {}).get("data"),
            "direct_parent_exception": (direct_exception or {}).get("data"),
            "ultimate_parent_exception": (ultimate_exception or {}).get("data"),
            "direct_children": direct_children,
            "direct_children_total": direct_children_total,
        }
        await self._attach_relationship_records(lei, bundle)
        await self._attach_head_office(lei, bundle)
        validate_raw("gleif", GLEIFBundle, bundle)
        return bundle

    # ------------------------------------------------------------------
    # A branch's head office (IS_INTERNATIONAL_BRANCH_OF)
    # ------------------------------------------------------------------

    async def _attach_head_office(self, lei: str, bundle: dict[str, Any]) -> None:
        """Put a branch's head office, and the relationship record naming it,
        on the bundle.

        A GLEIF ``BRANCH`` record files no consolidating parent: it reports
        the legal entity it is part of as an ``IS_INTERNATIONAL_BRANCH_OF``
        relationship, served at ``/head-office-relationship`` (the RR record)
        and ``/head-office`` (the head office's Level 1 record). Until the
        head-office ticket (30 Nov 2026) neither was read, so CHUBB EUROPEAN
        GROUP SE - UK BRANCH showed no parent at all and its jurisdiction
        (FR, its head office's) read unexplained.

        The Golden Copy mirror holds consolidation records only, so the RR
        record is read live (cached a day, like the parent edges) inside the
        Phase 234 discretionary scope; the head office's own record comes
        from the mirror when it holds it, else live. Any refusal or failure
        leaves ``head_office_read: False`` and never fails the anchor. A
        record that is not a branch is left untouched.
        """
        record = bundle.get("record") or {}
        entity = ((record.get("attributes") or record).get("entity")) or {}
        if str(entity.get("category") or "").upper() != "BRANCH":
            return
        bundle["head_office_read"] = False
        try:
            with gleif_discretionary():
                payload = await self._get_optional(
                    f"/lei-records/{quote(lei)}/head-office-relationship",
                    cache_key=f"{_CACHE_NS}/lei/{lei}/head-office-relationship",
                    max_age_days=_RELATIONSHIP_CACHE_MAX_AGE_DAYS,
                )
                rr = (payload or {}).get("data")
                if not isinstance(rr, dict):
                    # A 404: GLEIF holds no head-office relationship for this
                    # branch — an answer, not a failure.
                    bundle["head_office_read"] = payload is not None or self.info.live_available
                    return
                if _rr_start_lei(rr) != lei:
                    return
                head_lei = _rr_end_lei(rr)
                if not head_lei:
                    return
                head = self._mirror_record(head_lei)
                if head is None:
                    head_payload = await self._get_optional(
                        f"/lei-records/{quote(lei)}/head-office",
                        cache_key=f"{_CACHE_NS}/lei/{lei}/head-office",
                        max_age_days=_RELATIONSHIP_CACHE_MAX_AGE_DAYS,
                    )
                    head = (head_payload or {}).get("data")
                    if not isinstance(head, dict) or _record_lei(head) != head_lei:
                        # The relationship names the head office even when its
                        # record cannot be read: keep the LEI, claim nothing else.
                        head = {"id": head_lei, "attributes": {"lei": head_lei}}
        except Exception:  # noqa: BLE001 — enrichment never fails the anchor
            return
        bundle["head_office"] = head
        bundle["head_office_relationship"] = rr
        bundle["head_office_read"] = True

    @staticmethod
    def _mirror_record(lei: str) -> dict[str, Any] | None:
        """``lei``'s Level 1 record from the Golden Copy store, or ``None``."""
        from ..entity_pages import get_store, gleif_record_from_row

        store = get_store()
        if store is None:
            return None
        row = store.get(lei)
        return gleif_record_from_row(row) if row is not None else None

    # ------------------------------------------------------------------
    # Phase 313 — the relationship records behind the Level 2 edges
    # ------------------------------------------------------------------

    async def _attach_relationship_records(
        self, lei: str, bundle: dict[str, Any]
    ) -> None:
        """Put the RR records behind the bundle's parents and children on it.

        ``/{kind}-parent`` and ``/direct-children`` return Level 1 records —
        the other party — and say nothing about the relationship. Its own
        ``registration.lastUpdateDate`` (BODS ``statementDate``: when GLEIF
        last asserted the relationship) and ``RELATIONSHIP_PERIOD`` (the
        interest's ``startDate``/``endDate``) are only on the relationship
        record. Until Phase 313 every Level 2 statement was dated with the
        subject's Level 1 date and carried no period (the dates audit, 9 Oct
        2026: all 107 of Shell plc's relationships read 2026-05-12).

        The Golden Copy mirror is read first — it holds the RR file, and a
        local read costs no GLEIF call. Whatever it lacks is read live, inside
        the Phase 234 discretionary scope: enrichment never spends a slot a
        lookup's anchor needs, and any refusal or failure simply leaves that
        edge on the reporter's own Level 1 date (the mapper's fallback).
        """
        parents = {
            kind: _record_lei(bundle.get(f"{kind}_parent"))
            for kind in ("direct", "ultimate")
        }
        child_leis = [
            c for c in (_record_lei(r) for r in bundle.get("direct_children") or []) if c
        ]
        parent_rrs, child_rrs = _store_relationship_records(lei, parents, child_leis)

        missing_parents = [k for k, p in parents.items() if p and k not in parent_rrs]
        missing_children = [c for c in child_leis if c not in child_rrs]
        if (missing_parents or missing_children) and self.info.live_available:
            with gleif_discretionary():
                for kind in missing_parents:
                    rr = await self._live_parent_relationship(lei, kind)
                    if rr is not None and _rr_end_lei(rr) == parents[kind]:
                        parent_rrs[kind] = rr
                if missing_children:
                    for child, rr in (
                        await self._live_child_relationships(lei, len(child_leis))
                    ).items():
                        if child in missing_children and _rr_end_lei(rr) == lei:
                            child_rrs[child] = rr

        for kind in ("direct", "ultimate"):
            if kind in parent_rrs:
                bundle[f"{kind}_parent_relationship"] = parent_rrs[kind]
        if child_rrs:
            bundle["direct_child_relationships"] = child_rrs

    async def _live_parent_relationship(
        self, lei: str, kind: str
    ) -> dict[str, Any] | None:
        """``/{kind}-parent-relationship``'s RR record, or ``None`` on any miss."""
        try:
            payload = await self._get_optional(
                f"/lei-records/{quote(lei)}/{kind}-parent-relationship",
                cache_key=f"{_CACHE_NS}/lei/{lei}/{kind}-parent-relationship",
                max_age_days=_RELATIONSHIP_CACHE_MAX_AGE_DAYS,
            )
        except Exception:  # noqa: BLE001 — enrichment never fails the anchor
            return None
        data = (payload or {}).get("data")
        return data if isinstance(data, dict) else None

    async def _live_child_relationships(
        self, lei: str, expected: int
    ) -> dict[str, dict[str, Any]]:
        """``{child_lei: RR}`` from ``/direct-child-relationships``, paged as the
        children are and never past the pages the children themselves filled.
        A page that fails ends the walk and keeps what arrived."""
        out: dict[str, dict[str, Any]] = {}
        pages = min(_DIRECT_CHILDREN_PAGE_CAP, max(1, -(-expected // 100)))
        for page in range(1, pages + 1):
            try:
                payload = await self._get_optional(
                    f"/lei-records/{quote(lei)}/direct-child-relationships"
                    f"?page[size]=100&page[number]={page}",
                    cache_key=(
                        f"{_CACHE_NS}/lei/{lei}/direct-child-relationships-p{page}-s100"
                    ),
                    max_age_days=_RELATIONSHIP_CACHE_MAX_AGE_DAYS,
                )
            except Exception:  # noqa: BLE001 — keep the pages that arrived
                break
            data = (payload or {}).get("data") or []
            for rr in data:
                if isinstance(rr, dict) and (child := _rr_start_lei(rr)):
                    out[child] = rr
            last = (((payload or {}).get("meta") or {}).get("pagination") or {}).get("lastPage")
            if not data or not last or page >= int(last):
                break
        return out

    async def fetch_entity(self, lei: str) -> dict[str, Any]:
        """The Level 1 ``entity`` block alone — one request, no relationships.

        For callers that need only what the record says about the entity
        itself (``registeredAs`` / ``registeredAt`` for the dispatch-drift
        check, Phase 162). ``fetch`` costs four to six GLEIF requests per LEI
        because it also walks both parents, their reporting exceptions and
        the children; a sweep of two dozen anchors through it exhausted the
        shared 50/min budget and reported every remaining anchor as drift.
        Same cache key and TTL as the record ``fetch`` reads, so the two never
        disagree about an LEI.
        """
        lei = lei.strip().upper()
        if get_settings().gleif_mirror_first:
            row = self._mirror_row(lei)
            if row is not None:
                from ..entity_pages import gleif_record_from_row

                mirrorstats.record("entity.mirror")
                return (gleif_record_from_row(row).get("attributes") or {}).get("entity") or {}
            mirrorstats.record("entity.miss_live")
        record = await self._get(
            f"/lei-records/{quote(lei)}",
            cache_key=f"{_CACHE_NS}/lei/{lei}",
            max_age_days=_LEI_RECORD_CACHE_MAX_AGE_DAYS,
        )
        data = record.get("data") or record
        attrs = data.get("attributes") or {}
        return attrs.get("entity") or {}

    # ------------------------------------------------------------------
    # Phase 179 — the mirror as the first source, not the last resort
    # ------------------------------------------------------------------

    @staticmethod
    def _mirror_row(lei: str):
        """The store row for ``lei`` when the configured file is a Phase 178
        mirror, else ``None`` — a v1 file is never served first, because its
        rows cannot carry ``registeredAs`` or a reporting exception and a
        lookup served from one would silently lose the registry bridges."""
        from ..entity_pages import get_store

        store = get_store()
        if store is None or not store.is_mirror:
            return None
        return store.get(lei)

    def _mirror_bundle(self, lei: str) -> dict[str, Any] | None:
        """The anchor bundle from the mirror, or ``None`` on a miss (counted)."""
        from ..entity_pages import get_store

        store = get_store()
        if store is None or not store.is_mirror:
            mirrorstats.record("anchor.no_mirror")
            return None
        bundle = self._snapshot_bundle(lei, reason="mirror")
        if bundle is None:
            mirrorstats.record("anchor.miss_live")
            return None
        mirrorstats.record("anchor.mirror")
        # What the live path would have spent: the record, a call per parent
        # kind, plus the exception probe for each kind with no parent, plus
        # the children page. Counted from the bundle, not assumed.
        saved = 2 + sum(
            1 + (0 if bundle.get(f"{kind}_parent") is not None else 1)
            for kind in ("direct", "ultimate")
        )
        mirrorstats.record("anchor.live_calls_saved", saved)
        return bundle

    #: The top-up never dips into the last third of the window: a real
    #: lookup's own calls come first.
    _TOPUP_RESERVE_FRACTION = 3

    #: Level 1 attributes the live API carries that the Golden Copy does not:
    #: the cross-reference ids from GLEIF's mapping programmes. The mapper
    #: publishes them as identifiers and the pipeline dispatches
    #: OpenCorporates on ``ocid`` and corroborates MEIP on ``spglobal``, so a
    #: mirror-served anchor without them would silently lose a source.
    _CROSSREF_ATTRS = CROSSREF_ATTRS

    async def _crossref_topup(self, lei: str, bundle: dict[str, Any]) -> None:
        """One bounded live call on top of a mirror-served anchor, for what
        bulk cannot provide (Phase 179).

        The curated-subject export diff that gates this phase showed the
        mirror alone dropping two to three identifiers per entity statement —
        the OpenCorporates, QCC, S&P, BIC and MIC ids GLEIF inlines from its
        mapping files, which are not in the Golden Copy. So a mirror hit still
        spends **one** live call — the Level 1 record, cached seven days like
        the live path's — and merges those attributes into the mirror record.
        Everything else in the bundle stays the mirror's. The call is skipped
        when live mode is off, when the throttle has no headroom (a real
        lookup's calls come first) or when GLEIF does not answer within the
        snapshot bound; the anchor is then served without the cross-reference
        ids, and ``crossrefs_available`` says so. With
        ``OPENCHECK_GLEIF_LIVE_CONFIRM`` on, the same record is compared with
        the mirror on every path the mapper reads and the result counted — the
        freshness measurement costs nothing extra. Since the mapping-files
        ticket, GLEIF's mapping files fill every id but S&P's when this call
        does not run (``_fill_crossrefs_from_files``).
        """
        bundle["crossrefs_available"] = False
        bundle["crossrefs_unavailable_reason"] = CROSSREFS_RATE_LIMITED
        settings = get_settings()
        if not settings.allow_live:
            # Live mode off is a deployment choice, not a gap in this lookup.
            bundle.pop("crossrefs_unavailable_reason", None)
            mirrorstats.record("anchor.topup_skipped")
            return
        limit = settings.gleif_rate_limit_per_minute
        reserve = max(limit // self._TOPUP_RESERVE_FRACTION, 1) if limit > 0 else 0
        cache_key = f"{_CACHE_NS}/lei/{lei}"
        cached = self._cache.get_payload(cache_key, max_age_days=_LEI_RECORD_CACHE_MAX_AGE_DAYS)
        if cached is None and not get_throttle().has_headroom(reserve):
            mirrorstats.record("anchor.topup_skipped")
            return
        bound = settings.gleif_snapshot_after_s or None
        try:
            payload = await asyncio.wait_for(
                self._get(
                    f"/lei-records/{quote(lei)}",
                    cache_key=cache_key,
                    max_age_days=_LEI_RECORD_CACHE_MAX_AGE_DAYS,
                ),
                timeout=bound,
            )
        except Exception as exc:  # noqa: BLE001 — never fail a mirror-served anchor
            mirrorstats.record("anchor.topup_failed")
            if isinstance(exc, TimeoutError):
                bundle["crossrefs_unavailable_reason"] = CROSSREFS_TIMEOUT
            elif not isinstance(exc, GleifRateLimitedError):
                bundle["crossrefs_unavailable_reason"] = CROSSREFS_UPSTREAM_ERROR
            return
        mirrorstats.record("anchor.topup_cached" if cached is not None else "anchor.topup_live")
        live = _merge_crossrefs(bundle, payload)
        if settings.gleif_live_confirm:
            from ..entity_pages import differing_paths

            diffs = differing_paths(bundle["record"], live)
            if diffs:
                mirrorstats.record("confirm.differs")
                mirrorstats.record_differing_paths(diffs)
            else:
                mirrorstats.record("confirm.same")

    @staticmethod
    def _snapshot_available(lei: str) -> bool:
        """Cheap check: does the entity-pages Golden Copy hold this LEI?

        One indexed primary-key read. Decides whether ``fetch`` may bound the
        live attempt (Phase 144) — with no snapshot to fall back on, cutting
        the live attempt short would only trade a slow answer for none.
        """
        from ..entity_pages import get_store

        store = get_store()
        return store is not None and store.get(lei) is not None

    def _snapshot_bundle(
        self, lei: str, *, reason: str = "fallback", children: bool = True
    ) -> dict[str, Any] | None:
        """Anchor bundle from the entity-pages Golden Copy SQLite, or ``None``.

        ``reason`` names why the store is answering — ``"fallback"`` (Phase
        143: live GLEIF is rate-limiting) or ``"mirror"`` (Phase 179: the
        mirror is the first source) — and is what the provenance detail and
        the bundle's ``snapshot_source`` say. The bundle is built the same way
        either way; only the wording differs, because the reader deserves to
        know whether the snapshot was chosen or forced.

        Phase 143's last line of degradation before a lookup fails outright:
        when live GLEIF is rate-limiting and no cache entry (fresh or stale)
        exists, serve the anchor from the same local snapshot the ``/entity``
        pages are rendered from. It carries what the store holds — since
        Phase 178 that is the full Level 1 record (names, both addresses,
        ``registeredAs``/``registeredAt``, category, legal form, dates),
        direct/ultimate parent records, the reporting exceptions filed in
        their place, and the direct children up to the live path's cap with
        the store's total. On a pre-178 file the detail, exceptions and cross-reference
        ids are simply absent, so the registry bridges and exception chips
        quietly skip for this lookup rather than being guessed at. Provenance
        is recorded as ``snapshot`` with the Golden Copy publish date, so every
        statement mapped from this bundle says what it is.
        """
        from ..entity_pages import get_store, gleif_record_from_row

        store = get_store()
        if store is None:
            return None
        row = store.get(lei)
        if row is None:
            return None

        # Shared with the subsidiary-network snapshot fallback so the two
        # snapshot paths cannot drift in what they claim from a store row.
        _record = gleif_record_from_row

        related = store.get_many([row.direct_parent_lei, row.ultimate_parent_lei])

        def _parent(parent_lei: str | None) -> dict[str, Any] | None:
            if not parent_lei:
                return None
            parent_row = related.get(parent_lei)
            if parent_row is not None:
                return _record(parent_row)
            # The store row names a parent the store itself lacks (trimmed
            # build, or a non-LEI edge) — keep the LEI, claim nothing else.
            return {"id": parent_lei, "attributes": {"lei": parent_lei}}

        # The live path pages /direct-children up to _DIRECT_CHILDREN_PAGE_CAP
        # pages of 100 (Phase 255); the store answers to the same cap. At one
        # page a mirror-served (or rate-limited) group of more than 100 direct
        # children lost the rest from the graph and the export — Shell's 105
        # read as 100 — which mirror-first would have made the everyday case.
        # ``children=False`` (the daily changes file): each child publishes
        # its own parent edge, and a large parent's children query is the
        # slowest read here.
        children_rows, children_total = (
            store.children(lei, limit=_DIRECT_CHILDREN_PAGE_CAP * 100)
            if children
            else ([], 0)
        )

        # Phase 178: the store now holds the REPEX file, so a subject with no
        # parent of a kind can carry the reporting exception it filed — the
        # bridge statements and the Phase 114 chip work exactly as they do
        # live. On a v1 file `exceptions()` is empty and nothing is claimed.
        exceptions = store.exceptions(lei)

        def _exception(kind: str, parent: dict[str, Any] | None) -> dict[str, Any] | None:
            if parent is not None:
                return None
            row_ = exceptions.get(kind)
            return row_.record() if row_ is not None else None

        # Dated to the Golden Copy publish the file reflects — the full
        # timestamp since Phase 178 (three publishes a day), the date on an
        # older file — so the badge says how old the mirror actually is.
        # Phase 314: two clocks — the Golden Copy publish the file reflects
        # (GLEIF's) and when OpenCheck last refreshed the file (ours).
        provenance.record_snapshot(
            retrieved_at=store.retrieved_at(),
            source_as_of=store.watermark(),
            detail=SNAPSHOT_DETAIL[reason],
        )

        direct_parent = _parent(row.direct_parent_lei)
        ultimate_parent = _parent(row.ultimate_parent_lei)
        # Phase 313: the RR records the store holds for these edges — the
        # relationship's own date and period. Local reads only; a snapshot
        # bundle never goes live for them.
        parent_rrs, child_rrs = _store_relationship_records(
            lei,
            {"direct": row.direct_parent_lei, "ultimate": row.ultimate_parent_lei},
            [r.lei for r in children_rows],
        )
        extra: dict[str, Any] = {
            f"{kind}_parent_relationship": rr for kind, rr in parent_rrs.items()
        }
        if child_rrs:
            extra["direct_child_relationships"] = child_rrs
        return {
            "source_id": self.id,
            "lei": lei,
            "record": _record(row),
            "direct_parent": direct_parent,
            "ultimate_parent": ultimate_parent,
            "direct_parent_exception": _exception("direct", direct_parent),
            "ultimate_parent_exception": _exception("ultimate", ultimate_parent),
            "direct_children": [_record(r) for r in children_rows],
            "direct_children_total": children_total,
            **extra,
            # Not schema fields (extra="allow") — let tests and logs tell a
            # snapshot-served anchor from a live one, and a chosen mirror read
            # (Phase 179) from a forced fallback (Phase 143).
            "snapshot_fallback": reason == "fallback",
            "snapshot_source": reason,
        }


    async def _fetch_direct_children(
        self, lei: str
    ) -> tuple[list[dict[str, Any]], int]:
        """Fetch the direct subsidiaries of ``lei``, paging 100 at a time.

        Returns ``(records, total)`` where ``records`` are Level 1 lei-record
        data objects and ``total`` is GLEIF's pagination count. Until Phase
        255 only the first page was read, so a group with more than 100 direct
        children (Shell plc: 105) lost the rest from the lookup graph and the
        MCP export without a word. Pages beyond the first are read up to
        :data:`_DIRECT_CHILDREN_PAGE_CAP`; a page that fails ends the walk and
        keeps what arrived (``total`` still says how many GLEIF holds).

        Returns ``([], 0)`` when:
        * live mode is disabled and the result is not cached
        * GLEIF reports no children for this entity (empty ``data`` or 404)
        """
        records: list[dict[str, Any]] = []
        total = 0
        for page in range(1, _DIRECT_CHILDREN_PAGE_CAP + 1):
            fetch = self._get_optional(
                f"/lei-records/{quote(lei)}/direct-children"
                f"?page[size]=100&page[number]={page}",
                cache_key=f"{_CACHE_NS}/lei/{lei}/direct-children-p{page}-s100",
                max_age_days=_RELATIONSHIP_CACHE_MAX_AGE_DAYS,
            )
            if page == 1:
                # The first page behaves exactly as before Phase 255.
                payload = await fetch
            else:
                try:
                    payload = await fetch
                except Exception:  # noqa: BLE001 — keep the pages that arrived
                    break
            if payload is None:
                break
            data: list[dict[str, Any]] = payload.get("data") or []
            records.extend(data)
            pagination = (payload.get("meta") or {}).get("pagination") or {}
            if page == 1:
                total = int(pagination.get("total", len(data)) or 0)
            last = pagination.get("lastPage")
            if not data or not last or page >= int(last):
                break
        return records, max(total, len(records))

    async def _parent_or_exception(
        self, lei: str, kind: str
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        """Return ``(parent, exception)`` — at most one of the pair is non-None.

        The parent endpoint (``/direct-parent`` or ``/ultimate-parent``) returns
        the parent's L1 record when the accounting-consolidation relationship is
        ACTIVE, and a 404 when the relationship is INACTIVE or has never been
        filed.  The ``_RELATIONSHIP_CACHE_MAX_AGE_DAYS`` TTL ensures that a
        formerly-active relationship that has since become inactive (or been
        removed by GLEIF) will be re-checked on the next lookup rather than
        served from stale cache indefinitely.

        GLEIF exposes the exception reason on a sibling endpoint:
        ``/lei-records/{lei}/{kind}-parent-reporting-exception``.
        """
        parent = await self._get_optional(
            f"/lei-records/{quote(lei)}/{kind}-parent",
            cache_key=f"{_CACHE_NS}/lei/{lei}/{kind}-parent",
            max_age_days=_RELATIONSHIP_CACHE_MAX_AGE_DAYS,
        )
        if parent is not None:
            return parent, None

        exception = await self._get_optional(
            f"/lei-records/{quote(lei)}/{kind}-parent-reporting-exception",
            cache_key=f"{_CACHE_NS}/lei/{lei}/{kind}-parent-exception",
            max_age_days=_RELATIONSHIP_CACHE_MAX_AGE_DAYS,
        )
        return None, exception

    # ------------------------------------------------------------------
    # HTTP with caching
    # ------------------------------------------------------------------

    async def _get(
        self, path: str, *, cache_key: str, max_age_days: float | None = None
    ) -> dict[str, Any]:
        cached = self._cache.get_payload(cache_key, max_age_days=max_age_days)
        if cached is not None:
            return cached[0]

        try:
            async with build_client() as client:
                response = await client.get(f"{_API_BASE}{path}")
                response.raise_for_status()
                payload = response.json()
        except (httpx.HTTPStatusError, GleifRateLimitedError) as exc:
            if (
                isinstance(exc, httpx.HTTPStatusError)
                and exc.response.status_code != 429
            ):
                raise
            # Rate-limited (an observed 429, or the shared budget refusing to
            # send one). A stale cache entry beats no answer: re-read with the
            # TTL waived — the cache layer records the entry's true age as
            # `cached` provenance, so the response never claims freshness it
            # doesn't have.
            stale = self._cache.get_payload(cache_key)
            if stale is not None:
                return stale[0]
            raise GleifRateLimitedError(str(exc)) from exc

        self._cache.put(cache_key, payload)
        return payload

    async def _get_optional(
        self, path: str, *, cache_key: str, max_age_days: float | None = None
    ) -> dict[str, Any] | None:
        """Like ``_get`` but returns ``None`` on 404 (no relationship on file).

        ``max_age_days`` — when set, cached entries older than this many days
        are treated as a miss and re-fetched.  Pass
        ``_RELATIONSHIP_CACHE_MAX_AGE_DAYS`` for parent / children calls so
        that ownership structures that have changed in GLEIF are not served
        from stale cache indefinitely.

        Offline demo behaviour: when ``live_available`` is false and the
        cache has no entry, treat as "no relationship" rather than
        firing a network call. This keeps demo fixtures focused on the
        statements that actually matter.
        """
        cached = self._cache.get_payload(cache_key, max_age_days=max_age_days)
        if cached is not None:
            return cached[0]
        if not self.info.live_available:
            return None

        try:
            async with build_client() as client:
                response = await client.get(f"{_API_BASE}{path}")
                if response.status_code == 404:
                    self._cache.put_absent(cache_key)
                    return None
                response.raise_for_status()
                payload = response.json()
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                self._cache.put_absent(cache_key)
                return None
            if exc.response.status_code == 429:
                stale = self._cache.get_payload(cache_key)
                if stale is not None:
                    return stale[0]
                raise GleifRateLimitedError(str(exc)) from exc
            raise
        except GleifRateLimitedError:
            # Budget refused to send. Same stale-beats-nothing rule as ``_get``.
            stale = self._cache.get_payload(cache_key)
            if stale is not None:
                return stale[0]
            raise

        self._cache.put(cache_key, payload)
        return payload

    # ------------------------------------------------------------------
    # Hit factory
    # ------------------------------------------------------------------

    @staticmethod
    def _entity_hit(item: dict[str, Any]) -> SourceHit:
        attrs = item.get("attributes") or {}
        entity = attrs.get("entity") or {}
        legal_name = (entity.get("legalName") or {}).get("name") or "Unknown entity"
        lei = attrs.get("lei") or item.get("id") or ""
        jurisdiction = entity.get("jurisdiction") or ""
        status = entity.get("status") or ""
        summary_bits = [f"LEI {lei}"]
        if jurisdiction:
            summary_bits.append(jurisdiction)
        if status:
            summary_bits.append(status.lower())
        identifiers: dict[str, str] = {"lei": lei}

        # GLEIF often mirrors a local registry id in registeredAs. We
        # surface that under both a generic key (for reference) and the
        # well-known cross-source bridge key when one applies, so the
        # reconciler can bridge GLEIF ↔ Companies House on the same UK
        # company number.
        registered_as = entity.get("registeredAs")
        registered_at_id = (entity.get("registeredAt") or {}).get("id") or ""
        if registered_as and jurisdiction:
            identifiers[f"registered_as_{jurisdiction.lower()}"] = registered_as
            if jurisdiction.upper() == "GB":
                identifiers["gb_coh"] = registered_as
            # Swiss UID — expose as ``che_uid`` so the reconciler can bridge
            # GLEIF ↔ Zefix on the same CHE number.
            if registered_at_id in _ZEFIX_RA_CODES:
                identifiers["che_uid"] = _zefix_format_uid(registered_as)
            # Dutch KvK number — expose as ``kvk_number`` so the reconciler
            # can bridge GLEIF ↔ KvK on the same registration number.
            if registered_at_id == _KVK_RA_CODE:
                identifiers["kvk_number"] = _normalise_kvk(registered_as)
            # French SIREN — expose as ``siren`` so the reconciler can bridge
            # GLEIF ↔ INPI on the same registration number. Every French
            # authority files it (Sirene RA000189, Infogreffe RA000192, and
            # the RNE RA001129 since GLEIF's RA list v1.9), often
            # grouped in threes ("542 051 180"); see ``sources/inpi.py``.
            if registered_at_id in _INPI_RA_CODES:
                try:
                    identifiers["siren"] = _normalise_siren(registered_as)
                except ValueError:
                    pass
            # Swedish organisation number — expose as ``se_org_number`` so
            # the reconciler can bridge GLEIF ↔ Bolagsverket.
            if registered_at_id == _BV_RA_CODE:
                try:
                    identifiers["se_org_number"] = _normalise_org_number(registered_as)
                except ValueError:
                    pass
            # Norwegian organisation number — expose as ``no_orgnr`` so
            # the reconciler can bridge GLEIF ↔ Brreg.
            if registered_at_id == _BRREG_RA_CODE:
                identifiers["no_orgnr"] = _normalise_orgnr(registered_as)
            # Irish company registration number — expose as ``ie_crn`` so
            # the reconciler can bridge GLEIF ↔ CRO.
            if registered_at_id == _CRO_RA_CODE:
                identifiers["ie_crn"] = _normalise_crn(registered_as)
            # Maltese registration number — expose as ``mt_crn`` so the
            # reconciler can bridge GLEIF ↔ Malta Business Registry.
            if registered_at_id == _MT_RA_CODE:
                identifiers["mt_crn"] = _normalise_mt_crn(registered_as)
            # Hong Kong Business Registration Number — expose as ``hk_brn``
            # so the reconciler can bridge GLEIF ↔ Companies Registry. Both
            # HK authorities (RA000388 / RA000389) file the BRN here.
            if registered_at_id in _HK_RA_CODES:
                try:
                    identifiers["hk_brn"] = _normalise_hk_brn(registered_as)
                except ValueError:
                    pass
            # Moldovan IDNO — expose as ``md_idno`` so the reconciler can bridge
            # GLEIF ↔ the State Register. All three Moldovan authorities
            # (RA000451 / RA000950 / RA000951) file the IDNO here; one that
            # fails the check digit is not an IDNO and offers no bridge.
            if registered_at_id in _MD_RA_CODES:
                try:
                    identifiers["md_idno"] = _normalise_md_idno(registered_as)
                except ValueError:
                    pass
            # Serbian matični broj — expose as ``rs_mb`` so the reconciler can
            # bridge GLEIF ↔ APR. RA000517 files the 8-digit number.
            if registered_at_id in _RS_RA_CODES:
                try:
                    identifiers["rs_mb"] = _normalise_rs_mb(registered_as)
                except ValueError:
                    pass
            # Singapore UEN — expose as ``sg_uen`` so the reconciler can bridge
            # GLEIF ↔ ACRA. A VCC sub-fund registration is not a UEN ACRA
            # publishes, so the normaliser rejects it and no bridge is offered.
            if registered_at_id == _ACRA_RA_CODE:
                try:
                    identifiers["sg_uen"] = _normalise_uen(registered_as)
                except ValueError:
                    pass
            # Washington DC Corporations Division file number — expose as
            # ``us_dc_file_number`` so the reconciler can bridge GLEIF ↔ DLCP.
            # RA000601 files it verbatim, in any of the register's shapes; the
            # normaliser only rejects a string that cannot be a file number.
            if registered_at_id == _DLCP_RA_CODE:
                try:
                    identifiers["us_dc_file_number"] = _normalise_dc_file_number(
                        registered_as
                    )
                except ValueError:
                    pass
            # New York DOS ID — expose as ``us_ny_dos_id`` so the reconciler
            # can bridge GLEIF ↔ the Department of State. RA000628 files the
            # bare, unpadded ID, including for foreign companies authorised in
            # New York, so this keys on the RA code and never the jurisdiction.
            if registered_at_id == _NY_DOS_RA_CODE:
                try:
                    identifiers["us_ny_dos_id"] = _normalise_ny_dos_id(registered_as)
                except ValueError:
                    pass
            # Connecticut business ID — expose as ``us_ct_business_id`` so the
            # reconciler can bridge GLEIF ↔ the Secretary of the State.
            # RA000600 files it zero-padded to seven digits, for foreign
            # businesses registered in Connecticut too: keyed on the RA code.
            if registered_at_id == _CT_SOTS_RA_CODE:
                try:
                    identifiers["us_ct_business_id"] = _normalise_ct_business_id(registered_as)
                except ValueError:
                    pass
            # Pennsylvania filing number — expose as ``us_pa_filing_number``
            # so the reconciler can bridge GLEIF ↔ the Department of State;
            # keyed on the RA code, never the jurisdiction (the NY rule).
            if registered_at_id == _PA_DOS_RA_CODE:
                try:
                    identifiers["us_pa_filing_number"] = _normalise_pa_filing_number(registered_as)
                except ValueError:
                    pass
            # Colombian NIT — expose as ``co_nit`` so the reconciler can bridge
            # GLEIF ↔ RUES. Only a NIT whose check digit agrees: the same
            # authorities file chamber matrícula numbers too, and those are
            # not NITs (the Colombia RUES ticket).
            if registered_at_id in _CO_RA_CODES:
                nit = _colombian_nit(registered_as)
                if nit:
                    identifiers["co_nit"] = nit
            # Mongolian register number (7 digits) or state registration
            # number (10) — ``mn_reg`` / ``mn_state_reg``, so the reconciler
            # can bridge GLEIF ↔ the state register (the Mongolia wiring).
            if registered_at_id in _MN_RA_CODES:
                try:
                    mn_number = _normalise_mn_number(registered_as)
                except ValueError:
                    mn_number = ""
                if len(mn_number) == 7:
                    identifiers["mn_reg"] = mn_number
                elif len(mn_number) == 10:
                    identifiers["mn_state_reg"] = mn_number
            # Brazilian CNPJ — expose as ``br_cnpj`` so the reconciler can
            # bridge GLEIF ↔ Receita Federal CNPJ register.
            if registered_at_id == _BR_RA_CODE:
                identifiers["br_cnpj"] = _normalise_cnpj(registered_as)
            # Finnish Business ID (Y-tunnus) — expose as ``fi_ytunnus`` so
            # the reconciler can bridge GLEIF ↔ PRH.
            if registered_at_id == _PRH_RA_CODE:
                identifiers["fi_ytunnus"] = _normalise_ytunnus(registered_as)
            # Latvian registration number — expose as ``lv_regcode`` so
            # the reconciler can bridge GLEIF ↔ UR Latvia.
            if registered_at_id == _LV_RA_CODE:
                identifiers["lv_regcode"] = _normalise_lv_regcode(registered_as)
            # Lithuanian entity code — expose as ``lt_code`` so the
            # reconciler can bridge GLEIF ↔ JAR Lithuania.
            if registered_at_id == _LT_RA_CODE:
                identifiers["lt_code"] = _normalise_lt_code(registered_as)
            # Czech IČO — expose as ``cz_ico`` so the reconciler can
            # bridge GLEIF ↔ ARES.
            if registered_at_id in _CZ_RA_CODES:
                identifiers["cz_ico"] = _normalise_ico(registered_as)
            # Polish KRS number — expose as ``pl_krs`` so the reconciler
            # can bridge GLEIF ↔ KRS Poland.
            if registered_at_id == _PL_KRS_RA_CODE:
                identifiers["pl_krs"] = _normalise_krs(registered_as)
            # Austrian Firmenbuchnummer — expose as ``at_fn`` so the reconciler
            # can bridge GLEIF ↔ Firmenbuch.
            if registered_at_id == _AT_FB_RA_CODE:
                identifiers["at_fn"] = _normalise_fn(registered_as)
            # Slovak IČO — expose as ``sk_ico`` so the reconciler can bridge
            # GLEIF ↔ RPO Slovakia.
            if registered_at_id == _SK_RPO_RA_CODE:
                identifiers["sk_ico"] = _normalise_sk_ico(registered_as)
            # Belgian enterprise number — expose as ``be_enterprise_number`` so
            # the reconciler can bridge GLEIF ↔ BCE/KBO.
            if registered_at_id == _BCE_RA_CODE:
                identifiers["be_enterprise_number"] = _normalise_enterprise_number(registered_as)
            # Canadian federal corporation number — expose as ``ca_corp_id`` so
            # the reconciler can bridge GLEIF ↔ Corporations Canada.
            # A Business Number filing (``123456789RC0001``) is not a
            # corporation number; the register's own hit asserts the one it
            # resolves to.
            if registered_at_id == _CA_CORP_RA_CODE and not _is_bn_filing(registered_as):
                identifiers["ca_corp_id"] = _normalise_corp_id(registered_as)
            # Danish CVR number — expose as ``dk_cvr`` so the reconciler can
            # bridge GLEIF ↔ CVR Denmark.
            if registered_at_id == _DK_CVR_RA_CODE:
                identifiers["dk_cvr"] = _normalise_cvr(registered_as)

        return SourceHit(
            source_id="gleif",
            hit_id=lei,
            kind=SearchKind.ENTITY,
            name=legal_name,
            summary=" · ".join(summary_bits),
            identifiers=identifiers,
            raw=item,
            is_stub=False,
        )

    # ------------------------------------------------------------------
    # Reverse lookup: local registry ID → LEI
    # ------------------------------------------------------------------

    async def search_by_local_id(
        self,
        local_id: str,
        ra_code: str = "",
    ) -> list[SourceHit]:
        """Find LEI records by a local registry identifier.

        The GLEIF API exposes three fields that may carry local IDs:

        * ``entity.registeredAs`` — the primary local registry number,
          e.g. the UK Companies House number or German Handelsregister number.
        * ``registration.validatedAs`` — the identifier used by the
          Validation Agent when validating the LEI application.
        * ``registration.otherValidationAuthorities.validatedAs`` — same
          as above but for additional validation authorities (can be null
          or occur multiple times on the same LEI record).

        All three are queried in sequence; hits are deduplicated by LEI.

        ``ra_code`` should be the GLEIF Registration Authority code for the
        issuing registry (e.g. ``"RA000585"`` for Companies House England &
        Wales).  Including it avoids false positives when multiple registries
        share the same local number format.  Pass ``""`` to skip the filter.

        **France** (Phase 205): a SIREN scoped to any French authority is
        searched under all of them (``RA000189`` Sirene, ``RA000192``
        Infogreffe and, since Phase 265, ``RA001129`` the RNE file the same
        number) and in both spellings GLEIF stores it
        (``542051180`` and ``542 051 180``) — the ``registeredAs`` filter is an
        exact string match. GLEIF reads a comma in a filter value as OR, so
        this is still one request per field: before it, ``country=FR`` could
        not find TotalEnergies SE by its SIREN at all. The same widening
        covers Belgium (RA000025, dotted ``0202.239.951`` beside the ten
        digits) and Cyprus (RA000161, Greek ``ΗΕ 449149`` beside the Latin
        and bare spellings) — found by the post-deploy tests of 30 Oct 2026.
        :func:`local_id_query` holds every country's spellings.

        Returns an empty list when live mode is disabled.
        """
        if not self.info.live_available:
            return []

        seen_leis: set[str] = set()
        hits: list[SourceHit] = []

        values, ra_codes = local_id_query(local_id, ra_code)
        value_param = ",".join(quote(v, safe="") for v in values)

        for field in _LOCAL_ID_FILTER_FIELDS:
            params = f"page[size]=5&{field}={value_param}"
            if ra_codes:
                params += "&filter[entity.registeredAt]=" + ",".join(
                    quote(c, safe="") for c in ra_codes
                )
            cache_key = f"{_CACHE_NS}/by-local-id/{_slug(params)}"

            try:
                payload = await self._get(f"/lei-records?{params}", cache_key=cache_key)
                for item in payload.get("data") or []:
                    attrs = item.get("attributes") or {}
                    lei = attrs.get("lei") or item.get("id") or ""
                    if lei and lei not in seen_leis:
                        seen_leis.add(lei)
                        hits.append(self._entity_hit(item))
            except Exception as exc:  # noqa: BLE001
                # Recorded, so that a caller never reads a refusal as "no
                # LEI is filed with this number" (/resolve-national-id).
                limited = isinstance(exc, GleifRateLimitedError)
                degradation.record(
                    self.id,
                    "GLEIF did not answer a reverse lookup by register number.",
                    reason=(
                        degradation.REASON_RATE_LIMITED
                        if limited
                        else degradation.REASON_UPSTREAM_ERROR
                    ),
                )

        return hits

    # ------------------------------------------------------------------
    # Stub path
    # ------------------------------------------------------------------

    def _stub_search(self, query: str) -> list[SourceHit]:
        return [
            SourceHit(
                source_id=self.id,
                hit_id="STUB000000000000LEI0",
                kind=SearchKind.ENTITY,
                name=f"{query} (stub)",
                summary="Stub LEI record — set OPENCHECK_ALLOW_LIVE=true to query live.",
                identifiers={"lei": "STUB000000000000LEI0"},
                raw={"lei": "STUB000000000000LEI0", "legalName": f"{query} (stub)"},
            )
        ]
