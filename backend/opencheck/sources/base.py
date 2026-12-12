"""Base protocol and shared types for source adapters.

Every source adapter in OpenCheck implements the same small surface:

* ``info`` — static metadata (id, name, license, attribution, supported kinds)
* ``search(query, kind)`` — returns a list of ``SourceHit`` for a user query
* ``fetch(hit_id)`` — returns full record detail for a single hit

In Phase 0, every adapter returns stub data — no network calls. Each
adapter's stub response is deterministic so frontend and tests can rely
on it. As phases progress, adapters gain live code paths gated on the
``allow_live`` setting.

Every live response will eventually be mapped into BODS v0.4 statements
by the mapper in ``opencheck.bods``. Adapters themselves don't emit BODS
directly — they return a neutral ``SourceHit`` shape plus raw payload,
and the mapper is responsible for the translation.
"""

from __future__ import annotations

import asyncio
import functools
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, ClassVar, Literal

from pydantic import BaseModel, Field, field_serializer

from ..bo_access import BoAccessNotice
from .documents import RegisterDocument

# Source ids whose **raw** source payload must not be redistributed via
# OpenCheck (licence terms permit derived/BODS output but not bulk re-publication
# of the raw records). Populated from the registry at import time (see
# sources/__init__.py) so the SourceHit serializer below can redact them.
RAW_SUPPRESSED_SOURCE_IDS: frozenset[str] = frozenset()


def raw_redaction_notice(source_id: str) -> dict[str, str]:
    """Placeholder returned in place of a suppressed source's raw payload."""
    return {
        "_redacted": (
            "Raw source data is not redistributed via OpenCheck for licensing "
            "reasons. The mapped BODS statements are still provided; obtain the "
            "raw record from the original source."
        ),
        "source_id": source_id,
    }


@dataclass(frozen=True)
class LookupDeriver:
    """How to derive a local identifier from the GLEIF LEI anchor record.

    When the anchor record's ``registeredAt.id`` is one of ``ra_codes``,
    the lookup pipeline stores ``normalise(registeredAs)`` under
    ``derived_key`` and dispatches the declaring adapter. ``normalise``
    may raise ValueError for malformed local IDs — the adapter is then
    skipped for that lookup.
    """

    ra_codes: frozenset[str]
    derived_key: str
    normalise: Callable[[str], str]


@dataclass(frozen=True)
class RegistrationKey:
    """A company's register number as the lookup knows it, for a provider
    that answers for many countries (Step 4 of the "OpenCheck Out" ticket).

    A national adapter declares the one RA code it reads (``lookup_derivers``).
    A provider such as Kyckr takes a country and a number for any country, so
    it declares ``lookup_by_registration`` instead and receives this: the
    anchor's country and subdivision, the RA code and the number GLEIF filed,
    and every key the lookup derived (``gb_coh``, ``no_orgnr``…, normalised by
    OpenCheck's own adapters). ``local_id`` is what ``fetch`` is called with,
    and what a later re-fetch (``/deepen``) passes back on its own.
    """

    country: str
    number: str
    subdivision: str = ""
    ra_code: str = ""
    lei: str = ""
    legal_name: str = ""
    derived: tuple[tuple[str, str], ...] = ()

    @property
    def local_id(self) -> str:
        """``<country>:<number>``, the one string ``fetch`` must accept."""
        return f"{self.country}:{self.number}"

    def derived_value(self, key: str) -> str | None:
        """One derived key (``gb_coh``), or None when the lookup has none."""
        return dict(self.derived).get(key)


def parse_registration_local_id(local_id: str) -> tuple[str, str]:
    """``("GB", "00102498")`` from ``"GB:00102498"``; ValueError otherwise."""
    country, sep, number = (local_id or "").partition(":")
    country, number = country.strip().upper(), number.strip()
    if not sep or len(country) != 2 or not country.isalpha() or not number:
        raise ValueError(f"not a <country>:<number> id: {local_id!r}")
    return country, number


class SearchKind(str, Enum):
    """What a user is searching for."""

    ENTITY = "entity"
    PERSON = "person"


class SourceInfo(BaseModel):
    """Static metadata about a source — surfaced on the /sources endpoint."""

    id: str = Field(description="Stable adapter identifier, e.g. 'companies_house'.")
    name: str = Field(description="Human-readable source name.")
    homepage: str = Field(description="Canonical source homepage URL.")
    description: str = Field(
        default="",
        description=(
            "Short user-facing one-liner describing what the source is. "
            "Distinct from ``attribution``, which is the credit line."
        ),
    )
    license: str = Field(description="Short license identifier (e.g. 'OGL-3.0', 'CC0', 'CC-BY-NC-4.0').")
    attribution: str = Field(description="Attribution string to display alongside data.")
    supports: list[SearchKind] = Field(
        description="Which search kinds this adapter supports (entity / person / both)."
    )
    requires_api_key: bool = Field(
        description="Whether live mode needs an API key configured."
    )
    live_available: bool = Field(
        description="Whether live mode is available right now (key present AND allow_live=true)."
    )
    category: Literal["cdd", "esg"] = Field(
        default="cdd",
        description=(
            "Broad purpose category. 'cdd' = customer due diligence / compliance; "
            "'esg' = environmental, social and governance data."
        ),
    )
    is_national_register: bool = Field(
        default=False,
        description=(
            "True when this source is an official national company or beneficial "
            "ownership register (e.g. Companies House, Bolagsverket). False for "
            "aggregators, cross-border databases, and ESG sources."
        ),
    )
    country: str | None = Field(
        default=None,
        description=(
            "ISO 3166-1 alpha-2 country code for national registers (e.g. 'FR', "
            "'DK'). Used to join per-country notices such as the EU beneficial "
            "ownership access status. None for cross-border / global sources."
        ),
    )
    bo_access: "BoAccessNotice | None" = Field(
        default=None,
        description=(
            "Computed EU/EEA beneficial ownership access notice for this "
            "register's country, or None. Populated by the /sources endpoint; "
            "adapters do not set it (see opencheck.bo_access)."
        ),
    )
    derived_from: list[str] = Field(
        default_factory=list,
        description=(
            "Source ids this source republishes (e.g. OpenCorporates mirrors the "
            "national registers). Agreement between a source and one it derives "
            "from is one observation, not corroboration. Empty for original "
            "data. Populated by the /sources endpoint from the adapter's "
            "declaration (see opencheck.sources.lineage)."
        ),
    )


class SourceHit(BaseModel):
    """A single search result from a source.

    Adapters populate the neutral fields below. The BODS mapper (Phase 1+)
    consumes ``raw`` plus the adapter's knowledge of its own schema to
    produce BODS v0.4 statements.
    """

    source_id: str = Field(description="Adapter id (matches SourceInfo.id).")
    hit_id: str = Field(description="Adapter-local identifier for this hit.")
    kind: SearchKind = Field(description="Entity or person.")
    name: str = Field(description="Primary display name.")
    summary: str = Field(description="Short human-readable line used in chat.")
    finding: str | None = Field(
        default=None,
        description=(
            "One plain-English SENTENCE saying what this source actually said "
            "about the subject — 'Active since 12 March 1998, 6 officers on "
            "file.' Deliberately distinct from ``summary``, which is an "
            "identifier fragment ('GB · registered entity', 'SG-UEN 12345 · "
            "live') consumed by search-result rows, the share card and "
            "``og_image.py``; ``summary`` must not be repurposed, a dozen call "
            "sites depend on its current shape. Optional: a source with no "
            "template leaves this None and its ``summary`` renders as before. "
            "Templates live in ``opencheck.findings``, which carries the rules "
            "they follow."
        ),
    )
    identifiers: dict[str, str] = Field(
        default_factory=dict,
        description="Cross-source identifiers (e.g. {'lei': '...', 'gb_coh': '...', 'wikidata_qid': '...'}).",
    )
    raw: dict[str, Any] = Field(
        default_factory=dict,
        description="Raw payload (stub-shaped in Phase 0).",
    )
    is_stub: bool = Field(
        default=True,
        description="True when this hit is a placeholder: no live source was contacted.",
    )
    liveness: str = Field(
        default="stub",
        description=(
            "How current this payload is: 'live' (fetched now), 'cached' "
            "(OpenCheck response cache), 'snapshot' (bulk dataset), 'curated' "
            "(committed fixture) or 'stub' (placeholder). Defaults to 'stub' "
            "so a source that declares nothing under-claims rather than "
            "over-claims."
        ),
    )
    retrieved_at: datetime | None = Field(
        default=None,
        description=(
            "When OpenCheck actually obtained this payload from the source, or "
            "None when nothing was fetched (stub and curated data). Feeds BODS "
            "``source.retrievedAt``, which the dates guidance requires a "
            "republisher to state."
        ),
    )

    documents: list[RegisterDocument] = Field(
        default_factory=list,
        description=(
            "Links to the register's own documents about the subject (filed "
            "accounts, a gazette's act, a filing), newest first, at most "
            "ten. Built from what the adapter already read; OpenCheck never "
            "fetches or stores them. Empty for a source that links none. See "
            "``opencheck.sources.documents``."
        ),
    )
    documents_total: int = Field(
        default=0,
        description=(
            "How many documents the source listed before the cut to ten, so "
            "a shortened list says so."
        ),
    )

    @field_serializer("retrieved_at")
    def _serialize_retrieved_at(
        self, value: datetime | None, _info: Any
    ) -> str | None:
        if value is None:
            return None
        moment = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return (
            moment.astimezone(timezone.utc)
            .replace(microsecond=0)
            .isoformat()
            .replace("+00:00", "Z")
        )

    @field_serializer("raw")
    def _redact_raw(self, raw: dict[str, Any], _info: Any) -> dict[str, Any]:
        """Redact the raw payload on serialization for sources whose licence
        does not permit raw re-publication (e.g. OpenCorporates). The derived
        BODS output is unaffected — only the verbatim source record is withheld.
        This runs for every ``model_dump`` / ``model_dump_json``, so it covers
        search, lookup, lookup-source, the export manifest and SSE alike."""
        if self.source_id in RAW_SUPPRESSED_SOURCE_IDS:
            return raw_redaction_notice(self.source_id)
        return raw


def index_search(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Run a synchronous search method in a worker thread.

    A search that reads a local SQLite index (or does any other blocking
    work) must never run on the event loop: ``/search`` starts every
    adapter's search together, and each runs to its first ``await`` before
    the loop can do anything else, so the blocking parts of thirty index
    searches were added end to end — 2 s on a warm disk, 17 s on a cold
    one, with no source able to answer before they finished (the
    "Find companies with no LEI by name" ticket, 1 Dec 2026).

    Decorate a plain ``def search(self, query, kind)`` (or
    ``search_filtered``) and it becomes the ``async`` method the base class
    declares, run with :func:`asyncio.to_thread`. The context is copied, so
    ``provenance.record_snapshot`` reaches the caller's recorder. Shared
    index connections are per thread (``index_conn.PerThreadConnections``).
    ``tests/test_search_off_loop.py`` fails on an ``async def search`` that
    touches an index directly.
    """

    @functools.wraps(fn)
    async def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        return await run_index_read(fn, self, *args, **kwargs)

    return wrapper


async def run_index_read(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """``fn(*args, **kwargs)`` in a worker thread, with index connections of
    its own that are closed when it returns (``index_conn``): one SQLite
    connection used by two threads at once returns wrong rows."""
    from .index_conn import ephemeral_connections

    def call() -> Any:
        with ephemeral_connections():
            return fn(*args, **kwargs)

    return await asyncio.to_thread(call)


class SourceAdapter(ABC):
    """Abstract base class for all source adapters."""

    #: Subclasses set this. Must be unique across the registry.
    id: str

    #: Whether this source's **raw** payload may be redistributed via OpenCheck.
    #: When False, the raw record is redacted from all API responses and exports
    #: (the derived BODS output is still served). Used where a licence permits
    #: derived works but not bulk re-publication of the raw data (OpenCorporates).
    republish_raw: ClassVar[bool] = True

    #: A provider's own data, licensed to its customers and not for passing
    #: on (Step 5 of the "OpenCheck Out" ticket). Shown on the instance's
    #: pages, ``/lookup`` and MCP answers, and kept out of every export,
    #: saved report and AI summary unless ``OPENCHECK_SHARE_PROPRIETARY``
    #: names it (``opencheck.proprietary``). The licence matrix reads it as
    #: "Proprietary" whatever ``info.license`` says.
    proprietary: ClassVar[bool] = False

    #: Asked only when a reader presses Fetch on its card, never during a
    #: lookup (Step 6 of the "OpenCheck Out" ticket, ``opencheck.paid_sources``):
    #: for a paid API, so a check spends nothing nobody looked at.
    #: ``OPENCHECK_ON_DEMAND`` can name more sources.
    on_demand: ClassVar[bool] = False

    #: At most this many calls to the paid API per UTC day or month —
    #: ``"500/day"`` or ``"10000/month"`` — counted by
    #: ``paid_sources.charge()``, which the adapter calls before each request.
    #: ``OPENCHECK_CALL_BUDGETS`` overrides it. ``None``: counted, never capped.
    call_budget: ClassVar[str | None] = None

    # --- LEI-anchored lookup wiring (self-describing adapters) ------------
    # National-register adapters declare how the lookup pipeline reaches
    # them; the pipeline builds its dispatch tables from the registry, so
    # there is nothing to wire by hand in routers/lookup.py.

    #: RA-code rules that derive this adapter's local identifier from the
    #: GLEIF anchor record. Empty → not derived from RA codes.
    lookup_derivers: ClassVar[tuple[LookupDeriver, ...]] = ()

    #: Derived-identifier keys that trigger dispatch of this adapter, in
    #: priority order (first present key wins). Defaults to the keys of
    #: ``lookup_derivers``; override when the adapter dispatches on a key
    #: derived elsewhere (e.g. rpvs_slovakia reuses rpo's ``sk_ico``, and
    #: companies_house uses the GB jurisdiction special case).
    lookup_dispatch_keys: ClassVar[tuple[str, ...]] = ()

    #: Whether ``fetch()`` should receive ``legal_name=`` from the anchor.
    lookup_pass_legal_name: ClassVar[bool] = False

    #: A provider that answers for many countries on a country and a register
    #: number (Step 4 of the "OpenCheck Out" ticket). The lookup calls
    #: ``fetch(key.local_id, registration=key)`` with a ``RegistrationKey``
    #: for every anchor whose GLEIF record files a register number, in any
    #: country — or only those in ``registration_countries`` when it is set.
    #: A re-fetch (``/deepen``) calls ``fetch(local_id)`` alone, so ``fetch``
    #: must read ``<country>:<number>`` without the key.
    lookup_by_registration: ClassVar[bool] = False

    #: ISO 3166-1 alpha-2 countries a ``lookup_by_registration`` provider
    #: covers. Empty means every country.
    registration_countries: ClassVar[frozenset[str]] = frozenset()

    #: Whether ``fetch()`` keeps a ``legal_name`` it is given for later calls
    #: (KvK, whose open data carries no name). Such a ``fetch`` takes
    #: ``remember_name=``; ``/deepen`` passes ``False``, so a name a caller
    #: supplies there is used for that response only and never shown to the
    #: next reader (Phase 326).
    remembers_legal_name: ClassVar[bool] = False

    #: Sources this adapter *republishes* — adapter ids, or the
    #: ``lineage.NATIONAL_REGISTERS`` marker for "every national register".
    #: An aggregator that mirrors Companies House agreeing with Companies
    #: House is one observation, not two; ``opencheck.sources.lineage``
    #: reads this to discount such agreement wherever the UI counts
    #: corroborating sources. Empty (the default) means original data, so an
    #: adapter that declares nothing under-claims rather than over-claims.
    derived_from: ClassVar[frozenset[str]] = frozenset()

    # --- Which fields this source supplies (the field-sources ticket) ------
    # Read by ``opencheck.field_sources`` to build the per-country table of
    # which source supplies which field. Checked against what the mapper
    # actually draws across the test suite (``test_field_sources.py``), so a
    # declaration cannot drift from the mapper.

    #: Fields of ``field_sources.FIELDS`` this source's mapper draws, except
    #: ``history`` (read from the timeline emitters).
    supplies: ClassVar[frozenset[str]] = frozenset()

    #: Countries (ISO 3166-1 alpha-2) a source that is not the national
    #: register is placed under, e.g. SEC EDGAR under ``US`` (decision D3).
    countries: ClassVar[frozenset[str]] = frozenset()

    #: The ISO 3166-2 subdivision a state register covers (``US-NY``),
    #: decision D7. ``SourceInfo.country`` stays the country.
    subdivision: ClassVar[str | None] = None

    #: True for a source that supplies its fields in every jurisdiction
    #: (GLEIF, OpenCorporates, OpenAleph, Wikidata, MEIP), listed once as
    #: the table's "every country" block (decision D4).
    everywhere: ClassVar[bool] = False

    #: Wall-clock budget (seconds) for this adapter inside one lookup. The
    #: pipeline cancels the fetch and emits a source_error when exceeded, so
    #: one hung source can never stall the whole lookup. Slow-by-design
    #: adapters (Datafordeler CVR, the OpenAleph strategy cascade) override.
    lookup_timeout_s: ClassVar[float] = 30.0

    #: Wall-clock budget (seconds) for this adapter's name search in
    #: ``/search``, ``/stream`` and the MCP ``opencheck_search``. A search
    #: past it is cancelled and reported as a timeout, so one slow register
    #: (ΓΕΜΗ answered after 35 s on 1 Dec 2026) no longer holds the whole
    #: answer. Index searches answer in milliseconds.
    search_timeout_s: ClassVar[float] = 10.0

    @classmethod
    def lookup_keys(cls) -> tuple[str, ...]:
        """Dispatch keys for the lookup pipeline (explicit or derived)."""
        return cls.lookup_dispatch_keys or tuple(
            d.derived_key for d in cls.lookup_derivers
        )

    @property
    @abstractmethod
    def info(self) -> SourceInfo:
        """Static metadata about this source."""

    @abstractmethod
    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        """Search this source for a query of the given kind."""

    #: The search filters this adapter applies itself (names from
    #: ``opencheck.search_filters.ENTITY_FILTERS`` / ``PERSON_FILTERS``). A
    #: search with an active filter the adapter does not name leaves the
    #: adapter out and says so (``search_filters.filter_plan``); a national
    #: register also answers a jurisdiction filter it covers by its country.
    search_filters: ClassVar[frozenset[str]] = frozenset()

    async def search_filtered(
        self, query: str, kind: SearchKind, filters: Any
    ) -> list[SourceHit]:
        """Search with filters. Only called with filters this adapter names in
        ``search_filters``; the default is the plain search, for an adapter
        whose plan is "run plain" (a register covering the jurisdiction)."""
        return await self.search(query, kind)

    @abstractmethod
    async def fetch(self, hit_id: str) -> dict[str, Any]:
        """Fetch full record detail for a previously-returned hit."""
