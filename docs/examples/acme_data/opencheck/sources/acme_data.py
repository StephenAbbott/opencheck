"""Acme Company Data adapter.

Written by ``scripts/new_source.py``. Every line below works as it stands
against the example API the scaffold assumes; replace the three marked parts
with your own API and keep the rest. ``docs/adding-a-source.md`` walks through
each part.

The example API (replace it with yours):

* ``GET https://api.example.com/v1/companies?lei=<value>`` → ``{"data": [company]}``,
  an empty list when there is no record;
* ``GET https://api.example.com/v1/companies?q=<name>&limit=10`` → ``{"data": [company, …]}``;
* the key goes in the ``Authorization: Bearer`` header, never the URL.

A ``company`` is ``{"id", "name", "lei", "country", "registration_number",
"status", "incorporation_date", "dissolution_date", "address", "updated_at",
"shareholders": [...]}``; ``schemas/acme_data.py`` names the fields the mapper
reads.

How the lookup reaches this source: every lookup calls ``fetch`` with its LEI.
"""

from __future__ import annotations

import hashlib
import logging
from typing import Any

import httpx

from .. import degradation, paid_sources
from ..cache import Cache
from ..findings import clauses_to_sentence, human_date
from ..config import get_settings
from ..http import build_client
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.acme_data import AcmeDataBundle

_LOG = logging.getLogger(__name__)

# --- 1. Your API ------------------------------------------------------------

#: Where your API lives.
API_BASE = "https://api.example.com/v1"

#: The query parameter that takes the lookup key (``lei``, or a register
#: number with ``country``).
_LOOKUP_PARAM = "lei"

#: The country a register number belongs to, for a source keyed on one
#: country's numbers. Empty for an LEI-keyed source.
_LOOKUP_COUNTRY = ""

#: Cache namespace. Answers are kept a day; a failure is never kept.
_CACHE_NS = "acme_data"
_CACHE_MAX_AGE_DAYS = 1.0

#: Said when the API did not answer. Names the source, never the company:
#: ``degradation.record`` details are shown to every reader and counted.
_FETCH_FAILED_DETAIL = (
    "Acme Company Data did not answer, so the company's record was not read."
)

#: Said when no key is set, so the lookup reports "not configured" rather
#: than "answered with no record".
_NOT_CONFIGURED_DETAIL = (
    "Acme Company Data: no API key is configured (ACME_DATA_API_KEY), so the company's "
    "record was not read."
)


def normalise_number(value: str) -> str:
    """The lookup key as your API wants it. Raise ``ValueError`` for a value
    that cannot be one: the lookup then skips this source instead of asking."""
    cleaned = "".join(str(value).split()).upper()
    if not cleaned:
        raise ValueError("empty identifier")
    return cleaned


def _slug(text: str) -> str:
    return hashlib.sha256(text.lower().strip().encode("utf-8")).hexdigest()[:16]


class AcmeDataAdapter(SourceAdapter):
    """Acme Company Data."""

    id = "acme_data"

    #: Fields of ``field_sources.FIELDS`` the mapper draws. Checked against
    #: what the mapper actually emits across the test suite.
    supplies = frozenset({"identity", "status", "shareholders"})

    # --- 2. How a lookup reaches you ------------------------------------
    #: Every lookup carries its LEI under ``lei``, so this source is
    #: asked on every lookup, with the LEI as ``hit_id``.
    lookup_dispatch_keys = ("lei",)
    lookup_pass_legal_name = True

    #: Your raw API answers are not republished: the Data drawer, the JSON
    #: API and the exports show the BODS statements and a redaction notice
    #: in place of the raw record. Set True only if your licence allows it.
    republish_raw = False

    #: Your data is licensed to your customers, not for passing on: it is
    #: shown on your instance's pages, its API and MCP answers, and left out
    #: of every export, saved report and AI summary unless
    #: OPENCHECK_SHARE_PROPRIETARY names this source. Set False only for
    #: data anyone may redistribute.
    proprietary = True

    #: True when each request to your API costs you or your customer: a
    #: lookup then leaves this source out and its card offers a Fetch button
    #: (``docs/adding-a-source.md``, "A paid API"). OPENCHECK_ON_DEMAND can
    #: name it instead, without a code change.
    on_demand = False

    #: The most requests this instance may make to your API: "500/day" or
    #: "10000/month" (UTC). ``paid_sources.charge`` in ``_get`` counts each
    #: one, cache hits excepted; past the cap the card says the allowance is
    #: used up and when it starts again. OPENCHECK_CALL_BUDGETS overrides it.
    #: None: counted on GET /instance, never capped.
    call_budget: str | None = None

    def __init__(self) -> None:
        self._cache = Cache()

    @staticmethod
    def _key() -> str:
        return (get_settings().acme_data_api_key or "").strip()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name="Acme Company Data",
            homepage="https://example.com/",
            description="Company records and shareholders from Acme Company Data.",
            # State your own terms. An unrecognised licence id reads as
            # "verify before re-use" in every export's LICENSES.md.
            license="Proprietary",
            attribution="Contains data from Acme Company Data.",
            supports=[SearchKind.ENTITY],
            requires_api_key=True,
            live_available=settings.allow_live and bool(self._key()),
            is_national_register=False,
            country=None,
        )

    # --- 3. Reading your API --------------------------------------------

    async def _get(self, params: dict[str, str], *, cache_key: str) -> tuple[Any, str | None]:
        """``(payload, None)`` when the API answered, else ``(None, failure)``.

        A failure (a 5xx, a 429, a timeout, an unreadable body) is never
        cached: a cached failure would read as "no record" until it expired
        (CLAUDE.md, "A failure is never cached as no record").
        """
        cached = self._cache.get_payload(cache_key, max_age_days=_CACHE_MAX_AGE_DAYS)
        if cached is not None:
            return cached[0], None
        # Counted against call_budget before the request is made; raises
        # CallBudgetSpent past the cap, which the lookup shows on the card.
        paid_sources.charge(self.id)
        failure: str | None = None
        try:
            async with build_client() as client:
                response = await client.get(
                    f"{API_BASE}/companies",
                    params=params,
                    headers={
                        "Accept": "application/json",
                        "Authorization": f"Bearer {self._key()}",
                    },
                )
            if response.is_success:
                payload = response.json()
            else:
                failure = f"HTTP {response.status_code}"
        except httpx.HTTPError as exc:
            failure = type(exc).__name__
        except ValueError:
            failure = "unreadable body"
        if failure is not None:
            # The failure label only: never str(exc), which can carry the URL.
            _LOG.warning("%s did not answer (%s)", self.id, failure)
            return None, failure
        self._cache.put(cache_key, payload)
        return payload, None

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY:
            return []
        if not self.info.live_available:
            # One placeholder row, marked as such, so a keyless instance
            # shows the source is installed and what it needs.
            return [
                SourceHit(
                    source_id=self.id,
                    hit_id="stub",
                    kind=SearchKind.ENTITY,
                    name=f"{query} (stub)",
                    summary="Acme Company Data is not configured: set ACME_DATA_API_KEY and OPENCHECK_ALLOW_LIVE=true.",
                    raw={},
                    is_stub=True,
                )
            ]
        payload, _failure = await self._get(
            {"q": query, "limit": "10"},
            cache_key=f"{_CACHE_NS}/search/{_slug(query)}",
        )
        companies = (payload or {}).get("data") or []
        # Only results this source can fetch again by its lookup key.
        return [
            search_hit(c) for c in companies
            if isinstance(c, dict) and c.get(_LOOKUP_PARAM)
        ]

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """The bundle the mapper and the hit builder read.

        ``hit_id`` is the lookup key (lei). Three outcomes, and
        they must stay three: a record (``company``, ``is_stub`` False); no
        record (``not_found``, no degradation); not read (``is_stub`` True
        and a degradation saying why, so the reader sees "did not answer"
        and never "no record").
        """
        try:
            key = normalise_number(hit_id)
        except ValueError:
            return _bundle(hit_id, None, legal_name, stub=True)
        if not self.info.live_available:
            if not self._key():
                degradation.record(
                    self.id,
                    _NOT_CONFIGURED_DETAIL,
                    reason=degradation.REASON_NOT_CONFIGURED,
                )
            return _bundle(key, None, legal_name, stub=True)

        params = {_LOOKUP_PARAM: key}
        if _LOOKUP_COUNTRY:
            params["country"] = _LOOKUP_COUNTRY
        payload, failure = await self._get(
            params, cache_key=f"{_CACHE_NS}/record/{_slug(key)}"
        )
        if failure is not None:
            degradation.record(
                self.id,
                _FETCH_FAILED_DETAIL,
                reason=degradation.reason_for_failure(failure),
            )
            return _bundle(key, None, legal_name, stub=True)
        companies = [c for c in (payload or {}).get("data") or [] if isinstance(c, dict)]
        if not companies:
            # Answered, no record: no card, listed as "answered with no
            # record", and no degradation (nothing failed).
            return {**_bundle(key, None, legal_name, stub=True), "not_found": True}
        bundle = _bundle(key, companies[0], legal_name, stub=False)
        # Fails loudly as "source API changed" if a field the mapper needs
        # has gone, instead of mapping half a record.
        validate_raw(self.id, AcmeDataBundle, bundle)
        return bundle


def _bundle(key: str, company: dict[str, Any] | None, legal_name: str, *, stub: bool) -> dict[str, Any]:
    return {
        "source_id": "acme_data",
        "key": key,
        "company": company,
        "legal_name": legal_name,
        "is_stub": stub,
    }


def search_hit(company: dict[str, Any]) -> SourceHit:
    """One name-search result."""
    return SourceHit(
        source_id="acme_data",
        hit_id=str(company.get(_LOOKUP_PARAM) or ""),
        kind=SearchKind.ENTITY,
        name=str(company.get("name") or ""),
        summary=summary_of(company),
        identifiers=identifiers_of(company),
        raw=company,
        is_stub=False,
    )


def summary_of(company: dict[str, Any]) -> str:
    """The short identifier line under a result ("GB 00102498 · active")."""
    parts = [
        " ".join(
            p for p in (company.get("country"), company.get("registration_number")) if p
        ),
        str(company.get("status") or ""),
    ]
    return " · ".join(p for p in parts if p) or "Acme Company Data"


def identifiers_of(company: dict[str, Any]) -> dict[str, str]:
    """Identifiers this source itself publishes for the company.

    Only what your own record carries: an identifier put here is read as an
    independent confirmation by the cross-source reconciler, so never copy
    the LEI the lookup started from onto a record that does not state it.
    """
    out = {"acme_data_id": str(company.get("id") or "")}
    if company.get("lei"):
        out["lei"] = str(company["lei"])
    return {k: v for k, v in out.items() if v}


def finding_of(bundle: dict[str, Any]) -> str | None:
    """The sentence on the source's result row (``SourceHit.finding``).

    Say what the record holds and nothing about risk; say absence in the
    same voice as presence; drop a clause whose value is missing rather than
    print "None" (``findings.py`` has the ten rules).
    """
    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return "No record in Acme Company Data under this key."
    company = bundle.get("company") or {}
    status = str(company.get("status") or "").replace("_", " ")
    dissolved = human_date(company.get("dissolution_date"))
    holders = [h for h in company.get("shareholders") or [] if isinstance(h, dict)]
    lead = f"Recorded as {status}" if status else None
    if lead and dissolved and status == "dissolved":
        lead += f" on {dissolved}"
    return clauses_to_sentence(
        [
            lead,
            f"{len(holders)} shareholder{'s' if len(holders) != 1 else ''} on file"
            if holders
            else "no shareholders on file",
        ]
    )
