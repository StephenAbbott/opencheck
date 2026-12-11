"""Acme Registry Data: company records for several countries, on a country and
a register number.

The shape of a provider such as Kyckr: one API that answers for many
countries, keyed on the company's number on its own register. The adapter
declares ``lookup_by_registration``, so every OpenCheck lookup whose GLEIF
record files a register number in a covered country calls
``fetch("<country>:<number>", registration=key)``. The key also carries every
number OpenCheck derived for the company (``key.derived_value("gb_coh")``),
normalised by OpenCheck's own adapters, for an API that wants another form.

The example API (replace it with yours):

* ``GET https://api.acme.example/v1/companies/<country>/<number>`` → a
  company, or 404 when the register holds none;
* ``GET https://api.acme.example/v1/search?q=<name>`` → ``{"data": [company, …]}``;
* the key in the ``X-Api-Key`` header, never the URL.
"""

from __future__ import annotations

import hashlib
import logging
from typing import Any

import httpx

from opencheck import degradation, paid_sources
from opencheck.cache import Cache
from opencheck.config import get_settings
from opencheck.findings import clauses_to_sentence, human_date
from opencheck.http import build_client
from opencheck.plugins import plugin_setting
from opencheck.sources.base import (
    RegistrationKey,
    SearchKind,
    SourceAdapter,
    SourceHit,
    SourceInfo,
    parse_registration_local_id,
)

_LOG = logging.getLogger(__name__)

SOURCE_ID = "acme_registry"
SOURCE_NAME = "Acme Registry Data"
API_BASE = "https://api.acme.example/v1"

#: The setting that holds the key. A plugin reads its own settings with
#: ``plugin_setting``: the environment first, then OpenCheck's ``.env``.
KEY_SETTING = "ACME_REGISTRY_API_KEY"

#: The countries this API answers for.
COUNTRIES = frozenset({"DE", "FR", "GB", "IE", "NL"})

_CACHE_NS = "acme_registry"
_CACHE_MAX_AGE_DAYS = 1.0

_FETCH_FAILED_DETAIL = (
    "Acme Registry Data did not answer, so the company's record was not read."
)
_NOT_CONFIGURED_DETAIL = (
    f"Acme Registry Data: no API key is configured ({KEY_SETTING}), so the "
    "company's record was not read."
)


def _slug(text: str) -> str:
    return hashlib.sha256(text.lower().strip().encode("utf-8")).hexdigest()[:16]


def api_number(key: RegistrationKey | None, country: str, number: str) -> str:
    """The number as this API wants it. A UK number is the Companies House
    number OpenCheck already normalised (``gb_coh``); everywhere else the
    number GLEIF filed, without spaces."""
    if key is not None and country == "GB" and key.derived_value("gb_coh"):
        return str(key.derived_value("gb_coh"))
    return "".join(number.split()).upper()


class AcmeRegistryAdapter(SourceAdapter):
    """Acme Registry Data."""

    id = SOURCE_ID

    #: Reached on the anchor's country and register number, for the countries
    #: in ``registration_countries``.
    lookup_by_registration = True
    registration_countries = COUNTRIES
    lookup_pass_legal_name = True

    #: The raw answers are this provider's: never republished.
    republish_raw = False
    #: Licensed to the provider's customers: shown on the instance, left out
    #: of exports, saved reports and AI summaries unless the instance names
    #: it in OPENCHECK_SHARE_PROPRIETARY (Step 5).
    proprietary = True
    #: Each request is paid for (Step 6, ``opencheck.paid_sources``): at most
    #: 500 a UTC day, counted in ``_get``. Set ``on_demand = True`` as well to
    #: ask it only when a reader presses Fetch.
    call_budget = "500/day"

    supplies = frozenset({"identity", "status", "shareholders"})

    def __init__(self) -> None:
        self._cache = Cache()

    @staticmethod
    def _key() -> str:
        return plugin_setting(KEY_SETTING)

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name=SOURCE_NAME,
            homepage="https://acme.example/",
            description="Company records and shareholders, for five European registers.",
            license="Proprietary",
            attribution="Contains data from Acme Registry Data.",
            supports=[SearchKind.ENTITY],
            requires_api_key=True,
            live_available=get_settings().allow_live and bool(self._key()),
            is_national_register=False,
            country=None,
        )

    async def _get(self, path: str, params: dict[str, str] | None, *, cache_key: str) -> tuple[Any, str | None]:
        """``(payload, None)``; ``(None, None)`` for a 404; ``(None, failure)``
        when it did not answer. A failure is never cached."""
        cached = self._cache.get_payload(cache_key, max_age_days=_CACHE_MAX_AGE_DAYS)
        if cached is not None:
            return cached[0], None
        # Counted against call_budget; raises CallBudgetSpent past the cap.
        paid_sources.charge(self.id)
        try:
            async with build_client() as client:
                response = await client.get(
                    f"{API_BASE}{path}",
                    params=params,
                    headers={"Accept": "application/json", "X-Api-Key": self._key()},
                )
            if response.status_code == 404:
                self._cache.put_absent(cache_key)
                return None, None
            if not response.is_success:
                return None, f"HTTP {response.status_code}"
            payload = response.json()
        except httpx.HTTPError as exc:
            return None, type(exc).__name__
        except ValueError:
            return None, "unreadable body"
        self._cache.put(cache_key, payload)
        return payload, None

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY:
            return []
        if not self.info.live_available:
            return [
                SourceHit(
                    source_id=self.id,
                    hit_id="stub",
                    kind=SearchKind.ENTITY,
                    name=f"{query} (stub)",
                    summary=f"{SOURCE_NAME} is not configured: set {KEY_SETTING} and OPENCHECK_ALLOW_LIVE=true.",
                    raw={},
                    is_stub=True,
                )
            ]
        payload, _failure = await self._get(
            "/search", {"q": query}, cache_key=f"{_CACHE_NS}/search/{_slug(query)}"
        )
        hits = []
        for company in (payload or {}).get("data") or []:
            if isinstance(company, dict) and company.get("country") and company.get("number"):
                hits.append(SourceHit(
                    source_id=self.id,
                    hit_id=f"{company['country']}:{company['number']}",
                    kind=SearchKind.ENTITY,
                    name=str(company.get("name") or ""),
                    summary=summary_of(company),
                    identifiers=identifiers_of(company),
                    raw=company,
                    is_stub=False,
                ))
        return hits

    async def fetch(
        self,
        hit_id: str,
        *,
        registration: RegistrationKey | None = None,
        legal_name: str = "",
    ) -> dict[str, Any]:
        """``hit_id`` is ``<country>:<number>``, from a lookup (with
        ``registration``) or from a re-fetch of the card (without). Three
        outcomes: a record; ``not_found`` (answered, no record); a stub with a
        degradation (not read)."""
        try:
            country, number = parse_registration_local_id(hit_id)
        except ValueError:
            return _bundle(hit_id, None, stub=True)
        if country not in COUNTRIES:
            return _bundle(hit_id, None, stub=True)
        if not self.info.live_available:
            if not self._key():
                degradation.record(
                    self.id, _NOT_CONFIGURED_DETAIL, reason=degradation.REASON_NOT_CONFIGURED
                )
            return _bundle(hit_id, None, stub=True)
        wanted = api_number(registration, country, number)
        payload, failure = await self._get(
            f"/companies/{country}/{wanted}",
            None,
            cache_key=f"{_CACHE_NS}/company/{country}/{_slug(wanted)}",
        )
        if failure is not None:
            degradation.record(
                self.id, _FETCH_FAILED_DETAIL, reason=degradation.reason_for_failure(failure)
            )
            return _bundle(hit_id, None, stub=True)
        if not isinstance(payload, dict) or not payload.get("name"):
            return {**_bundle(hit_id, None, stub=True), "not_found": True}
        return _bundle(hit_id, payload, stub=False)


def _bundle(local_id: str, company: dict[str, Any] | None, *, stub: bool) -> dict[str, Any]:
    return {"source_id": SOURCE_ID, "local_id": local_id, "company": company, "is_stub": stub}


def summary_of(company: dict[str, Any]) -> str:
    parts = [
        " ".join(p for p in (company.get("country"), company.get("number")) if p),
        str(company.get("status") or ""),
    ]
    return " · ".join(p for p in parts if p) or SOURCE_NAME


def identifiers_of(company: dict[str, Any]) -> dict[str, str]:
    """Only identifiers the record itself states: the reconciler reads each
    one as an independent confirmation."""
    out = {"acme_registry_id": str(company.get("id") or "")}
    if company.get("lei"):
        out["lei"] = str(company["lei"])
    return {k: v for k, v in out.items() if v}


def finding_of(bundle: dict[str, Any]) -> str | None:
    """The sentence on the result row: what the record holds, never risk."""
    if not bundle or bundle.get("is_stub"):
        return None
    company = bundle.get("company") or {}
    status = str(company.get("status") or "").replace("_", " ")
    holders = [h for h in company.get("shareholders") or [] if isinstance(h, dict)]
    lead = f"Recorded as {status}" if status else None
    dissolved = human_date(company.get("dissolved_on"))
    if lead and dissolved and status == "dissolved":
        lead += f" on {dissolved}"
    return clauses_to_sentence([
        lead,
        f"{len(holders)} shareholder{'s' if len(holders) != 1 else ''} on file"
        if holders else "no shareholders on file",
    ])
