"""Mongolia's General Authority for State Registration — live, keyed on the
register number.

The General Authority for State Registration (Улсын бүртгэлийн ерөнхий
газар, GASR) publishes its legal-entity register on
``opendata.burtgel.gov.mn``: every registered legal person, its form, status,
addresses and, since the December 2021 amendments to the Law on State
Registration, its **ultimate owners** (эцсийн өмчлөгч), shareholders,
founders and officers. Licence **CC BY 4.0**, stated on the downloads page and
in the API's own ``/api/v1/stats`` answer. No key is needed for the read
endpoints (``x-access-tier: anonymous``).

Why a live read
---------------

The daily bulk CSVs (``entities.csv``, ``persons.csv``, …) hold identity
only. The register counts 3.1 million relationships, but **no file carries
them**: they are served one company at a time by ``/api/v1/entity``. So this
adapter reads that endpoint (Stephen, 10 Dec 2026).

Keys
----

Two numbers name a company: the 7-digit **register number** (регистрийн
дугаар) — the one ``/api/v1/entity`` takes and OpenCheck writes ``MN-REG`` —
and the 10-digit **state registration number** (улсын бүртгэлийн дугаар).
GLEIF files either under RA000454 (the State Registration Office) and
RA000952 (the Financial Regulatory Commission): on 10 Dec 2026, 46 of 60
Mongolian LEIs carried the register number and 8 the state number. A state
number is resolved to the register number through ``/api/v1/entities?q=``
first, and only an exact match on ``stateRegNumber`` is followed.

What is kept
------------

* **Beneficial owner rows, always**, active and ended. The register sets
  ``beneficialOwnershipOrControl`` on people only; legal entities on the chain
  appear under the same role with the flag false, and ``sequence`` (1, 1.1,
  1.1.1) gives their place on it. No percentages are published.
* **Founders and shareholders**, active and ended, but at most
  :data:`SHAREHOLDER_CAP` (Stephen, 10 Dec 2026): Khan Bank's record lists
  8,300 retail shareholders (6.6 MB). Active rows first, then by ``sequence``;
  the number left out is carried on the bundle and said on the card.
* **Officers** (``governingBody``, ``executive``) serving only — the Phase 192
  rule.
* A party the register's migration left empty ("migration-р хоосон ирсэн",
  an id with ``хоосон@``) is dropped and counted.
* The nationality of each **active beneficial owner who is a person**, read
  from ``/api/v1/person`` (the entity answer does not carry it). A failed
  person read leaves the nationality out; it is never cached.

People are named by the register's pseudonymous id: the national register
number is replaced by a hash, and no birth date or ID number is published.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any

import httpx

from .. import degradation
from ..cache import Cache
from ..config import get_settings
from ..findings import clauses_to_sentence
from ..http import build_client
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.burtgel_mongolia import BurtgelMongoliaBundle

_LOG = logging.getLogger(__name__)

SOURCE_ID = "burtgel_mongolia"
SOURCE_NAME = "Mongolia — General Authority for State Registration"

API_BASE = "https://opendata.burtgel.gov.mn/api/v1"
SITE = "https://opendata.burtgel.gov.mn"

#: GLEIF registration authorities that file Mongolian company numbers
#: (verified on GLEIF records, 10 Dec 2026): the State Registration Office
#: and the Financial Regulatory Commission.
MN_RA_CODES: frozenset[str] = frozenset({"RA000454", "RA000952"})

#: OpenCheck's scheme for the 7-digit register number. org-id.guide has no
#: Mongolian company-register list (only MN-COA, a chart of accounts), so the
#: scheme is OpenCheck's own, as CO-RUE's NIT reading is (Stephen, 10 Dec 2026).
MN_REG_SCHEME = "MN-REG"
MN_REG_SCHEME_NAME = (
    "Register number (регистрийн дугаар) — General Authority for State "
    "Registration, Mongolia"
)
#: The 10-digit state registration number, which some LEI issuers file.
MN_SRN_SCHEME = "MN-SRN"
MN_SRN_SCHEME_NAME = (
    "State registration number (улсын бүртгэлийн дугаар) — General Authority "
    "for State Registration, Mongolia"
)

#: Founders and shareholders kept per company (Stephen, 10 Dec 2026).
SHAREHOLDER_CAP = 50
#: Active beneficial owners whose nationality is read, per company.
_PERSON_READ_CAP = 10

_CACHE_NS = "burtgel_mongolia"
_CACHE_MAX_AGE_DAYS = 1.0  # the register is refreshed daily

_ACTIVE = "Идэвхтэй"
_OWNERSHIP_ROLES = frozenset({"beneficialOwner", "shareholderOrMember", "founder"})
_HOLDER_ROLES = frozenset({"shareholderOrMember", "founder"})
_OFFICER_ROLES = frozenset({"governingBody", "executive"})

#: The register's status words, in English for the card. The Mongolian word
#: is always shown beside it.
STATUS_ENGLISH: dict[str, str] = {
    "Хэвийн": "normal",
    "Улсын бүртгэлээс хасагдсан": "removed from the state register",
    "Татан буугдсан": "liquidated",
    "Татан буулгаж байна": "in liquidation",
    "Хориг тавьсан": "under a registration ban",
    "Хэсэгчилсэн хориг тавьсан": "under a partial registration ban",
    "Нэгдсэн": "merged",
    "Нийлүүлсэн": "amalgamated",
    "Хуваасан": "divided",
}

_FETCH_FAILED_DETAIL = (
    "The Mongolian state register did not answer, so the company's record was not read."
)

_DIGITS = re.compile(r"\d+")
_CYRILLIC = re.compile(r"[Ѐ-ӿ]")


def normalise_mn_number(value: Any) -> str:
    """A Mongolian register number (7 digits) or state registration number
    (10 digits), spaces and hyphens removed. Anything else raises
    ``ValueError``, so the lookup skips the source rather than ask."""
    text = re.sub(r"[\s\-./]", "", str(value or ""))
    if not text.isdigit() or len(text) not in (7, 10):
        raise ValueError(f"not a Mongolian register number: {value!r}")
    return text


def status_label(raw: str | None) -> str:
    """``"normal (Хэвийн)"``; the Mongolian word alone when untranslated."""
    word = " ".join(str(raw or "").split())
    if not word:
        return ""
    english = STATUS_ENGLISH.get(word)
    return f"{english} ({word})" if english else word


def record_url(register_number: str) -> str:
    return f"{SITE}/entity?id={register_number}"


def is_placeholder(row: dict[str, Any]) -> bool:
    """A party the register's migration left empty."""
    name = str(row.get("partyName") or "")
    party = str(row.get("interestedParty") or "")
    return "хоосон" in party or "migration" in name.lower() or not name.strip()


def _sequence_key(row: dict[str, Any]) -> tuple[int, ...]:
    return tuple(int(p) for p in _DIGITS.findall(str(row.get("sequence") or ""))) or (10**9,)


def _is_active(row: dict[str, Any]) -> bool:
    if row.get("status") != _ACTIVE:
        return False
    return not any(i.get("endDate") for i in row.get("interests") or [] if isinstance(i, dict))


def select_relationships(rows: list[Any]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """The relationships kept on the bundle, and what was left out.

    Beneficial owner rows always; officers while serving; founders and
    shareholders up to :data:`SHAREHOLDER_CAP`, active first, then by the
    register's ``sequence``.
    """
    clean = [r for r in rows if isinstance(r, dict)]
    placeholders = sum(1 for r in clean if is_placeholder(r))
    clean = [r for r in clean if not is_placeholder(r)]
    owners = [r for r in clean if r.get("role") == "beneficialOwner"]
    officers = [r for r in clean if r.get("role") in _OFFICER_ROLES and _is_active(r)]
    holders = sorted(
        (r for r in clean if r.get("role") in _HOLDER_ROLES),
        key=lambda r: (0 if _is_active(r) else 1, _sequence_key(r)),
    )
    kept_holders = holders[:SHAREHOLDER_CAP]
    counts = {
        "holders_total": len(holders),
        "holders_active_total": sum(1 for r in holders if _is_active(r)),
        "holders_omitted": len(holders) - len(kept_holders),
        "placeholders_dropped": placeholders,
    }
    return owners + kept_holders + officers, counts


class BurtgelMongoliaAdapter(SourceAdapter):
    """Mongolia's legal-entity register, with ultimate owners."""

    id = SOURCE_ID

    supplies = frozenset(
        {"identity", "status", "shareholders", "beneficial_owners", "officers"}
    )

    lookup_derivers = (
        LookupDeriver(MN_RA_CODES, "mn_reg", normalise_mn_number),
    )
    lookup_pass_legal_name = True
    #: Khan Bank's answer takes six seconds; the person reads follow it.
    lookup_timeout_s = 30.0

    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name=SOURCE_NAME,
            homepage=f"{SITE}/",
            description=(
                "Mongolia's legal-entity register from the General Authority for "
                "State Registration (Улсын бүртгэлийн ерөнхий газар): company "
                "identity and status, ultimate owners (эцсийн өмчлөгч), founders, "
                "shareholders and officers, read live by register number."
            ),
            license="CC-BY-4.0",
            attribution=(
                "Contains data from the General Authority for State Registration "
                "of Mongolia (Улсын бүртгэлийн ерөнхий газар), opendata.burtgel.gov.mn, "
                "CC BY 4.0."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=settings.allow_live,
            is_national_register=True,
            country="MN",
        )

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    async def _get(
        self, client: httpx.AsyncClient, path: str, params: dict[str, str]
    ) -> tuple[Any, str | None, int | None]:
        """``(payload, failure, status)``. ``failure`` is a short label, never
        an exception's text (it can carry the URL)."""
        try:
            response = await client.get(
                f"{API_BASE}/{path}", params=params, headers={"Accept": "application/json"}
            )
        except httpx.HTTPError as exc:
            return None, type(exc).__name__, None
        if response.status_code == 404:
            return None, None, 404
        if not response.is_success:
            return None, f"HTTP {response.status_code}", response.status_code
        try:
            return response.json(), None, response.status_code
        except ValueError:
            return None, "unreadable body", response.status_code

    # ------------------------------------------------------------------
    # Search — Cyrillic names and numbers
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY or not self.info.live_available:
            return []
        text = " ".join(str(query or "").split())
        try:
            text = normalise_mn_number(text)
        except ValueError:
            # The register spells names in Cyrillic only: a Latin query finds
            # nothing ("Mobicom" does not find Мобиком), so it is not sent.
            if len(text) < 3 or not _CYRILLIC.search(text):
                return []
        async with build_client() as client:
            payload, failure, _status = await self._get(
                client, "entities", {"q": text, "pageSize": "20"}
            )
        if failure is not None or not isinstance(payload, dict):
            return []
        return [
            search_hit(item)
            for item in payload.get("items") or []
            if isinstance(item, dict) and item.get("registerNumber")
        ]

    # ------------------------------------------------------------------
    # Fetch
    # ------------------------------------------------------------------

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """The bundle the mapper and the hit builder read.

        Three outcomes: a record; ``not_found`` (the register answered with
        none); a stub with a degradation (it did not answer).
        """
        try:
            key = normalise_mn_number(hit_id)
        except ValueError:
            return _bundle(str(hit_id), legal_name, stub=True)
        if not self.info.live_available:
            return _bundle(key, legal_name, stub=True)

        cache_key = f"{_CACHE_NS}/bundle-v1/{key}"
        cached = self._cache.get_payload(cache_key, max_age_days=_CACHE_MAX_AGE_DAYS)
        if cached is not None:
            if cached[0] is None:
                return {**_bundle(key, legal_name, stub=False), "not_found": True}
            return {**cached[0], "legal_name": legal_name}

        async with build_client() as client:
            register_number: str | None = key
            if len(key) == 10:
                register_number, failure = await self._resolve_state_number(client, key)
                if failure is not None:
                    return self._failed(key, legal_name, failure)
                if register_number is None:
                    return {**_bundle(key, legal_name, stub=False), "not_found": True}
            payload, failure, status = await self._get(
                client, "entity", {"id": str(register_number)}
            )
            if status == 404:
                self._cache.put_absent(cache_key)
                return {**_bundle(key, legal_name, stub=False), "not_found": True}
            if failure is not None or not isinstance(payload, dict) or not isinstance(
                payload.get("entity"), dict
            ):
                return self._failed(key, legal_name, failure or "unexpected shape")
            relationships, counts = select_relationships(payload.get("relationships") or [])
            nationalities = await self._nationalities(client, relationships)

        entity = payload["entity"]
        bundle = {
            **_bundle(key, legal_name, stub=False),
            "register_number": str(entity.get("registerNumber") or register_number),
            "record_url": record_url(str(entity.get("registerNumber") or register_number)),
            "entity": entity,
            "relationships": relationships,
            "nationalities": nationalities,
            **counts,
        }
        validate_raw(self.id, BurtgelMongoliaBundle, bundle)
        self._cache.put(cache_key, {k: v for k, v in bundle.items() if k != "legal_name"})
        return bundle

    def _failed(self, key: str, legal_name: str, failure: str) -> dict[str, Any]:
        _LOG.warning("%s did not answer (%s)", self.id, failure)
        degradation.record(
            self.id, _FETCH_FAILED_DETAIL, reason=degradation.reason_for_failure(failure)
        )
        return _bundle(key, legal_name, stub=True)

    async def _resolve_state_number(
        self, client: httpx.AsyncClient, state_number: str
    ) -> tuple[str | None, str | None]:
        """The register number for a 10-digit state registration number:
        ``(number, None)``, ``(None, None)`` when the register holds none, or
        ``(None, failure)``."""
        payload, failure, _status = await self._get(
            client, "entities", {"q": state_number, "pageSize": "20"}
        )
        if failure is not None or not isinstance(payload, dict):
            return None, failure or "unexpected shape"
        matches = {
            str(item.get("registerNumber"))
            for item in payload.get("items") or []
            if isinstance(item, dict)
            and str(item.get("stateRegNumber") or "") == state_number
            and item.get("registerNumber")
        }
        # Exactly one company, or none: never a guess between two.
        return (matches.pop() if len(matches) == 1 else None), None

    async def _nationalities(
        self, client: httpx.AsyncClient, relationships: list[dict[str, Any]]
    ) -> dict[str, str]:
        """``{person recordId: nationality as written}`` for active beneficial
        owners who are people. A failed read leaves that person out."""
        wanted: list[str] = []
        for row in relationships:
            party = str(row.get("interestedParty") or "")
            if (
                row.get("role") == "beneficialOwner"
                and row.get("partyType") == "person"
                and _is_active(row)
                and party.startswith("mn-person-")
                and party not in wanted
            ):
                wanted.append(party)
        wanted = wanted[:_PERSON_READ_CAP]

        async def one(party: str) -> tuple[str, str | None]:
            payload, _failure, _status = await self._get(client, "person", {"id": party})
            person = (payload or {}).get("person") if isinstance(payload, dict) else None
            nat = (person or {}).get("nationality") if isinstance(person, dict) else None
            return party, (" ".join(str(nat).split()) or None) if nat else None

        results = await asyncio.gather(*(one(p) for p in wanted))
        return {party: nat for party, nat in results if nat}


def _bundle(key: str, legal_name: str, *, stub: bool) -> dict[str, Any]:
    return {
        "source_id": SOURCE_ID,
        "key": key,
        "legal_name": legal_name,
        "is_stub": stub,
    }


def identifiers_of(entity: dict[str, Any]) -> dict[str, str]:
    """The numbers the register's own record states for the company."""
    out: dict[str, str] = {}
    try:
        reg = normalise_mn_number(entity.get("registerNumber"))
        if len(reg) == 7:
            out["mn_reg"] = reg
    except ValueError:
        pass
    try:
        srn = normalise_mn_number(entity.get("stateRegNumber"))
        if len(srn) == 10:
            out["mn_state_reg"] = srn
    except ValueError:
        pass
    return out


def summary_of(entity: dict[str, Any]) -> str:
    """``MN-REG 2072572 · normal (Хэвийн)``."""
    parts = [
        f"{MN_REG_SCHEME} {entity.get('registerNumber')}" if entity.get("registerNumber") else "",
        status_label(entity.get("status")),
    ]
    return " · ".join(p for p in parts if p) or SOURCE_NAME


def search_hit(item: dict[str, Any]) -> SourceHit:
    """One name-search result."""
    return SourceHit(
        source_id=SOURCE_ID,
        hit_id=str(item.get("registerNumber") or ""),
        kind=SearchKind.ENTITY,
        name=str(item.get("name") or ""),
        summary=summary_of(item),
        identifiers=identifiers_of(item),
        raw=item,
        is_stub=False,
    )


def _plural(n: int, one: str, many: str) -> str:
    return f"{n:,} {one if n == 1 else many}"


def finding_of(bundle: dict[str, Any]) -> str | None:
    """The sentence on the row: what the record holds, nothing about risk."""
    if not bundle or bundle.get("is_stub"):
        return None
    if bundle.get("not_found"):
        return "No record in Mongolia's state register under this number."
    entity = bundle.get("entity") or {}
    rows = [r for r in bundle.get("relationships") or [] if isinstance(r, dict)]
    owners = {
        r.get("interestedParty")
        for r in rows
        if r.get("role") == "beneficialOwner"
        and _is_active(r)
        and any(i.get("beneficialOwnershipOrControl") for i in r.get("interests") or [])
    }
    officers = {r.get("interestedParty") for r in rows if r.get("role") in _OFFICER_ROLES}
    holders_active = int(bundle.get("holders_active_total") or 0)
    omitted = int(bundle.get("holders_omitted") or 0)
    holders = (
        _plural(holders_active, "current shareholder or founder", "current shareholders or founders")
        if holders_active
        else None
    )
    if holders and omitted:
        total = int(bundle.get("holders_total") or 0)
        holders += f" ({SHAREHOLDER_CAP} of {total:,} shown)"
    status = status_label(entity.get("status"))
    return clauses_to_sentence(
        [
            f"Recorded as {status}" if status else None,
            _plural(len(owners), "beneficial owner", "beneficial owners") + " on file"
            if owners
            else "no beneficial owner on file",
            holders,
            _plural(len(officers), "serving officer", "serving officers") if officers else None,
        ]
    )
