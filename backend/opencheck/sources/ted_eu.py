"""TED — Tenders Electronic Daily (EU public procurement notices) adapter.

TED (https://ted.europa.eu/) is the official EU public procurement journal
(Supplement to the Official Journal, OJ S). Since the eForms rollout
(mandatory 25 Oct 2023; last legacy TED-XML notices Jan 2024), notices carry
structured organisation identifiers (eForms BT-501), which makes an
identifier-keyed "has this entity won EU public contracts?" lookup possible.

This adapter answers that question live, with two calls:

* ``POST https://api.ted.europa.eu/v3/notices/search`` — expert-search query
  ``organisation-identifier-tenderer IN (...)`` over the LEI **and** the
  national registration number(s) OpenCheck derives from the GLEIF anchor.
* ``GET  https://ted.europa.eu/en/notice/{pub}/xml`` — per-notice eForms XML,
  used to confirm *winner* vs *losing tenderer* via the ``efac:NoticeResult``
  chain (LotResult → LotTender → TenderingParty → Tenderer → Organization →
  ``cbc:CompanyID``).

When the notice XML cannot be had, the role falls back to the Search API's own
``winner-identifier`` field (TED's derivation of the same chain), and each
notice says which of the two its role came from (``role_basis``). The
fallback is not hypothetical: since September 2026 ``ted.europa.eu`` sits
behind an AWS WAF that answers datacenter IPs — GitHub Actions, and in all
likelihood Render — with ``HTTP 202``, an empty body and
``x-amzn-waf-action: challenge``, intermittently and per IP rather than per
URL. ``api.ted.europa.eu`` is not challenged. A challenge is never cached.

Hard-won constraints (all verified live against production, 2026-08-03 —
see the "EU TED eForms" Notion ticket for the full investigation):

* **The LEI fill rate in BT-501 is currently zero** (0 LEIs in 5,031
  organisation identifiers sampled from July-2026 notices). The LEI is still
  always included in the query — zero cost, and the lookup self-upgrades as
  LEI adoption in eForms grows. Recall comes from GLEIF ``registeredAs``.
* Identifier fields support exact ``=`` / ``IN`` only — the ``~`` (contains)
  operator returns HTTP 400 ``QUERY_UNSUPPORTED_FIELD_OPERATION``. Query the
  GLEIF-verbatim form (Siemens matches ``"HRB 6684"`` *with* the space) plus
  a whitespace/punctuation-stripped variant.
* ``scope`` must be ``ALL`` (the default): ``ACTIVE``/``LATEST`` exclude
  contract-award notices entirely.
* ``SORT BY publication-date DESC`` is valid; there is no ``ASC`` keyword.
* Coverage is the eForms era only (effectively 2024+). "No TED hits" means
  "no eForms-era hits", not "never won anything" — the frontend card must
  keep saying so.
* French notices use SIREN and SIRET inconsistently for the same company
  (disjoint result sets); with SIREN-only keys some FR notices are missed.

Authentication: none — the Search API and notice XML are anonymous/key-free.
Fair-usage quota: 700 requests/min/IP (far above per-lookup needs).
License: procurement notices in OJ S are freely reusable, for commercial or
  non-commercial purposes, under Commission Decision 2011/833/EU (with source
  acknowledgement); TED metadata is CC0.
API reference: https://docs.ted.europa.eu/api/latest/index.html
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import xml.etree.ElementTree as ET
from typing import Any

from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.ted_eu import TedEuBundle

log = logging.getLogger(__name__)

_SEARCH_URL = "https://api.ted.europa.eu/v3/notices/search"
_NOTICE_XML_URL = "https://ted.europa.eu/en/notice/{pub}/xml"
_NOTICE_HTML_URL = "https://ted.europa.eu/en/notice/-/detail/{pub}"
_CACHE_NS = "ted_eu"

#: Max notices returned by the search (newest first).
_SEARCH_LIMIT = 25
#: How many of the newest notices get a per-notice XML winner confirmation.
_MAX_XML_CONFIRM = 10
#: Cap on the identifier IN() set.
_MAX_IDENTIFIERS = 8

#: Jurisdictions whose entities can plausibly appear in TED notices: EU-27 +
#: EEA (IS, LI, NO) + GB and CH (frequent cross-border participants). Entities
#: elsewhere can in principle win EU contracts too, but the identifier the
#: buyer records for them is unpredictable — revisit if evidence shows misses.
TED_JURISDICTIONS: frozenset[str] = frozenset(
    {
        "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR", "DE",
        "GR", "HU", "IE", "IT", "LV", "LT", "LU", "MT", "NL", "PL", "PT",
        "RO", "SK", "SI", "ES", "SE",
        "IS", "LI", "NO",
        "GB", "CH",
    }
)

#: Search-result fields (all verified live 2026-08-03). ``links`` is returned
#: automatically and must not be requested explicitly.
_FIELDS = [
    "publication-number",
    "publication-date",
    "notice-title",
    "notice-type",
    "buyer-name",
    "buyer-country",
    "total-value",
    "total-value-cur",
    "classification-cpv",
    "winner-selection-status",
    # TED's own flattening of the winner chain (verified live 2026-09-23 — it
    # names every winner of a multi-winner award). The fallback when the
    # notice XML is unavailable.
    "winner-identifier",
    "organisation-name-tenderer",
    "organisation-identifier-tenderer",
    "contract-conclusion-date",
]

_STRIP_RE = re.compile(r"[\s.\-]")
_NON_ALNUM_RE = re.compile(r"[^A-Z0-9]")


def _clean(value: str) -> str:
    """Sanitise an identifier for embedding in a quoted expert-query term."""
    return (value or "").replace('"', "").strip()


def _norm(value: str) -> str:
    """Comparison form: uppercase, alphanumerics only (``HRB 6684``→``HRB6684``)."""
    return _NON_ALNUM_RE.sub("", (value or "").upper())


def build_identifier_set(
    lei: str, registered_as: str, derived: dict[str, str] | None = None
) -> list[str]:
    """Ordered, deduplicated identifier values for the ``IN ()`` query.

    Always starts with the LEI (future-proofing — see module docstring), then
    the GLEIF ``registeredAs`` verbatim (TED matches the exact stored string,
    spaces included), then a separator-stripped variant, then any derived
    national identifiers whose value differs from what is already queued.
    """
    out: list[str] = []
    seen: set[str] = set()

    def add(value: str) -> None:
        value = _clean(value)
        if value and value not in seen and len(out) < _MAX_IDENTIFIERS:
            out.append(value)
            seen.add(value)

    add(lei)
    add(registered_as)
    if registered_as:
        add(_STRIP_RE.sub("", _clean(registered_as)))
    for key, value in (derived or {}).items():
        if key == "lei":
            continue
        add(value)
    return out


def _slug(parts: list[str]) -> str:
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:16]


def _lang_pick(value: Any) -> str:
    """Pick a display string from a TED multilingual field.

    Multilingual fields come back as ``{"eng": [...] | "...", "fra": ...}``.
    Prefer English, fall back to the first language present.
    """
    if isinstance(value, str):
        return value
    if isinstance(value, dict) and value:
        chosen = value.get("eng")
        if chosen is None:
            chosen = next(iter(value.values()))
        if isinstance(chosen, list):
            chosen = chosen[0] if chosen else ""
        return str(chosen or "")
    if isinstance(value, list) and value:
        return str(value[0])
    return ""


_LEADING_DAY = re.compile(r"\d{4}-\d{2}-\d{2}(?!\d)")


def _date_only(value: Any) -> str:
    """``2025-07-03+02:00`` → ``2025-07-03`` (TED dates carry a UTC offset).

    The offset is written three ways: ``+02:00``, ``-03:00`` and ``Z``. Until
    22 Dec 2026 only the first was cut, so Equinor's notice 28982-2024 put
    ``2024-01-16Z`` in the card and in ``statementDate``, which BODS refuses.
    The calendar day is kept as TED wrote it, never shifted to UTC. A value
    that does not start with a day is returned as it came.
    """
    if isinstance(value, list):
        value = value[0] if value else ""
    text = str(value or "").strip()
    match = _LEADING_DAY.match(text)
    return match.group(0) if match else text


# ---------------------------------------------------------------------------
# eForms notice-XML winner-chain parsing (namespace-agnostic)
# ---------------------------------------------------------------------------
# The chain: LotResult (TenderResultCode selec-w) → LotTender → TenderingParty
# → Tenderer (ORG-XXXX) → Organization → Company/PartyLegalEntity/CompanyID.
# Parsed by *local* element names so eForms SDK namespace-URI revisions don't
# break it. Reference elements and full definitions of the same id are merged.


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _child_text(el: ET.Element, *path: str) -> str:
    """Text of the first descendant matching a chain of local names."""
    current = [el]
    for name in path:
        nxt: list[ET.Element] = []
        for node in current:
            nxt.extend(c for c in node if _local(c.tag) == name)
        if not nxt:
            return ""
        current = nxt
    return (current[0].text or "").strip()


def parse_notice_xml(xml_text: str, targets: list[str]) -> dict[str, Any] | None:
    """Extract the winner chain for the target identifiers from a notice XML.

    ``targets`` are raw identifier values; matching is done on normalised
    forms (:func:`_norm`). Returns ``None`` when the XML cannot be parsed;
    otherwise a dict with ``role`` (``"won"`` / ``"tendered"`` / ``"unknown"``),
    per-lot award details and the CompanyID values that matched.
    """
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as exc:
        log.warning("TED notice XML parse failed: %s", exc)
        return None

    target_norms = {_norm(t) for t in targets if _norm(t)}
    if not target_norms:
        return None

    matched_orgs: set[str] = set()
    matched_ids: list[str] = []
    tpa_orgs: dict[str, set[str]] = {}
    lot_tenders: dict[str, dict[str, Any]] = {}
    lot_results: list[dict[str, Any]] = []
    contracts: dict[str, dict[str, str]] = {}

    for el in root.iter():
        name = _local(el.tag)
        if name == "Organization":
            org_id = _child_text(el, "Company", "PartyIdentification", "ID")
            if not org_id:
                continue
            for company in (c for c in el if _local(c.tag) == "Company"):
                for legal in (c for c in company if _local(c.tag) == "PartyLegalEntity"):
                    for cid in (c for c in legal if _local(c.tag) == "CompanyID"):
                        value = (cid.text or "").strip()
                        if value and _norm(value) in target_norms:
                            matched_orgs.add(org_id)
                            if value not in matched_ids:
                                matched_ids.append(value)
        elif name == "TenderingParty":
            tpa_id = _child_text(el, "ID")
            tenderers = {
                _child_text(t, "ID")
                for t in el
                if _local(t.tag) == "Tenderer"
            }
            tenderers.discard("")
            if tpa_id and tenderers:
                tpa_orgs.setdefault(tpa_id, set()).update(tenderers)
        elif name == "LotTender":
            ten_id = _child_text(el, "ID")
            if not ten_id:
                continue
            entry = lot_tenders.setdefault(ten_id, {})
            tpa = _child_text(el, "TenderingParty", "ID")
            if tpa:
                entry["tpa"] = tpa
            amount_el = next(
                (
                    a
                    for total in el
                    if _local(total.tag) == "LegalMonetaryTotal"
                    for a in total
                    if _local(a.tag) == "PayableAmount"
                ),
                None,
            )
            if amount_el is not None and (amount_el.text or "").strip():
                entry["amount"] = amount_el.text.strip()
                entry["currency"] = amount_el.get("currencyID", "")
            lot = _child_text(el, "TenderLot", "ID")
            if lot:
                entry["lot"] = lot
        elif name == "LotResult":
            status = _child_text(el, "TenderResultCode")
            # A LotResult names *every* tender it settles: a framework
            # agreement awarded to several operators carries one LotTender
            # reference per winner (431038-2025: five winners, one result).
            # Reading only the first reported the other winners as losing
            # tenderers.
            ten_ids = [
                _child_text(t, "ID") for t in el if _local(t.tag) == "LotTender"
            ]
            ten_ids = [t for t in ten_ids if t] or [""]
            lot = _child_text(el, "TenderLot", "ID")
            con_id = _child_text(el, "SettledContract", "ID")
            for ten_id in ten_ids:
                if status or ten_id:
                    lot_results.append(
                        {
                            "status": status,
                            "tender": ten_id,
                            "lot": lot,
                            "contract": con_id,
                        }
                    )
        elif name == "SettledContract":
            con_id = _child_text(el, "ID")
            if not con_id:
                continue
            entry = contracts.setdefault(con_id, {})
            award_date = _child_text(el, "AwardDate")
            if award_date:
                entry["award_date"] = _date_only(award_date)
            ref = _child_text(el, "ContractReference", "ID")
            if ref:
                entry["contract_reference"] = ref

    lots_won: list[str] = []
    awarded_values: list[dict[str, str]] = []
    award_dates: list[str] = []
    contract_references: list[str] = []
    tendered = False

    def _is_ours(ten_id: str) -> bool:
        tpa = lot_tenders.get(ten_id, {}).get("tpa", "")
        return bool(tpa_orgs.get(tpa, set()) & matched_orgs)

    for ten_id, entry in lot_tenders.items():
        if _is_ours(ten_id):
            tendered = True

    for result in lot_results:
        ten_id = result["tender"]
        if not ten_id or not _is_ours(ten_id):
            continue
        if result["status"] == "selec-w":
            lot = result["lot"] or lot_tenders.get(ten_id, {}).get("lot", "")
            if lot and lot not in lots_won:
                lots_won.append(lot)
            entry = lot_tenders.get(ten_id, {})
            if entry.get("amount"):
                awarded_values.append(
                    {"amount": entry["amount"], "currency": entry.get("currency", "")}
                )
            contract = contracts.get(result["contract"], {})
            if contract.get("award_date"):
                award_dates.append(contract["award_date"])
            if contract.get("contract_reference"):
                contract_references.append(contract["contract_reference"])

    if lots_won:
        role = "won"
    elif tendered:
        role = "tendered"
    else:
        # The flat search index matched, but the XML chain didn't resolve
        # (e.g. structure drift) — keep the notice, mark it unconfirmed.
        role = "unknown"

    return {
        "role": role,
        "lots_won": lots_won,
        "awarded_values": awarded_values,
        "award_dates": award_dates,
        "contract_references": contract_references,
        "matched_company_ids": matched_ids,
    }


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(v) for v in value if v not in (None, "")]
    return [str(value)] if value != "" else []


def role_from_index(
    raw_notice: dict[str, Any], targets: list[str]
) -> dict[str, Any] | None:
    """The role the Search API's own fields support, without the notice XML.

    ``winner-identifier`` is TED's flattening of the winner chain; the query
    matched on ``organisation-identifier-tenderer``. A target named as a
    winner → ``won``; named as a tenderer but not a winner → ``tendered``.
    ``None`` when the notice carries no ``winner-identifier`` field at all —
    silence in a field that was not returned is not evidence of losing.
    Lot numbers, amounts and award dates are not asserted: the flat index
    does not say which lot a winner took.
    """
    if "winner-identifier" not in raw_notice:
        return None
    target_norms = {_norm(t) for t in targets if _norm(t)}
    if not target_norms:
        return None
    winners = _as_list(raw_notice.get("winner-identifier"))
    tenderers = _as_list(raw_notice.get("organisation-identifier-tenderer"))
    matched: list[str] = []
    for value in [*winners, *tenderers]:
        if _norm(value) in target_norms and value not in matched:
            matched.append(value)
    if any(_norm(v) in target_norms for v in winners):
        role = "won"
    elif any(_norm(v) in target_norms for v in tenderers):
        role = "tendered"
    else:
        return None
    return {
        "role": role,
        "lots_won": [],
        "awarded_values": [],
        "award_dates": [],
        "contract_references": [],
        "matched_company_ids": matched,
    }


class TedEuAdapter(SourceAdapter):
    """Source adapter for TED — Tenders Electronic Daily (EU procurement)."""

    id = "ted_eu"
    #: The re-fetch behind /deepen and the export passes GLEIF's name too
    #: (``_legal_name_kwargs``): the bundle stores no supplier name, so
    #: without it the mapper names nothing (or a bare number).
    lookup_pass_legal_name = True
    supplies = frozenset({"identity"})

    # No lookup_derivers: dispatched from _dispatch() like eiti, keyed on the
    # GLEIF anchor's (lei, registeredAs, jurisdiction) rather than an RA code,
    # so it applies to any LEI holder in a TED-relevant jurisdiction.

    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name="TED — Tenders Electronic Daily (EU procurement)",
            homepage="https://ted.europa.eu/",
            description=(
                "EU public procurement notices from Tenders Electronic Daily "
                "(OJ S): contract awards where the entity appears as a "
                "tenderer or winner, matched on eForms organisation "
                "identifiers (eForms era, ≈2024 onwards)."
            ),
            license=(
                "EU open data — Commission Decision 2011/833/EU "
                "(free reuse incl. commercial, with attribution)"
            ),
            attribution=(
                "Contains procurement notice data from Tenders Electronic "
                "Daily (TED), © European Union, via ted.europa.eu."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=settings.allow_live,
        )

    # ------------------------------------------------------------------
    # Search — identifier-keyed source; free-text search intentionally empty
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        return []

    # ------------------------------------------------------------------
    # Identifier-keyed lookup (called by the lookup pipeline)
    # ------------------------------------------------------------------

    def applies_to(
        self,
        lei: str,
        registered_as: str,
        jurisdiction: str,
        derived: dict[str, str] | None = None,
    ) -> bool:
        """Whether TED has a question to answer about this anchor.

        Live mode on, a jurisdiction inside TED's plausible coverage (an
        unknown jurisdiction is still tried) and at least one identifier.
        The lookup pipeline asks this before dispatch, so a company outside
        Europe is never announced as checked against TED or counted in
        "N of N sources answered"; ``fetch_by_identifiers`` asks it again.
        """
        if not self.info.live_available:
            return False
        country = (jurisdiction or "").split("-")[0].strip().upper()
        if country and country not in TED_JURISDICTIONS:
            return False
        return bool(build_identifier_set(lei, registered_as, derived))

    async def fetch_by_identifiers(
        self,
        lei: str,
        registered_as: str,
        jurisdiction: str,
        derived: dict[str, str] | None = None,
        legal_name: str = "",
    ) -> dict[str, Any] | None:
        """Search TED for award notices naming any of the entity's identifiers.

        Returns ``None`` when live mode is off, the jurisdiction is outside
        TED's plausible coverage, or no identifiers are available. Otherwise
        returns the bundle (which may legitimately have ``total_notice_count``
        of 0 — the hit builder drops the card in that case, per the
        "absence isn't a hit" rule).
        """
        if not self.applies_to(lei, registered_as, jurisdiction, derived=derived):
            return None
        identifiers = build_identifier_set(lei, registered_as, derived)
        return await self._build_bundle(identifiers, legal_name=legal_name, lei=lei)

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """Re-fetch by hit id (deepen / per-source retry path).

        ``hit_id`` is the ``|``-joined identifier set from the original hit.
        """
        identifiers = [i for i in (hit_id or "").split("|") if _clean(i)]
        if not identifiers or not self.info.live_available:
            return {"source_id": self.id, "hit_id": hit_id, "is_stub": True}
        lei = next((i for i in identifiers if len(_clean(i)) == 20), "")
        bundle = await self._build_bundle(identifiers, legal_name=legal_name, lei=lei)
        return bundle

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _build_bundle(
        self, identifiers: list[str], *, legal_name: str = "", lei: str = ""
    ) -> dict[str, Any]:
        payload = await self._search_notices(identifiers)
        total = int(payload.get("totalNoticeCount") or 0)
        raw_notices = payload.get("notices") or []

        confirmations: list[dict[str, Any] | None] = []
        if raw_notices:
            confirmations = await asyncio.gather(
                *[
                    self._confirm_notice(n, identifiers)
                    for n in raw_notices[:_MAX_XML_CONFIRM]
                ]
            )

        notices: list[dict[str, Any]] = []
        for i, raw in enumerate(raw_notices):
            pub = str(raw.get("publication-number") or "")
            confirmation = confirmations[i] if i < len(confirmations) else None
            cpv_list = raw.get("classification-cpv") or []
            if isinstance(cpv_list, str):
                cpv_list = [cpv_list]
            cpv: list[str] = []
            for code in cpv_list:
                if code and code not in cpv:
                    cpv.append(str(code))
            buyer_country = raw.get("buyer-country") or []
            notice: dict[str, Any] = {
                "publication_number": pub,
                "publication_date": _date_only(raw.get("publication-date")),
                "notice_type": str(raw.get("notice-type") or ""),
                "title": _lang_pick(raw.get("notice-title")),
                "buyer_name": _lang_pick(raw.get("buyer-name")),
                "buyer_country": str(
                    buyer_country[0] if isinstance(buyer_country, list) and buyer_country
                    else buyer_country or ""
                ),
                "total_value": raw.get("total-value"),
                "currency": str(
                    (raw.get("total-value-cur") or [""])[0]
                    if isinstance(raw.get("total-value-cur"), list)
                    else raw.get("total-value-cur") or ""
                ),
                "cpv": cpv,
                "contract_conclusion_date": _date_only(
                    raw.get("contract-conclusion-date")
                ),
                "role": "unknown",
                "lots_won": [],
                "awarded_values": [],
                "award_dates": [],
                "contract_references": [],
                "matched_company_ids": [],
                "confirmed": False,
                "role_basis": "",
                "url": _NOTICE_HTML_URL.format(pub=pub),
                "xml_url": _NOTICE_XML_URL.format(pub=pub),
            }
            if confirmation is not None and confirmation["role"] in ("won", "tendered"):
                notice.update(confirmation)
                notice["role_basis"] = "notice_xml"
            else:
                # XML unavailable (WAF challenge, beyond _MAX_XML_CONFIRM) or
                # its chain did not resolve: fall back to TED's own index.
                indexed = role_from_index(raw, identifiers)
                if indexed is not None:
                    notice.update(indexed)
                    notice["role_basis"] = "search_index"
                elif confirmation is not None:
                    notice.update(confirmation)  # role "unknown", ids kept
            notice["confirmed"] = notice["role"] in ("won", "tendered")
            notices.append(notice)

        wins = sum(1 for n in notices if n["role"] == "won")
        matched: list[str] = []
        for n in notices:
            for value in n["matched_company_ids"]:
                if value not in matched:
                    matched.append(value)

        bundle: dict[str, Any] = {
            "source_id": self.id,
            "lei": lei,
            "legal_name": legal_name,
            "identifiers_queried": identifiers,
            "total_notice_count": total,
            "confirmed_wins": wins,
            "matched_company_ids": matched,
            "notices": notices,
            "is_stub": False,
        }
        validate_raw("ted_eu", TedEuBundle, bundle)
        return bundle

    async def _search_notices(self, identifiers: list[str]) -> dict[str, Any]:
        """One expert-search POST; HTTP errors propagate (→ source_error)."""
        cache_key = f"{_CACHE_NS}/search/{_slug(identifiers)}"
        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            return cached[0]

        quoted = " ".join(f'"{v}"' for v in identifiers)
        query = (
            f"organisation-identifier-tenderer IN ({quoted}) "
            "SORT BY publication-date DESC"
        )
        body = {
            "query": query,
            "fields": _FIELDS,
            "limit": _SEARCH_LIMIT,
            "page": 1,
            "paginationMode": "PAGE_NUMBER",
            "scope": "ALL",  # ACTIVE/LATEST exclude award notices (verified)
        }
        async with build_client() as client:
            response = await client.post(
                _SEARCH_URL,
                json=body,
                headers={"Accept": "application/json"},
            )
            response.raise_for_status()
            payload = response.json()

        self._cache.put(cache_key, payload)
        return payload

    async def _confirm_notice(
        self, raw_notice: dict[str, Any], identifiers: list[str]
    ) -> dict[str, Any] | None:
        """Fetch + parse one notice XML; ``None`` on any failure (soft)."""
        pub = str(raw_notice.get("publication-number") or "")
        if not pub:
            return None
        xml_text = await self._fetch_notice_xml(pub)
        if not xml_text:
            return None
        return parse_notice_xml(xml_text, identifiers)

    async def _fetch_notice_xml(self, pub: str) -> str | None:
        cache_key = f"{_CACHE_NS}/xml/{pub}"
        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            return cached[0].get("xml")
        try:
            async with build_client() as client:
                # build_client() defaults Accept to application/json, which the
                # notice endpoint rejects with 406 (caught by the live smoke
                # tier) — ask for XML explicitly.
                response = await client.get(
                    _NOTICE_XML_URL.format(pub=pub),
                    headers={"Accept": "application/xml, text/xml, */*"},
                )
                # AWS WAF (Sept 2026) answers a challenged request with 202,
                # an empty body and x-amzn-waf-action: challenge. 202 is a
                # "success" to httpx, so is_success let it through and the
                # empty body was cached as the notice's XML. Accept only a
                # 200 that looks like XML; never cache anything else.
                waf = response.headers.get("x-amzn-waf-action", "")
                if waf:
                    log.warning(
                        "TED notice XML for %s blocked by WAF (%s, HTTP %s) — "
                        "falling back to the search index",
                        pub,
                        waf,
                        response.status_code,
                    )
                    return None
                if response.status_code != 200:
                    log.warning(
                        "TED notice XML returned %s for %s", response.status_code, pub
                    )
                    return None
                xml_text = response.text
                if not xml_text.lstrip().startswith("<"):
                    log.warning("TED notice XML for %s was not XML", pub)
                    return None
        except Exception as exc:  # noqa: BLE001 — confirmation is best-effort
            log.warning("TED notice XML fetch failed for %s: %s", pub, exc)
            return None
        self._cache.put(cache_key, {"xml": xml_text})
        return xml_text
