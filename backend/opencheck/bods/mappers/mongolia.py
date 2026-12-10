"""Mongolia — General Authority for State Registration → BODS v0.4.

``mapper.py`` re-exports every name defined here.

The register's open data API uses BODS 0.4 field names and codelist values
(``registeredEntity``, ``shareholding``, ``otherInfluenceOrControl``,
``directOrIndirect``, ``beneficialOwnershipOrControl``), but it is the
portal's own flat JSON, not BODS statements: no ``recordDetails``, no subject
or interested-party objects, a ``role`` field BODS does not have. So it is
mapped here with the factories, keeping the publisher's codelist values as
given and adding nothing the register does not say:

* **Beneficial owner rows** (``role`` ``beneficialOwner``, эцсийн өмчлөгч):
  each is a relationship from the company to the party, with the register's
  own interest type, ``directOrIndirect`` and dates, and its own
  ``beneficialOwnershipOrControl`` (true on people, false on the legal
  entities on the chain). The register's ``sequence`` (1, 1.1, 1.1.1) places
  each party on the chain; it is kept in ``details`` and not turned into
  hops, because the register does not say which party holds which.
  No percentage is published, so none is stated.
* **Founders and shareholders**: the interest as published (``shareholding``,
  the share class in ``details``), no flag — a registered holding is not a
  beneficial ownership declaration (``bo_regimes``, the Latvian rule).
* **Officers** (``governingBody``, ``executive``): ``boardMember`` /
  ``seniorManagingOfficial`` with the position, serving only (Phase 192).
* An ended row (status Идэвхгүй) carries its ``endDate``; a row ended with no
  date is closed by the caller's ``record_status`` (Phase 317).
* A person's nationality is coded only where the register's Mongolian name
  clearly names one country (:data:`MN_NATIONALITY_CODES`); any other is kept
  as the name alone (the code-list rule, Stephen 14 Nov 2026).
"""

from __future__ import annotations

from typing import Any, Iterable

from .. import liveness as _liveness
from ..statements import (
    SOURCE_NAMES,
    _addr,
    content_addressed,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    record_date,
    set_beneficial_ownership,
)

_MN_SOURCE = "burtgel_mongolia"
_MN_ACTIVE = "Идэвхтэй"

#: Register status words → liveness. "Under a registration ban" (Хориг
#: тавьсан) and "divided" (Хуваасан) say nothing about liveness on their own,
#: so they stay unclassified.
MN_STATUS_LIVE = ("Хэвийн",)
MN_STATUS_PENDING = ("Татан буулгаж байна",)
MN_STATUS_TERMINAL = (
    "Улсын бүртгэлээс хасагдсан",
    "Татан буугдсан",
    "Нэгдсэн",
    "Нийлүүлсэн",
)

#: The register's nationality names (persons.csv, 10 Dec 2026) that clearly
#: name one ISO 3166 country. Anything else — "Югослав", "Полиези", ".",
#: "Харьяалалгүй иргэн" (stateless), a spelling that is not plainly one
#: country — is left uncoded.
MN_NATIONALITY_CODES: dict[str, str] = {
    "Монгол Улс": "MN",
    "Бүгд Найрамдах Хятад Ард Улс": "CN",
    "Бүгд Найрамдах Солонгос Улс": "KR",
    "Бүгд Найрамдах Ардчилсан Солонгос Ард Улс": "KP",
    "Оросын Холбооны Улс": "RU",
    "Япон Улс": "JP",
    "Америкийн нэгдсэн улс": "US",
    "Бүгд Найрамдах Социалист Вьетнам Улс": "VN",
    "Их Британи, Умард Ирладын Нэгдсэн Вант улс": "GB",
    "Австралийн Холбооны Улс": "AU",
    "Холбооны Бүгд Найрамдах Герман Улс": "DE",
    "Бүгд Найрамдах Сингапур Улс": "SG",
    "Канад Улс": "CA",
    "Бүгд Найрамдах Франц Улс": "FR",
    "Бүгд Найрамдах Энэтхэг Улс": "IN",
    "Бүгд Найрамдах Турк Улс": "TR",
    "Бүгд Найрамдах Казакстан Улс": "KZ",
    "Малайз Улс": "MY",
    "Бүгд Найрамдах Итали Улс": "IT",
    "Хонг Конг": "HK",
    "Украин Улс": "UA",
    "Бүгд Найрамдах Чех Улс": "CZ",
    "Нидерландын Хаант Улс": "NL",
    "Тайвань": "TW",
    "Тайландын Хаант Улс": "TH",
    "Шинэ Зеланд Улс": "NZ",
    "Бүгд Найрамдах Австри Улс": "AT",
    "Швейцарын Холбооны Улс": "CH",
    "Бүгд Найрамдах Польш Улс": "PL",
    "Бельгийн Хаант Улс": "BE",
    "Унгар Улс": "HU",
    "Бүгд Найрамдах Узбекистан Улс": "UZ",
    "Бүгд Найрамдах Азербайжан Улс": "AZ",
    "Исламын Бүгд Найрамдах Пакистан Улс": "PK",
    "Бүгд Найрамдах Беларусь Улс": "BY",
    "Испанийн Хаант Улс": "ES",
    "Шведийн Хаант Улс": "SE",
    "Ирланд Улс": "IE",
    "Бүгд Найрамдах Бангладеш Ард Улс": "BD",
    "Исламын Бүгд Найрамдах Иран Улс": "IR",
    "Люксембургийн Их Гүнт Улс": "LU",
    "Израил Улс": "IL",
    "Бүгд Найрамдах Болгар Улс": "BG",
    "Өмнөд Африкийн Бүгд Найрамдах улс": "ZA",
    "Катар Улс": "QA",
    "Бүгд Найрамдах Филиппин Улс": "PH",
    "Бүгд Найрамдах Кипр Улс": "CY",
    "Британийн Виржинийн арлууд": "VG",
    "Бүгд Найрамдах Финланд Улс": "FI",
    "Норвегийн Хаант Улс": "NO",
    "Даниийн Хаант Улс": "DK",
    "Бүгд Найрамдах Тажикистан Улс": "TJ",
    "Бүгд Найрамдах Словак Улс": "SK",
    "Арабын Бүгд Найрамдах Сири Улс": "SY",
    "Бүгд Найрамдах Ливан Улс": "LB",
    "Арабын Нэгдсэн Эмират Улс": "AE",
    "Бүгд Найрамдах Армени Улс": "AM",
    "Бүгд Найрамдах Индонез Улс": "ID",
    "Бүгд Найрамдах Панам Улс": "PA",
    "Бүгд Найрамдах Эстони Улс": "EE",
    "Макао": "MO",
    "Гүрж Улс": "GE",
    "Саудын Арабын Хаант Улс": "SA",
    "Кейманы арлууд": "KY",
    "Бүгд Найрамдах Грек Улс": "GR",
    "Бүгд Найрамдах Латви Улс": "LV",
    "Румын Улс": "RO",
    "Бүгд Найрамдах Маврики Улс": "MU",
    "Холбооны Бүгд Найрамдах Нигери Улс": "NG",
    "Багамын арлууд": "BS",
    "Бүгд Найрамдах Куба Улс": "CU",
    "Бүгд Найрамдах Аргентин Улс": "AR",
    "Исламын Бүгд Найрамдах Афганистан Улс": "AF",
    "Йорданы Хашимитын Хаант Улс": "JO",
    "Кувейт Улс": "KW",
    "Холбооны Бүгд Найрамдах Бразил Улс": "BR",
    "Бүгд Найрамдах Серби Улс": "RS",
    "Маршаллын арлуудын Бүгд Найрамдах Улс": "MH",
    "Бүгд Найрамдах Ардчилсан Социалист Шри Ланка Улс": "LK",
    "Бүгд Найрамдах Ирак Улс": "IQ",
}


def mn_nationality(raw: str | None) -> dict[str, str] | None:
    """A BODS country for a nationality as the register writes it: coded
    when :data:`MN_NATIONALITY_CODES` names it, the name alone otherwise,
    ``None`` for a blank, a dot or "stateless"."""
    text = " ".join(str(raw or "").split())
    if not text or text == "." or text == "Харьяалалгүй иргэн":
        return None
    code = MN_NATIONALITY_CODES.get(text)
    if code:
        import pycountry

        country = pycountry.countries.get(alpha_2=code)
        return {"name": country.name if country else text, "code": code}
    return {"name": text}


def _mn_is_ended(row: dict[str, Any]) -> bool:
    if row.get("status") != _MN_ACTIVE:
        return True
    return any(i.get("endDate") for i in row.get("interests") or [] if isinstance(i, dict))


def _mn_register_identifiers(register_number: str | None, state_number: str | None) -> list[dict[str, str]]:
    from ...sources.burtgel_mongolia import (
        MN_REG_SCHEME,
        MN_REG_SCHEME_NAME,
        MN_SRN_SCHEME,
        MN_SRN_SCHEME_NAME,
    )

    out = []
    reg = str(register_number or "").strip()
    if reg.isdigit() and len(reg) == 7:
        out.append({"id": reg, "scheme": MN_REG_SCHEME, "schemeName": MN_REG_SCHEME_NAME})
    srn = str(state_number or "").strip()
    if srn.isdigit() and len(srn) == 10:
        out.append({"id": srn, "scheme": MN_SRN_SCHEME, "schemeName": MN_SRN_SCHEME_NAME})
    return out


def _mn_party_register_number(row: dict[str, Any]) -> str | None:
    """A party's Mongolian register number, only where the register's own
    id for it (``mn-le-<7 digits>``) says it is a Mongolian legal entity. A
    foreign party's number has no scheme OpenCheck can name, so it is not
    written."""
    party = str(row.get("interestedParty") or "")
    number = party.removeprefix("mn-le-")
    if party.startswith("mn-le-") and number.isdigit() and len(number) == 7:
        return number
    return None


_ROLE_WORDS = {
    "beneficialOwner": "Ultimate owner (эцсийн өмчлөгч)",
    "shareholderOrMember": "Shareholder or member (хувьцаа эзэмшигч / гишүүн)",
    "founder": "Founder (үүсгэн байгуулагч)",
    "governingBody": "Governing body (эрх барих этгээд)",
    "executive": "Executive management (гүйцэтгэх удирдлага)",
}


def _mn_interest(row: dict[str, Any], raw: dict[str, Any]) -> dict[str, Any] | None:
    kind = raw.get("type")
    if not kind:
        return None
    role = str(row.get("role") or "")
    words = [_ROLE_WORDS.get(role, role)]
    detail = " ".join(str(raw.get("details") or row.get("positionName") or "").split())
    if detail and detail.lower() not in words[0].lower():
        words.append(detail)
    if role == "beneficialOwner" and row.get("sequence"):
        words.append(f"chain position {row['sequence']} on the register")
    interest: dict[str, Any] = {"type": kind, "details": "; ".join(words)}
    if raw.get("directOrIndirect") in ("direct", "indirect", "unknown"):
        interest["directOrIndirect"] = raw["directOrIndirect"]
    for field in ("startDate", "endDate"):
        day = record_date(raw.get(field))
        if day:
            interest[field] = day
    if role == "beneficialOwner" and isinstance(raw.get("beneficialOwnershipOrControl"), bool):
        set_beneficial_ownership(
            interest, _MN_SOURCE, asserted=bool(raw["beneficialOwnershipOrControl"])
        )
    else:
        set_beneficial_ownership(interest, _MN_SOURCE, record_kind=f"mn_{role}")
    return interest


@content_addressed
def map_burtgel_mongolia(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a ``BurtgelMongoliaAdapter.fetch`` bundle to BODS statements."""
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    entity: dict[str, Any] = bundle.get("entity") or {}
    register_number = str(entity.get("registerNumber") or bundle.get("register_number") or "")
    if not register_number or not entity.get("name"):
        return
    url = bundle.get("record_url")
    statement_date = record_date(entity.get("statementDate"))
    address = " ".join(str(entity.get("registeredAddress") or "").split())
    form = " ".join(
        str(entity.get("companyTypeFullName") or entity.get("entityTypeDetails") or "").split()
    )
    subject = make_entity_statement(
        source_id=_MN_SOURCE,
        local_id=register_number,
        name=str(entity["name"]),
        jurisdiction=("Mongolia", "MN"),
        identifiers=_mn_register_identifiers(register_number, entity.get("stateRegNumber")),
        founding_date=record_date(entity.get("foundingDate")),
        addresses=[_addr("registered", address, "MN")] if address else [],
        entity_details=form or None,
        source_url=url,
        statement_date=statement_date,
    )
    _liveness.apply_register_status(
        subject,
        source_label=SOURCE_NAMES[_MN_SOURCE],
        liveness=_liveness.classify(
            entity.get("status"),
            live=MN_STATUS_LIVE,
            pending=MN_STATUS_PENDING,
            terminal=MN_STATUS_TERMINAL,
        ),
        raw=entity.get("status") or None,
        since=entity.get("dissolutionDate"),
        creation_date=record_date(entity.get("foundingDate")),
    )
    yield subject

    nationalities: dict[str, str] = bundle.get("nationalities") or {}
    parties: dict[str, dict[str, Any]] = {}
    for row in bundle.get("relationships") or []:
        if not isinstance(row, dict) or not row.get("recordId"):
            continue
        party_id = str(row.get("interestedParty") or "")
        name = " ".join(str(row.get("partyName") or "").split())
        if not party_id or not name:
            continue
        interests = [
            i for i in (_mn_interest(row, raw) for raw in row.get("interests") or [] if isinstance(raw, dict)) if i
        ]
        if not interests:
            continue

        party = parties.get(party_id)
        if party is None:
            if row.get("partyType") == "entity":
                number = _mn_party_register_number(row)
                party = make_entity_statement(
                    source_id=_MN_SOURCE,
                    local_id=number or party_id,
                    name=name,
                    jurisdiction=("Mongolia", "MN") if number else None,
                    identifiers=_mn_register_identifiers(number, None),
                    source_url=url,
                    statement_date=statement_date,
                )
            else:
                nationality = mn_nationality(nationalities.get(party_id))
                party = make_person_statement(
                    source_id=_MN_SOURCE,
                    local_id=party_id,
                    full_name=name,
                    nationalities=[nationality] if nationality else [],
                    source_url=url,
                    statement_date=statement_date,
                )
            parties[party_id] = party
            yield party

        ended = _mn_is_ended(row)
        yield make_relationship_statement(
            source_id=_MN_SOURCE,
            local_id=str(row["recordId"]),
            subject_statement_id=subject["recordId"],
            interested_party_statement_id=party["recordId"],
            interested_party_type="entity" if row.get("partyType") == "entity" else "person",
            interests=interests,
            source_url=url,
            statement_date=statement_date,
            # An ended row with an endDate is closed by the factory; one the
            # register marks inactive with no date is closed here.
            record_status="closed"
            if ended and not any(i.get("endDate") for i in interests)
            else "new",
        )
