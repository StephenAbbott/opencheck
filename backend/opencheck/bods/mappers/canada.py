"""Canada — Corporations Canada (ISED federal register) → BODS.

Split out of ``mapper.py`` in Phase 246, unchanged; ``mapper.py``
re-exports every name defined here.
"""

from __future__ import annotations

import re
from typing import Any, Iterable

from .. import liveness as _liveness
from ..oor import mark_role
from ..statements import (
    content_addressed,
    SOURCE_NAMES,
    _addr,
    _stable_id,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    set_beneficial_ownership,
)


# ----------------------------------------------------------------------
# Corporations Canada — ISED federal register
# ----------------------------------------------------------------------


def _cc_corp_url(corp_id: str) -> str:
    return (
        f"https://ised-isde.canada.ca/cc/lgcy/fdrlCrpDtls.html"
        f"?corpId={corp_id}&V_TOKEN=null&LANGUAGE_ID=1"
    )


def _cc_current_name(corp: dict[str, Any]) -> str:
    """Return the current primary corporation name."""
    names = corp.get("corporationNames") or []
    for entry in names:
        cn = entry.get("CorporationName") or {}
        if cn.get("current") and (cn.get("nameType") or "").lower() == "primary":
            return (cn.get("name") or "").strip()
    for entry in names:
        cn = entry.get("CorporationName") or {}
        if cn.get("current"):
            return (cn.get("name") or "").strip()
    if names:
        cn = (names[-1].get("CorporationName") or {})
        return (cn.get("name") or "").strip()
    return ""


def _cc_index_address(row: dict[str, Any]) -> list[dict[str, Any]]:
    """The registered office as the open data writes it."""
    parts = [
        str(row.get(k) or "").strip()
        for k in ("street", "street2", "city", "province", "postal_code")
    ]
    text = ", ".join(p for p in parts if p)
    if not text:
        return []
    return [_addr("registered", text, (row.get("country") or "CA").strip() or "CA")]


def _cc_api_names(corp: dict[str, Any], current: str) -> list[str]:
    """Names the API lists that are not the current one (former names, and
    the other-language form where it lists one)."""
    names: list[str] = []
    for entry in corp.get("corporationNames") or []:
        name = ((entry.get("CorporationName") or {}).get("name") or "").strip()
        if name and name != current and name not in names:
            names.append(name)
    return names


#: The federal Act a corporation is governed by → ISO 20275 ELF, for the Acts
#: ISO 5009 lists a director under (its legislation column names each).
#: Keyed on the Act's name as the open-data file writes it, lowercased, before
#: any " - Part …".
CA_ACT_ELF: dict[str, str] = {
    "canada business corporations act": "UDLA",
    "canada not-for-profit corporations act": "D90J",
    "canada cooperatives act": "MGE0",
    "pension fund societies act": "M4IF",
}

#: ISO 5009 codes for a director, by (ELF, role). Reviewed against GLEIF's
#: list 1.0.0.
CA_OOR: dict[tuple[str, str], str] = {
    ("UDLA", "director"): "WYPWKM",
    ("D90J", "director"): "BATZJU",
    ("MGE0", "director"): "RQST1K",
    ("M4IF", "director"): "3EA57L",
}


def ca_act_elf(act_name: str) -> str | None:
    """The ELF for a federal corporation's governing Act, or None."""
    key = re.split(r"\s+-\s+", (act_name or "").strip(), maxsplit=1)[0]
    key = re.sub(r"\s+", " ", key).lower()
    return CA_ACT_ELF.get(key)


# ----------------------------------------------------------------------
# Individuals with significant control — the Federal Corporation API
# ----------------------------------------------------------------------
#
# The API (November 2026) serves the ISC register as BODS 0.4 statements.
# They are read, never passed through, for four reasons (tested on the whole
# register, 17 Dec 2026; docs/dev-notes/sources/canada-corporations.md):
#
# * a relationship names its parties as ``{"description": "<recordId>"}``,
#   where BODS 0.4 takes the recordId as a string;
# * a person's address country has a code and no name;
# * the corporation's declaration that it has no such individual, cannot
#   identify one or is exempt sits in ``unspecifiedEntityDetails`` on its own
#   entity statement — BODS, and every reader in OpenCheck, expects it on a
#   relationship whose interested party is unspecified;
# * nothing carries a source or publication details.

#: How a holding is held, in the register's codes → words. ``UNKNOWN`` says
#: nothing and is left out.
_CC_HELD: dict[str, str] = {
    "INDIVIDUALLY": "Held individually",
    "JOINTLY": "Held jointly",
    "IN_CONCERT": "Held in concert with others",
}

#: The register's declaration codes → the sentence kept beside the BODS reason.
_CC_DECLARATIONS: dict[str, str] = {
    "NO_INDIVIDUALS": "The corporation declared that no individual has significant control over it.",
    "NONE_IDENTIFIABLE": (
        "The corporation declared that it could not identify an individual "
        "with significant control."
    ),
}

_CC_REASONS = frozenset({
    "noBeneficialOwners",
    "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    "interestedPartyHasNotProvidedInformation",
    "subjectExemptFromDisclosure",
    "interestedPartyExemptFromDisclosure",
    "unknown",
    "informationUnknownToPublisher",
})

_CC_DIRECTNESS = frozenset({"direct", "indirect", "unknown"})


def _cc_party_ref(value: Any) -> str:
    """The recordId a served ``subject`` / ``interestedParty`` names: the
    string BODS asks for, or the ``description`` of the object the API writes.
    An object with a ``reason`` is a real unspecified party and names nothing."""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict) and not value.get("reason"):
        return str(value.get("description") or "").strip()
    return ""


def _cc_number(value: Any) -> float | int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if 0 <= value <= 100 else None


def _cc_isc_interest(interest: dict[str, Any]) -> dict[str, Any] | None:
    kind = str(interest.get("type") or "").strip()
    if not kind:
        return None
    how = interest.get("directOrIndirect")
    out: dict[str, Any] = {
        "type": kind,
        # Missing on some interests; BODS says "unknown" when it is not known.
        "directOrIndirect": how if how in _CC_DIRECTNESS else "unknown",
    }
    # The register's own flag where it sets one. Where it leaves it off (a
    # control-in-fact interest beside a shareholding), the regime answers:
    # everyone on this register is an individual with significant control.
    flag = interest.get("beneficialOwnershipOrControl")
    set_beneficial_ownership(
        out,
        "corporations_canada",
        asserted=flag if isinstance(flag, bool) else None,
        record_kind="isc_individual",
    )
    share_raw = interest.get("share")
    share_in: dict[str, Any] = share_raw if isinstance(share_raw, dict) else {}
    share = {
        k: n
        for k in ("exact", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum")
        if (n := _cc_number(share_in.get(k))) is not None
    }
    if share:
        out["share"] = share
    held = _CC_HELD.get(str(interest.get("details") or "").strip().upper())
    if held:
        out["details"] = held
    for key in ("startDate", "endDate"):
        if interest.get(key):
            out[key] = str(interest[key])
    return out


def _cc_isc_statements(
    corp_id: str,
    company_record_id: str,
    served: list[dict[str, Any]],
    source_url: str,
) -> Iterable[dict[str, Any]]:
    """BODS statements for what the Federal Corporation API serves about one
    corporation's individuals with significant control."""
    persons: dict[str, dict[str, Any]] = {}
    declaration: dict[str, Any] | None = None
    declaration_date: str | None = None
    withheld: list[dict[str, Any]] = []
    relationships: list[dict[str, Any]] = []
    for stmt in served:
        details_raw = stmt.get("recordDetails")
        details: dict[str, Any] = details_raw if isinstance(details_raw, dict) else {}
        kind = stmt.get("recordType")
        if kind == "entity":
            unspecified = details.get("unspecifiedEntityDetails")
            if isinstance(unspecified, dict) and unspecified.get("reason") in _CC_REASONS:
                declaration = unspecified
                declaration_date = stmt.get("statementDate") or None
        elif kind == "person":
            if details.get("personType") == "anonymousPerson":
                withheld.append(stmt)
            elif stmt.get("recordId"):
                persons[str(stmt["recordId"])] = stmt
        elif kind == "relationship":
            relationships.append(stmt)

    # ── The corporation's own declaration, moved onto a relationship ──────
    if declaration is not None:
        code = str(declaration.get("description") or "").strip()
        words = _CC_DECLARATIONS.get(code) or (
            f"The corporation is exempt from the register (register code: {code})."
            if code and declaration["reason"] == "subjectExemptFromDisclosure"
            else code or "No reason recorded."
        )
        yield make_relationship_statement(
            source_id="corporations_canada",
            local_id=f"{corp_id}:isc-declaration",
            subject_statement_id=company_record_id,
            interested_party_unspecified={
                "reason": declaration["reason"],
                "description": words,
            },
            source_url=source_url,
            statement_date=declaration_date,
        )

    # ── Named individuals ─────────────────────────────────────────────────
    emitted_people: dict[str, str] = {}
    seen_relationships: set[str] = set()
    for stmt in relationships:
        details = stmt.get("recordDetails") or {}
        served_id = str(stmt.get("recordId") or stmt.get("statementId") or "")
        if not served_id or served_id in seen_relationships:
            continue
        person = persons.get(_cc_party_ref(details.get("interestedParty")))
        if person is None:
            continue
        pdetails = person.get("recordDetails") or {}
        full_name = ""
        for entry in pdetails.get("names") or []:
            if isinstance(entry, dict) and str(entry.get("fullName") or "").strip():
                full_name = str(entry["fullName"]).strip()
                break
        if not full_name:
            continue
        interests = [
            mapped
            for i in details.get("interests") or []
            if isinstance(i, dict) and (mapped := _cc_isc_interest(i)) is not None
        ]
        if not interests:
            continue
        seen_relationships.add(served_id)
        person_key = str(person["recordId"])
        if person_key not in emitted_people:
            addresses: list[dict[str, Any]] = []
            for a in pdetails.get("addresses") or []:
                if not isinstance(a, dict) or not str(a.get("address") or "").strip():
                    continue
                kind_ = str(a["type"]) if a.get("type") in ("residence", "service") else "service"
                country_raw = a.get("country")
                country: dict[str, Any] = country_raw if isinstance(country_raw, dict) else {}
                built = _addr(kind_, str(a["address"]).strip(), str(country.get("code") or ""))
                if str(a.get("postCode") or "").strip():
                    built["postCode"] = str(a["postCode"]).strip()
                addresses.append(built)
            person_stmt = make_person_statement(
                source_id="corporations_canada",
                # The register's person key is per corporation: the same
                # individual under two corporations has two keys.
                local_id=f"{corp_id}:isc:{person_key}",
                full_name=full_name,
                addresses=addresses,
                source_url=source_url,
                statement_date=person.get("statementDate") or None,
            )
            emitted_people[person_key] = person_stmt["recordId"]
            yield person_stmt
        yield make_relationship_statement(
            source_id="corporations_canada",
            local_id=f"{corp_id}:isc-rel:{served_id}",
            subject_statement_id=company_record_id,
            interested_party_statement_id=emitted_people[person_key],
            interested_party_type="person",
            interests=interests,
            source_url=source_url,
            statement_date=stmt.get("statementDate") or None,
        )

    # ── Individuals whose information is withheld ─────────────────────────
    # Served as anonymous persons tied to no relationship, so which interest
    # each holds is not known: an unspecified party, and no interest invented.
    for idx, stmt in enumerate(withheld):
        unspecified = (stmt.get("recordDetails") or {}).get("unspecifiedPersonDetails") or {}
        reason = unspecified.get("reason")
        yield make_relationship_statement(
            source_id="corporations_canada",
            local_id=f"{corp_id}:isc-withheld:{stmt.get('recordId') or idx}",
            subject_statement_id=company_record_id,
            interested_party_unspecified={
                "reason": reason if reason in _CC_REASONS else "interestedPartyExemptFromDisclosure",
                "description": (
                    "An individual with significant control whose information "
                    "the register does not make public."
                ),
            },
            source_url=source_url,
            statement_date=stmt.get("statementDate") or None,
        )


@content_addressed
def map_corporations_canada(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a CorporationsCanadaAdapter fetch bundle to BODS v0.4 statements.

    The bundle carries the daily open-data index row (``index``), the ISED
    API record (``corporation``) and the current directors; either of the
    first two may be missing (the Canada index ticket, 9 Nov 2026). The API
    is preferred for what it dates (activities, the current name), the index
    for what it words more finely (the Status Detail) and for everything when
    the API did not answer.

    Yields:
    * One entityStatement for the Canadian federal corporation.
    * One personStatement per current director.
    * One relationshipStatement (seniorManagingOfficial) per director.
    * The individuals with significant control the Federal Corporation API
      serves (``control_statements``): a personStatement and a
      relationshipStatement each, and a relationship with an unspecified
      interested party for a declaration that there is none, that none can
      be identified, or that the corporation is exempt.
    """
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return

    from ...sources.corporations_canada import display_status, status_class, status_words

    corp_id: str = bundle.get("corp_id") or ""
    corp: dict[str, Any] = bundle.get("corporation") or {}
    row: dict[str, Any] = bundle.get("index") or {}
    directors: list[dict[str, Any]] = bundle.get("directors") or []

    name: str = (
        _cc_current_name(corp) or (row.get("name") or "").strip()
        or bundle.get("legal_name") or corp_id
    )
    if not corp_id or not name:
        return

    source_url = _cc_corp_url(corp_id)

    # ── Founding and dissolution dates from activities ────────────────────
    founding_date: str | None = None
    dissolution_date: str | None = None
    for act_entry in corp.get("activities") or []:
        act = act_entry.get("activity") or {}
        act_type = (act.get("activity") or "").lower()
        # "Continuance (Act)" is a continuance; "Discontinuance" is not.
        if act_type.split(" (")[0] in ("incorporation", "continuance", "amalgamation") and not founding_date:
            founding_date = act.get("date") or None
        # The same activity log records the end of the corporation (Phase 151).
        if any(k in act_type for k in ("dissolution", "dissolved", "discontinuance", "amalgamated into")):
            dissolution_date = act.get("date") or dissolution_date
    # The open data's anniversary date is the incorporation (or continuance,
    # amalgamation) date — equal to the API's on every record checked.
    founding_date = founding_date or row.get("anniversary") or None

    # ── Address: the API's (documented typo ``adresses``), else the index's ─
    addresses: list[dict[str, Any]] = []
    for addr_entry in corp.get("adresses") or []:
        addr = addr_entry.get("address") or {}
        lines = addr.get("addressLine") or []
        city = (addr.get("city") or "").strip()
        province = (addr.get("provinceCode") or "").strip()
        postal = (addr.get("postalCode") or "").strip()
        country = (addr.get("countryCode") or "CA").strip()
        parts = [ln.strip() for ln in lines if ln and ln.strip()]
        parts += [p for p in (city, province, postal) if p]
        if parts:
            addresses.append(_addr("registered", ", ".join(parts), country))
        break  # use only the first address entry
    if not addresses and row:
        addresses = _cc_index_address(row)

    # ── Identifiers ───────────────────────────────────────────────────────
    identifiers: list[dict[str, str]] = [
        {
            "id": corp_id,
            "scheme": "CA-CC",
            "schemeName": "Canada Corporation Number (Corporations Canada)",
        }
    ]
    bn = ""
    bn_block = corp.get("businessNumbers") or {}
    if isinstance(bn_block, dict):
        bn = (bn_block.get("businessNumber") or "").strip()
    bn = bn or (row.get("bn") or "").strip()
    if bn:
        identifiers.append({
            "id": bn,
            "scheme": "CA-BN",
            "schemeName": "Canada Revenue Agency Business Number",
        })

    # The other-language form of the name (the open data's "form 2") and any
    # name the API lists beside the current one.
    alternate_names = _cc_api_names(corp, name)
    other = (row.get("name_other") or "").strip()
    if other and other != name and other not in alternate_names:
        alternate_names.append(other)
    row_name = (row.get("name") or "").strip()
    if row_name and row_name != name and row_name not in alternate_names:
        alternate_names.append(row_name)

    # ── 1. Entity statement ───────────────────────────────────────────────
    act_name = (corp.get("act") or row.get("act") or "").strip()
    company_stmt = make_entity_statement(
        source_id="corporations_canada",
        local_id=corp_id,
        name=name,
        jurisdiction=("Canada", "CA"),
        identifiers=identifiers,
        founding_date=founding_date,
        addresses=addresses,
        alternate_names=alternate_names,
        entity_details=f"Governed by the {act_name}" if act_name else None,
        source_url=source_url,
    )
    # Status: the index's Status Detail where it has one ("Dissolved for
    # non-compliance", "Active - Dissolution Pending (non-compliance)"), the
    # API's status otherwise; dated by the API's dissolution activity.
    if row:
        raw_status = status_words(row.get("status"), row.get("detail"))
        cc_liveness = status_class(row.get("status"), row.get("detail"))
    else:
        raw_status = (corp.get("status") or "").strip()
        cc_liveness = status_class(raw_status)
    if cc_liveness == _liveness.UNKNOWN and dissolution_date:
        cc_liveness = _liveness.TERMINAL
    _liveness.apply_register_status(
        company_stmt,
        source_label=SOURCE_NAMES["corporations_canada"],
        liveness=cc_liveness,
        raw=display_status(raw_status) or None,
        since=dissolution_date if cc_liveness == _liveness.TERMINAL else None,
    )
    yield company_stmt
    company_stmt_id: str = company_stmt["recordId"]

    # ── 2. Director statements ────────────────────────────────────────────
    seen_person_ids: set[str] = set()
    company_elf = ca_act_elf(act_name)

    for idx, director in enumerate(directors):
        first = (director.get("firstName") or "").strip()
        middle = (director.get("middleName") or "").strip()
        last = (director.get("lastName") or "").strip()
        full_name = " ".join(p for p in [first, middle, last] if p)
        if not full_name:
            continue

        person_local_id = f"{corp_id}:director:{idx}:{full_name.lower()}"

        if person_local_id not in seen_person_ids:
            person_stmt = make_person_statement(
                source_id="corporations_canada",
                local_id=person_local_id,
                full_name=full_name,
                source_url=source_url,
            )
            yield person_stmt
            seen_person_ids.add(person_local_id)
        else:
            person_stmt = {"recordId": _stable_id("corporations_canada", "person", person_local_id)}

        interests: list[dict[str, Any]] = [
            mark_role({
                "type": "seniorManagingOfficial",
                "directOrIndirect": "direct",
                "beneficialOwnershipOrControl": False,
                "details": "Director",
            }, CA_OOR, company_elf, "director")
        ]

        yield make_relationship_statement(
            source_id="corporations_canada",
            local_id=f"{corp_id}:director:{idx}",
            subject_statement_id=company_stmt_id,
            interested_party_statement_id=person_stmt["recordId"],
            interested_party_type="person",
            interests=interests,
            source_url=source_url,
        )

    # ── 3. Individuals with significant control ───────────────────────────
    yield from _cc_isc_statements(
        corp_id, company_stmt_id, bundle.get("control_statements") or [], source_url
    )


# ----------------------------------------------------------------------
# Federal Grants and Contributions (grants_canada)
# ----------------------------------------------------------------------

_GC_SOURCE = "grants_canada"

#: Said on every statement: what the disclosure is, and that it is context.
GRANTS_CANADA_NOTE = (
    "Read from the Government of Canada's proactive disclosure of grants and "
    "contributions (open.canada.ca), where federal departments publish the "
    "agreements they made, by the Business Number the department entered. "
    "Public funding describes money agreed with government; it is not "
    "ownership or control, and not a finding against the recipient."
)


def _gc_cad(value: int) -> str:
    """Published values summed in full — ``CAD 2,344,062``, never rounded."""
    return f"CAD {value:,}"


def grants_canada_note(bundle: dict[str, Any]) -> str:
    """The recipient's agreements in one note: how many, the sum of their
    published values, when, and with which departments."""
    from ...findings import human_date

    recipient = bundle.get("recipient") or {}
    n = int(recipient.get("agreements") or 0)
    text = (
        f"{n:,} federal {'agreement' if n == 1 else 'agreements'} disclosed, with "
        f"published values summing to {_gc_cad(int(recipient.get('value_cad') or 0))} "
        "(OpenCheck's sum of the latest value of each agreement, not money paid)"
    )
    first = human_date(recipient.get("first_start"))
    last = human_date(recipient.get("last_start"))
    if first and last and first != last:
        text += f", the agreements starting between {first} and {last}"
    elif last:
        text += f", starting {last}"
    departments = [d for d in bundle.get("departments") or [] if d.get("department")]
    if departments:
        listed = "; ".join(f"{d['department']} ({d['agreements']:,})" for d in departments)
        text += f". Most often with: {listed}"
    text += "."
    cut = bundle.get("cut")
    if cut:
        text += f" File of {human_date(cut) or cut}."
    return text


def _stop(text: str) -> str:
    """``text`` closed by one full stop: a company name often ends in its own."""
    return text if text.endswith(".") else text + "."


def grants_canada_names_note(bundle: dict[str, Any]) -> str | None:
    """Said when no name the departments entered agrees with the company's:
    the Business Number is the link, and the names are the departments'."""
    names = [n for n in (bundle.get("recipient") or {}).get("names") or [] if n]
    if bundle.get("names_agree") is not False or not names:
        return None
    return (
        "The departments entered this Business Number under names that differ "
        f"from the company's: {_stop('; '.join(names))} It may be a former or "
        "other-language name, or a department may have entered the wrong "
        "number; the link is the Business Number as entered."
    )


@content_addressed
def map_grants_canada(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a GrantsCanadaAdapter bundle to BODS v0.4: one entity statement
    for the recipient, with notes (the SEAO rule: the agreements are listed on
    the card, never drawn). A stub or no agreement yields nothing.

    The Business Number is the file's own column for the recipient, so it is
    asserted (``CA-BN``). No jurisdiction: the file does not say where a
    recipient was constituted. Nothing else is drawn: no person, no
    relationship.
    """
    from ..annotations import annotate, commenting
    from ..statements import record_date

    recipient = bundle.get("recipient") if bundle else None
    if not recipient:
        return
    bn = str(bundle.get("bn") or "").strip()
    if not re.fullmatch(r"\d{9}", bn):
        return
    names = [n for n in recipient.get("names") or [] if n]
    name = str(bundle.get("legal_name") or "").strip() or (names[0] if names else "")
    entity = make_entity_statement(
        source_id=_GC_SOURCE,
        local_id=bn,
        name=name or f"Business Number {bn}",
        identifiers=[{
            "id": bn,
            "scheme": "CA-BN",
            "schemeName": "Canada Revenue Agency Business Number",
        }],
        source_url=bundle.get("link") or None,
        # The latest agreement the departments published for this recipient.
        statement_date=record_date(recipient.get("last_start")),
    )
    notes = [
        commenting("/recordDetails", GRANTS_CANADA_NOTE),
        commenting("/recordDetails", grants_canada_note(bundle)),
    ]
    names_note = grants_canada_names_note(bundle)
    if names_note:
        notes.append(commenting("/recordDetails", names_note))
    annotate(entity, *notes)
    yield entity


# ----------------------------------------------------------------------
# FINTRAC — Money Services Business registry (the FINTRAC MSB ticket)
# ----------------------------------------------------------------------

_FM_SOURCE = "fintrac_msb"

FINTRAC_MSB_NOTE = (
    "Read from FINTRAC's registry of money services businesses, which every "
    "business offering money services in Canada must join under the Proceeds "
    "of Crime (Money Laundering) and Terrorist Financing Act. Matched to the "
    "company by its jurisdiction and incorporation number. A registration "
    "says what the business is allowed to do, not who owns or controls it; a "
    "revocation is FINTRAC's action, which the registry does not explain."
)

#: The scheme the company's incorporation number is written under, by GLEIF
#: RA: the schemes the GLEIF mapper writes for the same registers
#: (``gleif_registration_scheme``; ``tests/test_fintrac_msb.py`` pins that
#: they agree), so the two statements carry the same identifier.
_FM_SCHEMES: dict[str, tuple[str, str]] = {
    "RA000072": ("CA-CC", "Canada Corporation Number (Corporations Canada)"),
    "RA000081": ("CA-QC", "Registraire des entreprises du Québec"),
    # The other provinces and territories: the GLEIF mapper's RA-code
    # fallback (no org-id scheme; never CA-CC, never REG-CA).
    **{
        f"RA0000{n}": (f"RA0000{n}", f"GLEIF Registration Authorities List — RA0000{n}")
        for n in (73, 74, 75, 76, 77, 78, 79, 80, 82, 83, 84, 85)
    },
}


#: The registry keeps the expiry date a registration was given even when it
#: ended sooner, so only an Expired one is said to have expired on it.
_FM_EXPIRY_WORDS = {"Registered": "expiring", "Expired": "expired"}


def _fm_registration_sentence(reg: dict[str, Any]) -> str:
    """One registration in words: number, status, its dates, services."""
    from ...findings import human_date

    parts = [f"Registration {reg.get('registration')}: {str(reg.get('status') or '').lower()}"]
    for field, words in (
        ("initial", "first approved"),
        ("expiry", _FM_EXPIRY_WORDS.get(str(reg.get("status")), "due to expire")),
        ("ceased", "ceased"),
        ("revoked", "revoked by FINTRAC"),
    ):
        when = human_date(reg.get(field))
        if when:
            parts.append(f"{words} {when}")
    text = ", ".join(parts)
    services = [s for s in reg.get("services") or [] if s]
    if services:
        text = f"{_stop(text)} Services: {', '.join(services)}"
    if reg.get("operating_name") and reg.get("operating_name") != reg.get("legal_name"):
        text = f"{_stop(text)} Operating as {reg['operating_name']}"
    if reg.get("foreign_msb"):
        text = f"{_stop(text)} Registered as a foreign money services business"
    return _stop(text)


def fintrac_msb_names_note(bundle: dict[str, Any]) -> str | None:
    """Said when no legal name FINTRAC holds agrees with the company's: the
    number is the link, and a renamed numbered company is the usual case."""
    names = [n for n in bundle.get("names") or [] if n]
    if bundle.get("names_agree") is not False or not names:
        return None
    return (
        "FINTRAC holds this incorporation number under names that differ from "
        f"the company's: {_stop('; '.join(names))} It may be a former name; the link "
        "is the jurisdiction and number as FINTRAC files them."
    )


@content_addressed
def map_fintrac_msb(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a FintracMsbAdapter bundle to BODS v0.4: one entity statement for
    the company, with a note per registration. A stub yields nothing.

    The incorporation number and its jurisdiction are FINTRAC's own columns,
    so both are asserted, with each MSB registration number (scheme
    ``CA-FINTRAC-MSB``). No person, no relationship: a registration is not
    ownership or control.
    """
    from ...findings import human_date
    from ..annotations import annotate, commenting
    from ..statements import record_date

    if not bundle or bundle.get("is_stub"):
        return
    regs = [r for r in bundle.get("registrations") or [] if isinstance(r, dict)]
    ra = str(bundle.get("ra") or "")
    number = str(bundle.get("number_key") or "")
    if not regs or not ra or not number:
        return
    if ra not in _FM_SCHEMES:
        return
    scheme, scheme_name = _FM_SCHEMES[ra]
    filed = str(regs[0].get("incorporation_number") or "").strip()
    # Federal and Québec numbers as their registers write them; a provincial
    # number as FINTRAC files it (``BC0811357``).
    company_id = (
        number.zfill(10) if ra == "RA000081"
        else number if ra == "RA000072"
        else filed or number
    )
    identifiers = [{"id": company_id, "scheme": scheme, "schemeName": scheme_name}]
    for reg in regs:
        identifiers.append({
            "id": str(reg["registration"]),
            "scheme": "CA-FINTRAC-MSB",
            "schemeName": "FINTRAC Money Services Business registration number",
        })
    from ...sources.fintrac_msb import PROVINCES

    subdivision = next((sub for r, sub in PROVINCES.values() if r == ra), None)
    jurisdiction = (
        ("Canada", "CA") if ra == "RA000072"
        else (f"{bundle.get('jurisdiction')}, Canada", subdivision) if subdivision
        else None
    )
    name = str(bundle.get("legal_name") or "").strip() or str(bundle.get("name") or "").strip()
    events = [
        d for r in regs for d in (r.get("revoked"), r.get("ceased"), r.get("initial")) if d
    ]
    entity = make_entity_statement(
        source_id=_FM_SOURCE,
        local_id=f"{ra}:{number}",
        name=name or f"Incorporation number {filed or number}",
        identifiers=identifiers,
        jurisdiction=jurisdiction,
        founding_date=regs[0].get("incorporated") or None,
        source_url=bundle.get("link") or None,
        # The latest event the registry dates for this company.
        statement_date=record_date(max(events) if events else None),
    )
    notes = [commenting("/recordDetails", FINTRAC_MSB_NOTE)]
    notes.extend(commenting("/recordDetails", _fm_registration_sentence(r)) for r in regs)
    names_note = fintrac_msb_names_note(bundle)
    if names_note:
        notes.append(commenting("/recordDetails", names_note))
    cut = bundle.get("cut")
    if cut:
        notes.append(commenting("/recordDetails", f"File of {human_date(cut) or cut}."))
    annotate(entity, *notes)
    yield entity
