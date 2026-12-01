"""Spain — BORME Section A acts → BODS.

``mapper.py`` re-exports every name here. The bundle is what
``BormeAdapter.fetch`` adds up from the acts the index holds for one register
sheet (``company_state``); this module turns it into statements:

* the company — name, former names, the latest registered office, the
  formation date where the formation was published inside the window, and
  the register status only where an act states one (extinguished → terminal,
  dissolved → pending); otherwise none, because a gazette of changes never
  says a company is active;
* each officer the acts leave appointed (decision B) — a person, or an
  entity told by its name, with **no jurisdiction** (BORME files none for an
  officer, Phase 295) — and one relationship per role;
* the sole shareholder of a single-member company (decision A): a
  ``shareholding`` of exactly 100 %, ``beneficialOwnershipOrControl`` left
  unset (a socio único may itself be owned), and every earlier sole
  shareholder as a closed holding (Phase 317: ended ownership is emitted,
  ended offices are not).

No ISO 5009 role code is written: the role labels do not name the company's
legal form, and the code-list rule leaves a value uncoded when no code
clearly fits.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from .. import liveness as _liveness
from ..annotations import annotate, commenting, entry_date_as_start, pointer
from ..officer_roles import mark_officer
from ..statements import (
    SOURCE_NAMES,
    _addr,
    content_addressed,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    record_date,
)

ES_SHEET_SCHEME = "ES-RM-HOJA"
ES_SHEET_SCHEME_NAME = (
    "Hoja registral — sheet number at a provincial Registro Mercantil, as "
    "published in BORME (province code and number)"
)

#: Role → (interest type, officer-marked). Administrators and managing
#: directors manage the company; board members and the chair sit on its
#: board; a secretary, liquidator or a legal-person officer's representative
#: has no v0.4 role code and is ``otherInfluenceOrControl`` marked as an
#: officer (the Phase 340 rule, so the canvas draws a role, not control).
_ES_ROLE_INTERESTS: dict[str, tuple[str, bool]] = {
    "sole_administrator": ("seniorManagingOfficial", False),
    "several_administrator": ("seniorManagingOfficial", False),
    "joint_administrator": ("seniorManagingOfficial", False),
    "managing_director": ("seniorManagingOfficial", False),
    "board_member": ("boardMember", False),
    "vice_chair": ("boardMember", False),
    "chair": ("boardChair", False),
    "secretary": ("otherInfluenceOrControl", True),
    "vice_secretary": ("otherInfluenceOrControl", True),
    "liquidator": ("otherInfluenceOrControl", True),
    "representative": ("otherInfluenceOrControl", True),
}

_ES_REGISTER = "BORME"
_ES_ENTRY_FIELD = "the inscription date of the act that published it"


def _officer_interest(officer: dict[str, Any]) -> dict[str, Any]:
    from ...sources.borme import role_words

    role = officer.get("role") or ""
    kind, marked = _ES_ROLE_INTERESTS.get(role, ("otherInfluenceOrControl", True))
    words = role_words(role)
    since = officer.get("since")
    if officer.get("first_seen_as") == "reelected":
        how = f"re-elected per BORME (inscription {since})"
    else:
        how = f"appointed per BORME (inscription {since})"
    if officer.get("reelected") and officer.get("first_seen_as") != "reelected":
        how += f", re-elected {officer['reelected']}"
    interest: dict[str, Any] = {
        "type": kind,
        "directOrIndirect": "direct",
        "beneficialOwnershipOrControl": False,
        "details": f"{words}: {how}; no removal published since. OpenCheck's reading of the acts.",
    }
    if since:
        interest["startDate"] = since
    if marked:
        mark_officer(interest, words.split(" (")[0])
    return interest


def _sole_interest(holder: dict[str, Any]) -> dict[str, Any]:
    interest: dict[str, Any] = {
        "type": "shareholding",
        "directOrIndirect": "direct",
        "share": {"exact": 100.0},
        "details": (
            "Sole shareholder (socio único) of a single-member company, as "
            "declared in BORME. Says nothing about who owns the sole "
            "shareholder."
        ),
    }
    if holder.get("since"):
        interest["startDate"] = holder["since"]
    if holder.get("until"):
        interest["endDate"] = holder["until"]
    return interest


@content_addressed
def map_borme(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a BormeAdapter fetch bundle to BODS v0.4 statements.

    A note card (``not_found``) and a stub yield nothing.
    """
    from ...sources.borme import OFFICERS_NOTE, is_organisation, name_key

    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    sheet = (bundle.get("sheet") or "").strip()
    if not sheet:
        return
    name = bundle.get("name") or bundle.get("legal_name") or f"hoja {sheet}"
    source_url = bundle.get("link") or None
    statement_date = record_date(bundle.get("last_published"))

    addresses = []
    if bundle.get("address"):
        addresses.append(_addr("registered", str(bundle["address"]), "ES"))

    company = make_entity_statement(
        source_id="borme",
        local_id=sheet,
        name=name,
        jurisdiction=("Spain", "ES"),
        identifiers=[{"id": sheet, "scheme": ES_SHEET_SCHEME, "schemeName": ES_SHEET_SCHEME_NAME}],
        founding_date=bundle.get("founded") or None,
        addresses=addresses,
        alternate_names=[n for n in bundle.get("former_names") or [] if n and n != name],
        source_url=source_url,
        statement_date=statement_date,
    )
    cls = (bundle.get("status_class") or "unknown").strip()
    _liveness.apply_register_status(
        company,
        source_label=SOURCE_NAMES["borme"],
        liveness=_liveness.classify(cls, pending=("pending",), terminal=("terminal",)),
        raw=bundle.get("status_label") or None,
        since=bundle.get("status_date") or None,
    )
    notes = [commenting(pointer("recordDetails"), OFFICERS_NOTE)]
    if bundle.get("founded"):
        notes.append(
            commenting(
                pointer("recordDetails", "foundingDate"),
                "The inscription date of the company's formation in the "
                "Registro Mercantil, as published in BORME; a Spanish company "
                "acquires legal personality on inscription.",
            )
        )
    if bundle.get("sheet_closed"):
        notes.append(
            commenting(
                pointer("recordDetails"),
                f"BORME published a provisional closure of the register sheet "
                f"on {bundle['sheet_closed']}; the register accepts no further "
                "entries for the company until it is reopened.",
            )
        )
    for succession in bundle.get("successions") or []:
        notes.append(
            commenting(
                pointer("recordDetails"),
                f"BORME names {', '.join(succession.get('parties') or [])} in a "
                f"{str(succession.get('kind') or '').replace('_', ' ')} inscribed "
                f"{succession.get('date')}. Named, not related: the act does not "
                "say which way the business passed.",
            )
        )
    if bundle.get("earlier_sheets"):
        notes.append(
            commenting(
                pointer("recordDetails"),
                "The same name has an earlier register sheet ("
                + ", ".join(bundle["earlier_sheets"])
                + "), whose acts end before this one's begin — the sheet a "
                "company leaves when it moves its registered office to another "
                "province. Only this sheet's acts are read here.",
            )
        )
    annotate(company, *notes)
    yield company
    company_id = company["recordId"]

    parties: dict[str, tuple[str, str]] = {}

    def _party(full_name: str) -> Iterable[dict[str, Any]]:
        key = name_key(full_name) or full_name.upper()
        if key in parties:
            return
        local = f"{sheet}:party:{key}"
        if is_organisation(full_name):
            party = make_entity_statement(
                source_id="borme", local_id=local, name=full_name,
                jurisdiction=None, source_url=source_url,
            )
            parties[key] = (party["recordId"], "entity")
        else:
            party = make_person_statement(
                source_id="borme", local_id=local, full_name=full_name, source_url=source_url,
            )
            parties[key] = (party["recordId"], "person")
        yield party

    for officer in bundle.get("officers") or []:
        full_name = (officer.get("name") or "").strip()
        if not full_name:
            continue
        yield from _party(full_name)
        record_id, party_type = parties[name_key(full_name) or full_name.upper()]
        relationship = make_relationship_statement(
            source_id="borme",
            local_id=f"{sheet}:officer:{officer.get('role')}:{name_key(full_name)}",
            subject_statement_id=company_id,
            interested_party_statement_id=record_id,
            interested_party_type=party_type,
            interests=[_officer_interest(officer)],
            source_url=source_url,
            statement_date=statement_date,
        )
        if officer.get("since"):
            annotate(relationship, entry_date_as_start(_ES_REGISTER, _ES_ENTRY_FIELD))
        yield relationship

    holders = list(bundle.get("former_sole_shareholders") or [])
    if bundle.get("sole_shareholder"):
        holders.append(bundle["sole_shareholder"])
    for holder in holders:
        full_name = (holder.get("name") or "").strip()
        if not full_name:
            continue
        yield from _party(full_name)
        record_id, party_type = parties[name_key(full_name) or full_name.upper()]
        relationship = make_relationship_statement(
            source_id="borme",
            local_id=f"{sheet}:sole:{name_key(full_name)}:{holder.get('since') or ''}",
            subject_statement_id=company_id,
            interested_party_statement_id=record_id,
            interested_party_type=party_type,
            interests=[_sole_interest(holder)],
            source_url=source_url,
            statement_date=statement_date,
        )
        if holder.get("since"):
            annotate(relationship, entry_date_as_start(_ES_REGISTER, _ES_ENTRY_FIELD))
        yield relationship
