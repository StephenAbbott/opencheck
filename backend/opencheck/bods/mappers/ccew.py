"""England and Wales — the Charity Commission's Register of Charities → BODS.

One entity statement for the charity and, per current trustee, a person or
entity statement and a board relationship. A charity has no owners: a
trustee is a board member (``boardChair`` for the chair), never
``beneficialOwnershipOrControl``. Stephen's decisions D1–D6 (30 Nov 2026,
the Notion ticket) are in ``sources/ccew.py``'s docstring.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from .. import former_names as _former_names
from .. import liveness as _liveness
from ..annotations import annotate, commenting
from ..statements import (
    SOURCE_NAMES,
    _addr,
    content_addressed,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    record_date,
)

CCEW_SCHEME = "GB-CHC"
CCEW_SCHEME_NAME = "Charity Commission for England and Wales"

#: Stephen, D3 (30 Nov 2026): a charitable company's trustees are its
#: directors at Companies House too, spelled as each register spells them.
#: They are left as separate people and the card says so.
CH_DIRECTORS_NOTE = (
    "This charity is also a company. Companies House lists its directors "
    "separately; a trustee here and a director there are shown as two "
    "people, because the two registers file their names independently."
)

#: Stephen, D2: a linked charity is its own record, with no relationship to
#: the main charity.
LINKED_NOTE = (
    "A linked charity, registered under the main charity's number {number} "
    "with the suffix {suffix}. The register does not say how the two are "
    "related, so no relationship is drawn."
)


def _sentence_day(day: str | None) -> str:
    from ...findings import human_date

    return (human_date(day) or day) if day else ""


@content_addressed
def map_ccew(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a CcewAdapter fetch bundle to BODS v0.4 statements. A note card
    (``not_found``) and a stub yield nothing."""
    from ...sources.ccew import report_label, status_class

    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    key = str(bundle.get("key") or "").strip()
    if not key:
        return
    number = str(bundle.get("reg_no") or key.split("-")[0])
    suffix = int(bundle.get("suffix") or 0)
    name = bundle.get("name") or bundle.get("legal_name") or f"Charity {key}"
    source_url = bundle.get("link") or None

    identifiers = [{"id": key, "scheme": CCEW_SCHEME, "schemeName": CCEW_SCHEME_NAME}]
    company_no = (bundle.get("company_no") or "").strip()
    if company_no:
        identifiers.append({"id": company_no, "scheme": "GB-COH", "schemeName": "Companies House"})

    # Stephen, D4: a town and postcode district, never a street, phone or e-mail.
    place = ", ".join(
        p for p in (bundle.get("locality"), bundle.get("postcode_district")) if p
    )
    addresses = [_addr("alternative", place, "GB")] if place else []

    other_names = bundle.get("other_names") or []
    alternate_names: list[str] = []
    former: list[tuple[str, Any, Any]] = []
    for row in other_names:
        alt = str(row.get("name") or "").strip()
        if not alt or alt.casefold() == str(name).casefold() or alt in alternate_names:
            continue
        alternate_names.append(alt)
        if (row.get("name_type") or "") == "Previous name":
            former.append((alt, None, None))

    charity_type = (bundle.get("charity_type") or "").strip()
    details = "Charity registered in England and Wales"
    if suffix:
        details = "Linked charity registered in England and Wales"
    if charity_type:
        details += f" ({charity_type})"

    # Registration is a CIO's incorporation; for any other charity it is only
    # the day it joined the register, said in a note instead.
    is_cio = bool(bundle.get("is_cio")) or charity_type == "CIO"
    registered_on = record_date(bundle.get("registered_on"))

    entity = make_entity_statement(
        source_id="ccew",
        local_id=key,
        name=name,
        jurisdiction=("United Kingdom", "GB"),
        identifiers=identifiers,
        founding_date=registered_on if is_cio else None,
        addresses=addresses,
        alternate_names=alternate_names,
        entity_type="registeredEntity",
        entity_details=details,
        source_url=source_url,
    )
    annotate(entity, *_former_names.former_name_annotations(alternate_names, former))

    cls = status_class(bundle)
    status = (bundle.get("status") or "").strip()
    reason = (bundle.get("removal_reason") or "").strip()
    raw_status = f"{status} ({reason})" if status == "Removed" and reason else status
    _liveness.apply_register_status(
        entity,
        source_label=SOURCE_NAMES["ccew"],
        liveness=_liveness.classify(
            cls, live=("live",), pending=("pending",), terminal=("terminal",)
        ),
        raw=raw_status or None,
        since=bundle.get("removed_on") if cls == "terminal" else None,
    )

    notes: list[dict[str, Any] | None] = []
    if registered_on and not is_cio:
        notes.append(commenting(
            "/recordDetails",
            f"Registered as a charity on {_sentence_day(registered_on)}; the "
            "register does not say when the body was founded.",
        ))
    if status == "Removed" and cls != "terminal":
        removed = _sentence_day(bundle.get("removed_on"))
        notes.append(commenting(
            "/recordDetails",
            "Removed from the register of charities"
            + (f" on {removed}" if removed else "")
            + (f" ({reason})" if reason else "")
            + ". Removal takes a body off the register; it does not by "
            "itself mean the body ceased to exist.",
        ))
    if suffix:
        notes.append(commenting("/recordDetails", LINKED_NOTE.format(number=number, suffix=suffix)))
    if company_no and status == "Registered":
        notes.append(commenting("/recordDetails", CH_DIRECTORS_NOTE))
    for event in bundle.get("events") or []:
        kind = event.get("event_type")
        if kind not in ("Asset transfer out", "Asset transfer in"):
            continue
        other = str(event.get("assoc_name") or "").strip() or "another charity"
        other_no = str(event.get("assoc_reg_no") or "").strip()
        if other_no and other_no != "0":
            other += f" (charity {other_no})"
        day = _sentence_day(event.get("day"))
        verb = "Assets transferred to" if kind == "Asset transfer out" else "Assets received from"
        notes.append(commenting(
            "/recordDetails", f"{verb} {other}" + (f" on {day}" if day else "") + "."
        ))
    # Stephen, D6: a regulatory report is a note and a finding, never a signal.
    for report in bundle.get("reports") or []:
        day = _sentence_day(report.get("day"))
        note = commenting(
            "/recordDetails",
            f"{report_label(report.get('name'))} published by the Charity Commission"
            + (f" on {day}" if day else "") + ".",
        )
        if report.get("url"):
            note["url"] = report["url"]
        notes.append(note)
    annotate(entity, *notes)
    yield entity
    charity_id = entity["recordId"]

    seen: set[str] = set()
    for idx, trustee in enumerate(bundle.get("trustees") or []):
        full_name = str(trustee.get("name") or "").strip()
        if not full_name:
            continue
        tid = str(trustee.get("trustee_id") or "").strip() or f"row{idx}"
        if tid in seen:
            continue
        seen.add(tid)
        is_org = (trustee.get("kind") or "").upper() == "O"
        party_local = f"{key}:trustee:{tid}"
        if is_org:
            party = make_entity_statement(
                source_id="ccew",
                local_id=party_local,
                name=full_name,
                # The register files no country for a trustee (Phase 295).
                jurisdiction=None,
                source_url=source_url,
            )
        else:
            party = make_person_statement(
                source_id="ccew",
                local_id=party_local,
                full_name=full_name,
                source_url=source_url,
            )
        yield party
        chair = bool(trustee.get("is_chair"))
        interest: dict[str, Any] = {
            "type": "boardChair" if chair else "boardMember",
            "directOrIndirect": "direct",
            "beneficialOwnershipOrControl": False,
            "details": "Chair of the trustees" if chair else "Trustee",
        }
        appointed = record_date(trustee.get("appointed_on"))
        if appointed:
            interest["startDate"] = appointed
        yield make_relationship_statement(
            source_id="ccew",
            local_id=f"{key}:trustee-rel:{tid}",
            subject_statement_id=charity_id,
            interested_party_statement_id=party["recordId"],
            interested_party_type="entity" if is_org else "person",
            interests=[interest],
            source_url=source_url,
        )
