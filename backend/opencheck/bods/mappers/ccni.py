"""Northern Ireland — the Charity Commission for Northern Ireland's Register of Charities → BODS.

One entity statement for the charity and, per trustee named on its register
page, a person (or entity) statement and a board relationship. A charity has
no owners: a trustee is a board member, never
``beneficialOwnershipOrControl``. Stephen's decisions D1–D6 (1 Dec 2026, the
Notion ticket) are in ``sources/ccni.py``'s docstring.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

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

CCNI_SCHEME = "GB-NIC"
CCNI_SCHEME_NAME = "Charity Commission for Northern Ireland"

#: Said on every trustee: the page lists names only.
CCNI_TRUSTEE_NOTE = (
    "Named on the charity's page on the Charity Commission for Northern "
    "Ireland's register, which lists trustee names only — often with "
    "initials or a title — and no appointment date."
)


def _ni_sentence_day(day: str | None) -> str:
    from ...findings import human_date

    return (human_date(day) or day) if day else ""


@content_addressed
def map_ccni(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a CcniAdapter fetch bundle to BODS v0.4 statements. A note card
    (``not_found``) and a stub yield nothing."""
    from ...sources.ccni import status_class

    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    number = str(bundle.get("reg_no") or "").strip()
    if not number:
        return
    name = bundle.get("name") or bundle.get("legal_name") or f"Charity {number}"
    source_url = bundle.get("link") or None

    # Stephen, D4: the town only.
    place = str(bundle.get("locality") or "").strip()
    addresses = [_addr("alternative", place, "GB")] if place else []

    # The export's one "other name" is not dated or typed: an alternative
    # name, never asserted as a former one.
    alternate_names: list[str] = []
    other = str(bundle.get("other_name") or "").strip()
    if other and other.casefold() != str(name).casefold():
        alternate_names.append(other)

    details = "Charity registered in Northern Ireland"
    governing = str(bundle.get("governing_document") or "").strip()
    if governing:
        details += f" (governing document: {governing.lower()})"

    entity = make_entity_statement(
        source_id="ccni",
        local_id=number,
        name=name,
        jurisdiction=("United Kingdom", "GB"),
        identifiers=[{"id": number, "scheme": CCNI_SCHEME, "schemeName": CCNI_SCHEME_NAME}],
        addresses=addresses,
        alternate_names=alternate_names,
        entity_type="registeredEntity",
        entity_details=details,
        source_url=source_url,
    )

    status = str(bundle.get("status") or "").strip()
    cls = status_class(bundle)
    _liveness.apply_register_status(
        entity,
        source_label=SOURCE_NAMES["ccni"],
        liveness=_liveness.classify(cls, live=("live",)),
        raw=status or None,
    )

    notes: list[dict[str, Any] | None] = []
    registered_on = record_date(bundle.get("registered_on"))
    if registered_on:
        notes.append(commenting(
            "/recordDetails",
            f"Registered as a charity on {_ni_sentence_day(registered_on)}; the "
            "register does not say when the body was founded. Northern "
            "Ireland's register opened in December 2013.",
        ))
    if status == "Removed":
        removed = _ni_sentence_day(bundle.get("removed_on"))
        notes.append(commenting(
            "/recordDetails",
            "Removed from the register of charities"
            + (f" on {removed}" if removed else "")
            + ". The register publishes no reason; removal takes a body off "
            "the register and does not by itself mean it ceased to exist.",
        ))
    named = [t for t in bundle.get("trustees") or [] if str(t.get("name") or "").strip()]
    count = bundle.get("trustee_count")
    if count and not named and status != "Removed":
        notes.append(commenting(
            "/recordDetails",
            f"The register counts {count} trustee{'' if count == 1 else 's'} for "
            "this charity and publishes none of their names, so no trustee is "
            "drawn.",
        ))
    annotate(entity, *notes)
    yield entity
    charity_id = entity["recordId"]

    seen: set[str] = set()
    for trustee in bundle.get("trustees") or []:
        full_name = str(trustee.get("name") or "").strip()
        if not full_name or full_name.casefold() in seen:
            continue
        seen.add(full_name.casefold())
        is_org = (trustee.get("kind") or "").upper() == "O"
        party_local = f"{number}:trustee:{full_name.casefold()}"
        if is_org:
            party = make_entity_statement(
                source_id="ccni",
                local_id=party_local,
                name=full_name,
                # The register files no country for a trustee (Phase 295).
                jurisdiction=None,
                source_url=source_url,
            )
        else:
            party = make_person_statement(
                source_id="ccni",
                local_id=party_local,
                full_name=full_name,
                source_url=source_url,
            )
        annotate(party, commenting("/recordDetails", CCNI_TRUSTEE_NOTE))
        yield party
        yield make_relationship_statement(
            source_id="ccni",
            local_id=f"{number}:trustee-rel:{full_name.casefold()}",
            subject_statement_id=charity_id,
            interested_party_statement_id=party["recordId"],
            interested_party_type="entity" if is_org else "person",
            interests=[{
                "type": "boardMember",
                "directOrIndirect": "direct",
                "beneficialOwnershipOrControl": False,
                "details": "Trustee",
            }],
            source_url=source_url,
        )
