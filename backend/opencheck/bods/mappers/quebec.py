"""Quebec — the Registre des entreprises (REQ open data) → BODS.

One entity statement per enterprise: the NEQ under ``CA-QC``, current and
former names, the legal form and regime, the constitution date, the head
office, the registration status, and notes for what the open data says that
BODS has no field for (bankruptcy, a unanimous shareholder agreement, merger
and split partners, continuations). The REQ publishes no directors,
shareholders or beneficial owners in its open data, so nothing else is drawn.
Merger and split partners are named in a note, never related (decision 6,
the ClimateTRACE successor rule).
"""

from __future__ import annotations

from typing import Any, Iterable

from .. import liveness as _liveness
from ..statements import SOURCE_NAMES, _addr, content_addressed, make_entity_statement, record_date


def _req_day(day: str | None) -> str:
    from ...findings import human_date

    return (human_date(day) or day) if day else ""


def req_entity_details(bundle: dict[str, Any]) -> str:
    """The legal form in English, then the regime in the register's words."""
    from ...sources.req_quebec import FORM_WORDS

    form = str(bundle.get("form") or "")
    text = FORM_WORDS.get(form, form or "Enterprise registered in Quebec")
    text = text[:1].upper() + text[1:]
    regime = " ".join(str(bundle.get("regime_words") or "").split())
    return f"{text}; {regime}" if regime else text


def req_related_sentence(row: dict[str, Any]) -> str:
    """One merger or split partner, in words: "Amalgamation effective
    1 January 1994: SOCIÉTÉ … (NEQ 1140000069) was a component of this
    enterprise"."""
    from ...sources.req_quebec import RELATION_WORDS

    code = str(row.get("code") or "").upper()
    kind = RELATION_WORDS.get(code, code.lower() or "relationship")
    when = _req_day(row.get("effective_on"))
    head = f"{kind[:1].upper()}{kind[1:]}" + (f" effective {when}" if when else "")
    name = " ".join(str(row.get("related_name") or "").split())
    neq = str(row.get("related_neq") or "")
    who = ", ".join(x for x in (name, f"NEQ {neq}" if neq else "") if x) or "an enterprise the register does not name"
    if row.get("direction") == "result":
        return f"{head}: this enterprise is recorded as a component of {who}."
    return f"{head}: {who} is recorded as a component of this enterprise."


def req_change_sentence(row: dict[str, Any]) -> str:
    """A continuation or transformation, in words."""
    from ...sources.req_quebec import CHANGE_WORDS

    kind = CHANGE_WORDS.get(str(row.get("kind") or "").upper(), "change of regime")
    parts = [f"{kind[:1].upper()}{kind[1:]}"]
    when = _req_day(row.get("effective_on"))
    if when:
        parts.append(f"on {when}")
    regime = " ".join(str(row.get("regime_words") or "").split())
    if regime:
        parts.append(f"under {regime}")
    place = " ".join(str(row.get("place") or "").split())
    if place:
        parts.append(f"at {place}")
    return " ".join(parts) + "."


@content_addressed
def map_req_quebec(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a ReqQuebecAdapter fetch bundle to one BODS v0.4 entity statement.
    A note card (not in the index, a name that disagrees) and a stub yield
    nothing."""
    from ...sources.req_quebec import (
        LAG_NOTE,
        REQ_SCHEME,
        REQ_SCHEME_NAME,
        STATUS_WORDS,
        regime_jurisdiction,
        status_class,
    )
    from .. import former_names as _former_names
    from ..annotations import annotate, commenting, pointer, transformation

    if not bundle or bundle.get("is_stub") or bundle.get("not_found") or bundle.get("name_mismatch"):
        return
    neq = str(bundle.get("neq") or "").strip()
    if not neq:
        return
    withheld = bool(bundle.get("name_withheld"))
    name = str(bundle.get("name") or "").strip() or f"NEQ {neq}"

    alternate_names: list[str] = []
    former: list[tuple[str, Any, Any]] = []
    for row in bundle.get("names") or []:
        for text in (row.get("name"), row.get("other_language")):
            text = " ".join(str(text or "").split())
            if not text or text.casefold() == name.casefold() or text in alternate_names:
                continue
            alternate_names.append(text)
            if row.get("status") == "A":
                former.append((text, row.get("end_on"), row.get("start_on")))

    jurisdiction = regime_jurisdiction(bundle.get("regime_words"))
    address = " ".join(str(bundle.get("address") or "").split())
    entity = make_entity_statement(
        source_id="req_quebec",
        local_id=neq,
        name=name,
        jurisdiction=jurisdiction,
        identifiers=[{"id": neq, "scheme": REQ_SCHEME, "schemeName": REQ_SCHEME_NAME}],
        founding_date=record_date(bundle.get("constituted_on")),
        addresses=[_addr("registered", address, "CA")] if address else [],
        alternate_names=alternate_names,
        entity_type="registeredEntity",
        entity_details=req_entity_details(bundle),
        source_url=bundle.get("link") or None,
    )
    annotate(entity, *_former_names.former_name_annotations(alternate_names, former))

    status = str(bundle.get("status") or "").strip().upper()
    words = STATUS_WORDS.get(status, status)
    cls = status_class(bundle)
    _liveness.apply_register_status(
        entity,
        source_label=SOURCE_NAMES["req_quebec"],
        liveness=_liveness.classify(cls, live=("live",)),
        raw=words or None,
    )

    notes: list[dict[str, Any] | None] = [
        commenting("/recordDetails", LAG_NOTE.format(cut=_req_day(bundle.get("cut")) or "an unstated day")),
    ]
    if withheld:
        notes.append(transformation(
            pointer("recordDetails", "name"),
            "The Registre des entreprises' open data publishes no legal name for a "
            "sole proprietorship, only the names it trades under; this is the legal "
            "name GLEIF holds for the LEI.",
        ))
    if status and cls != "live":
        since = _req_day(bundle.get("status_on"))
        notes.append(commenting(
            "/recordDetails",
            f"Registration status: {words}" + (f", since {since}" if since else "")
            + ". A strike-off can be revoked, and the open data does not say whether the enterprise was dissolved.",
        ))
    if bundle.get("bankrupt"):
        notes.append(commenting(
            "/recordDetails", "The Registre des entreprises marks this enterprise as bankrupt.",
        ))
    if bundle.get("shareholder_agreement"):
        notes.append(commenting(
            "/recordDetails",
            "The register records a unanimous shareholder agreement"
            + (
                " that withdraws all the board of directors' powers"
                if bundle.get("board_powers_withdrawn") else ""
            )
            + "; the open data does not publish the agreement or the shareholders.",
        ))
    for row in bundle.get("related") or []:
        notes.append(commenting("/recordDetails", req_related_sentence(row)))
    for row in bundle.get("changes") or []:
        notes.append(commenting("/recordDetails", req_change_sentence(row)))
    annotate(entity, *notes)
    yield entity
