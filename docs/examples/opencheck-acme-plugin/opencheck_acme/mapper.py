"""Acme Registry Data → BODS v0.4.

Statements are built with OpenCheck's factories (``opencheck.bods.statements``)
and never by hand; a party is referenced by the ``recordId`` its factory
returned; a country is an ISO 3166 code or a name alone; an identifier always
has a scheme; a shareholder is a ``shareholding``, never a beneficial owner,
unless the record says it is one. OpenCheck makes each statement's id name its
content when it takes the plugin in, so no decorator is needed here.
"""

from __future__ import annotations

from typing import Any, Iterable

from opencheck.bods import liveness as _liveness
from opencheck.bods.statements import (
    SOURCE_NAMES,
    _addr,
    _country_obj,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    record_date,
)

from .adapter import SOURCE_ID

_LIVE = ("active",)
_PENDING = ("in_liquidation", "dormant")
_TERMINAL = ("dissolved",)


def _register_identifier(country: str | None, number: str | None) -> dict[str, str] | None:
    """A national register number, under ``REG-<country>``: OpenCheck reads
    that scheme as "the number on <country>'s register", so it agrees with
    GLEIF's and the register's own statements of the same number."""
    code = (_country_obj(country or "") or {}).get("code")
    if not code or not number:
        return None
    return {"id": str(number), "scheme": f"REG-{code}"}


def _jurisdiction(country: str | None) -> tuple[str, str | None] | None:
    obj = _country_obj(country or "")
    return (obj["name"], obj.get("code")) if obj else None


def map_acme_registry(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a ``fetch`` bundle; nothing for a stub or a bundle with no record."""
    if not bundle or bundle.get("is_stub"):
        return
    company: dict[str, Any] = bundle.get("company") or {}
    if not company.get("id") or not company.get("name"):
        return
    statement_date = record_date(company.get("updated_at"))
    identifiers = [
        i
        for i in (
            {"id": company["lei"], "scheme": "XI-LEI", "schemeName": "Global Legal Entity Identifier Index"}
            if company.get("lei") else None,
            _register_identifier(company.get("country"), company.get("number")),
        )
        if i
    ]
    address = company.get("address") or {}
    subject = make_entity_statement(
        source_id=SOURCE_ID,
        local_id=str(company["id"]),
        name=str(company["name"]),
        jurisdiction=_jurisdiction(company.get("country")),
        identifiers=identifiers,
        founding_date=record_date(company.get("incorporated_on")),
        addresses=(
            [_addr("registered", address["line"], address.get("country") or "")]
            if address.get("line") else []
        ),
        statement_date=statement_date,
    )
    _liveness.apply_register_status(
        subject,
        source_label=SOURCE_NAMES[SOURCE_ID],
        liveness=_liveness.classify(
            company.get("status"), live=_LIVE, pending=_PENDING, terminal=_TERMINAL
        ),
        raw=company.get("status") or None,
        since=company.get("dissolved_on"),
    )
    yield subject

    for holder in company.get("shareholders") or []:
        if not isinstance(holder, dict) or not holder.get("id") or not holder.get("name"):
            continue
        local = f"{company['id']}:{holder['id']}"
        if holder.get("kind") == "company":
            identifier = _register_identifier(holder.get("country"), holder.get("number"))
            party = make_entity_statement(
                source_id=SOURCE_ID,
                local_id=local,
                name=str(holder["name"]),
                jurisdiction=_jurisdiction(holder.get("country")),
                identifiers=[identifier] if identifier else [],
                statement_date=statement_date,
            )
            party_type = "entity"
        else:
            nationality = _country_obj(holder.get("nationality") or "")
            party = make_person_statement(
                source_id=SOURCE_ID,
                local_id=local,
                full_name=str(holder["name"]),
                nationalities=[nationality] if nationality else [],
                statement_date=statement_date,
            )
            party_type = "person"
        yield party
        interest: dict[str, Any] = {
            "type": "shareholding",
            "directOrIndirect": "direct",
            "details": f"Shareholder, as recorded by {SOURCE_NAMES[SOURCE_ID]}",
        }
        if holder.get("share_percent") is not None:
            interest["share"] = {"exact": float(holder["share_percent"])}
        if record_date(holder.get("since")):
            interest["startDate"] = record_date(holder.get("since"))
        yield make_relationship_statement(
            source_id=SOURCE_ID,
            local_id=f"{local}:shareholding",
            subject_statement_id=subject["recordId"],
            interested_party_statement_id=party["recordId"],
            interested_party_type=party_type,
            interests=[interest],
            statement_date=statement_date,
        )
