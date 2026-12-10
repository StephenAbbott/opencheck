"""Acme Company Data → BODS v0.4.

Written by ``scripts/new_source.py``; ``bods/mapper.py`` and
``bods/__init__.py`` re-export ``map_acme_data`` (``bods/mapper.py`` re-exports
every name defined here, which is why each one carries the source id: the
names share one namespace with every other source's).

Rules every mapper follows (``docs/adding-a-source.md`` says why):

* build statements with the factories in ``..statements`` and never by hand;
* ``@content_addressed`` on the mapper, so each statement's id follows its
  content;
* a party is referenced by the ``recordId`` its factory returned;
* a country is an ISO 3166 code or a name alone, never a stand-in;
* an identifier always has a scheme;
* a shareholder is a ``shareholding``, never a beneficial owner, unless your
  source states that it is one (``beneficialOwnershipOrControl``).
"""

from __future__ import annotations

from typing import Any, Iterable

from .. import liveness as _liveness
from ..statements import (
    SOURCE_NAMES,
    _addr,
    _country_obj,
    content_addressed,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    record_date,
)

_ACME_DATA_SOURCE = "acme_data"

#: Your API's status words → the three liveness classes. An unlisted word
#: says nothing rather than being guessed.
_ACME_DATA_LIVE = ("active",)
_ACME_DATA_PENDING = ("in_liquidation", "dormant")
_ACME_DATA_TERMINAL = ("dissolved",)


def _acme_data_register_identifier(country: str | None, number: str | None) -> dict[str, str] | None:
    """A national register number, under ``REG-<country>``: OpenCheck reads
    that scheme as "the number on <country>'s register", so it agrees with
    GLEIF's and the register's own statements of the same number."""
    code = (_country_obj(country or "") or {}).get("code")
    if not code or not number:
        return None
    return {"id": str(number), "scheme": f"REG-{code}"}


def _acme_data_jurisdiction(country: str | None) -> tuple[str, str | None] | None:
    obj = _country_obj(country or "")
    if obj is None:
        return None
    return obj["name"], obj.get("code")


@content_addressed
def map_acme_data(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a ``AcmeDataAdapter.fetch`` bundle to BODS statements.

    Nothing for a stub (not read) or a bundle with no record.
    """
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
            if company.get("lei")
            else None,
            _acme_data_register_identifier(company.get("country"), company.get("registration_number")),
        )
        if i
    ]
    address = company.get("address") or {}
    addresses = (
        [_addr("registered", address["line"], address.get("country") or "")]
        if address.get("line")
        else []
    )
    subject = make_entity_statement(
        source_id=_ACME_DATA_SOURCE,
        local_id=str(company["id"]),
        name=str(company["name"]),
        jurisdiction=_acme_data_jurisdiction(company.get("country")),
        identifiers=identifiers,
        founding_date=record_date(company.get("incorporation_date")),
        addresses=addresses,
        statement_date=statement_date,
    )
    _liveness.apply_register_status(
        subject,
        source_label=SOURCE_NAMES[_ACME_DATA_SOURCE],
        liveness=_liveness.classify(
            company.get("status"), live=_ACME_DATA_LIVE, pending=_ACME_DATA_PENDING, terminal=_ACME_DATA_TERMINAL
        ),
        raw=company.get("status") or None,
        since=company.get("dissolution_date"),
    )
    yield subject

    for holder in company.get("shareholders") or []:
        if not isinstance(holder, dict) or not holder.get("id") or not holder.get("name"):
            continue
        local = f"{company['id']}:{holder['id']}"
        if holder.get("kind") == "company":
            identifier = _acme_data_register_identifier(
                holder.get("country"), holder.get("registration_number")
            )
            party = make_entity_statement(
                source_id=_ACME_DATA_SOURCE,
                local_id=local,
                name=str(holder["name"]),
                jurisdiction=_acme_data_jurisdiction(holder.get("country")),
                identifiers=[identifier] if identifier else [],
                statement_date=statement_date,
            )
            party_type = "entity"
        else:
            nationality = _country_obj(holder.get("nationality") or "")
            party = make_person_statement(
                source_id=_ACME_DATA_SOURCE,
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
            "details": "Shareholder, as recorded by Acme Company Data",
        }
        if holder.get("share_percent") is not None:
            interest["share"] = {"exact": float(holder["share_percent"])}
        start = record_date(holder.get("since"))
        if start:
            interest["startDate"] = start
        yield make_relationship_statement(
            source_id=_ACME_DATA_SOURCE,
            local_id=f"{local}:shareholding",
            subject_statement_id=subject["recordId"],
            interested_party_statement_id=party["recordId"],
            interested_party_type=party_type,
            interests=[interest],
            statement_date=statement_date,
        )
