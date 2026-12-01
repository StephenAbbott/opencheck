"""Pydantic schema for Charity Commission for Northern Ireland fetch bundles.

Only the fields the BODS mapper (``map_ccni``) reads are declared; everything
else passes through via ``extra="allow"``. The bundle is assembled by
``CcniAdapter.fetch`` from the local SQLite index built by
``scripts/build_ccni_index.py`` and the trustee list on the charity's register
page. It never carries the street address, the contact person, a phone
number, an e-mail or a money figure (Stephen, D4 and D5), and the schema
refuses one.
"""

from __future__ import annotations

from pydantic import model_validator

from . import _Base

#: Fields the export or the page publishes and the bundle must never carry.
FORBIDDEN_KEYS = frozenset({
    "public_address", "address", "contact", "contact_name", "phone", "telephone",
    "email", "website", "total_income", "total_spending", "income", "expenditure",
})


class CcniTrustee(_Base):
    name: str
    # ``P`` a person, ``O`` an organisation — OpenCheck's reading of the
    # name; the register types no trustee.
    kind: str | None = None


class CcniBundle(_Base):
    """Top-level shape returned by CcniAdapter.fetch."""

    reg_no: str
    name: str | None = None
    legal_name: str | None = None
    other_name: str | None = None
    status: str | None = None
    status_class: str | None = None
    registered_on: str | None = None
    removed_on: str | None = None
    return_status: str | None = None
    return_days: int | None = None
    year_end: str | None = None
    governing_document: str | None = None
    locality: str | None = None
    trustees: list[CcniTrustee] = []
    # How many trustees the page counts; most pages name none of them.
    trustee_count: int | None = None
    # ``read`` / ``off`` / ``failed`` — the charity's register page.
    page_read: str | None = None
    cut: str | None = None
    link: str | None = None
    not_found: bool = False
    coverage_note: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _no_contact_details(cls, data):  # type: ignore[no-untyped-def]
        if isinstance(data, dict):
            found = sorted(FORBIDDEN_KEYS & set(data))
            if found:
                raise ValueError(f"a charity bundle must not carry {found}")
        return data
