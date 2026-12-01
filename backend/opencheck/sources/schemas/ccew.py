"""Pydantic schema for Charity Commission (England and Wales) fetch bundles.

Only the fields the BODS mapper (``map_ccew``) reads are declared; everything
else passes through via ``extra="allow"``. The bundle is assembled by
``CcewAdapter.fetch`` from the local SQLite index built by
``scripts/build_ccew_index.py``. It never carries a phone number, an e-mail
or a street line (Stephen, D4), and the schema refuses one.
"""

from __future__ import annotations

from pydantic import model_validator

from . import _Base

#: Contact fields the extract publishes and the bundle must never carry.
FORBIDDEN_KEYS = frozenset({
    "charity_contact_phone", "charity_contact_email", "phone", "email",
    "charity_contact_address1", "charity_contact_address2", "charity_contact_address3",
    "charity_contact_address4", "charity_contact_address5", "charity_contact_postcode",
    "latest_income", "latest_expenditure",
})


class CcewTrustee(_Base):
    trustee_id: str | None = None
    name: str
    is_chair: int | bool = 0
    # ``P`` a person, ``O`` an organisation, as the register files it.
    kind: str | None = None
    appointed_on: str | None = None


class CcewOtherName(_Base):
    name_type: str | None = None
    name: str


class CcewEvent(_Base):
    ord: int | None = None
    event_type: str
    day: str | None = None
    reason: str | None = None
    assoc_reg_no: str | None = None
    assoc_name: str | None = None


class CcewReport(_Base):
    name: str
    url: str | None = None
    day: str | None = None


class CcewBundle(_Base):
    """Top-level shape returned by CcewAdapter.fetch."""

    # ``1089464`` or ``1089464-1`` — the register number and linked suffix.
    key: str
    reg_no: str
    suffix: int = 0
    org_no: int | None = None
    name: str | None = None
    legal_name: str | None = None
    charity_type: str | None = None
    status: str | None = None
    status_class: str | None = None
    registered_on: str | None = None
    removed_on: str | None = None
    removal_reason: str | None = None
    reporting_status: str | None = None
    acc_start: str | None = None
    acc_end: str | None = None
    company_no: str | None = None
    locality: str | None = None
    postcode_district: str | None = None
    trustees: list[CcewTrustee] = []
    other_names: list[CcewOtherName] = []
    events: list[CcewEvent] = []
    reports: list[CcewReport] = []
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
