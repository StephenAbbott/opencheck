"""Pydantic schema for the federal Grants and Contributions (Canada) bundle.

Assembled by ``GrantsCanadaAdapter`` from the SQLite index built by
``scripts/build_grants_canada_index.py``, in the SEAO shape: the recipient's
totals and the list of agreements the card shows. No individual's or sole
proprietor's agreement is in the index.
"""

from __future__ import annotations

from pydantic import Field

from . import _Base


class GrantsRecipient(_Base):
    agreements: int = Field(ge=1)
    value_cad: int
    no_value: int = 0
    departments: int = 0
    first_start: str | None = None
    last_start: str | None = None
    types: list[str] = Field(default_factory=list)
    names: list[str] = Field(default_factory=list)


class GrantsDepartment(_Base):
    department: str
    agreements: int
    value_cad: int


class GrantsAgreement(_Base):
    key: str
    url: str
    title: str = ""
    program: str = ""
    department: str = ""
    type: str = ""
    value_cad: int | None = None
    start: str | None = None
    end: str | None = None
    amendments: int = 0


class GrantsCanadaBundle(_Base):
    """Top-level shape returned by GrantsCanadaAdapter.fetch."""

    bn: str = Field(pattern=r"^\d{9}$")
    corp_id: str | None = None
    legal_name: str = ""
    recipient: GrantsRecipient
    departments: list[GrantsDepartment] = Field(default_factory=list)
    agreements: list[GrantsAgreement] = Field(default_factory=list)
    names_agree: bool | None = None
    cut: str | None = None
    link: str
