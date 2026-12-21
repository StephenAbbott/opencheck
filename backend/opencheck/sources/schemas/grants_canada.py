"""Pydantic schema for the federal Grants and Contributions (Canada) bundle.

Assembled by ``GrantsCanadaAdapter`` from the SQLite index built by
``scripts/build_grants_canada_index.py``. Only the fields the mapper, hit
builder and card read are declared. No individual's or sole proprietor's
agreement is in the index.
"""

from __future__ import annotations

from pydantic import Field

from . import _Base


class GrantsDepartment(_Base):
    department: str
    agreements: int
    value_cad: int


class GrantsAgreement(_Base):
    start: str | None = None
    end: str | None = None
    department: str = ""
    type: str = ""
    program: str = ""
    title: str = ""
    value_cad: int | None = None
    amendment: int = 0
    url: str


class GrantsCanadaBundle(_Base):
    """Top-level shape returned by GrantsCanadaAdapter.fetch."""

    bn: str = Field(pattern=r"^\d{9}$")
    corp_id: str | None = None
    name: str
    agreements: int = Field(ge=1)
    value_cad: int
    no_value: int = 0
    department_count: int = 0
    first_start: str | None = None
    last_start: str | None = None
    recipient_types: list[str] = Field(default_factory=list)
    names: list[str] = Field(default_factory=list)
    names_agree: bool | None = None
    top_departments: list[GrantsDepartment] = Field(default_factory=list)
    latest: list[GrantsAgreement] = Field(default_factory=list)
    largest: list[GrantsAgreement] = Field(default_factory=list)
    cut: str | None = None
    link: str
