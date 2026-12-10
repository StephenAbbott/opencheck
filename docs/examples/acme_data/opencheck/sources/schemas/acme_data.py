"""Pydantic schema for a Acme Company Data bundle.

Written by ``scripts/new_source.py``. Declare only the fields the mapper and
the hit builder read; ``_Base`` keeps every other field (``extra="allow"``),
so a field your API adds later never fails a lookup, while a field the mapper
needs that disappears fails as "source API changed".
"""

from __future__ import annotations

from . import _Base


class AcmeDataShareholder(_Base):
    """One holder on the company's record."""

    id: str
    name: str
    kind: str  # "person" or "company"
    share_percent: float | None = None
    since: str | None = None
    country: str | None = None
    nationality: str | None = None
    registration_number: str | None = None


class AcmeDataAddress(_Base):
    line: str | None = None
    country: str | None = None


class AcmeDataCompany(_Base):
    """The company record."""

    id: str
    name: str
    lei: str | None = None
    country: str | None = None
    registration_number: str | None = None
    status: str | None = None
    incorporation_date: str | None = None
    dissolution_date: str | None = None
    address: AcmeDataAddress | None = None
    updated_at: str | None = None
    shareholders: list[AcmeDataShareholder] = []


class AcmeDataBundle(_Base):
    """What ``fetch`` returns."""

    source_id: str
    key: str
    company: AcmeDataCompany | None = None
    is_stub: bool
