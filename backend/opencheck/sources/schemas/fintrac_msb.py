"""Pydantic schema for the FINTRAC Money Services Business registry bundle.

Assembled by ``FintracMsbAdapter`` from the SQLite index built by
``scripts/build_fintrac_msb_index.py``. Only the fields the mapper, hit
builder, risk rule and card read are declared. Only registrations that name a
Canadian jurisdiction and an incorporation number are in the index, so no
sole proprietor's entry is.
"""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from . import _Base


class MsbRegistration(_Base):
    registration: str = Field(min_length=1)
    status: Literal["Registered", "Revoked", "Ceased", "Expired"]
    legal_name: str = ""
    operating_name: str = ""
    website: str = ""
    services: list[str] = Field(default_factory=list)
    initial: str | None = None
    expiry: str | None = None
    ceased: str | None = None
    revoked: str | None = None
    incorporated: str | None = None
    incorporation_number: str = ""
    foreign_msb: bool = False


class FintracMsbBundle(_Base):
    """Top-level shape returned by FintracMsbAdapter.fetch."""

    key: str
    ra: str = Field(pattern=r"^RA0000(7[2-9]|8[0-5])$")
    number_key: str = Field(min_length=1)
    jurisdiction: str
    incorporation_number: str = ""
    name: str
    names: list[str] = Field(default_factory=list)
    names_agree: bool | None = None
    status: str
    registrations: list[MsbRegistration] = Field(min_length=1)
    revoked_count: int = 0
    cut: str | None = None
    link: str
