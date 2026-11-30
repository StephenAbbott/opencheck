"""Pydantic schema for BORME (Spain) fetch bundles.

Only the fields the BODS mapper (``map_borme``) reads are declared;
everything else passes through via ``extra="allow"``. The bundle is
assembled by ``BormeAdapter.fetch`` from the local index of BORME acts built
by ``scripts/build_borme_index.py``.

One rule is enforced, not only described: **no DNI/NIE-shaped number in any
string of the bundle** (decision D on the BORME ticket). The builder scrubs
them before anything is stored; this refuses a bundle that carries one
anyway, so a change to the parser cannot publish a person's document number.
"""

from __future__ import annotations

import re
from typing import Any

from pydantic import model_validator

from . import _Base

_DOCUMENT_NUMBER = re.compile(r"\b\d{8}-?[A-Z]\b|\b[XYZ]-?\d{7}-?[A-Z]\b", re.I)


def _strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [s for v in value.values() for s in _strings(v)]
    if isinstance(value, (list, tuple)):
        return [s for v in value for s in _strings(v)]
    return []


class BormeOfficer(_Base):
    name: str
    role: str
    since: str | None = None
    reelected: str | None = None


class BormeSoleShareholder(_Base):
    name: str
    since: str | None = None
    until: str | None = None


class BormeBundle(_Base):
    """Top-level shape returned by BormeAdapter.fetch."""

    # The register sheet (hoja registral), province code + number: ``M-694405``.
    sheet: str
    name: str | None = None
    legal_name: str | None = None
    former_names: list[str] = []
    province: str | None = None
    founded: str | None = None
    address: str | None = None
    status_class: str | None = None
    status_label: str | None = None
    status_date: str | None = None
    officers: list[BormeOfficer] = []
    sole_shareholder: BormeSoleShareholder | None = None
    former_sole_shareholders: list[BormeSoleShareholder] = []
    acts_count: int = 0
    cut: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _no_document_numbers(cls, data: Any) -> Any:
        for text in _strings(data):
            if _DOCUMENT_NUMBER.search(text):
                raise ValueError("a BORME bundle must not carry a DNI/NIE-shaped number")
        return data
