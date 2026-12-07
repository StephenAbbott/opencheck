"""Pydantic schema for the Chilean SII / RES bundle.

Only the fields the BODS mapper (``map_sii_chile``) reads are declared;
everything else passes through via ``extra="allow"``. The bundle is
assembled by ``SiiChileAdapter.fetch`` from the SQLite index built by
``scripts/build_sii_chile_index.py``.

**No natural person's RUT, by construction**: the index keeps a partner's
RUT only when it is a legal person's on the SII's names list, and this
schema refuses a partner whose RUT falls in the natural-person range unless
the names list gives it a foreign-company subtype (4xx).
"""

from __future__ import annotations

from typing import Any

from pydantic import model_validator

from . import _Base

#: RUT bodies below this are issued to natural persons (their RUN), and to
#: some foreign companies.
_PERSON_RANGE = 50_000_000


class SiiChilePartner(_Base):
    seq: int
    #: ``E`` a legal person on the names list, ``N`` the natural persons
    #: aggregated by the SII, ``U`` a partner not published by OpenCheck,
    #: ``S`` the company recorded as its own partner.
    kind: str
    rut: str | None = None
    name: str | None = None
    subtype: str | None = None
    share: float | None = None

    @model_validator(mode="after")
    def _no_person_rut(self) -> "SiiChilePartner":
        if self.rut:
            if self.kind != "E":
                raise ValueError("a RUT on a partner that is not a listed legal person")
            body = int(self.rut.split("-")[0])
            if body < _PERSON_RANGE and not str(self.subtype or "").startswith("4"):
                raise ValueError("a natural-person-range RUT on a partner")
        return self


class SiiChileBundle(_Base):
    """Top-level shape returned by SiiChileAdapter.fetch."""

    rut: str
    rut_display: str | None = None
    name: str | None = None
    on_names_list: bool = False
    subtype: str | None = None
    subtype_words: str | None = None
    termino_de_giro: str | None = None
    partners: list[SiiChilePartner] = []
    held_in: int = 0
    res: dict[str, Any] | None = None
    names_cut: str | None = None
    composition_cut: str | None = None
    res_cut: str | None = None
    link: str | None = None
    not_found: bool = False
    coverage_note: str | None = None
