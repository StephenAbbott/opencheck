"""Pydantic schema for the NRGI National Oil Company Database bundle.

The bundle is assembled by ``NrgiNocAdapter`` from the committed extract
``opencheck/data/nrgi_noc.json.gz`` (``scripts/build_nrgi_noc.py``) and the
reviewed crosswalk ``opencheck/data/nrgi_noc_lei_crosswalk.csv``. Only the
fields the mapper, hit builder and card read are declared.
"""

from __future__ import annotations

from pydantic import Field

from . import _Base


class NrgiNocMatch(_Base):
    """How NRGI's company was tied to this LEI (the reviewed crosswalk)."""

    method: str
    basis: str
    gleif_name: str = ""
    note: str = ""


class NrgiNocYear(_Base):
    """One company-year: NRGI's figures and reporting answers, as published."""

    year: str
    figures: dict[str, float] = Field(default_factory=dict)
    answers: dict[str, bool] = Field(default_factory=dict)
    data_source: str | None = None
    #: Figures taken from a source other than ``data_source``, by key.
    figure_sources: dict[str, str] = Field(default_factory=dict)
    converted: bool = False
    documents: list[str] = Field(default_factory=list)


class NrgiNocCompany(_Base):
    name: str
    nrgi_id: str = ""
    country: str = ""
    country_iso3: str = ""
    region: str = ""
    production_level: str = ""
    production_group: str = ""
    years: list[NrgiNocYear] = Field(default_factory=list)
    match: NrgiNocMatch


class NrgiNocBundle(_Base):
    """Top-level shape returned by NrgiNocAdapter.fetch_by_lei / fetch."""

    lei: str
    gleif_legal_name: str = ""
    companies: list[NrgiNocCompany] = Field(min_length=1)
    latest_year: str | None = None
    edition: str | None = None
    built_at: str | None = None
