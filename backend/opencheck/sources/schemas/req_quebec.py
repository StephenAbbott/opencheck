"""Pydantic schema for Registre des entreprises du Québec fetch bundles.

Only the fields the BODS mapper (``map_req_quebec``) reads are declared;
everything else passes through via ``extra="allow"``. The bundle is assembled
by ``ReqQuebecAdapter.fetch`` from the local SQLite index built by
``scripts/build_req_quebec_index.py``.
"""

from __future__ import annotations

from . import _Base


class ReqName(_Base):
    """One name the register holds (never a sole proprietorship's)."""

    name: str
    other_language: str | None = None
    status: str | None = None
    type: str | None = None
    start_on: str | None = None
    end_on: str | None = None


class ReqRelated(_Base):
    """A merger, amalgamation, conversion or split partner."""

    related_neq: str | None = None
    related_name: str | None = None
    code: str | None = None
    effective_on: str | None = None
    direction: str | None = None


class ReqChange(_Base):
    """A continuation or transformation."""

    kind: str | None = None
    regime: str | None = None
    regime_words: str | None = None
    other_regime: str | None = None
    place: str | None = None
    effective_on: str | None = None


class ReqQuebecBundle(_Base):
    """Top-level shape returned by ReqQuebecAdapter.fetch."""

    neq: str
    name: str | None = None
    name_withheld: bool = False
    legal_name: str | None = None
    form: str | None = None
    status: str | None = None
    status_on: str | None = None
    status_class: str | None = None
    registered_on: str | None = None
    regime: str | None = None
    regime_words: str | None = None
    constituted_on: str | None = None
    constituted_in: str | None = None
    bankrupt: int | None = None
    shareholder_agreement: int | None = None
    board_powers_withdrawn: int | None = None
    address: str | None = None
    names: list[ReqName] = []
    related: list[ReqRelated] = []
    changes: list[ReqChange] = []
    cut: str | None = None
    link: str | None = None
    not_found: bool = False
    name_mismatch: bool = False
    registered_name: str | None = None
    coverage_note: str | None = None
