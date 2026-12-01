"""Pydantic schema for the Slovak Register of Financial Statements bundle (RÚZ).

``RuzSlovakiaAdapter.fetch`` reduces the RÚZ Open API's answers to the
accounting unit's identity and the facts about its filings. No figure is ever
carried: ``RuzFiling`` and ``RuzAccounts`` hold dates, periods, kinds and
links only, and :class:`RuzSlovakiaBundle` refuses a ``tabulky`` (the
statements' tables) or ``obsah`` key anywhere it would land.
"""

from __future__ import annotations

from typing import Any

from pydantic import model_validator

from . import _Base

#: Keys of the register's answers that carry figures. Never in the bundle.
FIGURE_KEYS = frozenset({"obsah", "tabulky", "data"})


def _no_figures(value: Any, path: str = "") -> None:
    if isinstance(value, dict):
        for key, inner in value.items():
            if key in FIGURE_KEYS:
                raise ValueError(f"figure-bearing key {key!r} at {path or '/'}")
            _no_figures(inner, f"{path}/{key}")
    elif isinstance(value, list):
        for i, inner in enumerate(value):
            _no_figures(inner, f"{path}/{i}")


class RuzUnit(_Base):
    """An accounting unit (``/api/uctovna-jednotka``), identity fields only."""

    id: int
    ico: str | None = None
    nazovUJ: str | None = None
    ulica: str | None = None
    mesto: str | None = None
    psc: str | None = None
    datumZalozenia: str | None = None
    datumZrusenia: str | None = None
    pravnaForma: str | None = None
    stav: str | None = None
    datumPoslednejUpravy: str | None = None


class RuzFiling(_Base):
    """One filed document: a report inside a financial statement, or an
    annual report."""

    kind: str
    title: str
    period_from: str | None = None
    period_to: str | None = None
    filed: str | None = None
    public: bool
    url: str | None = None
    format: str | None = None


class RuzAccounts(_Base):
    """The facts about the latest financial statement."""

    status: str


class RuzSlovakiaBundle(_Base):
    """Top-level shape returned by ``RuzSlovakiaAdapter.fetch``."""

    source_id: str
    ico: str
    unit: RuzUnit
    accounts: RuzAccounts
    filings: list[RuzFiling] = []

    @model_validator(mode="before")
    @classmethod
    def _refuse_figures(cls, data: Any) -> Any:
        _no_figures(data)
        return data
