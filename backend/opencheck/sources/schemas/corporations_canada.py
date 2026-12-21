"""Pydantic schema for Corporations Canada (ISED) API responses.

Only the fields the BODS mapper (map_corporations_canada) actually reads are
declared.  Everything else passes through via ``extra="allow"``.
"""

from __future__ import annotations

from typing import Any

from pydantic import Field

from . import _Base


class CorpCanadaCorporation(_Base):
    """Shape of a single corporation object from the V1 /v1/companies endpoint.

    Note: the API spells the address field ``adresses`` (one 's' missing) —
    this is a documented quirk in the ISED API schema.
    """

    corporationId: str | None = None
    status: str | None = None
    act: str | None = None
    corporationNames: list[dict[str, Any]] = Field(default_factory=list)
    # Documented API typo: "adresses" (not "addresses")
    adresses: list[dict[str, Any]] = Field(default_factory=list)
    businessNumbers: dict[str, Any] | None = None
    activities: list[dict[str, Any]] = Field(default_factory=list)
    annualReturns: list[dict[str, Any]] = Field(default_factory=list)


class CorpCanadaBundle(_Base):
    """Top-level shape returned by CorporationsCanadaAdapter.fetch."""

    corp_id: str  # required — mapper key
    corporation: CorpCanadaCorporation | None = None
    directors: list[dict[str, Any]] = Field(default_factory=list)
    #: False when the directors could not be asked (no key) or the call failed.
    directors_read: bool = False
    #: Where the directors came from: ``gateway`` (the older API's v2 call),
    #: ``federal`` (the Federal Corporation API, only when the v2 call was not
    #: read: no middle names), or None when they were not read.
    directors_via: str | None = None
    #: The sentence saying so when ``directors_via`` is ``federal``.
    directors_note: str | None = None
    #: The Federal Corporation API's ``controlStatements`` for the corporation
    #: (BODS 0.4 statements as served), and whether they were read.
    control_statements: list[dict[str, Any]] = Field(default_factory=list)
    isc_read: bool = False
    #: The daily open-data index's row (``INDEX_COLUMNS``), None on the API tier.
    index: dict[str, Any] | None = None
    #: ``index`` when the open data held the corporation, ``api`` otherwise.
    tier: str = "api"
    #: The open data's cut (ISO day), on the index tier.
    cut: str | None = None
    legal_name: str | None = None
