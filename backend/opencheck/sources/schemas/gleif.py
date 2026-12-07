"""Pydantic schema for GLEIF API responses.

Only the fields the BODS mapper (map_gleif) actually reads are declared.
Everything else passes through via ``extra="allow"``.
"""

from __future__ import annotations

from typing import Any

from pydantic import Field

from . import _Base


class GLEIFLegalAddress(_Base):
    addressLines: list[str] = Field(default_factory=list)
    city: str | None = None
    region: str | None = None
    country: str | None = None
    postalCode: str | None = None


class GLEIFRegistrationAuthority(_Base):
    registrationAuthorityID: str | None = None
    registrationAuthorityEntityID: str | None = None


class GLEIFRegisteredAt(_Base):
    id: str | None = None


class GLEIFExpiration(_Base):
    date: str | None = None
    reason: str | None = None


class GLEIFEntity(_Base):
    legalName: dict[str, Any] = Field(default_factory=dict)
    legalAddress: GLEIFLegalAddress | None = None
    headquartersAddress: GLEIFLegalAddress | None = None
    registeredAt: GLEIFRegisteredAt | None = None
    jurisdiction: str | None = None
    legalForm: dict[str, Any] = Field(default_factory=dict)
    status: str | None = None
    creationDate: str | None = None          # → foundingDate in BODS
    expiration: GLEIFExpiration | None = None  # .date → dissolutionDate in BODS


class GLEIFAttributes(_Base):
    lei: str | None = None  # present in parent records
    entity: GLEIFEntity | None = None
    registration: dict[str, Any] = Field(default_factory=dict)
    # GLEIF LEI Mapping cross-reference identifiers, surfaced inline on the LEI
    # record. ``ocid`` / ``qcc`` are scalar strings; ``bic`` / ``mic`` /
    # ``spglobal`` are arrays (string accepted for legacy single-value shapes).
    # Typed ``Any`` so neither shape ever trips schema validation; the mapper
    # normalises them via ``_gleif_scalar`` / ``_gleif_id_values``.
    ocid: Any = None
    qcc: Any = None
    bic: Any = None
    mic: Any = None
    spglobal: Any = None
    # LSEG's PermID and Global Energy Monitor's entity id, inlined since 2026
    # (scalars). Also filled from GLEIF's mapping files on a store-served
    # anchor (``gleif_mappings``).
    permid: Any = None
    gem: Any = None


class GLEIFRecord(_Base):
    """Shape of the ``record`` field in the GLEIF bundle (GLEIF Level 1 CDF)."""

    id: str | None = None  # LEI code (used as fallback)
    attributes: GLEIFAttributes | None = None


class GLEIFRelationship(_Base):
    """Shape of direct_parent / ultimate_parent entries (GLEIF Level 2 RR)."""

    id: str | None = None
    attributes: GLEIFAttributes | None = None


class GLEIFException(_Base):
    """Shape of direct/ultimate parent reporting exceptions."""

    id: str | None = None
    attributes: dict[str, Any] = Field(default_factory=dict)


class GLEIFBundle(_Base):
    """Top-level shape returned by GleifAdapter.fetch."""

    lei: str  # required — mapper key
    record: GLEIFRecord | None = None
    direct_parent: GLEIFRelationship | None = None
    ultimate_parent: GLEIFRelationship | None = None
    direct_parent_exception: GLEIFException | None = None
    ultimate_parent_exception: GLEIFException | None = None
    # First page of direct subsidiaries (≤ 100 records) + GLEIF total count.
    direct_children: list[Any] = Field(default_factory=list)
    direct_children_total: int = 0
    # Phase 313: the Level 2 relationship (RR) records behind those edges —
    # the relationship's own ``registration.lastUpdateDate`` and
    # ``RELATIONSHIP_PERIOD``. Absent where neither the mirror nor GLEIF gave
    # one; the mapper then dates the edge from the reporter's Level 1 record.
    direct_parent_relationship: dict[str, Any] | None = None
    ultimate_parent_relationship: dict[str, Any] | None = None
    direct_child_relationships: dict[str, Any] = Field(default_factory=dict)
    # A BRANCH record's head office (IS_INTERNATIONAL_BRANCH_OF): the head
    # office's Level 1 record and the RR record naming it. ``head_office_read``
    # is set only on a branch — False when GLEIF could not be read for it.
    head_office: dict[str, Any] | None = None
    head_office_relationship: dict[str, Any] | None = None
    head_office_read: bool | None = None
