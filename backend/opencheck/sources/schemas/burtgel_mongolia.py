"""Pydantic schema for a Mongolia state register bundle.

Only the fields the mapper and the hit builder read are declared; ``_Base``
keeps every other field (``extra="allow"``), so a field the register adds
never fails a lookup, while one the mapper needs that disappears fails as
"source API changed".
"""

from __future__ import annotations

from . import _Base


class BurtgelMongoliaInterest(_Base):
    type: str
    directOrIndirect: str | None = None
    beneficialOwnershipOrControl: bool | None = None
    details: str | None = None
    startDate: str | None = None
    endDate: str | None = None


class BurtgelMongoliaRelationship(_Base):
    recordId: str
    interestedParty: str
    role: str
    status: str | None = None
    sequence: str | None = None
    partyName: str
    partyType: str
    positionName: str | None = None
    interests: list[BurtgelMongoliaInterest] = []


class BurtgelMongoliaEntity(_Base):
    recordId: str
    name: str
    registerNumber: str
    stateRegNumber: str | None = None
    statementDate: str | None = None
    status: str | None = None
    foundingDate: str | None = None
    dissolutionDate: str | None = None
    registeredAddress: str | None = None
    companyTypeFullName: str | None = None
    entityTypeDetails: str | None = None


class BurtgelMongoliaBundle(_Base):
    """What ``fetch`` returns for a record."""

    source_id: str
    key: str
    is_stub: bool
    register_number: str
    record_url: str
    entity: BurtgelMongoliaEntity
    relationships: list[BurtgelMongoliaRelationship] = []
    nationalities: dict[str, str] = {}
    holders_total: int = 0
    holders_active_total: int = 0
    holders_omitted: int = 0
    placeholders_dropped: int = 0
