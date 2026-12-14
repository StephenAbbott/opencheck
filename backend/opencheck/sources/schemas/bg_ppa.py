"""Pydantic schema for the CAIS EOP (Bulgarian public contracts) bundle.

Only the fields the BODS mapper, the finding and the frontend card read are
declared; everything else passes through via ``extra="allow"``. No field
holds a supplier's name, address, contact point or a ten-digit number
(decision A on the ticket): the index stores none.
"""

from __future__ import annotations

from pydantic import Field

from . import _Base


class BgPpaSupplier(_Base):
    """Totals over every contract the index read for one ЕИК."""

    eik: str
    contracts: int = 0
    #: Published contract values summed by OpenCheck, per currency, whole units.
    value_bgn: int = 0
    value_eur: int = 0
    other_currency: int = 0
    no_value: int = 0
    buyers: int = 0
    first_date: str | None = None
    last_date: str | None = None
    #: Contracts shared with another supplier (each counts the whole value).
    shared: int = 0
    eu_funded: int = 0
    ted: int = 0
    #: Framework agreements: counted, their values never summed.
    framework: int = 0


class BgPpaBuyer(_Base):
    """One of the supplier's most frequent buyers."""

    name: str = ""
    contracts: int = 0


class BgPpaContract(_Base):
    """One contract, as the index keeps it (the latest and the largest)."""

    key: str
    signed: str | None = None
    buyer: str = ""
    title: str = ""
    value: int | None = None
    currency: str = ""
    procedure: str = ""
    procurement_number: str = ""
    url: str = ""
    ted: bool = False
    eu_funded: bool = False
    other_suppliers: int = 0
    format: str = ""
    framework: bool = False


class BgPpaBundle(_Base):
    source_id: str
    eik: str
    legal_name: str = ""
    supplier: BgPpaSupplier | None = None
    buyers: list[BgPpaBuyer] = Field(default_factory=list)
    contracts: list[BgPpaContract] = Field(default_factory=list)
    data_to: str | None = None
    ocds_from: str = ""
    link: str = ""
    not_found: bool = False
    is_stub: bool = False
