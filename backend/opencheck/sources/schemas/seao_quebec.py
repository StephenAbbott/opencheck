"""Pydantic schema for the SEAO (Québec public contracts) bundle.

Only the fields the BODS mapper, the finding and the frontend card read are
declared; everything else passes through via ``extra="allow"``. No field
holds a supplier's name, address or contact (decision C on the ticket): the
index stores none, and sole proprietorships are not in it (decision B).
"""

from __future__ import annotations

from pydantic import Field

from . import _Base


class SeaoQuebecSupplier(_Base):
    """Totals over every award the index read for one NEQ."""

    neq: str
    awards: int = 0
    #: Published award values summed by OpenCheck, whole dollars (CAD).
    value_cad: int = 0
    buyers: int = 0
    first_date: str | None = None
    last_date: str | None = None
    #: Awards published with no value (not in the sum).
    no_value: int = 0
    #: Awards made by direct award (gré à gré).
    direct: int = 0
    #: Awards whose contract has at least one amendment (supplementary spending).
    amended: int = 0


class SeaoQuebecBuyer(_Base):
    """One of the supplier's largest buyers."""

    name: str = ""
    kind: str = ""
    awards: int = 0
    value_cad: int = 0


class SeaoQuebecAward(_Base):
    """One award, as the index keeps it (the latest and the largest)."""

    key: str
    ocid: str = ""
    url: str = ""
    awarded: str | None = None
    buyer: str = ""
    buyer_kind: str = ""
    title: str = ""
    value_cad: int | None = None
    method: str = ""
    category: str = ""
    amendments: int = 0
    other_suppliers: int = 0


class SeaoQuebecBundle(_Base):
    source_id: str
    neq: str
    legal_name: str = ""
    supplier: SeaoQuebecSupplier | None = None
    buyers: list[SeaoQuebecBuyer] = Field(default_factory=list)
    awards: list[SeaoQuebecAward] = Field(default_factory=list)
    data_to: str | None = None
    link: str = ""
    registry_url: str = ""
    not_found: bool = False
    is_stub: bool = False
