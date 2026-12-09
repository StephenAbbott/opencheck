"""Pydantic schema for the DGCP (Dominican public procurement) bundle.

Only the fields the BODS mapper, the finding, the risk rule and the frontend
card read are declared; everything else passes through via ``extra="allow"``.
The supplier record is an allowlist built by ``reduce_supplier``: never the
contact person, a phone, an e-mail or a street address, and never a natural
person (``Persona Física``), whose document number is a cédula.
"""

from __future__ import annotations

from pydantic import Field, model_validator

from . import _Base

#: Keys that would carry a person or their contact details. Refused on the
#: supplier record and on every contract row.
_PERSONAL_KEYS = frozenset({
    "contacto", "nombre_contacto", "telefono", "telefono_contacto", "celular",
    "correo", "correo_contacto", "email", "direccion", "cedula",
    "numero_documento_contacto",
})


def _refuse_people(data: object, what: str) -> object:
    if isinstance(data, dict) and _PERSONAL_KEYS & {str(k).lower() for k in data}:
        raise ValueError(f"a DGCP {what} carries a contact or personal field")
    return data


class DgcpSupplier(_Base):
    """The supplier's record in the Registro de Proveedores del Estado."""

    rpe: int = 0
    name: str = ""
    rnc: str = ""
    status: str = ""
    legal_form: str = ""
    company_created: str | None = None
    registered_rpe: str | None = None
    register_number: str = ""
    province: str = ""
    certificate_url: str = ""

    @model_validator(mode="before")
    @classmethod
    def _no_people(cls, data: object) -> object:
        return _refuse_people(data, "supplier record")


class DgcpTotals(_Base):
    """OpenCheck's sums over the contracts read; values in whole pesos."""

    contracts: int = 0
    value_dop: int = 0
    cancelled: int = 0
    other_currency: int = 0
    buyers: int = 0
    first_date: str | None = None
    last_date: str | None = None


class DgcpBuyer(_Base):
    name: str = ""
    contracts: int = 0
    value_dop: int = 0


class DgcpContract(_Base):
    code: str
    process: str = ""
    status: str = ""
    award_status: str = ""
    awarded: str | None = None
    currency: str = ""
    value: int | None = None
    description: str = ""
    buyer: str = ""
    url: str = ""

    @model_validator(mode="before")
    @classmethod
    def _no_people(cls, data: object) -> object:
        return _refuse_people(data, "contract row")


class DgcpAction(_Base):
    """One action of the supplier register, classified; the free text is
    never kept."""

    kind: str
    recorded: str | None = None
    start: str | None = None
    until: str | None = None
    resolution: str | None = None
    grounds: str | None = None
    permanent: bool = False
    current: bool = False


class DgcpDominicanBundle(_Base):
    source_id: str
    rnc: str = ""
    rnc_display: str = ""
    matched_via: str = ""
    register_number: str = ""
    legal_name: str = ""
    supplier: DgcpSupplier | None = None
    totals: DgcpTotals | None = None
    buyers: list[DgcpBuyer] = Field(default_factory=list)
    contracts: list[DgcpContract] = Field(default_factory=list)
    truncated: bool = False
    actions: list[DgcpAction] = Field(default_factory=list)
    actions_read: bool = False
    actions_to: str | None = None
    debarred_now: bool = False
    link: str = ""
    data_url: str = ""
    not_found: bool = False
    name_mismatch: bool = False
    registered_name: str = ""
    ambiguous: bool = False
    is_stub: bool = False
