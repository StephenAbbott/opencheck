"""BODS mapper for the Dominican Republic: DGCP public procurement.

The DGCP publishes contracts won and the supplier's standing in the Registro
de Proveedores del Estado — no shareholders, directors or beneficial owners.
So one entity statement: the supplier, identified by its RNC and its RPE
number, with what it won and its standing in words. Never a relationship.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from ..statements import content_addressed, make_entity_statement


def _dgcp_dop(value: int) -> str:
    """Values summed in full — ``DOP 1,249,028``, never rounded."""
    return f"DOP {value:,}"


#: The supplier register's statuses in English, the register's word kept.
DGCP_STATUS_WORDS: dict[str, str] = {
    "activo": "active",
    "desactualizado": "out of date",
    "inhabilitado": "debarred",
    "suspendido": "suspended",
    "inactivo": "inactive",
    "cancelado": "cancelled",
}


def dgcp_status_words(status: str) -> str:
    """``Inhabilitado`` → ``debarred (Inhabilitado)``; an unknown status as filed."""
    from ...sources.dgcp_dominican import _fold

    raw = (status or "").strip()
    if not raw:
        return ""
    words = DGCP_STATUS_WORDS.get(_fold(raw))
    return f"{words} ({raw})" if words else raw


@content_addressed
def map_dgcp_dominican(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a DGCP fetch bundle to one BODS entity statement."""
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    if bundle.get("name_mismatch") or bundle.get("ambiguous"):
        return
    supplier = bundle.get("supplier") or {}
    rnc = str(bundle.get("rnc") or supplier.get("rnc") or "").strip()
    if not supplier or not rnc:
        return
    totals = bundle.get("totals") or {}
    parts = ["Supplier in the Dominican Registro de Proveedores del Estado"]
    status = dgcp_status_words(str(supplier.get("status") or ""))
    if status:
        parts.append(f"registration {status}")
    contracts = int(totals.get("contracts") or 0)
    if contracts:
        parts.append(
            f"{contracts:,} contract{'s' if contracts != 1 else ''} awarded, "
            f"values not cancelled summing to {_dgcp_dop(int(totals.get('value_dop') or 0))}"
        )
        first, last = totals.get("first_date"), totals.get("last_date")
        if first and last:
            parts.append(f"awarded {first} to {last}")
    if bundle.get("debarred_now"):
        parts.append("debarred from public contracts by the DGCP")
    identifiers = [
        {
            "id": rnc,
            "scheme": "DO-RNC",
            "schemeName": "Registro Nacional de Contribuyentes (RNC)",
        }
    ]
    rpe = supplier.get("rpe")
    if rpe:
        identifiers.append({
            "id": str(rpe),
            "scheme": "DO-RPE",
            "schemeName": "Registro de Proveedores del Estado (RPE) number",
        })
    name = (supplier.get("name") or bundle.get("legal_name") or "").strip()
    yield make_entity_statement(
        source_id="dgcp_dominican",
        local_id=rnc,
        name=name or rnc,
        identifiers=identifiers,
        entity_details="; ".join(parts),
        source_url=bundle.get("link") or None,
        # The latest award the DGCP publishes for this supplier — its own
        # dated assertion about the record (the ΚΗΜΔΗΣ precedent).
        statement_date=totals.get("last_date") or None,
    )
