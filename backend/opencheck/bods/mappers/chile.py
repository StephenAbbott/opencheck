"""Chile — ChileCompra (Mercado Público public procurement) → BODS.

Procurement describes economic activity, not ownership or control, so the
mapper emits one entity statement for the supplier and nothing else — the
TED and EITI precedent. The figures ride in ``entityType.details`` and the
adapter's raw bundle feeds the card.

Identifier corroboration: ChileCompra publishes the supplier's RUT on every
row it files, so the RUT is asserted — it is the source's own key for the
record returned, not the anchor's identifier echoed back. ``CL-RUT`` is the
org-id.guide scheme for the Chilean tax number; the value is written the way
Chilean documents print it (``76.242.192-5``), check digit verified at build
time, and GLEIF's copy is normalised to the same form.
"""

from __future__ import annotations

from typing import Any, Iterable, Iterator

from ..annotations import annotate, commenting
from ..statements import (
    content_addressed,
    make_entity_statement,
    make_relationship_statement,
    record_date,
)


def _chilecompra_clp(value: int) -> str:
    """The filed peso total in full — ``CLP 26,602,180,912``, never rounded."""
    return f"CLP {value:,}"


@content_addressed
def map_chilecompra(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a ChileCompra fetch bundle to one BODS entity statement."""
    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    supplier = bundle.get("supplier") or {}
    rut = str(bundle.get("rut") or "").strip()
    if not supplier or not rut:
        return

    orders = int(supplier.get("orders") or 0)
    bid = int(supplier.get("tenders_bid") or 0)
    won = int(supplier.get("tenders_won") or 0)
    parts: list[str] = ["Supplier to the Chilean state on Mercado Público"]
    if orders:
        parts.append(
            f"{orders:,} purchase order{'s' if orders != 1 else ''} worth "
            f"{_chilecompra_clp(int(supplier.get('order_value_clp') or 0))}"
        )
    if bid:
        parts.append(f"{won:,} of {bid:,} tender{'s' if bid != 1 else ''} bid won")
    if bundle.get("window"):
        parts.append(str(bundle["window"]))

    name = (supplier.get("name") or bundle.get("legal_name") or "").strip()
    yield make_entity_statement(
        source_id="chilecompra",
        local_id=rut,
        name=name or rut,
        identifiers=[
            {
                # The dotted form GLEIF's statement is normalised to as well
                # (``gleif_registration_scheme``), so the two corroborate.
                "id": str(bundle.get("rut_display") or rut),
                "scheme": "CL-RUT",
                "schemeName": "RUT — Rol Único Tributario (Chile)",
            }
        ],
        entity_details="; ".join(parts),
        source_url=bundle.get("link") or None,
        # The latest dated activity ChileCompra filed for this supplier — its
        # own assertion about the record, the TED latest-notice precedent.
        statement_date=supplier.get("last_date") or None,
    )


# ---------------------------------------------------------------------------
# The SII's company lists and the Registro de Empresas y Sociedades (the Chile
# SII + RES wiring, 7 Dec 2026)
# ---------------------------------------------------------------------------

_CL_SOURCE = "sii_chile"

#: The note on every partner relationship.
CL_COMPOSITION_NOTE = (
    "From the SII's Composición de sociedades: the partners a company reports "
    "to the Servicio de Impuestos Internos for tax, with their percentage. It "
    "is not a shareholder register or a beneficial ownership register, and it "
    "names no natural person: the SII aggregates them into one row."
)

#: The note on a statement that takes a date or capital from the RES.
CL_RES_NOTE = (
    "Constitution as registered in the Registro de Empresas y Sociedades "
    "(Ministerio de Economía, Fomento y Turismo; CC BY 4.0), which holds "
    "constitutions only, not later changes."
)

#: The RES's own form codes → the share / partnership reading.
_CL_RES_SHARE_FORMS = frozenset({"SpA", "EIRL", "SRL", "SA", "SCA"})
_CL_RES_PARTNERSHIP_FORMS = frozenset({"SCC", "SCS"})
_CL_RES_FORM_GLOSSES = {
    "SpA": "simplified joint-stock company (SpA)",
    "EIRL": "individual limited liability enterprise (E.I.R.L.)",
    "SRL": "limited liability company (S.R.L.)",
    "SA": "corporation (S.A.)",
    "SCA": "partnership limited by shares",
    "SCC": "commercial general partnership",
    "SCS": "limited partnership",
}


def _cl_entity_type(subtype: str | None) -> str:
    from ...sources.sii_chile import STATE_SUBTYPE_PREFIXES

    code = subtype or ""
    if code.startswith(STATE_SUBTYPE_PREFIXES):
        return "stateBody"
    if code.startswith("7"):
        return "legalEntity"
    return "registeredEntity"


def _cl_jurisdiction(subtype: str | None) -> tuple[str, str] | None:
    from ...sources.sii_chile import FOREIGN_SUBTYPE_PREFIX

    # A foreign company's Chilean tax registration says nothing of where it
    # was incorporated.
    return None if (subtype or "").startswith(FOREIGN_SUBTYPE_PREFIX) else ("Chile", "CL")


def _cl_percent(share: float | None) -> str:
    return f"{share:g}%" if share is not None else "no percentage recorded"


def _cl_interest(kind: str, share: float | None) -> dict[str, Any]:
    """``kind``: ``share`` (a company with shares or participations),
    ``partnership`` or ``other``."""
    interest: dict[str, Any] = {
        "directOrIndirect": "direct",
        "beneficialOwnershipOrControl": False,
    }
    if kind == "share":
        interest["type"] = "shareholding"
        if share is not None:
            interest["share"] = {"exact": share}
        interest["details"] = (
            "Partner or shareholder as recorded by the SII for tax "
            f"(Composición de sociedades): {_cl_percent(share)}"
        )
    elif kind == "partnership":
        interest["type"] = "otherInfluenceOrControl"
        interest["details"] = (
            "Partner (socio) of a partnership as recorded by the SII for tax "
            f"(Composición de sociedades), {_cl_percent(share)}; a partner is "
            "not a shareholder"
        )
    else:
        interest["type"] = "otherInfluenceOrControl"
        interest["details"] = (
            "Recorded by the SII as a partner or member for tax "
            f"(Composición de sociedades), {_cl_percent(share)}"
        )
    return interest


def _cl_interest_kind(subtype: str | None, res_form: str | None) -> str:
    from ...sources.sii_chile import PARTNERSHIP_SUBTYPES, SHARE_SUBTYPES

    if subtype:
        if subtype in SHARE_SUBTYPES:
            return "share"
        if subtype in PARTNERSHIP_SUBTYPES:
            return "partnership"
        return "other"
    if res_form in _CL_RES_SHARE_FORMS:
        return "share"
    if res_form in _CL_RES_PARTNERSHIP_FORMS:
        return "partnership"
    return "other"


def _cl_notes(statement: dict[str, Any], *notes: str) -> dict[str, Any]:
    for note in notes:
        annotate(statement, commenting("/recordDetails", note))
    return statement


def _map_sii_chile(bundle: dict[str, Any]) -> Iterator[dict[str, Any]]:
    from ...sources.sii_chile import (
        CL_RUT_SCHEME,
        CL_RUT_SCHEME_NAME,
        NAMES_PAGE_URL,
        RES_DATASET_URL,
        SII_LICENCE_NOTE,
        display_rut,
        subtype_label,
    )

    if not bundle or bundle.get("is_stub") or bundle.get("not_found"):
        return
    rut = str(bundle.get("rut") or "").strip()
    name = " ".join(str(bundle.get("name") or "").split())
    if not rut or not name:
        return
    on_list = bool(bundle.get("on_names_list"))
    res = bundle.get("res") or {}
    subtype = bundle.get("subtype")
    res_form = res.get("form")
    source_url = bundle.get("link") or (NAMES_PAGE_URL if on_list else RES_DATASET_URL)

    def rut_identifier(value: str) -> dict[str, str]:
        return {"id": display_rut(value), "scheme": CL_RUT_SCHEME, "schemeName": CL_RUT_SCHEME_NAME}

    details: list[str] = []
    label = subtype_label(subtype, bundle.get("subtype_words"))
    if label:
        details.append(label)
    elif res_form:
        details.append(_CL_RES_FORM_GLOSSES.get(res_form, res_form))
    tg = record_date(bundle.get("termino_de_giro"))
    if tg:
        details.append(
            f"filed a término de giro with the SII on {tg} (a tax notice that it "
            "ceased business, not a dissolution)"
        )
    alternate: list[str] = []
    res_name = " ".join(str(res.get("name") or "").split())
    if res_name and res_name.casefold() != name.casefold():
        alternate.append(res_name)

    company = make_entity_statement(
        source_id=_CL_SOURCE,
        local_id=rut,
        name=name,
        jurisdiction=_cl_jurisdiction(subtype),
        identifiers=[rut_identifier(rut)],
        founding_date=record_date(res.get("constituted")),
        alternate_names=alternate,
        entity_type=_cl_entity_type(subtype),
        entity_details="; ".join(details) or None,
        source_url=source_url,
        statement_date=record_date(bundle.get("names_cut") if on_list else bundle.get("res_cut")),
    )
    notes = []
    if on_list:
        notes.append(SII_LICENCE_NOTE)
    if res:
        capital = res.get("capital")
        notes.append(
            CL_RES_NOTE
            + (f" Capital at constitution: {_chilecompra_clp(int(capital))}." if capital else "")
        )
    for partner in bundle.get("partners") or []:
        if partner.get("kind") == "S":
            share = partner.get("share")
            notes.append(
                "The SII's Composición de sociedades records this company as its "
                f"own partner ({_cl_percent(share)}): the SII does not break that "
                "part of its ownership down, so no partner is drawn for it."
            )
    yield _cl_notes(company, *notes)
    company_id = company["recordId"]

    composition_day = record_date(bundle.get("composition_cut"))
    interest_kind = _cl_interest_kind(subtype, res_form)
    seen: dict[str, str] = {}
    for partner in bundle.get("partners") or []:
        kind = partner.get("kind")
        if kind == "S":
            continue
        seq = partner.get("seq")
        interest = _cl_interest(interest_kind, partner.get("share"))
        common = {
            "source_id": _CL_SOURCE,
            "local_id": f"{rut}:partner:{seq}",
            "subject_statement_id": company_id,
            "interests": [interest],
            "source_url": source_url,
            "statement_date": composition_day,
        }
        if kind in {"N", "U"}:
            description = (
                "Natural persons, aggregated by the SII into one row and not named"
                if kind == "N"
                else "A partner the SII lists by a RUT that is not a legal person's "
                "on its published list; OpenCheck does not publish it"
            )
            yield _cl_notes(
                make_relationship_statement(
                    **common,
                    interested_party_unspecified={
                        "reason": "informationUnknownToPublisher",
                        "description": description,
                    },
                ),
                CL_COMPOSITION_NOTE,
                SII_LICENCE_NOTE,
            )
            continue
        partner_rut = partner.get("rut")
        partner_name = " ".join(str(partner.get("name") or "").split())
        if kind != "E" or not partner_rut or not partner_name:
            continue
        if partner_rut not in seen:
            party = make_entity_statement(
                source_id=_CL_SOURCE,
                local_id=partner_rut,
                name=partner_name,
                jurisdiction=_cl_jurisdiction(partner.get("subtype")),
                identifiers=[rut_identifier(partner_rut)],
                entity_type=_cl_entity_type(partner.get("subtype")),
                source_url=source_url,
                statement_date=record_date(bundle.get("names_cut")),
            )
            yield _cl_notes(party, SII_LICENCE_NOTE)
            seen[partner_rut] = party["recordId"]
        yield _cl_notes(
            make_relationship_statement(
                **common,
                interested_party_statement_id=seen[partner_rut],
                interested_party_type="entity",
            ),
            CL_COMPOSITION_NOTE,
            SII_LICENCE_NOTE,
        )


@content_addressed
def map_sii_chile(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    """Map a SiiChileAdapter fetch bundle to BODS v0.4 statements: the
    company, its corporate partners and its partner relationships, each dated
    by the file it came from. A note card and a stub yield nothing."""
    return _map_sii_chile(bundle)
