"""Turning one source's payload into one ``SourceHit``.

Split out of ``routers/lookup.py`` in Phase 168, unchanged. That file was
3,186 lines and every phase touches it; this is the layer the "add a source"
checklist in ``CLAUDE.md`` actually sends people to — *"routers/lookup.py —
``_bh_<name>()`` hit builder (only this)"* — so it is now a file where only
that is true.

The contract, all of it here: a builder takes ``(result, local_id, ctx)``
and returns a ``SourceHit`` built through ``_hit``; it is called for
non-stub dict results, and a stub or ``None`` yields no hit. ``_LookupCtx``
is the per-lookup context every builder reads (the GLEIF anchor, the derived
local identifiers, the legal name), and lives here because it is half of
that signature.

``lookup.py`` imports the lot back, so nothing that referred to these by
name has to change.
"""

from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field as dc_field
from typing import Any

from ..findings import (
    human_date,
    finding_bods_gleif,
    finding_climatetrace,
    finding_companies_house,
    finding_inpi,
    finding_meip,
    finding_opencorporates,
    finding_ted_eu,
    finding_wikidata,
)
from ..provenance import Provenance
from ..ui_dates import ui_date
from ..sources import REGISTRY, SearchKind, SourceHit
from ..sources.base import RegistrationKey
from .. import plugins as _plugins
from ..bods.ch_filings import documents as ch_documents
from ..sources.borme import documents as borme_documents
from ..sources.brreg_accounts import documents as brreg_documents
from ..sources.documents import RegisterDocument
from ..sources.documents import cut as cut_documents


@dataclass
class _LookupCtx:
    """Mutable context threaded through one lookup run."""

    lei: str
    legal_name: str = ""
    #: ``legal_name_latin`` and its basis, for a name in another script
    #: (``latin_names.legal_name_fields``); empty otherwise.
    legal_name_latin: dict[str, str] = dc_field(default_factory=dict)
    jurisdiction: str = ""
    registered_as: str = ""
    #: GLEIF ``registeredAt.id`` — the RA code ``registered_as`` is filed
    #: under. Set by ``_build_derived``; ChileCompra keys on it (Phase 281).
    registered_at: str = ""
    derived: dict[str, str] = dc_field(default_factory=dict)
    ocid: str | None = None
    #: GLEIF-published S&P Global / Capital IQ id — corroborates MEIP's CapIQ id.
    spglobal: str | None = None
    qid: str | None = None
    #: Why the LEI → Wikidata QID lookup could not answer (Phase 244), or
    #: ``None`` when it answered — with a QID or with "no mapping". Kept apart
    #: from ``qid`` because ``qid is None`` means both "Wikidata has no QID for
    #: this LEI" and "Wikidata did not reply", and only the second is a failure
    #: the report must name. ``_dispatch`` turns it into a Wikidata
    #: ``source_error`` rather than letting it fail the whole lookup.
    qid_error: Exception | None = None
    #: Where the GLEIF anchor payload actually came from. The anchor is
    #: resolved *before* the dispatch loop that fills ``provenances``, so
    #: without carrying it here GLEIF is the one source with no entry in
    #: ``source_liveness`` — and the one row on the report with no freshness
    #: note, which reads as "we don't know" for the source everything else is
    #: anchored to.
    provenance: Provenance | None = None
    #: The LEI's own registration status (Phase 242) from the anchor's
    #: ``registration`` block — ``lei_registration.from_gleif_record``. Rides
    #: on the ``subject_profile`` event; ``None`` when the anchor carried none.
    lei_registration: dict[str, Any] | None = None
    #: The successor GLEIF names on the anchor (Phase 307), followed through
    #: the Golden Copy mirror — ``lei_successor.from_gleif_record`` +
    #: ``follow``. Rides on ``subject_profile``; ``None`` when none is named.
    lei_successor: dict[str, Any] | None = None
    #: Sources that would have been asked and were not, because they run only
    #: when a reader asks (``paid_sources``, Step 6 of the "OpenCheck Out"
    #: ticket). Filled by ``_dispatch``; the run names them in an
    #: ``on_demand_sources`` event.
    on_demand: list[str] = dc_field(default_factory=list)


def _hit(
    source_id: str,
    hit_id: str,
    *,
    name: str,
    summary: str,
    identifiers: dict[str, str],
    raw: dict[str, Any],
    is_stub: bool = False,
    finding: str | None = None,
    documents: list[RegisterDocument] | None = None,
) -> SourceHit:
    kept, total = cut_documents(documents or [])
    return SourceHit(
        source_id=source_id,
        hit_id=hit_id,
        kind=SearchKind.ENTITY,
        name=name,
        summary=summary,
        finding=finding,
        identifiers=identifiers,
        raw=raw,
        is_stub=is_stub,
        documents=kept,
        documents_total=total,
    )


# --- per-source hit builders (dict-result registry adapters) ---------------
# Each takes (result, local_id, ctx) and returns a SourceHit. They are only
# called for non-stub dict results; stub/None results yield no hit.


def _bh_companies_house(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    p = dict(r.get("profile") or {})
    # Phase 188: how the corporate-PSC chain above this company was found —
    # hop by hop from the register, or proposed by OpenCheck's local PSC graph
    # and then confirmed against the register. Counts and the graph's dates
    # only; the card turns it into a sentence. The bundle carries it, so it
    # rides on ``raw`` the way KvK's coverage note does.
    chain = r.get("chain_source")
    if chain and "chain_source" not in p:
        p["chain_source"] = chain
    # wikidata_qid is intentionally omitted: the QID is sourced exclusively
    # from Wikidata; Companies House does not publish Wikidata mappings, so
    # including it would falsely imply CH corroborates the identifier.
    return _hit(
        "companies_house", local_id,
        name=p.get("company_name", ctx.legal_name or ""),
        summary=f"GB-COH {local_id}",
        # The finding reads the whole bundle (PSCs, PSC statements, officers),
        # not just the profile that becomes ``raw``.
        finding=finding_companies_house(r),
        identifiers={"gb_coh": local_id}, raw=p,
        documents=ch_documents(r.get("company_number") or local_id, r.get("filing_history")),
    )


def _bh_zefix(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    from ..findings import finding_zefix
    from ..sources.zefix import format_uid

    c = r.get("company") or {}
    # ``local_id`` is already the UID ("CHE488246016"): the summary was
    # "CHE CHE488246016" until the 7 Dec 2026 explorer found it.
    return _hit(
        "zefix", local_id,
        name=c.get("name") or ctx.legal_name or "",
        summary=format_uid(local_id),
        finding=finding_zefix(r),
        identifiers={"che_uid": local_id}, raw=c,
    )


def _bh_kvk(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    raw = dict(r.get("company") or {})
    note = r.get("coverage_note")
    if note and "coverage_note" not in raw:
        # Not in the KvK open-data set (BV/NV-only 404) — pass the note through
        # so the card explains the gap instead of looking empty/broken.
        raw["coverage_note"] = note
    return _hit(
        "kvk", local_id,
        name=ctx.legal_name or "",
        summary=f"KvK {local_id}",
        identifiers={"kvk_number": local_id}, raw=raw,
    )


def _bh_inpi(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    if r.get("not_found"):
        # Not in the RNE (an association or a foundation, usually). A card
        # carrying only the coverage note, so the gap is explained rather than
        # silent — and no ``siren`` identifier: INPI did not publish one, and
        # the reconciler would read it as corroboration.
        return _hit(
            "inpi", local_id,
            name=ctx.legal_name or "",
            summary=f"FR-SIREN {local_id} · not in the RNE",
            finding=finding_inpi(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    c = r.get("company") or {}
    name = (
        (((c.get("identite") or {}).get("entreprise") or {}).get("denomination"))
        or ctx.legal_name or ""
    )
    return _hit(
        "inpi", local_id,
        name=name, summary=f"FR-SIREN {local_id}",
        identifiers={"siren": local_id}, raw=c,
    )


def _bh_sirene(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for INSEE's Sirene register (France).

    * **A unit** asserts the SIREN and, for an association, the RNA number —
      both published by Sirene itself (``identifiantAssociationUniteLegale``).
    * **A SIREN Sirene does not hold, or will not publish**, is a note card
      with no identifier: INSEE confirmed nothing.
    """
    from ..findings import finding_sirene
    from ..sources.rna_index import normalise_rna
    from ..sources.sirene import ETATS

    if r.get("not_found"):
        return _hit(
            "sirene", local_id,
            name=ctx.legal_name or "",
            summary=f"FR-SIREN {local_id} · "
            + ("not published by INSEE" if r.get("not_found_kind") == "not_diffusible" else "not in Sirene"),
            finding=finding_sirene(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    unit = r.get("unit") or {}
    identifiers: dict[str, str] = {"siren": str(r.get("siren") or local_id)}
    try:
        identifiers["fr_rna"] = normalise_rna(unit.get("identifiantAssociationUniteLegale"))
    except ValueError:
        pass
    segments = [f"FR-SIREN {identifiers['siren']}"]
    if "fr_rna" in identifiers:
        segments.append(f"FR-RNA {identifiers['fr_rna']}")
    etat = ETATS.get(str(unit.get("etatAdministratifUniteLegale") or ""))
    if etat:
        segments.append(etat)
    from ..bods.mappers.france import _sirene_name

    return _hit(
        "sirene", local_id,
        name=_sirene_name(unit) or ctx.legal_name or "",
        summary=" · ".join(segments),
        identifiers=identifiers,
        raw=unit,
        finding=finding_sirene(r),
    )


def _bh_bolagsverket(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Bolagsverket, from the index or the API (one shape).

    A number neither holds is a note card: the row sentence says so and no
    identifier is asserted, since the register published none.
    """
    from ..findings import finding_bolagsverket

    display = (
        f"{local_id[:6]}-{local_id[6:]}" if len(local_id) == 10 else local_id
    )
    if r.get("not_found"):
        return _hit(
            "bolagsverket", local_id,
            name=ctx.legal_name or "",
            summary=f"SE-BLV {display} · not in the index",
            finding=finding_bolagsverket(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    c = r.get("company") or {}
    names = (c.get("organisationsnamn") or {}).get("organisationsnamnLista") or [{}]
    summary = f"SE-BLV {display}"
    if (c.get("avregistreradOrganisation") or {}).get("avregistreringsdatum"):
        summary += " · deregistered"
    return _hit(
        "bolagsverket", local_id,
        name=names[0].get("namn") or ctx.legal_name or "",
        summary=summary,
        finding=finding_bolagsverket(r),
        identifiers={"se_org_number": local_id}, raw=c,
    )


def _bh_ariregister(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Estonian e-Business Register (Phase 330).

    * **A record** — from the daily index or the printable page; the
      finding says which and, for the page, that the index lacked the code.
      Asserts the registry code the register published.
    * **Not in the register** — a note card in the KvK / INPI / JAR shape:
      the row sentence says so, no identifier is asserted (the register
      published no record), and it is a degradation only when the page
      failed (the adapter records that itself).
    """
    from ..findings import finding_ariregister

    if r.get("not_found"):
        return _hit(
            "ariregister", local_id,
            name=ctx.legal_name or "",
            summary=f"EE-ARIREGISTER {local_id} · not in the register",
            finding=finding_ariregister(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True, "cut": r.get("cut")},
        )
    return _hit(
        "ariregister", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=f"EE-ARIREGISTER {local_id}",
        finding=finding_ariregister(r),
        identifiers={"ee_registry_code": local_id}, raw=r,
    )


def _bh_brreg(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """The Enhetsregisteret record, with the annual accounts summary beside it.

    ``raw`` stays the entity record, plus ``accounts`` (the facts about the
    latest filed period and the PDF link) so the card can list them; the
    summary never carries a figure.
    """
    from ..findings import finding_brreg

    e = dict(r.get("entity") or {})
    if r.get("accounts") is not None:
        e["accounts"] = r["accounts"]
    return _hit(
        "brreg", local_id,
        name=e.get("navn") or ctx.legal_name or "",
        summary=f"NO-ORGNR {local_id}",
        identifiers={"no_orgnr": local_id}, raw=e,
        finding=finding_brreg(r),
        documents=brreg_documents(r.get("accounts")),
    )


def _bh_cro(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    c = r.get("company") or {}
    return _hit(
        "cro", local_id,
        name=(c.get("company_name") or "").strip() or ctx.legal_name or "",
        summary=f"IE-CRN {local_id}",
        identifiers={"ie_crn": local_id}, raw=c,
    )


def _bh_cnpj_brazil(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    c = r.get("company") or {}
    return _hit(
        "cnpj_brazil", local_id,
        name=(c.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"BR-CNPJ {local_id}",
        identifiers={"br_cnpj": local_id}, raw=c,
    )


def _bh_nz_companies(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    c = dict(r.get("company") or {})
    identifiers = {"nz_company_number": local_id}
    if r.get("nzbn"):
        identifiers["nzbn"] = str(r["nzbn"])
    if r.get("link") and "link" not in c:
        # Surface the public NZBN entity page so the source card links out.
        c["link"] = r["link"]
    return _hit(
        "nz_companies", local_id,
        name=(c.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"NZ-COH {local_id}",
        identifiers=identifiers, raw=c,
    )


def _bh_acra_singapore(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Singapore's ACRA register (data.gov.sg).

    Asserts only the UEN the register row itself carries — never the LEI the
    lookup arrived by (the identifier corroboration rule in CLAUDE.md). The
    summary carries the register's status label, verbatim.
    """
    from ..findings import finding_acra_singapore
    from ..sources.acra_singapore import SG_UEN_SCHEME, clean_field

    entity = r.get("entity") or {}
    detail = r.get("detail") or {}
    uen = clean_field(entity.get("uen")).upper() or local_id
    status = clean_field(detail.get("entity_status_description")) or clean_field(
        entity.get("uen_status_desc")
    )
    return _hit(
        "acra_singapore", uen,
        name=(
            clean_field(detail.get("entity_name"))
            or clean_field(entity.get("entity_name"))
            or ctx.legal_name
            or ""
        ),
        summary=f"{SG_UEN_SCHEME} {uen}" + (f" · {status}" if status else ""),
        identifiers={"sg_uen": uen}, raw={"entity": entity, "detail": detail or None},
        finding=finding_acra_singapore(r),
    )


def _bh_dlcp_dc(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Washington DC's DLCP Corporations Division register.

    Asserts only the file number the register row itself carries — never the
    one GLEIF filed (the identifier corroboration rule in CLAUDE.md). That
    distinction is load-bearing here: the adapter can reach a company by name
    when the filed identifier resolves elsewhere, and in that case the LEI
    record's file number is exactly the thing this source disagrees with.
    """
    from ..findings import finding_dlcp_dc
    from ..sources.dlcp_dc import DC_FILE_NUMBER_SCHEME, clean_field

    company = r.get("company") or {}
    file_number = clean_field(company.get("FILE_NUMBER")) or local_id
    status = clean_field(company.get("ENTITY_STATUS"))
    return _hit(
        "dlcp_dc", file_number,
        name=clean_field(company.get("BUSINESS_NAME")) or ctx.legal_name or "",
        summary=f"{DC_FILE_NUMBER_SCHEME} {file_number}" + (f" · {status}" if status else ""),
        identifiers={"us_dc_file_number": file_number},
        raw={
            "company": company,
            "owners": r.get("owners") or [],
            "trade_names": r.get("trade_names") or [],
            "matched_by": r.get("matched_by"),
        },
        finding=finding_dlcp_dc(r),
    )


def _bh_ny_dos(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the New York Department of State.

    Two shapes:

    * **A record.** Asserts the DOS ID the register's own rows carry — never
      the LEI (the identifier corroboration rule in CLAUDE.md).
    * **A note card** — the DOS ID on the LEI record is not in the register,
      or belongs to a different entity. No identifier: DOS did not confirm
      the number for this company, and the reconciler would read it as
      corroboration. ``not_found`` keeps the card out of the "with data"
      count (``coverage.py``) and marks the MCP row ``found: false`` with the
      note (``mcp/shaping.py``).
    """
    from ..findings import finding_ny_dos
    from ..sources.ny_dos import NY_DOS_SCHEME, clean_field, summarise

    if r.get("not_found"):
        return _hit(
            "ny_dos", local_id,
            name=ctx.legal_name or "",
            summary=f"{NY_DOS_SCHEME} {local_id} · no record attached",
            finding=finding_ny_dos(r),
            identifiers={},
            raw={
                "not_found": True,
                "coverage_note": r.get("coverage_note"),
                "name_mismatch": bool(r.get("name_mismatch")),
                "registered_name": r.get("registered_name"),
            },
        )
    summary = summarise(r)
    dos_id = summary["dos_id"] or local_id
    status = clean_field(summary.get("status"))
    return _hit(
        "ny_dos", dos_id,
        name=summary.get("name") or ctx.legal_name or "",
        summary=f"{NY_DOS_SCHEME} {dos_id}" + (f" · {status}" if status else ""),
        identifiers={"us_ny_dos_id": dos_id},
        raw={
            "dos_id": dos_id,
            "name": summary.get("name"),
            "entity_type": summary.get("entity_type"),
            "jurisdiction": summary.get("juris"),
            "status": status or None,
            "status_since": summary.get("status_since"),
            "formed_on": summary.get("formed_on"),
            "authority_on": summary.get("authority_on"),
            "former_names": summary.get("former_names") or [],
            "assumed_names": summary.get("assumed_names") or [],
            "chief_executive_officers": summary.get("ceos") or [],
            "filing_count": summary.get("filing_count"),
            "truncated": bool(r.get("truncated")),
        },
        finding=finding_ny_dos(r),
    )


def _bh_ct_sots(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Connecticut Secretary of the State.

    * **A record.** Asserts the business ID the register's own row carries
      (``us_ct_business_id``) — never the LEI.
    * **A note card** — the business ID is not in the register, or belongs to
      a different business. No identifier (the ``ny_dos`` shape).
    """
    from ..findings import finding_ct_sots
    from ..sources.ct_sots import CT_SCHEME, summarise

    if r.get("not_found"):
        return _hit(
            "ct_sots", local_id,
            name=ctx.legal_name or "",
            summary=f"{CT_SCHEME} {local_id} · no record attached",
            finding=finding_ct_sots(r),
            identifiers={},
            raw={
                "not_found": True,
                "coverage_note": r.get("coverage_note"),
                "name_mismatch": bool(r.get("name_mismatch")),
                "registered_name": r.get("registered_name"),
            },
        )
    summary = summarise(r)
    business_id = summary["business_id"] or local_id
    status = summary.get("status") or ""
    return _hit(
        "ct_sots", business_id,
        name=summary.get("name") or ctx.legal_name or "",
        summary=f"{CT_SCHEME} {business_id}" + (f" · {status}" if status else ""),
        identifiers={"us_ct_business_id": business_id},
        raw={
            "business_id": business_id,
            "name": summary.get("name"),
            "business_type": summary.get("business_type"),
            "domestic": summary.get("domestic"),
            "formed_in": summary.get("formed_in") or None,
            "status": status or None,
            "sub_status": summary.get("sub_status") or None,
            "registered_on": summary.get("registered_on"),
            "dissolved_on": summary.get("dissolved_on"),
            "former_names": summary.get("former_names") or [],
            "principal_count": len(summary.get("principals") or []),
            "truncated": bool(r.get("truncated")),
        },
        finding=finding_ct_sots(r),
    )


def _bh_pa_dos(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Pennsylvania Department of State.

    * **A record.** Asserts the filing number the Department's own rows carry
      (``us_pa_filing_number``, bare) — never the LEI.
    * **A note card** — the number is not on the list of active
      registrations, or it belongs to a business with a different name. No
      identifier (the ``ny_dos`` shape).
    """
    from ..findings import finding_pa_dos
    from ..sources.pa_dos import PA_DOS_SCHEME, summarise

    if r.get("not_found"):
        return _hit(
            "pa_dos", local_id,
            name=ctx.legal_name or "",
            summary=f"{PA_DOS_SCHEME} {local_id} · no record attached",
            finding=finding_pa_dos(r),
            identifiers={},
            raw={
                "not_found": True,
                "coverage_note": r.get("coverage_note"),
                "not_on_list": bool(r.get("not_on_list")),
                "name_mismatch": bool(r.get("name_mismatch")),
                "registered_name": r.get("registered_name"),
            },
        )
    s = summarise(r)
    number = s["filing_number"] or local_id
    kind = s.get("registration_type") or ""
    return _hit(
        "pa_dos", number,
        name=s.get("name") or ctx.legal_name or "",
        summary=f"{PA_DOS_SCHEME} {number}" + (f" · {kind}" if kind else ""),
        identifiers={"us_pa_filing_number": number},
        raw={
            "filing_number": number,
            "name": s.get("name"),
            "registration_type": kind or None,
            "created_on": s.get("created_on"),
            "address": s.get("address"),
            "county": s.get("county"),
            "parties": [
                {"name": p["name"], "titles": p["titles"], "is_entity": p["is_entity"]}
                for p in s.get("parties") or []
            ],
            "data_cut": s.get("data_cut"),
        },
        finding=finding_pa_dos(r),
    )


def _bh_rues_colombia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Colombia's RUES.

    * **A record.** Asserts the NIT RUES's own rows carry (``co_nit``,
      ``900396759-5``) — never the LEI, never the matrícula GLEIF filed.
    * **A note card** — the number is not in RUES, the matrícula belongs to a
      different company, or it matches several. No identifier, the
      ``ny_dos`` shape.
    """
    from ..findings import finding_rues_colombia
    from ..sources.rues_colombia import CO_RUE_SCHEME, summarise

    if r.get("not_found"):
        return _hit(
            "rues_colombia", local_id,
            name=ctx.legal_name or "",
            summary=f"{CO_RUE_SCHEME} {local_id} · no record attached",
            finding=finding_rues_colombia(r),
            identifiers={},
            raw={
                "not_found": True,
                "coverage_note": r.get("coverage_note"),
                "name_mismatch": bool(r.get("name_mismatch")),
                "ambiguous": bool(r.get("ambiguous")),
                "registered_name": r.get("registered_name"),
            },
        )
    s = summarise(r)
    nit = s["nit"] or local_id
    status = s.get("status") or ""
    return _hit(
        "rues_colombia", nit,
        name=s.get("name") or ctx.legal_name or "",
        summary=f"{CO_RUE_SCHEME} {s['nit_display']}" + (f" · {status}" if status else ""),
        identifiers={"co_nit": s["nit_display"]},
        raw={
            "nit": s["nit_display"],
            "name": s.get("name"),
            "legal_form": s.get("legal_form"),
            "status": status or None,
            "chamber": s.get("chamber"),
            "matricula": s.get("matricula"),
            "registered_on": s.get("registered_on"),
            "renewed_on": s.get("renewed_on"),
            "cancelled_on": s.get("cancelled_on"),
            "legal_representative": s.get("representative"),
            "other_registrations": s.get("other_registrations") or [],
            "matched_by": r.get("matched_by"),
        },
        finding=finding_rues_colombia(r),
    )


def _bh_anaf_romania(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Romania's ANAF taxpayer register.

    Three shapes, and they are deliberately different cards:

    * **A record.** Asserts the CUI ANAF answered about and, where ANAF
      repeated it, the ONRC registration number — both are numbers this
      response actually carries, which is what the identifier-corroboration
      rule in CLAUDE.md requires.
    * **Not found.** ANAF was asked and had nothing. No identifier: a CUI
      OpenCheck derived but ANAF did not confirm is not ANAF corroborating it.
    * **A coverage note.** The company is keyed by its trade-register number
      and no ONRC index was configured to turn that into a fiscal code, so
      ANAF was never asked. The card says so rather than looking empty — the
      KvK/INPI shape.
    """
    from ..findings import finding_anaf_romania

    note = r.get("coverage_note")
    if note:
        return _hit(
            "anaf_romania", local_id,
            name=ctx.legal_name or "",
            summary=f"RO {local_id} · not queried",
            finding=finding_anaf_romania(r),
            identifiers={},
            raw={"coverage_note": note},
        )
    if r.get("not_found"):
        return _hit(
            "anaf_romania", local_id,
            name=ctx.legal_name or "",
            summary=f"RO-CUI {local_id} · no taxpayer record",
            finding=finding_anaf_romania(r),
            identifiers={},
            raw={"not_found": True},
        )

    record = r.get("record") or {}
    general = record.get("date_generale") or {}
    cui = str(r.get("cui") or local_id)
    reg_number = (r.get("registration_number") or "").strip().upper()
    identifiers = {"ro_cui": cui}
    if reg_number:
        identifiers["ro_onrc"] = reg_number
    status = (general.get("stare_inregistrare") or "").strip()
    return _hit(
        "anaf_romania", cui,
        name=(general.get("denumire") or ctx.legal_name or ""),
        summary=f"RO-CUI {cui}" + (f" · {status}" if status else ""),
        identifiers=identifiers,
        raw=record,
        finding=finding_anaf_romania(r),
    )


def _bh_onrc_romania(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Romania's Trade Register (ONRC), from the local index.

    Two shapes:

    * **A company.** Asserts the ONRC registration number — which is the index
      key, published by ONRC — and the CUI **only where the register itself
      carries one**. 2% of ONRC rows have no fiscal code, and inventing one
      from the ANAF side would be exactly the borrowed-identifier false
      corroboration CLAUDE.md forbids.
    * **Not in the index.** A note card in the KvK/INPI shape: the row sentence
      explains why, no identifier is asserted, and it is *not* recorded as a
      degradation — nothing failed, the register simply does not hold this
      company in the extract that was built.

    Dispatch is gated on the index file existing at all (``covers_lei``), so
    this builder never runs on a deployment with no index.
    """
    from ..findings import finding_onrc_romania

    # ``not_found`` as well as ``is_stub``. The adapter returns a miss with
    # is_stub False on purpose: ``_lookup_pipeline`` drops every is_stub result
    # in one blanket check placed above the registry-source branch, so a True
    # here meant this branch could never run and the source went out in
    # sources_applicable while producing no card and no error.
    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "onrc_romania", local_id,
            name=ctx.legal_name or "",
            summary=f"RO {local_id} · not in the index",
            finding=finding_onrc_romania(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )

    company = r.get("company") or {}
    number = str(company.get("registration_number") or local_id).upper()
    identifiers = {"ro_onrc": number}
    cui = str(company.get("cui") or "").strip()
    if cui:
        identifiers["ro_cui"] = cui

    reps = r.get("representatives") or []
    status = str(company.get("status") or "").strip()
    bits = [f"RO {number}"]
    if status:
        bits.append(status)
    if reps:
        bits.append(f"{len(reps)} representative{'s' if len(reps) != 1 else ''}")
    return _hit(
        "onrc_romania", number,
        name=str(company.get("name") or ctx.legal_name or ""),
        summary=" · ".join(bits),
        identifiers=identifiers,
        raw={"company": company, "representatives": reps},
        finding=finding_onrc_romania(r),
    )


def _bh_apr_serbia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Serbia's APR company register.

    Two shapes:

    * **A record.** Asserts the matični broj — the register's own key for the
      row it returned, which is what the identifier-corroboration rule requires.
    * **Not in the register.** The index was read and holds no company under
      this number — deleted, an entrepreneur, or not a company. A card with the
      coverage note and **no** identifier: the register did not confirm it.
    """
    from ..findings import finding_apr_serbia

    if r.get("not_found"):
        return _hit(
            "apr_serbia", local_id,
            name=ctx.legal_name or "",
            summary=f"RS-APR {local_id} · not in the open register",
            finding=finding_apr_serbia(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    company = r.get("company") or {}
    mb = str(company.get("mb") or local_id)
    return _hit(
        "apr_serbia", mb,
        name=company.get("name") or ctx.legal_name or "",
        summary=f"RS-APR {mb}",
        identifiers={"rs_mb": mb},
        raw=company,
        finding=finding_apr_serbia(r),
    )


def _bh_asp_moldova(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Moldova's State Register of Legal Entities.

    Two shapes:

    * **A record.** Asserts the IDNO — the register's own key for the row it
      returned, which is what the identifier-corroboration rule requires.
    * **Not in the export.** The index was read and holds no company under
      this IDNO — liquidated, a sole trader, or not a company. A card with the
      coverage note and **no** identifier: the register did not confirm it.
    """
    from ..findings import finding_asp_moldova

    if r.get("not_found"):
        return _hit(
            "asp_moldova", local_id,
            name=ctx.legal_name or "",
            summary=f"MD-IDNO {local_id} · not in the weekly export",
            finding=finding_asp_moldova(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    company = r.get("company") or {}
    idno = str(company.get("idno") or local_id)
    return _hit(
        "asp_moldova", idno,
        name=company.get("name") or ctx.legal_name or "",
        summary=f"MD-IDNO {idno}",
        identifiers={"md_idno": idno},
        raw=company,
        finding=finding_asp_moldova(r),
    )


def _bh_cr_hongkong(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Hong Kong Companies Registry.

    Asserts only the BRN the register itself returns — never the LEI the
    lookup arrived by (see the identifier corroboration rule in CLAUDE.md).
    The dataset lists live companies only, so the summary says so.
    """
    from ..findings import finding_cr_hongkong
    from ..sources.cr_hongkong import HK_BRN_SCHEME, clean_field

    c = r.get("company") or {}
    brn = clean_field(c.get("Brn")) or local_id
    return _hit(
        "cr_hongkong", brn,
        name=(
            clean_field(c.get("English_Company_Name"))
            or clean_field(c.get("Chinese_Company_Name"))
            or ctx.legal_name
            or ""
        ),
        summary=f"{HK_BRN_SCHEME} {brn} · live",
        identifiers={"hk_brn": brn}, raw=c,
        finding=finding_cr_hongkong(r),
    )


def _bh_gcis_taiwan(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Taiwan's company register (MOEA GCIS).

    * **A record** asserts only the UBN the register returned — never the LEI
      the lookup arrived by (the identifier corroboration rule).
    * **No company under the number** is a note card (the INPI shape): the
      coverage note says what the number is instead, and **no** identifier,
      because the register confirmed none.
    """
    from ..findings import finding_gcis_taiwan
    from ..sources.gcis_taiwan import TW_CR_SCHEME

    if r.get("not_found"):
        return _hit(
            "gcis_taiwan", local_id,
            name=ctx.legal_name or "",
            summary=f"{TW_CR_SCHEME} {local_id} · no company record",
            finding=finding_gcis_taiwan(r),
            identifiers={},
            raw={
                "coverage_note": r.get("coverage_note"),
                "not_found": True,
                "register_kinds": r.get("register_kinds") or [],
            },
        )
    c = r.get("company") or {}
    ubn = str(c.get("Business_Accounting_NO") or local_id).strip()
    status = str(c.get("Company_Status_Desc") or "").strip()
    return _hit(
        "gcis_taiwan", ubn,
        name=str(c.get("Company_Name") or "").strip() or ctx.legal_name or "",
        summary=f"{TW_CR_SCHEME} {ubn}" + (f" · {status}" if status else ""),
        identifiers={"tw_ubn": ubn},
        raw=c,
        finding=finding_gcis_taiwan(r),
    )


def _bh_dart_korea(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Open DART (South Korea).

    * **A filer** asserts the registration numbers DART's own profile returns
      (``bizr_no``, ``jurir_no``) — never the LEI the lookup arrived by.
    * **A number the crosswalk lacks** is a note card with no identifier: DART
      confirmed nothing.
    """
    from ..findings import finding_dart_korea
    from ..sources.dart_korea import KR_BRN_SCHEME, LISTING_CLASSES, _digits, format_bizr_no

    if r.get("not_found"):
        return _hit(
            "dart_korea", local_id,
            name=ctx.legal_name or "",
            summary="Not in OpenCheck's crosswalk of DART filers",
            finding=finding_dart_korea(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    c = r.get("company") or {}
    bizr = _digits(c.get("bizr_no"))
    jurir = _digits(c.get("jurir_no"))
    identifiers: dict[str, str] = {}
    if len(bizr) == 10:
        identifiers["kr_bizr_no"] = bizr
    if len(jurir) == 13:
        identifiers["kr_jurir_no"] = jurir
    segments = [f"{KR_BRN_SCHEME} {format_bizr_no(bizr)}" if bizr else f"DART {r.get('corp_code')}"]
    listing = LISTING_CLASSES.get(str(c.get("corp_cls") or ""))
    if listing:
        segments.append(listing)
    return _hit(
        "dart_korea", local_id,
        name=str(c.get("corp_name") or "").strip() or ctx.legal_name or "",
        summary=" · ".join(segments),
        identifiers=identifiers,
        raw=c,
        finding=finding_dart_korea(r),
    )


def _bh_malta_mbr(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    c = r.get("company") or {}
    return _hit(
        "malta_mbr", local_id,
        name=(c.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"MT-MBR {local_id}",
        identifiers={"mt_crn": local_id}, raw=c,
    )


def _bh_gemi_greece(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Greek General Commercial Registry (ΓΕΜΗ).

    Asserts only the two identifiers ΓΕΜΗ itself publishes — the Αριθμός ΓΕΜΗ
    and the ΑΦΜ — never the LEI the lookup arrived by (see the identifier
    corroboration rule in CLAUDE.md).
    """
    from ..findings import finding_gemi_greece
    from ..sources.gemi_greece import english_label

    c = r.get("company") or {}
    identifiers = {"gr_argemi": local_id}
    afm = str(c.get("afm") or "").strip()
    if afm:
        identifiers["gr_afm"] = afm

    status = english_label("companyStatuses", c.get("status"))
    summary = f"GR-GEMI {local_id}" + (f" · {status.lower()}" if status else "")

    return _hit(
        "gemi_greece", local_id,
        name=(c.get("coNameEl") or "").strip() or ctx.legal_name or "",
        summary=summary,
        identifiers=identifiers, raw=c,
        finding=finding_gemi_greece(r),
    )


def _bh_prh(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for PRH's YTJ Open Data API (Finland).

    * **A record.** Asserts the Business ID YTJ published.
    * **No record** (YTJ answered ``totalResults: 0`` — a municipality, say),
      or no answer at all: a note card in the KvK / INPI / JAR shape, with
      GLEIF's name, **no** ``fi_ytunnus`` identifier (PRH confirmed nothing;
      the reconciler would read it as corroboration) and, for a miss, the
      coverage note in ``raw`` so coverage counts it as no record.
    """
    from ..findings import finding_prh

    c = r.get("company") or {}
    if r.get("not_found") or not c:
        not_found = bool(r.get("not_found"))
        return _hit(
            "prh", local_id,
            name=ctx.legal_name or "",
            summary=f"FI-YTUNNUS {local_id}" + (" · not in YTJ" if not_found else ""),
            finding=finding_prh(r),
            identifiers={},
            raw=(
                {"coverage_note": r.get("coverage_note"), "not_found": True}
                if not_found else {}
            ),
        )
    name = ""
    for n in (c.get("names") or []):
        if not n.get("endDate") and n.get("order") == 0:
            name = (n.get("name") or "").strip()
            break
    return _hit(
        "prh", local_id,
        name=name or ctx.legal_name or "",
        summary=f"FI-YTUNNUS {local_id}",
        identifiers={"fi_ytunnus": local_id}, raw=c,
    )


def _bh_ur_latvia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Latvian Register of Enterprises (data.gov.lv).

    * **An entity.** Asserts the regcode UR published.
    * **No record** (the business-register resource has no row for the
      regcode — Rīga's municipality, say), or no answer at all: a note card
      in the PRH / INPI / JAR shape, with GLEIF's name, **no** ``lv_regcode``
      identifier (UR confirmed nothing; the reconciler would read it as
      corroboration) and, for a miss, the coverage note in ``raw`` so
      coverage counts it as no record.
    """
    from ..findings import finding_ur_latvia

    e = r.get("entity") or {}
    if r.get("not_found") or not e:
        not_found = bool(r.get("not_found"))
        return _hit(
            "ur_latvia", local_id,
            name=ctx.legal_name or "",
            summary=f"LV-UR {local_id}" + (" · not in the register" if not_found else ""),
            finding=finding_ur_latvia(r),
            identifiers={},
            raw=(
                {"coverage_note": r.get("coverage_note"), "not_found": True}
                if not_found else {}
            ),
        )
    return _hit(
        "ur_latvia", local_id,
        name=(e.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"LV-UR {local_id}",
        identifiers={"lv_regcode": local_id},
        # The day of the older names copy, when the daily file was not read:
        # the card says it (frontend ``lib/sourceNotes.ts``).
        raw=(
            {**e, "former_names_as_of": r["former_names_as_of"]}
            if r.get("former_names_as_of") else e
        ),
    )


def _bh_jar_lithuania(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Lithuania's Register of Legal Entities, from the index.

    * **An entity.** Asserts the entity code the register published — the
      index key. The name is the register's, or GLEIF's where the register
      withholds it (``name_withheld``); the finding says which.
    * **Not in the index.** A note card in the KvK / INPI / ONRC shape: the
      row sentence says so, no identifier is asserted (the register did not
      publish one for us), and it is not a degradation — nothing failed.

    Dispatch is gated on the index file (``covers_lei``), so this builder
    never runs on a deployment with no index.
    """
    from ..findings import finding_jar_lithuania

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "jar_lithuania", local_id,
            name=ctx.legal_name or "",
            summary=f"LT-JAR {local_id} · not in the index",
            finding=finding_jar_lithuania(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    summary = f"LT-JAR {local_id}"
    if r.get("deregistered"):
        summary += " · deregistered"
    return _hit(
        "jar_lithuania", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_jar_lithuania(r),
        identifiers={"lt_code": local_id}, raw=r,
    )


def _bh_edr_ukraine(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Ukrainian ЄДР, from the index.

    * **An entity.** Asserts the EDRPOU the register published — the index
      key. The name is the register's (Ukrainian), GLEIF's only as a last
      resort; the finding carries the status, the form and the counts.
    * **Not in the index.** A note card in the KvK / INPI / JAR shape: the
      row sentence says what the index holds, no identifier is asserted, and
      it is not a degradation — nothing failed.

    Dispatch is gated on the index file (``covers_lei``), so this builder
    never runs on a deployment with no index.
    """
    from ..findings import finding_edr_ukraine
    from ..sources.edr_ukraine import ACTIVE_STAN, status_label

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "edr_ukraine", local_id,
            name=ctx.legal_name or "",
            summary=f"UA-EDR {local_id} · not in the index",
            finding=finding_edr_ukraine(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    summary = f"UA-EDR {local_id}"
    stan = ((r.get("entity") or {}).get("stan") or "").strip()
    if stan and stan != ACTIVE_STAN:
        summary += f" · {(status_label(stan) or stan).lower()}"
    return _hit(
        "edr_ukraine", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_edr_ukraine(r),
        identifiers={"ua_edrpou": local_id}, raw=r,
    )

def _bh_bg_tr(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Bulgaria's Commercial Register, from the index.

    * **A company.** Asserts the ЕИК the register published (``bg_eik``),
      with a deletion or proceedings on the summary.
    * **No entry since 2021.** A note card: no identifier, no degradation.
      The open data holds entries since 1 January 2021 only, so the company
      may still be on the register.
    """
    from ..findings import finding_bg_tr

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "bg_tr", local_id,
            name=ctx.legal_name or "",
            summary=f"BG {local_id} · no entry in the open data since 2021",
            finding=finding_bg_tr(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    summary = f"BG {local_id}"
    if r.get("status_class") in ("terminal", "pending") and r.get("status"):
        summary += f" · {r['status']}"
    return _hit(
        "bg_tr", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_bg_tr(r),
        identifiers={"bg_eik": local_id}, raw=r,
    )


def _bh_cyprus_drcor(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Cyprus's Registrar of Companies, from the index
    (the Cyprus wiring, 29 Oct 2026).

    * **A company.** Asserts the HE number the register published (``cy_he``,
      the index key), with the register's status on the summary where it is
      not plainly registered.
    * **Not in the index.** A note card (the JAR shape): the row sentence
      says so, no identifier is asserted and nothing is degraded.

    Dispatch is gated on the index file (``covers_lei``).
    """
    from ..findings import finding_cyprus_drcor
    from ..sources.cyprus_drcor import display_number, status_class, status_label

    number = display_number(r.get("type_code") or "C", local_id)
    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "cyprus_drcor", local_id,
            name=ctx.legal_name or "",
            summary=f"CY {number} · not in the index",
            finding=finding_cyprus_drcor(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    summary = f"CY {number}"
    cls = status_class(r.get("status"))
    if cls != "live":
        summary += " · " + (status_label(r.get("status")) or cls).lower()
    return _hit(
        "cyprus_drcor", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_cyprus_drcor(r),
        identifiers={"cy_he": local_id}, raw=r,
    )


def _bh_borme(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for BORME, Spain's Official Gazette of the Commercial
    Register, from the index of Section A acts since 2020 (the BORME ticket,
    30 Nov 2026).

    * **A company.** The hit id is the register sheet (``M-694405``), the
      index key and the only number BORME publishes; it is the one
      identifier asserted (``es_hoja``). The number GLEIF files is the
      lookup key, never asserted here: BORME does not print it.
    * **A note card** — no company of GLEIF's name in the index, or more
      than one sheet carrying it at once (decision F). No identifier, and
      nothing degraded.

    Dispatch is gated on the index file (``covers_lei``).
    """
    from ..findings import finding_borme
    from ..sources.borme import sheet_display

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "borme", local_id,
            name=ctx.legal_name or "",
            summary="ES · " + (
                "more than one register sheet carries this name"
                if r.get("reason") == "ambiguous" else "not in the index of acts since 2020"
            ),
            finding=finding_borme(r),
            identifiers={},
            raw={
                "coverage_note": r.get("coverage_note"),
                "not_found": True,
                "reason": r.get("reason"),
            },
        )
    sheet = r.get("sheet") or local_id
    segments = [f"ES {sheet_display(sheet)}"]
    if r.get("province"):
        segments.append(str(r["province"]).title())
    if r.get("status_class") in ("terminal", "pending") and r.get("status_label"):
        segments.append(str(r["status_label"]).lower())
    return _hit(
        "borme", sheet,
        name=r.get("name") or ctx.legal_name or "",
        summary=" · ".join(segments),
        finding=finding_borme(r),
        identifiers={"es_hoja": sheet}, raw=r,
        documents=borme_documents(r),
    )


def _bh_ccew(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Charity Commission's register, from the index (the
    CCEW charities wiring, 30 Nov 2026).

    * **A charity.** Asserts the charity number the register published
      (``gb_chc``, with a linked charity's suffix) and, for a charitable
      company, the company number it files (``gb_coh``).
    * **Not in the index.** A note card: the row sentence says so, no
      identifier is asserted and nothing is degraded.

    Dispatched on the charity number GLEIF files under RA000589, or on the
    charity a Companies House number maps to; gated on the index file.
    """
    from ..findings import finding_ccew

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "ccew", local_id,
            name=ctx.legal_name or "",
            summary=f"GB-CHC {local_id} · not in the register extract",
            finding=finding_ccew(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    summary = f"GB-CHC {local_id}"
    if r.get("charity_type"):
        summary += f" · {str(r['charity_type']).lower()}"
    if r.get("status") and r["status"] != "Registered":
        summary += f" · {str(r['status']).lower()}"
    identifiers = {"gb_chc": local_id}
    if r.get("company_no"):
        identifiers["gb_coh"] = r["company_no"]
    return _hit(
        "ccew", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_ccew(r),
        identifiers=identifiers, raw=r,
    )


def _bh_hatvp_lobbying(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the HATVP's register of interest representatives (the
    HATVP lobbying wiring, 1 Dec 2026).

    * **A registrant** asserts the SIREN it filed with the register.
    * **Named only as a client** asserts nothing: the SIREN was written by
      the registrants that name it, not filed by the company.

    Dispatched on the SIREN INPI's deriver builds; gated on the index file.
    A SIREN on no list is a stub, which reads "answered with no record".
    """
    from ..findings import finding_hatvp_lobbying

    registrant = r.get("registrant") or None
    segments = [f"FR-SIREN {local_id}"]
    if registrant:
        segments.append("left the lobbying register" if registrant.get("ceased_on") else "registered lobbyist")
    clients = int(r.get("client_of") or 0)
    if clients:
        segments.append(f"client of {clients}")
    return _hit(
        "hatvp_lobbying", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=" · ".join(segments),
        finding=finding_hatvp_lobbying(r),
        identifiers={"siren": str(r.get("siren") or local_id)} if registrant else {},
        raw={k: v for k, v in r.items() if k != "source_id"},
    )


def _bh_audiencias_argentina(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Argentina's Registro Único de Audiencias de Gestión de
    Intereses (the Argentina lobbying-meetings wiring, 20 Dec 2026).

    Asserts the CUIT: it is the register's own column for the company
    represented. Dispatched on the ``ar_cuit`` key; gated on the index file.
    A CUIT with no meeting is a stub, which reads "answered with no record".
    """
    from ..findings import finding_audiencias_argentina

    cuit = str(r.get("cuit") or local_id)
    n = int(r.get("meetings") or 0)
    segments = [f"AR-CUIT {cuit}", f"{n} lobbying {'meeting' if n == 1 else 'meetings'}"]
    return _hit(
        "audiencias_argentina", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=" · ".join(segments),
        finding=finding_audiencias_argentina(r),
        identifiers={"ar_cuit": cuit},
        raw={k: v for k, v in r.items() if k != "source_id"},
    )


def _bh_fintrac_msb(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for FINTRAC's money services business registry (the
    FINTRAC MSB ticket, 21 Dec 2026).

    Asserts the incorporation number under the key it was reached by
    (``ca_corp_id``, ``ca_qc_neq`` or ``ca_prov_reg``): FINTRAC's file
    carries the jurisdiction and number itself, so agreeing with GLEIF's is
    a second observation, not a borrowed one. Never the REQ bridge's
    ``CA-CORP:`` key, which is OpenCheck's match, and the MSB registration
    numbers under ``ca_msb_reg``. A key with no registration is a stub.
    """
    from ..findings import finding_fintrac_msb

    regs = [g for g in r.get("registrations") or [] if isinstance(g, dict)]
    ra = str(r.get("ra") or "")
    number = str(r.get("number_key") or "")
    identifiers: dict[str, str] = {}
    if number and not str(local_id).upper().startswith("CA-CORP:"):
        if ra == "RA000072":
            identifiers["ca_corp_id"] = number
        elif ra == "RA000081":
            identifiers["ca_qc_neq"] = number.zfill(10)
        elif ra:
            identifiers["ca_prov_reg"] = str(local_id)
    if regs:
        identifiers["ca_msb_reg"] = str(regs[0].get("registration") or "")
    status = str(r.get("status") or "")
    segments = [
        f"MSB {regs[0]['registration']}" if regs else "",
        status,
        f"{len(regs):,} registrations" if len(regs) > 1 else "",
    ]
    return _hit(
        "fintrac_msb", local_id,
        name=ctx.legal_name or r.get("name") or "",
        summary=" · ".join(s for s in segments if s),
        finding=finding_fintrac_msb(r),
        identifiers={k: v for k, v in identifiers.items() if v},
        raw={k: v for k, v in r.items() if k != "source_id"},
    )


def _bh_ccni(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Charity Commission for Northern Ireland's
    register, from the index and the charity's page (the CCNI charities
    wiring, 1 Dec 2026).

    * **A charity.** Asserts the charity number the register published
      (``gb_nic``).
    * **Not in the index.** A note card: the row sentence says so, no
      identifier is asserted and nothing is degraded.

    Dispatched on the charity number GLEIF files under RA000701; gated on the
    index file.
    """
    from ..findings import finding_ccni

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "ccni", local_id,
            name=ctx.legal_name or "",
            summary=f"GB-NIC {local_id} · not in the register",
            finding=finding_ccni(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    summary = f"GB-NIC {local_id}"
    if r.get("status") and r["status"] != "Registered":
        summary += f" · {str(r['status']).lower()}"
    return _hit(
        "ccni", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_ccni(r),
        identifiers={"gb_nic": local_id}, raw=r,
    )


def _bh_asic_companies(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for ASIC's company register, from the index (the ASIC
    companies wiring, 1 Dec 2026).

    * **A company.** Asserts the ACN the register published (``au_acn``; an
      ARBN for a foreign company, in the same column) and the ABN it files
      (``au_abn``).
    * **A note card** — not in the index, a name that disagrees with
      GLEIF's, or a trust GLEIF filed under its trustee company's ACN: the
      row sentence says which, no identifier is asserted and nothing is
      degraded.

    Dispatched on the ACN GLEIF files under RA000014 (the ``au_acn`` key
    abr_australia derives); gated on the index file.
    """
    from ..findings import finding_asic_companies
    from ..sources.asic_companies import STATUS_WORDS, display_acn

    note = (
        r.get("is_stub") or r.get("not_found")
        or r.get("name_mismatch") or r.get("trustee_mismatch")
    )
    if note:
        reason = "not in the open extract"
        if r.get("trustee_mismatch"):
            reason = "a trustee company's number"
        elif r.get("name_mismatch"):
            reason = "another company's number"
        return _hit(
            "asic_companies", local_id,
            name=ctx.legal_name or "",
            summary=f"AU-ACN {display_acn(local_id)} · {reason}",
            finding=finding_asic_companies(r),
            identifiers={},
            raw={
                "coverage_note": r.get("coverage_note"),
                "not_found": bool(r.get("not_found")),
                "name_mismatch": bool(r.get("name_mismatch")),
                "trustee_mismatch": bool(r.get("trustee_mismatch")),
                "registered_name": r.get("registered_name"),
            },
        )
    summary = f"AU-{r.get('number_kind') or 'ACN'} {display_acn(local_id)}"
    status = str(r.get("status") or "").upper()
    if status and status != "REGD":
        summary += f" · {STATUS_WORDS.get(status, status).lower()}"
    identifiers = {"au_acn": local_id}
    if r.get("abn"):
        identifiers["au_abn"] = r["abn"]
    return _hit(
        "asic_companies", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_asic_companies(r),
        identifiers=identifiers, raw=r,
    )


def _bh_req_quebec(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Registre des entreprises du Québec, from the index
    (the Quebec REQ wiring, 1 Dec 2026).

    * **An enterprise.** Asserts the NEQ the register published
      (``ca_qc_neq``).
    * **A note card** — not in the index, or a name that disagrees with
      GLEIF's: the row sentence says which, no identifier is asserted and
      nothing is degraded.

    Dispatched on the NEQ GLEIF files under RA000081, or on ``CA-CORP:<n>``
    for a federal corporation the bridge links to a NEQ (RA000072): the hit
    keeps that key for a re-fetch, but its summary and identifier are the
    NEQ, and the summary says the link is OpenCheck's. Gated on the index.
    """
    from ..findings import finding_req_quebec
    from ..sources.req_quebec import STATUS_WORDS
    from ..sources.req_quebec_bridge import bridge_sentence

    if r.get("is_stub") or r.get("not_found") or r.get("name_mismatch"):
        reason = "another enterprise's number" if r.get("name_mismatch") else "not in the open data"
        return _hit(
            "req_quebec", local_id,
            name=ctx.legal_name or "",
            summary=f"CA-QC {local_id} · {reason}",
            finding=finding_req_quebec(r),
            identifiers={},
            raw={
                "coverage_note": r.get("coverage_note"),
                "not_found": bool(r.get("not_found")),
                "name_mismatch": bool(r.get("name_mismatch")),
                "registered_name": r.get("registered_name"),
            },
        )
    neq = str(r.get("neq") or local_id)
    summary = f"CA-QC {neq}"
    status = str(r.get("status") or "").upper()
    if status and status != "IM":
        summary += f" · {STATUS_WORDS.get(status, status).lower()}"
    bridge = r.get("federal_bridge")
    if isinstance(bridge, dict):
        summary += f" · {bridge_sentence(bridge, short=True)}"
    return _hit(
        "req_quebec", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_req_quebec(r),
        identifiers={"ca_qc_neq": neq}, raw=r,
    )


def _bh_ica_israel(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Israel Corporations Authority, from the index
    (the Israel wiring, 10 Nov 2026).

    * **A company or partnership.** Asserts the 9-digit number the register
      published (``il_roc``, the index key), with the register's status on
      the summary where it is not plainly live.
    * **Not in the index.** A note card (the JAR shape): the row sentence
      says so, no identifier is asserted and nothing is degraded.

    Dispatch is gated on the index file (``covers_lei``).
    """
    from ..findings import finding_ica_israel
    from ..sources.ica_israel import status_label

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "ica_israel", local_id,
            name=ctx.legal_name or "",
            summary=f"IL {local_id} · not in the index",
            finding=finding_ica_israel(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    summary = f"IL {local_id}"
    cls = r.get("status_class") or "unknown"
    if cls != "live":
        summary += " · " + (status_label(r.get("status_words")) or cls).lower()
    return _hit(
        "ica_israel", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_ica_israel(r),
        identifiers={"il_roc": local_id}, raw=r,
    )


def _bh_si_prs(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Slovenian Business Register, from the index (the
    Slovenia wiring, 12 Nov 2026).

    * **A unit in the index.** Asserts the ten-digit number the register
      published (``si_maticna``, the index key). No status on the summary:
      the open file publishes none.
    * **Not in the index.** A note card (the JAR shape): the row sentence
      says so, no identifier is asserted and nothing is degraded.

    Dispatch is gated on the index file (``covers_lei``).
    """
    from ..findings import finding_si_prs

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "si_prs", local_id,
            name=ctx.legal_name or "",
            summary=f"SI {local_id} · not in the index",
            finding=finding_si_prs(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    return _hit(
        "si_prs", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=f"SI {local_id}",
        finding=finding_si_prs(r),
        identifiers={"si_maticna": local_id}, raw=r,
    )


def _bh_nta_japan(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the NTA Corporate Number register (the NTA Japan
    wiring, 16 Nov 2026), from the index or the Web-API.

    * **A body on file.** Asserts the 13-digit corporate number the register
      published (``jp_jcn``) — never the LEI it was dispatched on.
    * **Not on file.** A note card (the JAR shape): the row sentence says so,
      no identifier is asserted and nothing is degraded.

    Dispatch is gated on the index file or a configured Web-API
    (``covers_lei``); RA000413 (FSA funds) is never dispatched.
    """
    from ..findings import finding_nta_japan

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "nta_japan", local_id,
            name=ctx.legal_name or "",
            summary=f"JP {local_id} · not in the index",
            finding=finding_nta_japan(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    number = r.get("number") or local_id
    segments = [f"JP {number}"]
    if r.get("status_class") == "terminal":
        segments.append("closed")
    return _hit(
        "nta_japan", number,
        name=r.get("name") or ctx.legal_name or "",
        summary=" · ".join(segments),
        finding=finding_nta_japan(r),
        identifiers={"jp_jcn": number}, raw=r,
    )


def _bh_registro_sociedades_argentina(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Argentina's RNS + IGJ index (the Argentina wiring,
    11 Nov 2026).

    * **A record.** Asserts the CUIT the register published (``ar_cuit``, 11
      digits — the key GLEIF's hit carries too). An IGJ entry reached by its
      own number and holding no CUIT asserts nothing.
    * **Not in the index, or an IGJ number naming another entity.** A note
      card: the row sentence says which, nothing is asserted or degraded.
    """
    from ..findings import finding_registro_sociedades_argentina
    from ..identifiers import format_cuit

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "registro_sociedades_argentina", local_id,
            name=ctx.legal_name or "",
            summary=(
                f"AR {local_id} · names another entity"
                if r.get("not_found_reason") == "name_mismatch"
                else f"AR {local_id} · not in the index"
            ),
            finding=finding_registro_sociedades_argentina(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note")},
        )
    cuit = r.get("cuit")
    igj = r.get("igj") or {}
    summary = f"AR {format_cuit(cuit)}" if cuit else f"IGJ {igj.get('correlativo')}"
    if igj.get("baja_class") == "terminal":
        summary += " · removed by the IGJ"
    return _hit(
        "registro_sociedades_argentina", cuit or local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_registro_sociedades_argentina(r),
        identifiers={"ar_cuit": cuit} if cuit else {},
        raw=r,
    )


def _bh_oece_rnp(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Peru's Registro Nacional de Proveedores (the Peru RNP
    wiring, 12 Nov 2026).

    * **A record.** Asserts the RUC the file keys the supplier on
      (``pe_ruc``, 11 digits — the key GLEIF's hit carries too). The file
      names no supplier, so the hit's name is GLEIF's.
    * **Not in the index.** A note card: most companies never register as a
      supplier to the Peruvian state. Nothing is asserted or degraded.
    """
    from ..findings import finding_oece_rnp

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "oece_rnp", local_id,
            name=ctx.legal_name or "",
            summary=f"PE RUC {local_id} · not a registered supplier",
            finding=finding_oece_rnp(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    ruc = r.get("ruc") or local_id
    return _hit(
        "oece_rnp", ruc,
        name=r.get("name") or ctx.legal_name or "",
        summary=f"PE RUC {ruc} · RNP supplier",
        finding=finding_oece_rnp(r),
        identifiers={"pe_ruc": ruc},
        raw=r,
    )


def _bh_sii_chile(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the SII's company lists and the RES (the Chile SII +
    RES wiring, 7 Dec 2026).

    * **A record.** Asserts the RUT the lists key the company on
      (``cl_rut``, ``76242192-5``); the name is the SII's current one.
    * **Not in the index.** A note card: the RUT is not a legal person on the
      SII's list. Nothing is asserted or degraded.
    """
    from ..findings import finding_sii_chile

    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "sii_chile", local_id,
            name=ctx.legal_name or "",
            summary=f"CL RUT {local_id} · not on the SII's list",
            finding=finding_sii_chile(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    rut = r.get("rut") or local_id
    return _hit(
        "sii_chile", rut,
        name=r.get("name") or ctx.legal_name or "",
        summary=f"CL RUT {r.get('rut_display') or rut} · SII company lists",
        finding=finding_sii_chile(r),
        identifiers={"cl_rut": rut},
        raw=r,
    )


def _bh_sunbiz_florida(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the Florida Division of Corporations (the Florida
    wiring, 30 Oct 2026).

    * **A record.** Asserts the document number the register published
      (``us_fl_doc``) and, where filed, the FEI number as an EIN
      (``us_ein``, the key the EITI US crosswalk asserts too).
    * **A note card** — the number is outside the index, or the register
      holds it for a differently named company. No identifier: the register
      did not confirm the number for this company.

    Dispatch is gated on the index file (``covers_lei``).
    """
    from ..findings import finding_sunbiz_florida
    from ..sources.sunbiz_florida import FL_SCHEME, filing_type_label, format_ein

    if r.get("is_stub") or r.get("not_found"):
        shown = r.get("doc") or local_id
        return _hit(
            "sunbiz_florida", shown,
            name=ctx.legal_name or "",
            summary=f"{FL_SCHEME} {shown} · no record attached",
            finding=finding_sunbiz_florida(r),
            identifiers={},
            raw={
                "not_found": True,
                "coverage_note": r.get("coverage_note"),
                "name_mismatch": bool(r.get("name_mismatch")),
                "registered_name": r.get("registered_name"),
            },
        )
    doc = r.get("doc") or local_id
    segments = [f"{FL_SCHEME} {doc}"]
    form = filing_type_label(r.get("filing_type"))
    if form:
        segments.append(form)
    if r.get("status_class") != "live":
        segments.append(r.get("status_words") or "inactive")
    identifiers = {"us_fl_doc": doc}
    if r.get("fei"):
        identifiers["us_ein"] = format_ein(r["fei"])
    return _hit(
        "sunbiz_florida", doc,
        name=r.get("name") or ctx.legal_name or "",
        summary=" · ".join(segments),
        finding=finding_sunbiz_florida(r),
        identifiers=identifiers, raw=r,
    )


def _bh_ares(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    e = r.get("entity") or {}
    return _hit(
        "ares", local_id,
        name=(e.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"CZ-ARES IČO {local_id}",
        identifiers={"cz_ico": local_id}, raw=e,
    )


def _bh_krs_poland(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    return _hit(
        "krs_poland", local_id,
        name=(r.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"KRS {local_id}",
        identifiers={"pl_krs": local_id}, raw=r,
    )


def _bh_firmenbuch(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    return _hit(
        "firmenbuch", local_id,
        name=(r.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"FN {local_id}",
        identifiers={"at_fn": local_id}, raw=r,
    )


def _bh_rpo_slovakia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    return _hit(
        "rpo_slovakia", local_id,
        name=(r.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"SK-IČO {local_id}",
        identifiers={"sk_ico": local_id}, raw=r,
    )


def _bh_rpvs_slovakia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    return _hit(
        "rpvs_slovakia", local_id,
        name=(r.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"SK-IČO {local_id} · RPVS #{r.get('partner_id', '')}",
        identifiers={
            "sk_ico": local_id,
            **({"rpvs_id": str(r["partner_id"])} if r.get("partner_id") else {}),
        },
        raw=r,
    )


def _bh_ruz_slovakia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """The Register of Financial Statements: the accounting unit and the facts
    about its filings, never a figure (the RÚZ ticket, 1 Dec 2026).

    * **Found.** Asserts the IČO the register published for the unit
      (``sk_ico``), links the filed documents.
    * **A note card** — RÚZ holds no unit under the IČO. No identifier: the
      register did not confirm the number.
    """
    from ..findings import finding_ruz_slovakia
    from ..sources.ruz_slovakia import documents as ruz_documents

    if r.get("not_found"):
        return _hit(
            "ruz_slovakia", local_id,
            name=ctx.legal_name or "",
            summary=f"SK-IČO {local_id} · not in the register",
            finding=finding_ruz_slovakia(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    unit = r.get("unit") or {}
    ico = str(unit.get("ico") or r.get("ico") or local_id)
    return _hit(
        "ruz_slovakia", ico,
        name=(unit.get("nazovUJ") or "").strip() or ctx.legal_name or "",
        summary=f"SK-IČO {ico}",
        finding=finding_ruz_slovakia(r),
        identifiers={"sk_ico": ico},
        raw=r,
        documents=ruz_documents(r),
    )


def _bh_bce_belgium(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Belgium's Crossroads Bank for Enterprises, from the
    monthly index (the Belgium wiring, 29 Oct 2026).

    * **An enterprise.** Asserts the enterprise number the register published
      (``be_enterprise_number``, the index key).
    * **Not in the index.** A note card (the JAR shape): the monthly file holds
      active entities only, so a stopped enterprise reads as absent; the row
      sentence says so, no identifier is asserted, nothing is degraded.

    Dispatch is gated on the index file (``covers_lei``).
    """
    from ..findings import finding_bce_belgium

    dotted = r.get("dotted") or local_id
    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "bce_belgium", local_id,
            name=ctx.legal_name or "",
            summary=f"BE {dotted} · not in the index",
            finding=finding_bce_belgium(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    summary = f"BE {dotted}"
    if (r.get("status_class") or "live") != "live":
        summary += " · " + str(r.get("status_label") or r.get("status_class")).lower()
    return _hit(
        "bce_belgium", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_bce_belgium(r),
        identifiers={"be_enterprise_number": local_id}, raw=r,
    )


def _bh_corporations_canada(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Corporations Canada (the Canada index ticket, 9 Nov
    2026): the open-data index row and/or the ISED API record.

    * **A corporation.** Asserts the corporation number the register
      published (``ca_corp_id``) — the resolved one, so a Business Number
      GLEIF filed reads as the corporation it names — with the register's
      status on the summary where it is not plainly active.
    * **Not found.** A note card: the row sentence says so, no identifier is
      asserted and nothing is degraded.
    """
    from ..findings import finding_corporations_canada
    from ..sources.corporations_canada import (
        display_status,
        extract_current_name,
        status_class,
        status_words,
    )

    corp_id = str(r.get("corp_id") or local_id)
    if r.get("is_stub") or r.get("not_found"):
        return _hit(
            "corporations_canada", corp_id,
            name=ctx.legal_name or "",
            summary=f"CA-CC {corp_id} · not on the federal register",
            finding=finding_corporations_canada(r),
            identifiers={},
            raw={"coverage_note": r.get("coverage_note"), "not_found": True},
        )
    corp = r.get("corporation") or {}
    row = r.get("index") or {}
    name = extract_current_name(corp) or (row.get("name") or "")
    summary = f"CA-CC {corp_id}"
    if row:
        cls = status_class(row.get("status"), row.get("detail"))
        words = status_words(row.get("status"), row.get("detail"))
    else:
        words = status_words(corp.get("status"))
        cls = status_class(words)
    if cls != "live" and words:
        summary += f" · {display_status(words).lower()}"
    return _hit(
        "corporations_canada", corp_id,
        name=name or ctx.legal_name or "",
        summary=summary,
        finding=finding_corporations_canada(r),
        identifiers={"ca_corp_id": corp_id}, raw=r,
    )


def _bh_cvr_denmark(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    return _hit(
        "cvr_denmark", local_id,
        name=r.get("name") or ctx.legal_name or "",
        summary=f"DK-CVR {local_id}",
        identifiers={"dk_cvr": local_id}, raw=r,
    )


def _bh_sudreg_croatia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    subject = r.get("subject") or {}
    return _hit(
        "sudreg_croatia", local_id,
        name=(subject.get("tvrtka") or {}).get("ime") or ctx.legal_name or "",
        summary=f"HR-MBS {local_id}",
        identifiers={
            "hr_mbs": local_id,
            **({"hr_oib": r["oib"]} if r.get("oib") else {}),
        },
        raw=subject,
    )


def _bh_abr_australia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    from ..findings import finding_abr_australia
    from ..sources.asic_companies import display_abn

    return _hit(
        "abr_australia", local_id,
        name=(r.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"AU-ABN {display_abn(str(r.get('abn') or local_id))}".strip(),
        finding=finding_abr_australia(r),
        identifiers={
            **({"au_abn": r["abn"]} if r.get("abn") else {}),
            **({"au_acn": r["acn"]} if r.get("acn") else {}),
        },
        raw=r,
    )


def _bh_mca_india(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    return _hit(
        "mca_india", local_id,
        name=(r.get("name") or "").strip() or ctx.legal_name or "",
        summary=f"IN-CIN {r.get('cin') or local_id}".strip(),
        identifiers={"in_cin": r.get("cin") or local_id},
        raw=r,
    )

def _bh_burtgel_mongolia(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Mongolia's state register (the Mongolia wiring).

    * **A record.** Asserts the register number and state registration number
      the register's own record carries (``mn_reg``, ``mn_state_reg``) —
      never the LEI.
    * **A note card** when the register answered with no record: no
      identifier, the ``rues_colombia`` shape.
    """
    from ..sources.burtgel_mongolia import (
        MN_REG_SCHEME,
        finding_of,
        identifiers_of,
        status_label,
        summary_of,
    )

    if r.get("not_found"):
        return _hit(
            "burtgel_mongolia", local_id,
            name=ctx.legal_name or "",
            summary=f"{MN_REG_SCHEME} {local_id} · no record attached",
            finding=finding_of(r),
            identifiers={},
            raw={"not_found": True},
        )
    entity = r.get("entity") or {}
    number = str(r.get("register_number") or local_id)
    return _hit(
        "burtgel_mongolia", number,
        name=entity.get("name") or ctx.legal_name or "",
        summary=summary_of(entity),
        finding=finding_of(r),
        identifiers=identifiers_of(entity),
        raw={
            "register_number": number,
            "state_registration_number": entity.get("stateRegNumber"),
            "name": entity.get("name"),
            "legal_form": entity.get("companyTypeFullName") or entity.get("entityTypeDetails"),
            "status": status_label(entity.get("status")) or None,
            "founding_date": entity.get("foundingDate"),
            "registered_address": entity.get("registeredAddress"),
            "record_url": r.get("record_url"),
            "relationships": r.get("relationships") or [],
            "shareholders_total": r.get("holders_total"),
            "shareholders_omitted": r.get("holders_omitted"),
            "placeholders_dropped": r.get("placeholders_dropped"),
        },
    )



@dataclass(frozen=True)
class _RegistrySource:
    """Dispatch + hit-build spec for a derived-identifier registry adapter."""

    source_id: str
    derived_keys: tuple[str, ...]  # first present key wins (ABR: ACN over ABN)
    pass_legal_name: bool
    build: Any  # Callable[[dict, str, _LookupCtx], SourceHit]


def _collect_registry_sources() -> list[_RegistrySource]:
    """Build dispatch specs from the adapters' own lookup declarations.

    Any adapter that declares lookup keys (via ``lookup_derivers`` or
    ``lookup_dispatch_keys``) MUST have a matching ``_bh_<id>()`` hit
    builder in this module — enforced here at import time so a missing
    builder fails the whole test suite, not one lookup at runtime.
    """
    specs: list[_RegistrySource] = []
    for source_id, adapter in REGISTRY.items():
        keys = adapter.lookup_keys()
        if not keys:
            continue
        builder = globals().get(f"_bh_{source_id}") or _plugins.hit_builder_for(
            source_id
        )
        if builder is None:
            raise RuntimeError(
                f"adapter {source_id!r} declares lookup keys {keys} but "
                f"routers/hit_builders.py has no _bh_{source_id}() hit builder"
            )
        specs.append(
            _RegistrySource(source_id, keys, adapter.lookup_pass_legal_name, builder)
        )
    return specs


_REGISTRY_SOURCES: list[_RegistrySource] = _collect_registry_sources()

_REGISTRY_SOURCE_INDEX: dict[str, _RegistrySource] = {
    s.source_id: s for s in _REGISTRY_SOURCES
}


def _collect_registration_sources() -> list[_RegistrySource]:
    """Providers reached on a country and a register number, for any country
    (``lookup_by_registration``, Step 4 of the "OpenCheck Out" ticket). Their
    ``derived_keys`` are empty: the key is built per lookup by
    :func:`registration_key`, not read from one derived identifier."""
    specs: list[_RegistrySource] = []
    for source_id, adapter in REGISTRY.items():
        if not getattr(adapter, "lookup_by_registration", False):
            continue
        builder = globals().get(f"_bh_{source_id}") or _plugins.hit_builder_for(
            source_id
        )
        if builder is None:
            raise RuntimeError(
                f"adapter {source_id!r} declares lookup_by_registration but has "
                "no hit builder"
            )
        specs.append(
            _RegistrySource(source_id, (), adapter.lookup_pass_legal_name, builder)
        )
    return specs


_REGISTRATION_SOURCES: list[_RegistrySource] = _collect_registration_sources()

_REGISTRATION_SOURCE_INDEX: dict[str, _RegistrySource] = {
    s.source_id: s for s in _REGISTRATION_SOURCES
}


def registration_key(ctx: _LookupCtx, adapter: Any | None = None) -> RegistrationKey | None:
    """The anchor's register number as a ``RegistrationKey``, or None when
    GLEIF files none, the country is not a two-letter code, or ``adapter``
    does not cover the country (``registration_countries``)."""
    number = (ctx.registered_as or "").strip()
    jurisdiction = (ctx.jurisdiction or "").strip().upper()
    country = jurisdiction.split("-", 1)[0]
    if not number or len(country) != 2 or not country.isalpha():
        return None
    covered: frozenset[str] = (
        getattr(adapter, "registration_countries", frozenset()) if adapter else frozenset()
    )
    if covered and country not in covered:
        return None
    return RegistrationKey(
        country=country,
        number=number,
        subdivision=jurisdiction if "-" in jurisdiction else "",
        ra_code=(ctx.registered_at or "").strip().upper(),
        lei=ctx.lei,
        legal_name=ctx.legal_name or "",
        derived=tuple(sorted(
            (k, str(v)) for k, v in ctx.derived.items() if isinstance(v, str)
        )),
    )

# Official company registers emit officers / PSCs / beneficial owners into the
# entity bundle; OpenCorporates likewise contributes officer person statements.
# These "person-capable" sources are always deepened, even past the deepen_top
# cap — otherwise the connected-people list depends on a nondeterministic
# completion-order race (issue #73). The leak/sanctions list-search sources
# (OpenSanctions, OpenAleph, EveryPolitician) are deliberately NOT here: they
# have no registry hit builder, can be numerous/slow, and are not authoritative
# registers.
_PERSON_CAPABLE_SOURCES: frozenset[str] = frozenset(_REGISTRY_SOURCE_INDEX) | frozenset(
    _REGISTRATION_SOURCE_INDEX
) | {
    "opencorporates",
    # Wikidata is not a company register but carries person identity data
    # (Q-ids, the identifier spine for people) and contributes person records
    # to the bundle, so it is kept in the always-deepen set too.
    "wikidata",
}


def _local_id_for(spec: _RegistrySource, derived: dict[str, str]) -> str | None:
    for key in spec.derived_keys:
        if key in derived:
            return derived[key]
    return None


# --- special hit builders ---------------------------------------------------


def _bh_opencorporates(r: dict, ctx: _LookupCtx) -> SourceHit:
    from ..sources.opencorporates import publishes_lei

    c = r.get("company") or {}
    # OpenCorporates sends ``current_status: null`` for many companies
    # (Equinor ASA, Moody's): the summary then reads "OC no/923609016", never
    # "· None".
    status = str(c.get("current_status") or "").strip()
    summary = f"OC {ctx.ocid}" + (f" · {status}" if status else "")
    return _hit(
        "opencorporates", ctx.ocid or "",
        name=c.get("name") or ctx.legal_name or "",
        summary=summary,
        finding=finding_opencorporates(r),
        identifiers={
            "ocid": ctx.ocid or "",
            # The LEI only where OpenCorporates' own record carries it: the
            # lookup arrives holding it, and repeating it on the hit reads as
            # OpenCorporates confirming it (the corroboration rule).
            **({"lei": ctx.lei} if ctx.lei and publishes_lei(c, ctx.lei) else {}),
            **({"gb_coh": ctx.derived["gb_coh"]} if "gb_coh" in ctx.derived else {}),
        },
        raw=c,
    )


def _bh_opencorporates_mismatch(r: dict, ctx: _LookupCtx) -> SourceHit:
    """The note card for a company number OpenCorporates holds for a
    differently named company (``OpenCorporatesAdapter.fetch``'s name gate).

    No identifier: OpenCorporates did not confirm the number for this
    company, and the reconciler would read one as corroboration.
    ``not_found`` keeps the card out of the "with data" count and marks the
    MCP row ``found: false`` with the note (the ny_dos note card)."""
    return _hit(
        "opencorporates", ctx.ocid or "",
        name=ctx.legal_name or "",
        summary=f"OC {ctx.ocid} · no record attached",
        finding=finding_opencorporates(r),
        identifiers={},
        raw={
            "not_found": True,
            "coverage_note": r.get("coverage_note"),
            "name_mismatch": True,
            "registered_name": r.get("registered_name"),
        },
    )


def _extract_edgar_cik(oc_company: dict[str, Any]) -> str | None:
    """Pull a SEC EDGAR CIK out of an OpenCorporates company payload."""
    data = oc_company.get("data") or {}
    for entry in (data.get("most_recent") or []):
        datum = (entry.get("datum") or {}) if isinstance(entry, dict) else {}
        if datum.get("title") == "SEC Edgar entry" and datum.get("description"):
            desc: str = datum["description"]
            if "register id:" in desc:
                raw_cik = desc.split("register id:")[-1].strip()
                if raw_cik.isdigit():
                    return raw_cik.lstrip("0") or "0"
            break
    return None


def _bh_wikidata(r: dict, ctx: _LookupCtx) -> SourceHit:
    s = r.get("summary") or {}
    return _hit(
        "wikidata", ctx.qid or "",
        name=s.get("label") or ctx.qid or "",
        summary=s.get("description") or "",
        finding=finding_wikidata(s),
        identifiers={
            "wikidata_qid": ctx.qid or "",
            "lei": ctx.lei,
            **({"gb_coh": ctx.registered_as} if "gb_coh" in ctx.derived else {}),
        },
        raw=s,
    )


def _bh_climatetrace(r: dict, ctx: _LookupCtx) -> SourceHit:
    entity_id = r.get("entity_id") or ctx.lei
    emissions = r.get("emissions") or {}
    total_co2e = emissions.get("total_co2e_tonnes")
    parts = [f"GEM entity {entity_id}"]
    if total_co2e is not None and total_co2e > 0:
        if total_co2e >= 1_000_000:
            parts.append(f"{total_co2e / 1_000_000:.1f} Mt CO₂e (2024)")
        else:
            parts.append(f"{total_co2e:,.0f} t CO₂e (2024)")
    return _hit(
        "climatetrace", entity_id,
        name=r.get("entity_name") or ctx.legal_name or entity_id,
        summary=" · ".join(parts),
        finding=finding_climatetrace(r),
        identifiers={"gem_entity_id": entity_id},
        raw=r, is_stub=bool(r.get("is_stub")),
    )


def _bh_bods_gleif(r: dict, ctx: _LookupCtx) -> SourceHit:
    statement_id = r.get("hit_id") or ctx.lei
    name = ctx.legal_name or ctx.lei
    for stmt in r.get("bods_statements", []):
        if stmt.get("statementType") == "entityStatement":
            name = stmt.get("recordDetails", {}).get("name") or name
            break
    return _hit(
        "bods_gleif", statement_id,
        name=name,
        summary="Open Ownership BODS v0.4 (bulk) · LEI match",
        finding=finding_bods_gleif(r, statement_id),
        identifiers={"lei": ctx.lei, "bods_gleif_statementid": statement_id},
        raw=r,
    )


# Countries where the EITI identification format has been verified to match
# an OpenCheck derived-identifier key — lets the reconciler show legitimate
# cross-source corroboration (EITI independently publishes these numbers).
_EITI_IDENTIFIER_KEY_BY_COUNTRY = {
    "GB": "gb_coh",
    "NO": "no_orgnr",
    "NL": "kvk_number",
    # US EITI identifications are federal EINs; matching a US subject means an
    # EIN was derived for it, so the corroboration key is that EIN.
    "US": "us_ein",
    # Zambian EITI identifications are ZRA TPINs (Phase 306) -- the key the
    # Zambia EITI portal card asserts too, since both publish the number.
    "ZM": "zm_tpin",
}


def _bh_eiti(r: dict, ctx: _LookupCtx) -> SourceHit:
    country = r.get("country") or ""
    ident = r.get("identification") or ""
    years = r.get("years") or []
    total_usd = r.get("total_usd") or 0.0
    parts = [f"EITI {country}"]
    if years:
        parts.append(
            f"{len(years)} reporting year{'s' if len(years) != 1 else ''} "
            f"({years[-1]}–{years[0]})" if len(years) > 1 else f"reported {years[0]}"
        )
    if total_usd > 0:
        if total_usd >= 1_000_000:
            parts.append(f"${total_usd / 1_000_000:.1f}M USD to governments")
        else:
            parts.append(f"${total_usd:,.0f} USD to governments")
    truncated = [str(y) for y in (r.get("truncated_years") or []) if y]
    if truncated:
        # The revenue API pages at 50 rows; the adapter reads a bounded number
        # of pages. A year that outran the bound is summed short, and a
        # summary that said "$X to governments" without this would be
        # presenting a partial sum as the total.
        parts.append(f"payment rows incomplete for {', '.join(truncated)}")
    ident_key = _EITI_IDENTIFIER_KEY_BY_COUNTRY.get(country, "eiti_identification")
    return _hit(
        "eiti", f"{country}:{ident}",
        name=r.get("entity_name") or ctx.legal_name or ident,
        summary=" · ".join(parts),
        identifiers={ident_key: ident},
        raw=r,
    )


def _bh_eiti_soe(r: dict, ctx: _LookupCtx) -> SourceHit:
    parts = ["State-owned enterprise"]
    if r.get("sector"):
        parts.append(str(r["sector"]))
    commodities = r.get("commodities") or []
    if commodities:
        parts.append(", ".join(commodities[:3]))
    if r.get("country"):
        parts.append(str(r["country"]))
    if (r.get("match_confidence") or "").lower() == "low":
        parts.append("possible name match")
    # Corroboration rule: **nothing is asserted.**
    #
    # The LEI is OpenCheck-derived at index-build time, so it was always barred.
    # `eiti_soe_id` used to be published here as "EITI's own id" and no longer
    # is: EITI regenerated the entire company id space when the new database
    # launched (UUIDv4 → a UUIDv5 over a normalised name, now prefixed
    # `eiti_id_company:`), so the value OpenCheck published is not resolvable in
    # the database it came from. An identifier a source can regenerate wholesale
    # is a deduplication key, not a registry number, and asserting one lets the
    # reconciler claim corroboration from a string that means nothing outside
    # this month's export. It stays in the bundle because the live payments
    # query needs it; it does not go in `identifiers`.
    #
    # `ocid` was never asserted either — EITI publishes no OpenCorporates id for
    # a single one of the 194 state-owned enterprises, so there is nothing left
    # to weigh up.
    from ..findings import finding_eiti_soe

    return _hit(
        "eiti_soe", ctx.lei,
        name=r.get("entity_name") or ctx.legal_name or ctx.lei,
        summary=" · ".join(parts),
        finding=finding_eiti_soe(r),
        identifiers={},
        raw=r,
    )


def _bh_eiti_zambia(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Zambia EITI portal card — the summary is an identifier fragment.

    ``zm_tpin`` is asserted: the portal files it on every row it returns for
    the company. The LEI is OpenCheck's name match and is not.
    """
    from ..findings import finding_eiti_zambia

    tpins = r.get("tpins") or []
    parts = [f"ZM-TPIN {tpins[0]}"] if tpins else ["Zambia EITI portal"]
    tax = r.get("zra_tax") or []
    if tax:
        years = sorted({str(t.get("year")) for t in tax if t.get("year")})
        parts.append(f"ZRA tax {years[0]}" + (f"–{years[-1]}" if len(years) > 1 else ""))
    licences = r.get("licences") or []
    if licences:
        parts.append(f"{len(licences)} mining right{'s' if len(licences) != 1 else ''}")
    return _hit(
        "eiti_zambia", ctx.lei,
        name=r.get("gleif_legal_name") or ctx.legal_name or ctx.lei,
        summary=" · ".join(parts),
        finding=finding_eiti_zambia(r),
        identifiers=dict(r.get("identifiers") or {}),
        raw=r,
    )


def _bh_estma(r: dict, ctx: _LookupCtx) -> SourceHit:
    """ESTMA card — the summary is an identifier fragment.

    ``ca_estma_id`` is asserted: the dataset files the ESTMA ID on every row.
    The LEI is OpenCheck's reviewed name match and is not.
    """
    from ..findings import finding_estma

    entities = r.get("entities") or []
    first = entities[0] if entities else {}
    parts = [f"ESTMA {first.get('estma_id')}"] if first.get("estma_id") else ["ESTMA"]
    years = sorted({str(x.get("year")) for e in entities for x in e.get("reports") or [] if x.get("year")})
    if years:
        parts.append(years[0] + (f"–{years[-1]}" if len(years) > 1 else ""))
    return _hit(
        "estma", ctx.lei,
        name=first.get("name") or ctx.legal_name or ctx.lei,
        summary=" · ".join(parts),
        finding=finding_estma(r),
        identifiers=dict(r.get("identifiers") or {}),
        raw=r,
    )



def _bh_nrgi_noc(r: dict, ctx: _LookupCtx) -> SourceHit:
    """NRGI National Oil Company Database card — the summary is a fragment.

    NRGI publishes no identifier, so nothing is asserted; the LEI is
    OpenCheck's reviewed name match.
    """
    from ..findings import finding_nrgi_noc
    from ..bods.mappers.nrgi_noc import nrgi_year_span

    companies = r.get("companies") or []
    first = companies[0] if companies else {}
    parts = ["NRGI national oil company"]
    span = nrgi_year_span([str(y.get("year")) for c in companies for y in c.get("years") or [] if y.get("year")])
    if span:
        parts.append(span)
    return _hit(
        "nrgi_noc", ctx.lei,
        name=first.get("name") or ctx.legal_name or ctx.lei,
        summary=" · ".join(parts),
        finding=finding_nrgi_noc(r),
        identifiers={},
        raw=r,
    )

def _psc_filings_phrase(pscs: list[dict]) -> str:
    """Say "N PSC filings", plus "· M current" when some are not — shared by
    the cac_nigeria and eiti_bo cards so one report cannot count them two ways.

    Phase 213: the register keeps superseded and ceased filings. Say how many
    are current, or a company with one owner reads as having nine. Rows
    without a status (the earlier index shape) count as current.
    """
    n = len(pscs)
    phrase = f"{n} PSC filing{'s' if n != 1 else ''}"
    current = sum(
        1 for p in pscs if (p.get("psc_status") or "ACTIVE").upper() == "ACTIVE"
    )
    if current != n:
        phrase += f" · {current} current"
    return phrase


def _bh_cac_nigeria(r: dict, ctx: _LookupCtx) -> SourceHit:
    record = r.get("record") or {}
    pscs = record.get("pscs") or []
    # Count of PSC declaration rows in the register, not distinct owners: the
    # declared parties may be people or companies, and may be listed by virtue
    # of control rather than ownership, so "filings" is the accurate framing
    # (matches the CAC's own `numberOfPsc` field). The BODS diagram may show
    # fewer nodes because map_cac_nigeria dedupes owners by canonical name.
    parts = [_psc_filings_phrase(pscs), "Nigeria CAC public register"]
    # Corroboration rule: the CAC BOR publishes the RC number, NOT the LEI
    # (OpenCheck derives the LEI via GLEIF at build time). Assert only the RC —
    # the identifier the register itself publishes — never `lei`.
    identifiers: dict[str, str] = {}
    rc = (r.get("identifiers") or {}).get("ng_cac_rc") or record.get("rc")
    if rc:
        identifiers["ng_cac_rc"] = str(rc)
    return _hit(
        "cac_nigeria", ctx.lei,
        name=record.get("company") or ctx.legal_name or ctx.lei,
        summary=" · ".join(parts),
        identifiers=identifiers,
        raw=r,
    )


def _bh_meip(r: dict, ctx: _LookupCtx) -> SourceHit:
    """OECD-UNSD MEIP (Phase 208) — the subject's group membership.

    ``identifiers`` carries the LEI: the OECD publishes it on the record
    itself (``XI-LEI``), so the corroboration rule is satisfied — it is the
    register's own assertion, not the lookup key handed back. The other
    identifiers the OECD publishes (OpenCorporates, PermID, Capital IQ,
    DUNL) ride on the entity statement and reconcile there.
    """
    records = r.get("records") or []
    first = records[0] if records else {}
    group = first.get("group") or {}
    parts: list[str] = []
    if first.get("mode") == "mne_head":
        parts.append("MNE group head")
        total = first.get("subsidiaries_total")
        if isinstance(total, int):
            parts.append(f"{total:,} subsidiaries in the register")
    else:
        parts.append("group member")
        if group.get("name"):
            parts.append(f"{group['name']} group")
    if len(records) > 1:
        parts.append(f"{len(records)} register records")
    if r.get("edition"):
        parts.append(f"register of {ui_date(r['edition'])}")
    identifiers: dict[str, str] = {"lei": ctx.lei} if ctx.lei else {}
    return _hit(
        "meip", ctx.lei,
        name=first.get("name") or ctx.legal_name or ctx.lei,
        summary=" · ".join(parts),
        finding=finding_meip(r),
        identifiers=identifiers,
        raw=r,
    )


def _bh_eiti_bo(r: dict, ctx: _LookupCtx) -> SourceHit:
    record = r.get("record") or {}
    register_id = str(record.get("register_id") or "")
    parts: list[str] = []
    if register_id == "drc_itie":
        owners = (record.get("drc") or {}).get("owners") or []
        peps = sum(1 for o in owners if o.get("pep"))
        parts.append(f"{len(owners)} beneficial owner{'s' if len(owners) != 1 else ''}")
        if peps:
            parts.append(f"{peps} PEP{'s' if peps != 1 else ''}")
        parts.append("ITIE-RDC register")
    elif register_id == "armenia_eregister":
        arm = record.get("armenia") or {}
        n = len(arm.get("bods_v02") or [])
        parts.append(f"BODS v0.2 declaration, {n} statements")
        parts.append("Armenia State Register")
    elif register_id == "nigeria_cac":
        pscs = (record.get("nigeria") or {}).get("pscs") or []
        # Phase 231: the same count as the cac_nigeria card beside it.
        parts.append(_psc_filings_phrase(pscs))
        parts.append("Nigeria CAC (NEITI solid-minerals subset)")
    if record.get("source_date"):
        parts.append(f"register data {ui_date(record['source_date'])}")
    if (record.get("match") or {}).get("confidence") == "medium":
        parts.append("possible name match")
    # Corroboration rule: no pooled register publishes the LEI (OpenCheck
    # derives it at index-build time), so `lei` is intentionally omitted —
    # only the identifiers the register itself publishes are asserted.
    identifiers = {k: str(v) for k, v in (r.get("identifiers") or {}).items() if v}
    return _hit(
        "eiti_bo", ctx.lei,
        name=record.get("company_latin")
        or record.get("company")
        or ctx.legal_name
        or ctx.lei,
        summary=" · ".join(parts),
        identifiers=identifiers,
        raw=r,
    )


def _bh_chilecompra(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for ChileCompra (Mercado Público procurement) — the TED
    shape since Phase 281.

    Only reached for a supplier with a row: a company with no procurement in
    the window is no hit at all (not selling to the state is not a finding).
    The card lists the records themselves (``raw.records``); the summary
    counts them. Like TED, no identifier is asserted on the hit: procurement
    records are activity matched on an identifier, not a register confirming
    one. The RUT still rides on the BODS entity statement as ``CL-RUT``.
    """
    from ..findings import finding_chilecompra

    supplier = r.get("supplier") or {}
    rut = str(r.get("rut") or "")
    orders = int(supplier.get("orders") or 0)
    won = int(supplier.get("tenders_won") or 0)
    bid = int(supplier.get("tenders_bid") or 0)
    parts: list[str] = []
    if orders:
        parts.append(f"{orders:,} purchase order{'s' if orders != 1 else ''}")
    if bid:
        parts.append(f"{won:,} of {bid:,} tender{'s' if bid != 1 else ''} won")
    if r.get("window"):
        parts.append(str(r["window"]))
    parts.append(f"CL-RUT {r.get('rut_display') or rut}")
    return _hit(
        "chilecompra", rut or ctx.lei,
        name=str(supplier.get("name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_chilecompra(r),
        identifiers={},
        raw=r,
    )


def _bh_find_tender_uk(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Find a Tender (UK public procurement), the ChileCompra
    shape.

    Only reached for a company with at least one award. The card lists the
    awards themselves (``raw.records``); the summary counts them. No
    identifier is asserted on the hit: procurement is activity matched on an
    identifier, not a register confirming one. The CH number rides on the
    BODS entity statement as ``GB-COH``.
    """
    from ..findings import finding_find_tender_uk

    supplier = r.get("supplier") or {}
    ch = str(r.get("company_number") or "")
    awards = int(supplier.get("awards") or 0)
    buyers = int(supplier.get("buyers") or 0)
    parts = [f"{awards:,} UK contract award{'s' if awards != 1 else ''}"]
    if buyers:
        parts.append(f"{buyers:,} buyer{'s' if buyers != 1 else ''}")
    parts.append(f"GB-COH {ch}")
    return _hit(
        "find_tender_uk", ch or ctx.lei,
        name=str(supplier.get("name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_find_tender_uk(r),
        identifiers={},
        raw=r,
    )


def _bh_austender(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for AusTender — the ChileCompra shape.

    Only reached for an ABN with contract notices. Like TED and ChileCompra,
    no identifier is asserted on the hit: contracts are activity matched on
    an identifier (here sometimes an ABN derived from GLEIF's ACN), not a
    register confirming one. The ABN rides on the BODS entity statement.
    """
    from ..findings import finding_austender

    supplier = r.get("supplier") or {}
    abn = str(r.get("abn") or "")
    n = int(supplier.get("contracts") or 0)
    parts = [f"{n:,} Australian Government contract{'s' if n != 1 else ''}"]
    if supplier.get("first_date") and supplier.get("last_date"):
        parts.append(f"{str(supplier['first_date'])[:4]}–{str(supplier['last_date'])[:4]}")
    parts.append(f"AU-ABN {r.get('abn_display') or abn}")
    return _hit(
        "austender", abn or ctx.lei,
        name=str(supplier.get("name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_austender(r),
        identifiers={},
        raw=r,
    )


def _bh_mtender_moldova(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for MTender — the AusTender shape.

    Only reached for an IDNO with awards. Like TED, ChileCompra and
    AusTender, no identifier is asserted on the hit: awards are activity
    matched on an identifier, not a register confirming one. The IDNO rides
    on the BODS entity statement.
    """
    from ..findings import finding_mtender_moldova

    supplier = r.get("supplier") or {}
    idno = str(r.get("idno") or "")
    n = int(supplier.get("awards") or 0)
    parts = [f"{n:,} Moldovan public procurement{'s' if n != 1 else ''} awarded"]
    if supplier.get("first_date") and supplier.get("last_date"):
        first, last = str(supplier["first_date"])[:4], str(supplier["last_date"])[:4]
        parts.append(first if first == last else f"{first}–{last}")
    parts.append(f"MD-IDNO {idno}")
    return _hit(
        "mtender_moldova", idno or ctx.lei,
        name=str(supplier.get("name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_mtender_moldova(r),
        identifiers={},
        raw=r,
    )


def _bh_prozorro_ukraine(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Prozorro — the MTender shape.

    Only reached for an EDRPOU with counted contracts. No identifier is
    asserted on the hit: contracts are activity matched on an identifier,
    not a register confirming one. The EDRPOU rides on the BODS entity
    statement.
    """
    from ..findings import finding_prozorro_ukraine

    supplier = r.get("supplier") or {}
    edrpou = str(r.get("edrpou") or "")
    n = int(supplier.get("contracts") or 0)
    parts = [f"{n:,} Ukrainian public contract{'s' if n != 1 else ''}"]
    if supplier.get("first_date") and supplier.get("last_date"):
        first, last = str(supplier["first_date"])[:4], str(supplier["last_date"])[:4]
        parts.append(first if first == last else f"{first}–{last}")
    parts.append(f"UA-EDR {edrpou}")
    return _hit(
        "prozorro_ukraine", edrpou or ctx.lei,
        name=str(supplier.get("name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_prozorro_ukraine(r),
        identifiers={},
        raw=r,
    )


def _bh_kimdis_greece(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for ΚΗΜΔΗΣ — the AusTender shape.

    Only reached for an ΑΦΜ with contracts. Like TED and AusTender, no
    identifier is asserted on the hit: the ΑΦΜ was borrowed from ΓΕΜΗ to
    search by, so ΓΕΜΗ's card asserts it and the ΑΦΜ rides on the BODS
    entity statement, which ΚΗΜΔΗΣ's contracts do state.
    """
    from ..findings import finding_kimdis_greece

    supplier = r.get("supplier") or {}
    afm = str(r.get("afm") or "")
    n = int(supplier.get("contracts") or 0)
    parts = [f"{n:,} Greek public contract{'s' if n != 1 else ''}"]
    if supplier.get("first_date") and supplier.get("last_date"):
        parts.append(f"{str(supplier['first_date'])[:4]}–{str(supplier['last_date'])[:4]}")
    parts.append(f"ΑΦΜ {afm}")
    return _hit(
        "kimdis_greece", afm or ctx.lei,
        name=str(supplier.get("name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_kimdis_greece(r),
        identifiers={},
        raw=r,
    )


def _bh_compras_gov_br(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for Compras.gov.br — the AusTender shape.

    Only reached for a CNPJ root with awards. No identifier is asserted on
    the hit: awards are activity matched on the CNPJ root GLEIF's filing
    names, not a register confirming the number. The CNPJ rides on the BODS
    entity statement where Compras.gov.br names that establishment itself.
    The index stores no supplier name, so the card is named from GLEIF.
    """
    from ..findings import finding_compras_gov_br

    supplier = r.get("supplier") or {}
    cnpj = str(r.get("cnpj") or "")
    n = int(supplier.get("awards") or 0)
    parts = [f"{n:,} Brazilian public procurement award{'s' if n != 1 else ''}"]
    if supplier.get("first_date") and supplier.get("last_date"):
        parts.append(f"{str(supplier['first_date'])[:4]}–{str(supplier['last_date'])[:4]}")
    parts.append(f"CNPJ root {r.get('root_display') or cnpj[:8]}")
    return _hit(
        "compras_gov_br", cnpj or ctx.lei,
        name=str(r.get("legal_name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_compras_gov_br(r),
        identifiers={},
        raw=r,
    )


def _bh_bg_ppa(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for CAIS EOP — the Compras.gov.br shape.

    Only reached for an ЕИК with contracts. No identifier is asserted on the
    hit: contracts are activity matched on the ЕИК GLEIF's filing names, not
    a register confirming the number (the ЕИК rides on the BODS statement).
    The index stores no supplier name, so the card is named from GLEIF.
    """
    from ..findings import finding_bg_ppa

    supplier = r.get("supplier") or {}
    eik = str(r.get("eik") or "")
    n = int(supplier.get("contracts") or 0)
    parts = [f"{n:,} Bulgarian public contract{'s' if n != 1 else ''}"]
    if supplier.get("first_date") and supplier.get("last_date"):
        first, last = str(supplier["first_date"])[:4], str(supplier["last_date"])[:4]
        parts.append(first if first == last else f"{first}–{last}")
    parts.append(f"ЕИК {eik}")
    return _hit(
        "bg_ppa", eik or ctx.lei,
        name=str(r.get("legal_name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_bg_ppa(r),
        identifiers={},
        raw=r,
    )


def _bh_seao_quebec(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for SEAO — the Compras.gov.br shape.

    Only reached for a NEQ with awards. No identifier is asserted on the hit:
    awards are activity matched on the NEQ GLEIF's filing names, not a
    register confirming the number. The NEQ rides on the BODS entity
    statement, where SEAO states it. The index stores no supplier name, so
    the card is named from GLEIF (or the REQ, for a register lookup).
    """
    from ..findings import finding_seao_quebec

    supplier = r.get("supplier") or {}
    neq = str(r.get("neq") or "")
    n = int(supplier.get("awards") or 0)
    parts = [f"{n:,} Québec public contract award{'s' if n != 1 else ''}"]
    if supplier.get("first_date") and supplier.get("last_date"):
        parts.append(f"{str(supplier['first_date'])[:4]}–{str(supplier['last_date'])[:4]}")
    parts.append(f"NEQ {neq}")
    bridge = r.get("federal_bridge")
    if isinstance(bridge, dict):
        from ..sources.req_quebec_bridge import bridge_sentence

        parts.append(bridge_sentence(bridge, short=True))
    return _hit(
        # A federal corporation keeps its ``CA-CORP:<n>`` key for a re-fetch.
        "seao_quebec", str(r.get("dispatch_key") or neq or ctx.lei),
        name=str(r.get("legal_name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_seao_quebec(r),
        identifiers={},
        raw=r,
    )


def _bh_grants_canada(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the federal Grants and Contributions disclosure — the
    SEAO shape: the card lists the agreements themselves.

    Only reached for a recipient with agreements. No identifier is asserted
    on the hit: an agreement is activity published by the department that
    made it, not a register confirming the company's number. The Business
    Number rides on the BODS entity statement, where the file states it.
    """
    from ..findings import finding_grants_canada

    recipient = r.get("recipient") or {}
    bn = str(r.get("bn") or "")
    n = int(recipient.get("agreements") or 0)
    parts = [f"{n:,} federal funding agreement{'s' if n != 1 else ''}"]
    if recipient.get("first_start") and recipient.get("last_start"):
        parts.append(f"{str(recipient['first_start'])[:4]}–{str(recipient['last_start'])[:4]}")
    parts.append(f"BN {bn}")
    names = recipient.get("names") or [""]
    return _hit(
        "grants_canada", bn or ctx.lei,
        name=str(r.get("legal_name") or ctx.legal_name or names[0] or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_grants_canada(r),
        identifiers={},
        raw=r,
    )


def _bh_dgcp_dominican(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit builder for the DGCP — the AusTender shape.

    Reached for a name-gated supplier with contracts or a register action.
    No identifier is asserted on the hit: the RNC was the number GLEIF filed
    (or the supplier file's, for a register-number join), and awards are
    activity, not a register confirming it. The RNC rides on the BODS entity
    statement, where the DGCP's supplier record states it.
    """
    from ..bods.mappers.dominican_republic import dgcp_status_words
    from ..findings import finding_dgcp_dominican

    supplier = r.get("supplier") or {}
    totals = r.get("totals") or {}
    rnc = str(r.get("rnc") or "")
    n = int(totals.get("contracts") or 0)
    parts = [f"{n:,} Dominican public contract{'s' if n != 1 else ''}"]
    if totals.get("first_date") and totals.get("last_date"):
        parts.append(f"{str(totals['first_date'])[:4]}–{str(totals['last_date'])[:4]}")
    status = str(supplier.get("status") or "").strip()
    if status and status.lower() != "activo":
        parts.append(dgcp_status_words(status))
    parts.append(f"RNC {r.get('rnc_display') or rnc}")
    return _hit(
        "dgcp_dominican", rnc or ctx.lei,
        name=str(supplier.get("name") or ctx.legal_name or ctx.lei),
        summary=" · ".join(parts),
        finding=finding_dgcp_dominican(r),
        identifiers={},
        raw=r,
    )


def _bh_ted_eu(r: dict, ctx: _LookupCtx) -> SourceHit:
    total = int(r.get("total_notice_count") or 0)
    wins = int(r.get("confirmed_wins") or 0)
    notices = r.get("notices") or []
    parts = [f"{total} EU award notice{'s' if total != 1 else ''}"]
    if wins:
        parts.append(f"{wins} confirmed win{'s' if wins != 1 else ''}")
    latest = next(
        (n.get("publication_date") for n in notices if n.get("publication_date")),
        "",
    )
    if latest:
        parts.append(f"latest {human_date(latest) or latest}")
    parts.append("eForms era (≈2024+) only")
    # Corroboration rule: TED publishes whatever identifier the buyer entered
    # (eForms BT-501) — usually a national registration number whose scheme is
    # not machine-readable, so national ids are NOT asserted back. The LEI is
    # asserted only when a matched notice actually carried the LEI string
    # (fill rate is zero as of 2026-08, so today this never fires — it exists
    # for when LEI adoption in eForms materialises).
    identifiers: dict[str, str] = {}
    matched = [str(v) for v in (r.get("matched_company_ids") or [])]
    if ctx.lei and any(v.strip().upper() == ctx.lei.upper() for v in matched):
        identifiers["lei"] = ctx.lei
    hit_id = "|".join(r.get("identifiers_queried") or []) or ctx.lei
    return _hit(
        "ted_eu", hit_id,
        name=r.get("legal_name") or ctx.legal_name or ctx.lei,
        summary=" · ".join(parts),
        finding=finding_ted_eu(r),
        identifiers=identifiers,
        raw=r,
    )


# Wikirate Company-card identifier fields → OpenCheck identifier keys, for
# reconciler corroboration. Wikirate independently publishes these on the
# card, so asserting them is legitimate under the corroboration rule.
# ``open_corporates_id`` is deliberately excluded: it is the bare OC company
# number, not OpenCheck's jurisdiction-scoped ``ocid``.
_WIKIRATE_IDENTIFIER_KEYS = {
    "legal_entity_identifier": "lei",
    "wikidata_id": "wikidata_qid",
    "uk_company_number": "gb_coh",
    "sec_central_index_key": "edgar_cik",
}


def _bh_wikirate(r: dict, ctx: _LookupCtx) -> SourceHit:
    card_id = r.get("card_id")
    total = r.get("total_answers") or 0
    parts = ["Wikirate ESG metrics"]
    if total > 0:
        parts.append(f"{total:,} data point{'s' if total != 1 else ''}")
    years = [a.get("year") for a in r.get("latest_answers") or [] if a.get("year")]
    if years:
        parts.append(f"latest {max(years)}")
    identifiers: dict[str, str] = {}
    for field, key in _WIKIRATE_IDENTIFIER_KEYS.items():
        value = (r.get("identifiers") or {}).get(field)
        if isinstance(value, list):
            value = value[0] if value else None
        if value:
            identifiers[key] = str(value)
    return _hit(
        "wikirate", str(card_id),
        name=r.get("name") or ctx.legal_name or str(card_id),
        summary=" · ".join(parts),
        identifiers=identifiers,
        raw=r,
    )


def _bh_eiti_assessment(r: dict, ctx: _LookupCtx) -> SourceHit:
    """Hit row for the EITI Company Assessment.

    Corroboration rule: **nothing is asserted.** The LEI is OpenCheck-derived,
    EITI's ``legal_entity_id`` is populated for 3 companies of 10,116, and its
    ``eiti_id_company`` is a name-derived deduplication key that EITI
    regenerated wholesale in this release — so there is no identifier here that
    OpenCheck could honestly claim the source published.
    """
    from ..findings import finding_eiti_assessment

    country = (r.get("hq_country") or "").strip()
    subs = r.get("subsidiaries") or []
    parts: list[str] = []
    if country:
        parts.append(country)
    parts.append("EITI supporting company")
    if subs:
        parts.append(f"{len(subs)} declared subsidiaries")

    return _hit(
        "eiti_assessment", ctx.lei,
        name=r.get("name") or ctx.legal_name or ctx.lei,
        summary=" · ".join(parts),
        finding=finding_eiti_assessment(r),
        identifiers={},
        raw=r,
    )
