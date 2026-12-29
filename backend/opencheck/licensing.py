"""Licensing compatibility matrix for OpenCheck exports.

Classifies each data source's licence into structured re-use terms (commercial
use, attribution, share-alike, redistribution) and assesses a *combined* export:
the most-restrictive terms win, so a single non-commercial source makes the whole
bundle non-commercial. Surfaced in the export manifest, ``LICENSES.md`` and the
``/license-matrix`` endpoint so users can see — at a glance — whether a bundle is
safe for their intended use.

This is an informational summary of well-known open-data licences, **not legal
advice**. Always verify against each source's actual licence before relying on it.
"""

from __future__ import annotations

import re
from typing import Any, Iterable, Literal, Mapping

from pydantic import BaseModel

# Match "nc"/"sa" only as standalone tokens (delimited by non-letters), so the
# UK spelling "licence" (which contains the substring "nc") is not mistaken for
# a NonCommercial licence.
_NC_TOKEN = re.compile(r"(?<![a-z])nc(?![a-z])")
_SA_TOKEN = re.compile(r"(?<![a-z])sa(?![a-z])")

DISCLAIMER = (
    "This licensing summary is informational only and is not legal advice. "
    "Verify each source's licence terms before commercial use or redistribution."
)

Commercial = Literal["yes", "no", "conditional"]


class LicenseTerms(BaseModel):
    """Structured re-use terms for a single licence."""

    license: str  # the licence identifier as declared by the adapter
    name: str
    url: str | None = None
    commercial_use: Commercial
    attribution_required: bool
    share_alike: bool
    redistribution: Commercial
    color: Literal["green", "amber", "red"]  # green = commercial-safe; amber = restricted/verify
    summary: str


class SourceLicensing(BaseModel):
    """A registered source mapped to its licence terms."""

    source_id: str
    name: str
    license: str
    terms: LicenseTerms


class LicenseAssessment(BaseModel):
    """The combined verdict for a set of contributing sources."""

    commercial_use: Commercial
    attribution_required: bool
    share_alike: bool
    color: Literal["green", "amber", "red"]
    headline: str
    warnings: list[str]
    per_source: list[SourceLicensing]
    disclaimer: str = DISCLAIMER


def _terms(
    license: str,
    name: str,
    *,
    commercial: Commercial,
    attribution: bool,
    share_alike: bool,
    redistribution: Commercial,
    summary: str,
    url: str | None = None,
) -> LicenseTerms:
    return LicenseTerms(
        license=license,
        name=name,
        url=url,
        commercial_use=commercial,
        attribution_required=attribution,
        share_alike=share_alike,
        redistribution=redistribution,
        color="green" if commercial == "yes" else "amber",
        summary=summary,
    )


# Canonical classifications, keyed by the exact licence id declared by adapters
# (matched case-insensitively). classify() falls back to pattern matching for
# descriptive or unfamiliar strings so new adapters are handled gracefully.
_CANONICAL: dict[str, LicenseTerms] = {
    "cc0-1.0": _terms(
        "CC0-1.0", "Creative Commons Zero v1.0 (public domain)",
        commercial="yes", attribution=False, share_alike=False, redistribution="yes",
        url="https://creativecommons.org/publicdomain/zero/1.0/",
        summary="Public-domain dedication; no restrictions, no attribution required.",
    ),
    "public domain": _terms(
        "Public Domain", "Public domain",
        commercial="yes", attribution=False, share_alike=False, redistribution="yes",
        summary="No copyright; free for any use including commercial.",
    ),
    "ogl-3.0": _terms(
        "OGL-3.0", "UK Open Government Licence v3.0",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",
        summary="Commercial use permitted with attribution.",
    ),
    # Companies House's public register (Stephen, 28 Dec 2026). Not OGL: its
    # "public task, copyright and Crown copyright" page puts under the OGL
    # only what Companies House writes itself (section 2.1). The register
    # (2.2) is made available by approvals under section 47 of the Copyright,
    # Designs and Patents Act 1988 and Schedule 1 of SI 1997/3032, with no
    # rules on its use. For Companies House only: another Crown body's
    # register needs its own entry, since its terms may differ.
    "crown-copyright": _terms(
        "Crown-Copyright", "Crown copyright, Companies House",
        commercial="yes", attribution=False, share_alike=False, redistribution="yes",
        url=(
            "https://www.gov.uk/government/publications/"
            "companies-house-accreditation-to-information-fair-traders-scheme/"
            "public-task-copyright-and-crown-copyright"
        ),
        summary=(
            "“Companies House imposes no rules or requirements on how the "
            "information on the public register is used.” Users take their own "
            "advice on third-party copyright and cannot reproduce the Crown "
            "insignia. OpenCheck attributes Companies House anyway (read 28 Dec 2026)."
        ),
    ),
    # Phase 208: the OECD's own terms for its data (MEIP). Extraction,
    # copying, adaptation, distribution and embedding "for any purpose, even
    # for commercial use", with attribution to the OECD as the source.
    "oecd-terms": _terms(
        "OECD-Terms", "OECD Terms and Conditions",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://www.oecd.org/en/about/terms-conditions.html",
        summary="OECD data may be reused and redistributed for any purpose with attribution.",
    ),
    "ogl-uk-3.0": _terms(
        "OGL-UK-3.0", "UK Open Government Licence v3.0",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",
        summary="Commercial use permitted with attribution.",
    ),
    "ogl-canada-2.0": _terms(
        "OGL-Canada-2.0", "Open Government Licence – Canada 2.0",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        summary="Commercial use permitted with attribution.",
    ),
    # The ESTMA payments data, as Statistics Canada republishes it. Use,
    # reproduction and distribution for any lawful purpose, commercial
    # included, with the prescribed acknowledgement of the source; no
    # share-alike. Assumed by Stephen's decision (10 Nov 2026) rather than
    # confirmed with Natural Resources Canada, who collect the reports.
    # BORME (the BORME wiring, 30 Nov 2026): the BOE's reuse conditions,
    # Resolución de 27 de junio de 2024 (BOE-A-2024-13134), in force 28 June
    # 2024. Reuse for any purpose, commercial included; credit "Basado en
    # datos de la Agencia Estatal Boletín Oficial del Estado", state the
    # update date, say what was changed, never suggest the BOE sponsors the
    # reuse, and comply with the GDPR and the LOPDGDD. No share-alike.
    "boe-reuse-2024": _terms(
        "BOE-Reuse-2024", "BOE reuse conditions (Resolución de 27 de junio de 2024)",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://www.boe.es/buscar/doc.php?id=BOE-A-2024-13134",
        summary=(
            "Commercial reuse permitted, crediting the Agencia Estatal Boletín "
            "Oficial del Estado and stating the update date; the reuse must not "
            "suggest BOE sponsorship and must comply with data-protection law."
        ),
    ),
    "statcan-open-licence": _terms(
        "StatCan-Open-Licence", "Statistics Canada Open Licence",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://www.statcan.gc.ca/en/reference/licence",
        summary="Commercial use permitted with acknowledgement of Statistics Canada as the source.",
    ),
    "singapore-ogl-1.0": _terms(
        "Singapore-OGL-1.0", "Singapore Open Data Licence v1.0",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://data.gov.sg/open-data-licence",
        summary=(
            "Commercial use permitted with the prescribed attribution statement. "
            "Grants no rights over personal data, and none to downstream "
            "sub-licensees, who take their own licence from data.gov.sg."
        ),
    ),
    "nlod-2.0": _terms(
        "NLOD-2.0", "Norwegian Licence for Open Government Data 2.0",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        summary="Commercial use permitted with attribution.",
    ),
    "cc-by-4.0": _terms(
        "CC-BY-4.0", "Creative Commons Attribution 4.0",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://creativecommons.org/licenses/by/4.0/",
        summary="Commercial use permitted with attribution.",
    ),
    # Global Energy Monitor publishes its trackers under CC BY 4.0 and names its
    # own copy of the licence as the one to cite (Stephen, 21 Nov 2026), so the
    # link goes to GEM's page rather than creativecommons.org.
    "gem-cc-by-4.0": _terms(
        "GEM-CC-BY-4.0",
        "Creative Commons Attribution 4.0 International Public License (Global Energy Monitor)",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://globalenergymonitor.org/creative-commons-license",
        summary="Commercial use permitted with attribution to Global Energy Monitor.",
    ),
    "cc-by-sa-4.0": _terms(
        "CC-BY-SA-4.0", "Creative Commons Attribution-ShareAlike 4.0",
        commercial="yes", attribution=True, share_alike=True, redistribution="yes",
        url="https://creativecommons.org/licenses/by-sa/4.0/",
        summary=(
            "Commercial use permitted with attribution; adapted material must "
            "be shared under the same licence (share-alike)."
        ),
    ),
    # DGCP (Dominican public procurement, Notion ticket 3dc7f3dc…, decision
    # D, 9 Dec 2026): datos.gob.do lists the DGCP's data as ``odc-odbl``. A
    # database built from it — OpenCheck's supplier index — is a Derivative
    # Database and is published under ODbL too (share-alike).
    "odbl-1.0": _terms(
        "ODbL-1.0", "Open Data Commons Open Database License 1.0",
        commercial="yes", attribution=True, share_alike=True, redistribution="yes",
        url="https://opendatacommons.org/licenses/odbl/1-0/",
        summary=(
            "Commercial use permitted with attribution; a database derived "
            "from it must be offered under the ODbL (share-alike)."
        ),
    ),
    "cc-by-3.0-au": _terms(
        "CC-BY-3.0-AU", "Creative Commons Attribution 3.0 Australia",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        summary="Commercial use permitted with attribution.",
    ),
    # MTender (Moldovan procurement): no specific licence. The Ministry of
    # Finance's letter No. 13-09/820 of 13 Nov 2026 (received 25 Nov) says the
    # OCDS data are open data, re-usable by anyone "including for commercial
    # purposes", and are "not subject to a specific licence": re-use is
    # governed by Moldova's national framework for open data and the re-use
    # of public-sector information. It confirmed the attribution wording in
    # sources/mtender_moldova.py. Green from that letter (Stephen, 25 Nov 2026).
    "mtender-open-data": _terms(
        "MTender-Open-Data",
        "MTender open data (no specific licence; Moldova's national open-data framework)",
        commercial="yes", attribution=True, share_alike=False,
        redistribution="yes",
        url="https://mtender.gov.md/",
        summary=(
            "Open data under no specific licence: the Ministry of Finance "
            "confirms re-use by anyone, including commercially, under "
            "Moldova's national open-data framework. Attribute as the "
            "Ministry agreed; personal-data law still applies."
        ),
    ),
    "odc-by": _terms(
        "ODC-By", "Open Data Commons Attribution Licence",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        summary="Commercial use permitted with attribution.",
    ),
    "cc-by-nc-4.0": _terms(
        "CC-BY-NC-4.0", "Creative Commons Attribution-NonCommercial 4.0",
        commercial="no", attribution=True, share_alike=False, redistribution="conditional",
        url="https://creativecommons.org/licenses/by-nc/4.0/",
        summary="NON-COMMERCIAL only; attribution required; no commercial re-use.",
    ),
    "cc-by-nc-sa-4.0": _terms(
        "CC-BY-NC-SA-4.0", "Creative Commons Attribution-NonCommercial-ShareAlike 4.0",
        commercial="no", attribution=True, share_alike=True, redistribution="conditional",
        url="https://creativecommons.org/licenses/by-nc-sa/4.0/",
        summary="NON-COMMERCIAL only; derivatives must be shared under the same licence.",
    ),
    "oc-terms": _terms(
        "OC-Terms", "OpenCorporates Terms & Conditions",
        commercial="conditional", attribution=True, share_alike=True, redistribution="conditional",
        url="https://opencorporates.com/legal/terms_and_conditions/",
        summary="Bespoke terms; share-alike and bulk-redistribution restrictions — verify before re-use.",
    ),
    "data.gov.hk-terms": _terms(
        "DATA.GOV.HK-Terms", "DATA.GOV.HK Terms and Conditions of Use",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://data.gov.hk/en/terms-and-conditions",
        summary=(
            "Free re-use, distribution and reproduction for commercial and "
            "non-commercial purposes, with attribution to the Hong Kong "
            "Government, the data provider and DATA.GOV.HK."
        ),
    ),
    "ogdl-taiwan-1.0": _terms(
        "OGDL-Taiwan-1.0", "Open Government Data License, version 1.0 (Taiwan)",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://data.gov.tw/license",
        summary=(
            "Use for any purpose, commercial included, sub-licensable and "
            "compatible with CC BY 4.0. Attribution in the licence's Exhibit "
            "form is a condition: without it the licence is void from the start."
        ),
    ),
    "pdl-1.0": _terms(
        "PDL-1.0", "Public Data License, version 1.0 (Japan, Digital Agency)",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://www.digital.go.jp/resources/open_data/public_data_license_v1.0",
        summary=(
            "The Japanese government's standard terms for open data, "
            "compatible with CC BY 4.0: use, copy, adapt and redistribute for "
            "any purpose, commercial included, naming the source and saying "
            "when the data was edited. The National Tax Agency's corporate "
            "number data is published under it."
        ),
    ),
    "kr-public-data": _terms(
        "KR-Public-Data", "Korean public data, no restriction on the scope of use (공공데이터법; Open DART terms)",
        commercial="yes", attribution=False, share_alike=False, redistribution="yes",
        url="https://opendart.fss.or.kr/intro/terms.do",
        summary=(
            "Open DART's terms (art. 16④) defer to the Public Data Act, and "
            "data.go.kr lists the FSS's DART APIs with “이용허락범위 "
            "제한 없음” — no restriction on the scope of use, commercial "
            "use included. The filings are the filers' responsibility (art. 23①); "
            "OpenCheck attributes the Financial Supervisory Service anyway (read 10 Nov 2026)."
        ),
    ),
    "open-ny-terms": _terms(
        "OPEN-NY-Terms", "OPEN-NY Terms of Use (data.ny.gov)",
        commercial="yes", attribution=False, share_alike=False, redistribution="yes",
        url="https://data.ny.gov/download/77gx-ii52/application/pdf",
        summary=(
            "“So long as you are not doing anything malicious with NYS data, "
            "you may use it as you wish, subject to no other requirements.” "
            "No attribution, share-alike or pre-approval; a revocable licence, "
            "with the State's disclaimer of warranties and liability. OpenCheck "
            "attributes the Department of State anyway (terms read 29 Sept 2026)."
        ),
    ),
    "fl-public-records": _terms(
        "FL-Public-Records", "Florida public records (Fla. Const. art. I §24; Fla. Stat. ch. 119)",
        commercial="yes", attribution=False, share_alike=False, redistribution="yes",
        url="https://dos.fl.gov/sunbiz/other-services/data-downloads/",
        summary=(
            "No licence is stated: the Division of Corporations offers its bulk "
            "data free “for informational purposes”, as is. Florida "
            "public records are open to anyone for any purpose, and an agency "
            "cannot assert copyright in them without statutory authority "
            "(Microdecisions, Inc. v. Skinner, 889 So.2d 871, Fla. 2d DCA 2004). "
            "OpenCheck attributes the Division anyway (recorded 29 Oct 2026)."
        ),
    ),
    "ct-open-data": _terms(
        "CT-Open-Data", "Connecticut open data (data.ct.gov; Public Domain)",
        commercial="yes", attribution=False, share_alike=False, redistribution="yes",
        url="https://data.ct.gov/Business/Connecticut-Business-Registry-Business-Master/n7gp-d28j",
        summary=(
            "data.ct.gov marks the three datasets OpenCheck reads Public "
            "Domain: Business Master, Principals and Name Change History. The "
            "Secretary of the State's Business Services team set the last two "
            "to Public Domain on 20 Nov 2026, in answer to OpenCheck's request "
            "to confirm their reuse terms. A fourth, Filing History, read for "
            "the History tab, carries no licence field; OpenCheck treats it as "
            "Public Domain like the other three (decided 20 Nov 2026). "
            "data.ct.gov's terms are disclaimers only. OpenCheck attributes the "
            "Secretary of the State anyway."
        ),
    ),
    "pa-open-data": _terms(
        "PA-Open-Data", "data.pa.gov Data Policy (Public Domain U.S. Government)",
        commercial="yes", attribution=False, share_alike=False, redistribution="yes",
        url="https://data.pa.gov/data-policy",
        summary=(
            "“Data sets available through data.pa.gov are offered free and "
            "without restriction”, as is; the dataset's metadata names the "
            "licence Public Domain U.S. Government. Credit is requested, “while "
            "not required”. OpenCheck attributes the Department of State anyway "
            "(read 12 Nov 2026)."
        ),
    ),
    "sodl-1.0": _terms(
        "SODL-1.0", "Data License — Serbian Open Data Portal (SODL 1.0)",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://data.gov.rs/sr/terms",
        summary=(
            "Reuse by anyone for commercial and non-commercial purposes, "
            "including copying, distribution and merging with other data, free "
            "of charge. Attribution names the publishing public body, the "
            "download date and address, and any changes made."
        ),
    ),
    "dataset.gov.md-reuse": _terms(
        "DATASET.GOV.MD-Reuse", "dataset.gov.md conditions for the reuse of public-sector information",
        commercial="yes", attribution=True, share_alike=False, redistribution="yes",
        url="https://dataset.gov.md/ro/about",
        summary=(
            "No licence on the dataset itself. The Moldovan open data portal's "
            "reuse conditions let anyone reproduce, redistribute, adapt and "
            "exploit its published data commercially; attribution to the "
            "publishing authority is given."
        ),
    ),
    # The Chile SII + RES wiring (Stephen's decision, 7 Dec 2026). The source
    # combines the RES (CC BY 4.0) with two SII lists that carry no licence;
    # the most restrictive part decides the row.
    "sii-public-information": _terms(
        "SII-Public-Information",
        "SII published lists (public information, no licence) with the RES (CC BY 4.0)",
        commercial="conditional", attribution=True, share_alike=False, redistribution="conditional",
        url="https://www.sii.cl/sobre_el_sii/terminos_sitio_web.html",
        summary=(
            "The Registro de Empresas y Sociedades part is CC BY 4.0. The SII "
            "publishes no licence for its company lists: asked, it called them "
            "public information (Res. Ex. LTNot 0032917, 7 Dec 2026) without "
            "addressing reuse, and its website terms (§4) allow reproduction "
            "with attribution for personal, non-commercial use only. Verify "
            "before commercial reuse or redistribution."
        ),
    ),
    "custom-kbo-reuse": _terms(
        "Custom-KBO-Reuse", "Belgian KBO/BCE re-use conditions",
        commercial="conditional", attribution=True, share_alike=False, redistribution="conditional",
        summary="Free re-use with notification; commercial use requires an agreement with KBO/BCE.",
    ),
    # A data provider's own source on its own instance (Step 5 of the
    # "OpenCheck Out" ticket, ``opencheck.proprietary``): licensed to the
    # provider's customers, never passed on. An adapter with
    # ``proprietary = True`` is read as this whatever its ``license`` says.
    "proprietary": _terms(
        "Proprietary", "Proprietary (the data provider's own terms)",
        commercial="conditional", attribution=True, share_alike=False, redistribution="no",
        summary=(
            "The data provider's own data, under its terms with you. Not for "
            "redistribution; left out of exports and saved reports unless the "
            "instance shares it."
        ),
    ),
    "per-collection": _terms(
        "per-collection", "Per-collection (varies)",
        commercial="conditional", attribution=True, share_alike=False, redistribution="conditional",
        summary="Licence varies per OpenAleph collection; check each collection's stated licence.",
    ),
}


def classify(license_id: str | None) -> LicenseTerms:
    """Return structured re-use terms for a licence id.

    Exact (case-insensitive) match against the canonical table first, then a
    conservative pattern fallback so descriptive or new licence strings still
    get a sensible classification. Unknown licences are treated as
    ``conditional`` (amber) so users are prompted to verify.
    """
    raw = (license_id or "").strip()
    key = raw.lower()
    if key in _CANONICAL:
        return _CANONICAL[key]

    name = raw or "Unknown"
    # Non-commercial wins regardless of other markers.
    if "non-commercial" in key or "noncommercial" in key or _NC_TOKEN.search(key):
        share = "share" in key or bool(_SA_TOKEN.search(key))
        return _terms(
            raw, f"{name} (non-commercial)", commercial="no", attribution=True,
            share_alike=share, redistribution="conditional",
            summary="Non-commercial licence; no commercial re-use permitted.",
        )
    if "cc0" in key or "public domain" in key or "publicdomain" in key:
        return _terms(
            raw, name, commercial="yes", attribution=False, share_alike=False,
            redistribution="yes", summary="Public-domain style; free for any use.",
        )
    # Permissive open-government / open-data attribution licences.
    _PERMISSIVE_MARKERS = (
        "ogl", "psi", "nlod", "odc-by", "cc-by", "open licence", "open license",
        "licence ouverte", "open government", "open data", "opendata", "ogd",
    )
    if any(m in key for m in _PERMISSIVE_MARKERS):
        return _terms(
            raw, name, commercial="yes", attribution=True, share_alike=False,
            redistribution="yes", summary="Open licence; commercial use permitted with attribution.",
        )
    # Bespoke / unrecognised — flag for verification.
    return _terms(
        raw, name, commercial="conditional", attribution=True, share_alike=False,
        redistribution="conditional",
        summary="Bespoke or unrecognised licence — verify terms before re-use.",
    )


def _registry():
    # Imported lazily to avoid a circular import (sources -> licensing not needed).
    from .sources import REGISTRY

    return REGISTRY


def source_licensing(source_id: str) -> SourceLicensing | None:
    """Licence terms for one registered source, or None if unknown."""
    adapter = _registry().get(source_id)
    if adapter is None:
        return None
    info = adapter.info
    terms = classify(info.license)
    if getattr(adapter, "proprietary", False) and terms.redistribution != "no":
        terms = classify("proprietary")
    return SourceLicensing(
        source_id=info.id, name=info.name, license=info.license, terms=terms
    )


def signal_source_ids(signals: Iterable[Mapping[str, Any]] | None) -> list[str]:
    """Every source whose record a risk or context signal quotes.

    The signal's own ``source_id``, the sources a collapsed code lists in
    ``evidence.reported_by``, and the ones a merged PEP signal lists in
    ``evidence.also_reported_by`` (``pep_merge``). OpenCheck's own computed
    signals (``opencheck``) are not a source; ``assess`` skips any id the
    registry does not hold.
    """
    ids: set[str] = set()
    for sig in signals or ():
        evidence = sig.get("evidence") or {}
        named: list[Any] = [sig.get("source_id"), *(evidence.get("reported_by") or ())]
        named += [
            o.get("source_id")
            for o in evidence.get("also_reported_by") or ()
            if isinstance(o, Mapping)
        ]
        ids |= {sid for sid in named if isinstance(sid, str) and sid}
    return sorted(ids & set(_registry()))


def answer_source_ids(
    record_sources: Iterable[str | None], signals: Iterable[Mapping[str, Any]] | None
) -> list[str]:
    """The sources whose data is in a check's answer: the ones that returned
    a record, and the ones only its signals quote.

    A related-party screen puts OpenSanctions' words in the answer when
    OpenSanctions holds no record of the company itself, so counting records
    alone called a CC BY-NC answer "Safe for commercial use". Every licence
    verdict over a check (the MCP answer, a batch row, the exports, the
    reports, a saved report) takes its ids from here; the Download panel's
    copy is ``contributingSourceIds`` in ``lib/signalEvidence.ts``.
    """
    return sorted({s for s in record_sources if s} | set(signal_source_ids(signals)))


def assess(source_ids: Iterable[str]) -> LicenseAssessment:
    """Assess the combined licensing of the given contributing sources.

    The most-restrictive terms win: any non-commercial source makes the whole
    bundle non-commercial; any conditional source makes it conditional.
    """
    per_source: list[SourceLicensing] = []
    for sid in sorted(set(source_ids)):
        sl = source_licensing(sid)
        if sl is not None:
            per_source.append(sl)

    commercial: Commercial = "yes"
    if any(s.terms.commercial_use == "no" for s in per_source):
        commercial = "no"
    elif any(s.terms.commercial_use == "conditional" for s in per_source):
        commercial = "conditional"

    attribution_required = any(s.terms.attribution_required for s in per_source)
    share_alike = any(s.terms.share_alike for s in per_source)

    if commercial == "no":
        color: Literal["green", "amber", "red"] = "red"
    elif commercial == "conditional" or share_alike:
        color = "amber"
    else:
        color = "green"

    warnings: list[str] = []
    nc = [s for s in per_source if s.terms.commercial_use == "no"]
    if nc:
        names = ", ".join(f"{s.name} ({s.license})" for s in nc)
        warnings.append(
            "Not for commercial use — this bundle includes non-commercial source(s): "
            f"{names}. Remove their statements, and the risk signals that quote them, "
            "before any commercial use."
        )
    sa = [s for s in per_source if s.terms.share_alike]
    if sa:
        names = ", ".join(f"{s.name} ({s.license})" for s in sa)
        warnings.append(
            "Share-alike obligations apply — derivative works of "
            f"{names} must be released under the same licence."
        )
    cond = [
        s for s in per_source
        if s.terms.commercial_use == "conditional" and s not in nc and s not in sa
    ]
    if cond:
        names = ", ".join(f"{s.name} ({s.license})" for s in cond)
        warnings.append(f"Verify terms — bespoke or per-collection licence(s): {names}.")
    if attribution_required and color == "green":
        warnings.append("Attribution is required for one or more sources (see LICENSES.md).")

    headline = {
        "yes": "Safe for commercial use (attribution may be required).",
        "conditional": "Commercial use may be restricted — verify the flagged sources.",
        "no": "NOT for commercial use — a non-commercial source is included.",
    }[commercial]

    return LicenseAssessment(
        commercial_use=commercial,
        attribution_required=attribution_required,
        share_alike=share_alike,
        color=color,
        headline=headline,
        warnings=warnings,
        per_source=per_source,
    )


def _restrictiveness(t: LicenseTerms) -> int:
    """Rank a licence's re-use restrictiveness (higher = more restrictive).
    Non-commercial dominates; share-alike and attribution add weight. A
    public-domain dedication ranks last, so a record combining GLEIF with a
    register that asks for no attribution is not stamped CC0."""
    base = {"no": 3, "conditional": 2, "yes": 1}[t.commercial_use]
    dedicated = t.license in ("CC0-1.0", "Public Domain")
    return (
        base * 10
        + (5 if t.share_alike else 0)
        + (2 if t.attribution_required else 0)
        + (0 if dedicated else 1)
    )


def most_restrictive(source_ids: Iterable[str]) -> SourceLicensing | None:
    """The most-restrictive contributing source's licence, or None if none of the
    ids resolve to a registered source. Ties broken deterministically by licence
    id. Used to stamp a per-record ``DATA_LICENSE`` on exports (e.g. Senzing JSON)
    so a record that combines a permissive and a non-commercial source carries the
    non-commercial licence."""
    best: SourceLicensing | None = None
    best_score = -1
    for sid in sorted(set(source_ids)):
        sl = source_licensing(sid)
        if sl is None:
            continue
        score = _restrictiveness(sl.terms)
        if score > best_score or (
            score == best_score and best is not None and sl.terms.license < best.terms.license
        ):
            best, best_score = sl, score
    return best


def attribution_for(source_ids: Iterable[str]) -> str:
    """Combined attribution text for the contributing registered sources (distinct,
    order-stable). Empty string when none resolve."""
    reg = _registry()
    out: list[str] = []
    for sid in sorted(set(source_ids)):
        adapter = reg.get(sid)
        attr = getattr(getattr(adapter, "info", None), "attribution", None)
        if attr and attr not in out:
            out.append(attr)
    return " ".join(out)


def full_matrix() -> dict:
    """The complete matrix: every registered source's licence terms + the
    distinct licence catalogue. Backs the /license-matrix endpoint."""
    sources = [source_licensing(sid) for sid in sorted(_registry())]
    sources = [s for s in sources if s is not None]
    distinct: dict[str, LicenseTerms] = {}
    for s in sources:
        distinct.setdefault(s.terms.license, s.terms)
    return {
        "disclaimer": DISCLAIMER,
        "sources": [s.model_dump() for s in sources],
        "licenses": [t.model_dump() for t in distinct.values()],
    }
