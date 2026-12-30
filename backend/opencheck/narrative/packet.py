"""Build a compact, fully-evidenced ``EvidencePacket`` from an OpenCheck result.

The packet is the single source of truth handed to the LLM. Every fact is
atomic and already carries its provenance (which source, which BODS statement,
what confidence), so the model only ever rephrases evidence — it cannot add,
infer or retrieve anything. The same packet feeds the (future) PDF export.

Input is the serialised lookup/report result (``LookupResponse`` /
``ReportResponse`` as a dict), so the builder is decoupled from the routers and
trivially testable with fixtures.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, field_validator

from .. import pep_wording
from ..bods.refs import party_ref, statement_index
from ..register_roles import (
    NO_END_DATE_LABEL,
    UNCONFIRMED_LABEL,
    has_no_end_date,
    is_unconfirmed,
)

# Confidence is a small, ordered vocabulary used for both facts and risks.
Confidence = str  # "high" | "medium" | "low"


class Fact(BaseModel):
    """One atomic, evidenced statement about the subject or its network."""

    id: str  # stable within a packet, e.g. "f1"
    statement: str  # human-readable, e.g. "Jane Smith is a director (appointed 2018-06-01)."
    source_name: str  # the human source name, e.g. "UK Companies House"
    source_id: str | None = None  # OpenCheck adapter id when known
    source_url: str | None = None
    bods_statement_ids: list[str] = Field(default_factory=list)
    confidence: Confidence = "medium"


class RiskItem(BaseModel):
    """A structural risk signal, with how it was derived and how sure we are."""

    id: str  # e.g. "r1"
    code: str
    label: str
    confidence: Confidence
    rationale: str  # plain-English: how the rule fired
    source_name: str
    source_id: str | None = None  # OpenCheck adapter id, for UI source-card linking
    fact_ids: list[str] = Field(default_factory=list)  # supporting facts, if any
    #: "risk" or "context". A context item is a structural observation, not
    #: an adverse finding — the model may cite it, but it must not be
    #: narrated as a risk, and it does not suppress the "no risks
    #: identified" finding below.
    kind: str = "risk"


class SourceRef(BaseModel):
    source_id: str
    name: str
    license: str
    homepage: str | None = None


class Gap(BaseModel):
    """An absence relevant to CDD — itself citable evidence.

    A gap is a finding ("no beneficial owner was disclosed", "OpenSanctions could
    not be queried"), so the narrative must be able to *ground* a statement about
    it. Each gap therefore carries an id (``g1`` …) the model can cite.
    """

    id: str
    statement: str


class EvidencePacket(BaseModel):
    """Everything — and only what — the LLM is allowed to use."""

    subject_name: str
    lei: str | None = None
    jurisdiction: str | None = None
    # "identifier-confirmed" for LEI-anchored lookups; "name-matched" for the
    # free-text /report flow (the narrative MUST caveat name matches).
    subject_confidence: str = "identifier-confirmed"
    identifiers: dict[str, str] = Field(default_factory=dict)
    facts: list[Fact] = Field(default_factory=list)
    risks: list[RiskItem] = Field(default_factory=list)
    sources_consulted: list[SourceRef] = Field(default_factory=list)
    gaps: list[Gap] = Field(default_factory=list)  # absences relevant to CDD

    @field_validator("gaps", mode="before")
    @classmethod
    def _coerce_gaps(cls, v: Any) -> Any:
        """Accept a plain list of strings (fixtures) and assign stable g-ids."""
        if not isinstance(v, list):
            return v
        out = []
        for i, item in enumerate(v, start=1):
            if isinstance(item, str):
                out.append({"id": f"g{i}", "statement": item})
            else:
                out.append(item)
        return out

    def fact_ids(self) -> set[str]:
        return {f.id for f in self.facts}

    def gap_ids(self) -> set[str]:
        return {g.id for g in self.gaps}

    def risk_ids(self) -> set[str]:
        return {r.id for r in self.risks}

    def evidence_ids(self) -> set[str]:
        """Every id a claim may legitimately cite."""
        return self.fact_ids() | self.risk_ids() | self.gap_ids()


# --- helpers -----------------------------------------------------------------


def _source_name(stmt: dict[str, Any]) -> str:
    src = stmt.get("source") or {}
    if src.get("description"):
        return src["description"]
    # BODS 0.4 statements may name their source via ``assertedBy`` rather than
    # ``description`` (Open Ownership's published bulk output does). Fall back
    # to the first asserting party's name before giving up — "an OpenCheck
    # source" is a last resort, not a label.
    for asserter in src.get("assertedBy") or []:
        if isinstance(asserter, dict) and asserter.get("name"):
            return asserter["name"]
    return "an OpenCheck source"


def _source_authority(stmt: dict[str, Any]) -> Confidence:
    """Official national registers are high-confidence; everything else medium."""
    types = (stmt.get("source") or {}).get("type") or []
    return "high" if "officialRegister" in types else "medium"


def _entity_name(stmt: dict[str, Any]) -> str:
    return (stmt.get("recordDetails") or {}).get("name") or "an entity"


def _person_name(stmt: dict[str, Any]) -> str:
    names = (stmt.get("recordDetails") or {}).get("names") or []
    if names and names[0].get("fullName"):
        return names[0]["fullName"]
    return "an unnamed person"


def _party_label(party: Any, by_id: dict[str, dict[str, Any]]) -> str:
    """Resolve a relationship subject/interestedParty to a display label."""
    if isinstance(party, dict):  # unspecified record {reason, description}
        reason = party.get("reason") or "unspecified"
        return f"an unspecified party ({reason})"
    stmt = by_id.get(party)
    if not stmt:
        return "a party"
    return _person_name(stmt) if stmt.get("recordType") == "person" else _entity_name(stmt)


def _interest_phrase(interest: dict[str, Any]) -> str:
    detail = interest.get("details") or interest.get("type") or "an interest"
    share = interest.get("share") or {}
    lo, hi = share.get("exclusiveMinimum"), share.get("maximum")
    band = f" ({lo}–{hi}%)" if lo is not None or hi is not None else ""
    dates = []
    if interest.get("startDate"):
        dates.append(f"from {interest['startDate']}")
    if interest.get("endDate"):
        dates.append(f"to {interest['endDate']}")
    date_str = f", {', '.join(dates)}" if dates else ""
    return f"{detail}{band}{date_str}"


_RISK_LABELS = {
    "SANCTIONED": "Sanctioned",
    "COUNTER_SANCTIONED": "Counter-sanctioned (non-democratic regime)",
    "RELATED_SANCTIONED": "Related party sanctioned",
    "SANCTIONS_OWNERSHIP_TEST": (
        "Sanctions ownership test met (computed by OpenCheck from designated "
        "parties' stated shareholdings, and for Canada voting rights; not a "
        "designation)"
    ),
    "SANCTIONS_OWNERSHIP_TEST_POSSIBLE": (
        "Sanctions ownership test may be met (stakes stated as ranges, a "
        "name-only match, or a designated party's voting rights or board power "
        "read as a sign of control; context, not a finding)"
    ),
    "RELATED_COUNTER_SANCTIONED": "Related party counter-sanctioned (non-democratic regime)",
    "SANCTIONS_CONTROLLED": "Sanction ownership or control",
    "RELATED_SANCTIONS_CONTROLLED": "Related party under sanction ownership or control",
    "SANCTIONS_LINKED": "Linked to a sanctioned party",
    "RELATED_SANCTIONS_LINKED": "Related party linked to a sanctioned party",
    "DEBARMENT": "On an exclusion or debarment list (the summary says what it covers)",
    "INVESTOR_EXCLUSION": (
        "An investor excludes the company from what it holds (context, not a "
        "finding, and not a bar on public contracts)"
    ),
    "CRIME_RECORD": (
        "OpenSanctions tags the company's own record (matched on its LEI) "
        "with a crime topic; the tag does not say how any case ended"
    ),
    "REGULATORY_ACTION": (
        "A regulatory action recorded on the company's own record (an "
        "OpenSanctions record matched on its LEI, or a FINTRAC revocation "
        "matched on its incorporation number; context, not a finding)"
    ),
    "REGULATORY_WARNING": (
        "A regulator's warning recorded on the company's own OpenSanctions "
        "record (matched on its LEI; context, not a finding)"
    ),
    "RELATED_DEBARMENT": (
        "Related party on an exclusion or debarment list (the summary says what "
        "it covers)"
    ),
    "RELATED_INVESTOR_EXCLUSION": (
        "An investor excludes a related party from what it holds (context, not "
        "a finding, and not a bar on public contracts)"
    ),
    "EXPORT_CONTROLLED": "Subject to export-control restrictions",
    "RELATED_EXPORT_CONTROLLED": "Related party subject to export-control restrictions",
    "EXPORT_CONTROL_LINKED": "Linked to an export-controlled party",
    "RELATED_EXPORT_CONTROL_LINKED": "Related party linked to an export-controlled party",
    "EXPORT_RISK": "Flagged for trade risk (not an export-control listing)",
    "RELATED_EXPORT_RISK": (
        "Related party flagged for trade risk (not an export-control listing)"
    ),
    "TRADE_RISK_REPORTED": (
        "On a campaign or research group's trade-risk list (context, not a "
        "finding, and not a government listing)"
    ),
    "RELATED_TRADE_RISK_REPORTED": (
        "Related party on a campaign or research group's trade-risk list "
        "(context, not a finding, and not a government listing)"
    ),
    "PEP": "Politically exposed person",
    "RELATED_PEP": "Related party politically exposed",
    "RELATED_PEP_SUBJECT_ROLE": (
        "Related party politically exposed only by virtue of a role at this "
        "company (context, not a finding)"
    ),
    "RELATED_PEP_NOT_CURRENT": (
        "Politically exposed person whose role at this company its register has "
        "ended, or does not name them in (context, not a finding)"
    ),
    "JOINT_BO_WITH_PEP": (
        "Recorded as a beneficial owner of the same entity as a person who "
        "matches a PEP record (context, not a finding)"
    ),
    "FATF_BLACK_LIST": "FATF black-list jurisdiction",
    "EU_HIGH_RISK_THIRD_COUNTRY": "EU high-risk third country",
    "FATF_GREY_LIST": "FATF grey-list jurisdiction",
    "EU_TAX_NON_COOPERATIVE": (
        "EU tax non-cooperative jurisdiction (a tax-governance list; "
        "no AML enhanced-due-diligence obligation)"
    ),
    "NON_EU_JURISDICTION": "Outside EU/EEA",
    "SUBSIDIARY_LISTED_JURISDICTION": (
        "Subsidiaries in FATF-, EU AML- or EU tax-listed jurisdictions "
        "(context, not a finding)"
    ),
    "IDENTITY_VERIFICATION_OVERDUE": (
        "Companies House identity verification statement overdue "
        "(context, not a finding)"
    ),
    "REGISTERED_OFFICE_DEFAULT_ADDRESS": (
        "Registered office at Companies House's default address "
        "(context, not a finding)"
    ),
    "SHARED_ADDRESS": (
        "Registered address shared with many other companies "
        "(context, not a finding)"
    ),
    "OFFSHORE_LEAKS": "Offshore Leaks match",
    "TRUST_OR_ARRANGEMENT": "Trust / arrangement",
    "NOMINEE": "Nominee arrangement",
    "OPAQUE_OWNERSHIP": "Opaque ownership (party withheld or unidentified)",
    "GLEIF_REPORTING_EXCEPTION": "GLEIF parent exception (permitted; for the direct parent, the ultimate or both)",
    "POSSIBLE_OBFUSCATION": "Opacity with layering (advisory)",
    "SANCTIONED_SECURITY": "Sanctioned securities",
    "COMPLEX_OWNERSHIP_LAYERS": "Layered ownership (intermediate corporate layers)",
    "COMPLEX_CORPORATE_STRUCTURE": (
        "Complex corporate structure (withdrawn consultation-draft rule)"
    ),
    "STATE_CONTROLLED": "State-controlled (possible SOE)",
    "STATE_SHAREHOLDER": "State shareholder, below control (context, not a finding)",
    "STATE_OWNERSHIP_UNSTATED": "State ownership, share not stated (context, not a finding)",
}


def build_evidence_packet(
    report: dict[str, Any],
    *,
    subject_confidence: str | None = None,
) -> EvidencePacket:
    """Distil an OpenCheck lookup/report result into an evidence packet."""
    from ..sources import REGISTRY, source_display_name  # lazy import to avoid cycles

    bods: list[dict[str, Any]] = report.get("bods") or []
    by_id = {
        **{s.get("statementId"): s for s in bods if s.get("statementId")},
        **statement_index(bods),
    }
    # A relationship references its parties by *recordId* (BODS v0.4) —
    # OpenCheck's own output and Open Ownership's published bundles alike
    # ("XI-LEI-…", "GB-COH-…"). Index records by recordId as well — first
    # statement wins, statementIds take precedence — so every party resolves
    # to a name instead of "a party".
    for s in bods:
        rid = s.get("recordId")
        if rid and rid not in by_id and s.get("recordType") in ("entity", "person"):
            by_id[rid] = s

    lei = report.get("lei")
    subject_name = report.get("legal_name") or report.get("query") or ""
    jurisdiction = report.get("jurisdiction")
    # subject confidence: LEI-anchored lookups are identifier-confirmed; the
    # free-text /report flow is only a name match unless told otherwise.
    if subject_confidence is None:
        subject_confidence = "identifier-confirmed" if lei else "name-matched"

    # Identify the subject entity statement (prefer one carrying the LEI).
    subject_stmt = None
    for s in bods:
        if s.get("recordType") != "entity":
            continue
        idents = (s.get("recordDetails") or {}).get("identifiers") or []
        if lei and any(i.get("id") == lei for i in idents):
            subject_stmt = s
            break
    if subject_stmt is None:
        subject_stmt = next((s for s in bods if s.get("recordType") == "entity"), None)
    if not subject_name and subject_stmt:
        subject_name = _entity_name(subject_stmt)

    # Reverse map the human source name back to the adapter id, so a citation
    # chip in the UI can link a fact to its source card reliably (matching on
    # display text alone is fragile).
    name_to_id = {a.info.name: sid for sid, a in REGISTRY.items()}

    facts: list[Fact] = []
    fid = 0

    def add_fact(statement: str, stmt: dict[str, Any], extra_ids: list[str] | None = None) -> str:
        nonlocal fid
        fid += 1
        source_name = _source_name(stmt)
        f = Fact(
            id=f"f{fid}",
            statement=statement,
            source_name=source_name,
            source_id=name_to_id.get(source_name),
            source_url=(stmt.get("source") or {}).get("url"),
            bods_statement_ids=[stmt.get("statementId")] + (extra_ids or []),
            confidence=_source_authority(stmt),
        )
        facts.append(f)
        return f.id

    # Relationship facts (the substance: directors, ownership, nominees, …).
    for s in bods:
        if s.get("recordType") != "relationship":
            continue
        rd = s.get("recordDetails") or {}
        ip = _party_label(rd.get("interestedParty"), by_id)
        subj = _party_label(rd.get("subject"), by_id)
        interests = rd.get("interests") or []
        phrase = "; ".join(_interest_phrase(i) for i in interests) if interests else "an interest"
        closed = s.get("recordStatus") == "closed"
        verb = "previously held" if closed else "holds"
        caveat = ""
        if is_unconfirmed(s):
            # The register's list does not name them (``register_roles``).
            caveat = f" ({UNCONFIRMED_LABEL}: the company's register does not name them)"
        elif has_no_end_date(s):
            caveat = f" ({NO_END_DATE_LABEL}, and no register read here confirms it)"
        add_fact(f"{ip} {verb} {phrase} in {subj}{caveat}.", s)

    # Subject registration fact (name + jurisdiction + identifiers).
    if subject_stmt:
        rd = subject_stmt.get("recordDetails") or {}
        idents = ", ".join(
            f"{i.get('scheme', '')} {i.get('id', '')}".strip()
            for i in (rd.get("identifiers") or [])
        )
        jur = (rd.get("jurisdiction") or {}).get("name") or jurisdiction or ""
        bits = [f"{_entity_name(subject_stmt)} is a registered entity"]
        if jur:
            bits.append(f"in {jur}")
        sentence = " ".join(bits) + (f" ({idents})." if idents else ".")
        add_fact(sentence, subject_stmt)

    # Risk items.
    risks: list[RiskItem] = []
    for i, sig in enumerate(report.get("risk_signals") or [], start=1):
        # Phase 332: ``source_display_name`` names the unregistered producers
        # too — ICIJ's reconciliation signals read "icij" here before.
        sig_sid = sig.get("source_id") or ""
        source_name = source_display_name(sig_sid) if sig_sid else "OpenCheck risk engine"
        code = sig.get("code", "")
        risks.append(
            RiskItem(
                id=f"r{i}",
                code=code,
                label=pep_wording.label_for(code, [sig])
                or _RISK_LABELS.get(code, code.replace("_", " ").title()),
                confidence=sig.get("confidence", "medium"),
                rationale=sig.get("summary") or "Flagged by the OpenCheck risk engine.",
                source_name=source_name,
                source_id=sig.get("source_id") or None,
                kind=sig.get("kind", "risk"),
            )
        )

    # Degraded upstream screens (issue #50). A derived check that did not
    # fully run means the absence of its signals is NOT evidence of absence.
    degraded = report.get("degraded_sources") or []

    # Absence of risk is itself an evidenced finding (the engine ran and raised
    # nothing) — give the model a fact to cite so it can say so without
    # fabricating a citation. When screening was degraded the finding must
    # carry that caveat inline: a clean screen the model can cite unqualified
    # would let the narrative assert absence that was never established.
    # Count risk findings only. A chain whose sole signal is structural
    # context (e.g. it reaches the UK) has NO risk findings, and the
    # narrative must still be able to say so — otherwise a clean company
    # silently loses its "nothing found" statement because of an
    # observation that was never an adverse finding.
    if not [r for r in risks if r.kind == "risk"]:
        if degraded:
            statement = (
                "The OpenCheck risk engine identified no structural or "
                "jurisdictional risk signals for this entity; however, "
                f"{len(degraded)} screening check(s) did not fully run "
                "(see the gaps), so the absence of related-party sanctions, "
                "PEP, export-control or offshore-leaks signals is not "
                "conclusive."
            )
            confidence = "medium"
        else:
            statement = (
                "The OpenCheck risk engine ran against the available data and identified "
                "no structural or jurisdictional risk signals for this entity."
            )
            confidence = "high"
        facts.append(
            Fact(
                id=f"f{len(facts) + 1}",
                statement=statement,
                source_name="OpenCheck risk engine",
                confidence=confidence,
            )
        )

    # Sources consulted (non-stub hits), with licence.
    sources: list[SourceRef] = []
    seen_src: set[str] = set()
    for h in report.get("hits") or []:
        sid = h.get("source_id")
        if not sid or sid in seen_src or h.get("is_stub"):
            continue
        seen_src.add(sid)
        adapter = REGISTRY.get(sid)
        if adapter is None:
            continue
        info = adapter.info
        sources.append(
            SourceRef(source_id=sid, name=info.name, license=info.license, homepage=info.homepage)
        )

    # Gaps — absences that matter for due diligence.
    gaps: list[str] = []
    def _is_person_rel(s: dict[str, Any]) -> bool:
        if s.get("recordType") != "relationship":
            return False
        # A BODS v0.4 UnspecifiedRecord ({reason, description}) is a dict, not
        # a reference — GEM files Rosneft's small shareholders that way — and
        # used as a key it raised "unhashable type: 'dict'", failing the whole
        # summary. party_ref returns None for it; it names no person.
        ip = party_ref((s.get("recordDetails") or {}).get("interestedParty"))
        return ip is not None and (by_id.get(ip) or {}).get("recordType") == "person"

    has_person_rel = any(_is_person_rel(s) for s in bods)
    if not has_person_rel:
        gaps.append(
            "No beneficial owner or controlling individual was disclosed in the available sources."
        )
    for sid, err in (report.get("errors") or {}).items():
        name = source_display_name(sid)
        gaps.append(f"{name} could not be queried ({err}).")
    # Degraded derived screens are gaps in their own right — each one is a
    # citable finding the narrative can (and must) lean on instead of
    # asserting a clean screen. Counts only; never related-party names.
    # Phase 332: the sentence names the screen, never a raw source id —
    # "Screening against opencheck" was the Phase 279 cap read through a
    # REGISTRY lookup that could not find OpenCheck itself.
    from ..risk import (  # lazy import to avoid cycles
        DEGRADATION_REASON_LABELS,
        DEGRADED_TRUNCATED,
        degraded_screen_lead,
    )

    for d in degraded:
        reason = DEGRADATION_REASON_LABELS.get(
            d.get("reason", ""), d.get("reason") or "an unknown failure"
        )
        affected = ", ".join(d.get("affected_signals") or []) or "derived risk"
        detail = (d.get("detail") or "").strip()
        if d.get("reason") == DEGRADED_TRUNCATED and detail:
            # The screen ran; it read the highest-ranked parties and not the
            # rest. The detail already says so in the check's own name
            # ("Related-party sanctions and PEP screening covered the 25
            # highest-ranked of 96 related parties; …"), so it leads, and
            # the caveat is scoped to the parties it did not read.
            gaps.append(
                f"{detail} The absence of {affected} signals for the related "
                "parties not screened is therefore not conclusive — this is "
                "not a clean screen of them."
            )
            continue
        gaps.append(
            f"{degraded_screen_lead(d)} did not fully run because {reason}. "
            f"{detail + ' ' if detail else ''}The absence of {affected} "
            "signals is therefore not conclusive — this is not a clean screen."
        )
    for notice in report.get("license_notices") or []:
        gaps.append(notice.get("notice", ""))

    return EvidencePacket(
        subject_name=subject_name or "Unknown entity",
        lei=lei,
        jurisdiction=jurisdiction,
        subject_confidence=subject_confidence,
        identifiers=report.get("derived_identifiers") or {},
        facts=facts,
        risks=risks,
        sources_consulted=sources,
        gaps=[g for g in gaps if g],
    )
