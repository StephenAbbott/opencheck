"""FollowTheMoney (OpenSanctions / OpenAleph) → BODS.

Split out of ``mapper.py`` in Phase 168, unchanged, together with the
vendored FtM edge-schema table it carries — a model-driven map of every
schema that declares edge properties, which is the largest single block of
data in the mapping layer and has nothing to do with any other source.
"""

from __future__ import annotations

from datetime import date as _date
from typing import Any

import pycountry

from ... import names as _names
from .. import annotations as _annotations
from .. import liveness as _liveness
from ..unique import unique_statements
from ..statements import (
    content_addressed,
    SOURCE_NAMES,
    BODSBundle,
    _addr,
    _country_code,
    _country_obj,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    record_date,
)

# ----------------------------------------------------------------------
# FtM (OpenSanctions / OpenAleph) → BODS
# ----------------------------------------------------------------------
#
# FollowTheMoney (FtM) is the shared schema behind both OpenSanctions
# and OpenAleph. For Phase 2 we map the search-time properties into a
# single-statement BODS bundle: one entity or person statement with
# whatever cross-identifiers FtM carried. Ownership relationships
# embedded in richer FtM payloads (Ownership/Directorship interval
# schemas) get picked up when their child entities are present via
# ``related_entities``.

# FtM schemas we treat as "entity-like" rather than "person-like".
_FTM_ENTITY_SCHEMAS = {
    "Company",
    "Organization",
    "LegalEntity",
    "PublicBody",
    "Asset",
    "Airplane",
    "Vessel",
}
_FTM_PERSON_SCHEMAS = {"Person"}

# Phase 240: FtM parties typed a BODS ``stateBody``. The ``PublicBody`` schema,
# and the government topics that describe a body of the state itself. Left
# out on purpose: ``gov.soe`` (a state-owned *enterprise* is a registeredEntity
# connecting up to a state, per the BODS SOE requirement — though OpenSanctions
# also tags ministries with it, e.g. FINANSDEPARTEMENTET and Russia's Ministry
# of Finance), ``gov.igo`` (an intergovernmental body is no one state's), and
# ``gov.head`` / ``gov.religion``, which describe people and religious leaders.
_FTM_STATE_BODY_SCHEMAS = frozenset({"PublicBody"})
_FTM_STATE_BODY_TOPICS = frozenset({
    "gov", "gov.national", "gov.state", "gov.muni", "gov.admin",
    "gov.executive", "gov.legislative", "gov.judicial", "gov.security",
    "gov.financial",
})


def _ftm_state_body_basis(schema: str, props: dict[str, Any]) -> str | None:
    """Why an FtM entity is a state body, in words — or None if it is not."""
    if schema in _FTM_STATE_BODY_SCHEMAS:
        return f"FollowTheMoney schema {schema}"
    topics = sorted(set(props.get("topics") or ()) & _FTM_STATE_BODY_TOPICS)
    if topics:
        return "FollowTheMoney topic " + ", ".join(topics)
    return None

# Which BODS person name type each FtM name property becomes. The entity side
# has no equivalent: BODS v0.4 gives entities an untyped `alternateNames`
# array, so `alias` and `previousName` flatten into one list there and the
# distinction survives only on persons. That asymmetry is the standard's, not
# ours — do not invent a local convention ("formerly: X") to work around it.
#
# Codes are from the BODS v0.4 `nameType` codelist: legal, translation,
# transliteration, former, alternative, birth. (`individual` and `alias` are
# NOT in it, whatever secondary summaries say — see the note in
# `cross_check._person_full_name`.)
#
# `name` beyond the first is an alternative rather than a second legal name:
# FtM records a party's name variants under `name`, and asserting several
# legal names for one person is a claim the source did not make.
_FTM_NAME_TYPE: dict[str, str] = {
    "name": "alternative",
    "alias": "alternative",
    "previousName": "former",
    "abbreviation": "alternative",
}

# Every property OpenCheck reads as a name must have somewhere to land, or it
# would be silently dropped on the way into BODS — the same failure class as
# not reading it at all. Phase 174 made `names.FTM_NAME_PROPS` the one place
# that list is declared; this fails at import if the two fall out of step.
_unmapped = set(_names.FTM_NAME_PROPS) - set(_FTM_NAME_TYPE)
if _unmapped:  # pragma: no cover - import-time guard
    raise RuntimeError(
        "FtM name properties with no BODS name type: %s — add them to "
        "_FTM_NAME_TYPE in bods/mappers/ftm.py" % sorted(_unmapped)
    )

# FtM topics (sanction, role.pep, etc.) are intentionally NOT converted into
# BODS interests here — they are risk signals handled by the risk engine, not
# ownership or control relationships.

# Role strings from Directorship/Employment FtM entities → BODS interest types.
# Only the most common values are listed; anything not found defaults to
# "seniorManagingOfficial".
_FTM_ROLE_TO_INTEREST_TYPE: dict[str, str] = {
    "board member": "boardMember",
    "boardmember": "boardMember",
    "director": "boardMember",
    "board chair": "boardChair",
    "boardchair": "boardChair",
    "chair": "boardChair",
    "chairman": "boardChair",
    "ceo": "seniorManagingOfficial",
    "cfo": "seniorManagingOfficial",
    "coo": "seniorManagingOfficial",
    "president": "seniorManagingOfficial",
    "trustee": "trustee",
    "protector": "protector",
    "nominee": "nominee",
    "beneficiary": "beneficiaryOfLegalArrangement",
    "settlor": "settlor",
}


#: ``Control.controlType`` (FtM 4.11, free text with example values) → BODS
#: interest type. ``trust`` is left out: it does not say which trust role
#: (settlor, trustee, protector or beneficiary), so it stays
#: otherInfluenceOrControl; ``indirect`` sets ``directOrIndirect`` instead.
_FTM_CONTROL_TYPE_TO_INTEREST_TYPE: dict[str, str] = {
    "voting": "votingRights",
    "appointment": "appointmentOfBoard",
    "contractual": "rightsGrantedByContract",
    "nominee": "nominee",
    "state": "controlByLegalFramework",
}

#: The BODS v0.4 interestType codelist, folded, for a Control ``role`` that
#: already names one (bods-ftm writes the BODS type into ``role``).
_BODS_INTEREST_TYPES_FOLDED: dict[str, str] = {
    code.lower(): code
    for code in (
        "shareholding", "votingRights", "appointmentOfBoard",
        "otherInfluenceOrControl", "seniorManagingOfficial", "settlor",
        "trustee", "protector", "beneficiaryOfLegalArrangement",
        "rightsToSurplusAssetsOnDissolution", "rightsToProfitOrIncome",
        "rightsGrantedByContract", "conditionalRightsGrantedByContract",
        "controlViaCompanyRulesOrArticles", "controlByLegalFramework",
        "boardMember", "boardChair", "unknownInterest", "unpublishedInterest",
        "enjoymentAndUseOfAssets", "rightToProfitOrIncomeFromAssets",
        "nominee", "nominator",
    )
}


def _ftm_control_interest(role: str, edge_props: dict[str, Any]) -> dict[str, Any]:
    """The BODS interest for an FtM ``Control`` edge (FtM 4.11)."""
    control_types = [
        str(v).strip().lower() for v in edge_props.get("controlType") or [] if v
    ]
    folded = role.lower().strip()
    interest_type = _BODS_INTEREST_TYPES_FOLDED.get(folded) or _FTM_ROLE_TO_INTEREST_TYPE.get(
        folded
    )
    if interest_type is None:
        interest_type = next(
            (
                _FTM_CONTROL_TYPE_TO_INTEREST_TYPE[t]
                for t in control_types
                if t in _FTM_CONTROL_TYPE_TO_INTEREST_TYPE
            ),
            "otherInfluenceOrControl",
        )
    interest: dict[str, Any] = {"type": interest_type}
    if "indirect" in control_types:
        interest["directOrIndirect"] = "indirect"
    details = [role] if role else []
    details += [
        f"Legal basis: {basis}" for basis in edge_props.get("legalBasis") or [] if basis
    ]
    if details:
        interest["details"] = "; ".join(details)
    return interest


def _ftm_percentage(op: dict[str, Any]) -> float | None:
    """Parse ``percentage`` from a FtM Ownership properties dict."""
    raw = (op.get("percentage") or [None])[0]
    if raw is None:
        return None
    try:
        return float(raw)
    except (ValueError, TypeError):
        return None


# ----------------------------------------------------------------------
# Vendored FtM edge-schema table (model-driven edge handling)
# ----------------------------------------------------------------------
# Vendored from followthemoney 4.10.0: every schema declared with
# ``edge: true`` in the FtM model, with its declared source/target property
# names. Nested API payloads (yente ``GET /entities/{id}``) embed these edge
# entities under the *reverse* property names on adjacent entities — on BOTH
# sides of the edge. A Company carries Ownership edges under
# ``ownershipOwner``/``ownershipAsset``; a Person carries Directorship edges
# under ``directorshipDirector``, Family under ``familyPerson``, Associate
# under ``associates``, Occupancy under ``positionOccupancies``. The mapper
# must therefore recognise an edge entity wherever it appears and never treat
# the edge wrapper itself as a party (doing so emitted phantom entity
# statements named after edge captions, e.g. "director of Acme Ltd").
#
# Drift guard: ``scripts/check_ftm_edges.py`` (CI: vendored-enum-drift.yml,
# ``ftm-edges`` job) compares this table against the installed followthemoney
# model, so upstream schema changes fail the build instead of silently
# desynchronising — same pattern as the vendored CH enums.
#
# The third element is OpenCheck's own BODS mapping policy, not FtM data:
#   "ownership"      → shareholding (+ percentage → share.exact)
#   "directorship"   → role-based interest (seniorManagingOfficial default)
#   "membership"     → otherInfluenceOrControl
#   "representation" → nominee (the agent acts for the client)
#   "control"        → FtM 4.11's Control (controller → controlled, control
#                      without ownership): the interest type from ``role``
#                      when it names a BODS type, else from ``controlType``
#                      (``_FTM_CONTROL_TYPE_TO_INTEREST_TYPE``), else
#                      otherInfluenceOrControl. Never asserts
#                      ``beneficialOwnershipOrControl``. The bods-ftm mapping,
#                      read the same way (bods-ftm PR #3).
#   "unknown"        → unknownInterest
#   None             → no BODS relationship statement. Family/Associate are
#                      screening context, not ownership-or-control; Occupancy
#                      is consumed by person_check (PEP positions); the rest
#                      are out of BODS scope.
_FTM_EDGE_SCHEMAS: dict[str, tuple[str, str, str | None]] = {
    # schema:           (source_prop,   target_prop,    bods_policy)
    "Ownership":         ("owner",       "asset",        "ownership"),
    "Directorship":      ("director",    "organization", "directorship"),
    "Membership":        ("member",      "organization", "membership"),
    "Representation":    ("agent",       "client",       "representation"),
    "Control":           ("controller",  "controlled",   "control"),
    "UnknownLink":       ("subject",     "object",       "unknown"),
    "Family":            ("person",      "relative",     None),
    "Associate":         ("person",      "associate",    None),
    "Employment":        ("employee",    "employer",     None),
    "Occupancy":         ("holder",      "post",         None),
    "Succession":        ("predecessor", "successor",    None),
    "Payment":           ("payer",       "beneficiary",  None),
    "Debt":              ("debtor",      "creditor",     None),
    "ContractAward":     ("contract",    "supplier",     None),
    "CourtCaseParty":    ("party",       "case",         None),
    "Documentation":     ("document",    "entity",       None),
    "ProjectParticipant": ("participant", "project",     None),
}




# FtM datasets whose ``Ownership`` edges express genuine *beneficial* ownership
# rather than legal/registered ownership. FtM ``Ownership`` is by default a
# registered-ownership relation (a company-registry shareholder, a GLEIF RR
# parent) — NOT necessarily a beneficial owner — so OpenSanctions'
# followthemoney-graph makes no BO claim when loading it, and neither should
# we by default. We only assert ``beneficialOwnershipOrControl: true`` when the
# edge (or its subject entity) carries a dataset that publishes actual
# beneficial ownership declarations. Conservative allow-list — extend only with
# a dataset whose ownership edges are demonstrably beneficial ownership.
#   * ``openownership`` — the Open Ownership register republished in FtM
#     (https://www.opensanctions.org/datasets/openownership/); its entire
#     purpose is beneficial ownership data.
_FTM_BO_ASSERTING_DATASETS: frozenset[str] = frozenset({"openownership"})


def _ftm_asserts_beneficial_ownership(datasets: set[str]) -> bool:
    """True when a FtM ownership edge's datasets assert *beneficial* ownership."""
    return bool(datasets & _FTM_BO_ASSERTING_DATASETS)


def _ftm_edge_interest(
    policy: str, edge_props: dict[str, Any], datasets: set[str] | None = None
) -> dict[str, Any]:
    """Build the BODS interest dict for a mapped FtM edge entity.

    ``datasets`` is the set of FtM dataset names carried by the edge / subject;
    it decides whether an ``Ownership`` edge may assert
    ``beneficialOwnershipOrControl`` (see ``_FTM_BO_ASSERTING_DATASETS``).
    """
    role = (edge_props.get("role") or [""])[0] or ""
    if policy == "ownership":
        # ``directOrIndirect: "direct"`` is retained: FtM ownership edges are
        # direct links in the graph (the immediate holder), even when the BO
        # claim itself is unknown.
        interest: dict[str, Any] = {
            "type": "shareholding",
            "directOrIndirect": "direct",
        }
        # Only claim beneficial ownership when the source dataset actually
        # publishes it; otherwise leave the flag unset ("not stated") rather
        # than asserting a registered holding is a beneficial one.
        if _ftm_asserts_beneficial_ownership(datasets or set()):
            interest["beneficialOwnershipOrControl"] = True
        pct = _ftm_percentage(edge_props)
        if pct is not None:
            interest["share"] = {"exact": pct}
    elif policy == "directorship":
        interest = {
            "type": _FTM_ROLE_TO_INTEREST_TYPE.get(
                role.lower().strip(), "seniorManagingOfficial"
            )
        }
        if role:
            interest["details"] = role
    elif policy == "membership":
        interest = {"type": "otherInfluenceOrControl", "details": role or "FtM Membership"}
    elif policy == "control":
        interest = _ftm_control_interest(role, edge_props)
    elif policy == "representation":
        interest = {"type": "nominee"}
        if role:
            interest["details"] = role
    else:  # "unknown"
        interest = {"type": "unknownInterest"}
        if role:
            interest["details"] = role

    start = _ftm_interest_day(edge_props.get("startDate"))
    if start:
        interest["startDate"] = start
    end = _ftm_interest_day(edge_props.get("endDate"))
    if end:
        interest["endDate"] = end
    return interest


def _ftm_interest_day(values: Any) -> str | None:
    """An FtM edge date as the ``YYYY-MM-DD`` a BODS interest requires.

    The first value that is a full ISO day (a datetime is cut to its day) is
    kept, future days included — an ``endDate`` can be announced. A partial
    date ("2019", "2019-05") is left out rather than rounded: BODS asks for a
    rounded date to be annotated, and the edge builder has no statement to
    annotate. Ownership edges used to skip this step entirely, so every
    OpenSanctions shareholding read as undated and current.
    """
    for value in values or []:
        text = str(value or "").strip()
        if len(text) < 10:
            continue
        try:
            return _date.fromisoformat(text[:10]).isoformat()
        except ValueError:
            continue
    return None


_FTM_SUBJECT = object()  # sentinel: this edge endpoint is the payload subject


def _ftm_edge_relationships(
    payload: dict[str, Any],
    subject_sid: str,
    subject_type: str,
    source_id: str,
    source_url_builder: Any,
    result: BODSBundle,
) -> None:
    """Map nested FtM *edge entities* to BODS relationship statements.

    Scans every property value of ``payload`` for dicts whose ``schema`` is in
    the vendored ``_FTM_EDGE_SCHEMAS`` table (rather than hand-listing reverse
    property keys), then resolves the edge's declared source/target sides:

    * a nested party dict on a side → its own entity/person statement;
    * the subject's own id (string or re-nested dict), or an otherwise-empty
      side opposite a populated one → the subject statement (yente renders the
      subject's side of an edge as a bare string id, or omits it);
    * edge schemas with policy ``None`` emit nothing — and, crucially, the
      edge wrapper itself is never mistaken for a party.

    Direction rule: the BODS ``interestedParty`` is the edge *source*
    (owner / director / member / agent) and the BODS ``subject`` is the edge
    *target* (asset / organization / client) — this matches FtM edge
    semantics for every mapped schema.
    """
    subject_ftm_id = payload.get("id")
    props = payload.get("properties") or {}
    subject_url: str | None = (
        source_url_builder(payload.get("id", ""))
        if callable(source_url_builder)
        else None
    )

    seen_edge_ids: set[str] = set()
    for values in props.values():
        if not isinstance(values, list):
            continue
        for entry in values:
            if not isinstance(entry, dict):
                continue
            schema = entry.get("schema") or ""
            spec = _FTM_EDGE_SCHEMAS.get(schema)
            if spec is None:
                continue
            source_prop, target_prop, policy = spec
            edge_id = entry.get("id")
            if edge_id:
                if edge_id in seen_edge_ids:
                    continue  # same edge nested under two property keys
                seen_edge_ids.add(edge_id)
            if policy is None:
                continue
            edge_props = entry.get("properties") or {}

            def _side(prop_name: str) -> tuple[list[dict[str, Any]], bool]:
                parties: list[dict[str, Any]] = []
                has_subject = False
                for value in edge_props.get(prop_name) or []:
                    if isinstance(value, dict):
                        if value.get("id") and value.get("id") == subject_ftm_id:
                            has_subject = True
                        elif (value.get("schema") or "") in _FTM_EDGE_SCHEMAS:
                            continue  # never treat an edge entity as a party
                        else:
                            parties.append(value)
                    elif isinstance(value, str) and value == subject_ftm_id:
                        has_subject = True
                return parties, has_subject

            src_parties, src_is_subject = _side(source_prop)
            tgt_parties, tgt_is_subject = _side(target_prop)
            # yente often omits the subject's side entirely — default an
            # empty side to the subject when the opposite side has parties.
            if not src_parties and not src_is_subject and tgt_parties:
                src_is_subject = True
            if not tgt_parties and not tgt_is_subject and src_parties:
                tgt_is_subject = True

            src_nodes: list[Any] = list(src_parties)
            if src_is_subject:
                src_nodes.append(_FTM_SUBJECT)
            tgt_nodes: list[Any] = list(tgt_parties)
            if tgt_is_subject:
                tgt_nodes.append(_FTM_SUBJECT)
            if not src_nodes or not tgt_nodes:
                continue

            edge_datasets = set(entry.get("datasets") or []) | set(
                payload.get("datasets") or []
            )
            interest = _ftm_edge_interest(policy, edge_props, edge_datasets)

            for src in src_nodes:
                for tgt in tgt_nodes:
                    if src is _FTM_SUBJECT and tgt is _FTM_SUBJECT:
                        continue
                    src_ref = (
                        subject_ftm_id if src is _FTM_SUBJECT else src.get("id", "?")
                    )
                    tgt_ref = (
                        subject_ftm_id if tgt is _FTM_SUBJECT else tgt.get("id", "?")
                    )
                    if src_ref == tgt_ref:
                        continue

                    if src is _FTM_SUBJECT:
                        ip_sid, ip_type = subject_sid, subject_type
                    else:
                        stmt = _ftm_statement(
                            src,
                            source_id=source_id,
                            source_url_builder=source_url_builder,
                        )
                        if stmt is None:
                            continue
                        result.statements.append(stmt)
                        ip_sid = stmt["recordId"]
                        ip_type = (
                            "entity" if stmt["recordType"] == "entity" else "person"
                        )
                    if tgt is _FTM_SUBJECT:
                        subj_sid = subject_sid
                    else:
                        stmt = _ftm_statement(
                            tgt,
                            source_id=source_id,
                            source_url_builder=source_url_builder,
                        )
                        if stmt is None:
                            continue
                        result.statements.append(stmt)
                        subj_sid = stmt["recordId"]

                    # Composite local id: stays stable per edge AND unique per
                    # endpoint pair when one edge fans out to several parties.
                    local_id = f"{edge_id or schema.lower()}:{src_ref}:{tgt_ref}"
                    rel = make_relationship_statement(
                        source_id=source_id,
                        local_id=local_id,
                        subject_statement_id=subj_sid,
                        interested_party_statement_id=ip_sid,
                        interested_party_type=ip_type,
                        interests=[dict(interest)],
                        source_url=subject_url,
                        # The edge is its own FtM record with its own
                        # ``last_change`` (Phase 315); the subject's only
                        # where yente omits the edge's.
                        statement_date=_ftm_last_change(entry) or _ftm_last_change(payload),
                    )
                    _ftm_label_edge(rel, entry, source_id)
                    result.statements.append(rel)


@content_addressed
def map_ftm(
    payload: dict[str, Any],
    *,
    source_id: str,
    source_url_builder: Any = None,
) -> BODSBundle:
    """Map a FtM-shaped entity payload (OpenSanctions/OpenAleph) to BODS.

    ``payload`` is the single FtM record (the ``entity`` block from the
    adapter's ``fetch`` output, or a hit's ``raw``). ``source_url_builder``
    is an optional callable ``(ftm_id) -> url`` for populating the BODS
    source block.
    """
    result = BODSBundle()

    subject = _ftm_statement(
        payload, source_id=source_id, source_url_builder=source_url_builder
    )
    if subject is None:
        return result
    result.statements.append(subject)
    subject_sid = subject["recordId"]
    subject_type = "entity" if subject["recordType"] == "entity" else "person"

    # --- Legacy flat-property relationships (older FtM API shape) -----------
    # Some sources still use flat property arrays (``ownersOf``, ``owners``)
    # whose entries are the related party dicts themselves. Handle them here.
    # Anything whose entries are nested *edge entities* (Ownership,
    # Directorship, Associate, ...) is handled generically by
    # _ftm_edge_relationships below via the vendored _FTM_EDGE_SCHEMAS table —
    # do NOT add reverse-property keys like ``directorshipDirector`` back to
    # this table (doing so emitted phantom entities named after edge captions).
    props = payload.get("properties") or {}
    legacy_control_props = {
        "ownersOf": "shareholding",
        "owners": "shareholding",
    }
    for key, interest_type in legacy_control_props.items():
        for related in props.get(key) or []:
            # FtM emits either string IDs or nested entity dicts.
            if not isinstance(related, dict):
                continue
            if (related.get("schema") or "") in _FTM_EDGE_SCHEMAS:
                continue  # edge entity — handled by _ftm_edge_relationships
            related_stmt = _ftm_statement(
                related,
                source_id=source_id,
                source_url_builder=source_url_builder,
            )
            if related_stmt is None:
                continue
            result.statements.append(related_stmt)
            related_type = "entity" if related_stmt["recordType"] == "entity" else "person"

            # When the FtM property expresses "owner of X", the related
            # record is the *subject* and `payload` is the interested party.
            if key == "ownersOf":
                rel_subject_sid = related_stmt["recordId"]
                rel_ip_sid = subject_sid
                rel_ip_type = subject_type
            else:
                rel_subject_sid = subject_sid
                rel_ip_sid = related_stmt["recordId"]
                rel_ip_type = related_type

            legacy_interest: dict[str, Any] = {
                "type": interest_type,
                "directOrIndirect": "direct",
                "details": f"FtM property '{key}'",
            }
            # As with nested Ownership edges: only assert beneficial ownership
            # when the dataset publishes it, otherwise leave the flag unset.
            legacy_datasets = set(payload.get("datasets") or []) | set(
                related.get("datasets") or []
            )
            if interest_type == "shareholding" and _ftm_asserts_beneficial_ownership(
                legacy_datasets
            ):
                legacy_interest["beneficialOwnershipOrControl"] = True
            rel = make_relationship_statement(
                source_id=source_id,
                statement_date=_ftm_last_change(related) or _ftm_last_change(payload),
                local_id=f"{payload.get('id', '?')}:{key}:{related.get('id', '?')}",
                subject_statement_id=rel_subject_sid,
                interested_party_statement_id=rel_ip_sid,
                interested_party_type=rel_ip_type,
                interests=[legacy_interest],
                source_url=subject.get("source", {}).get("url"),
            )
            result.statements.append(rel)

    # --- Nested edge entities (current FtM/yente shape) ----------------------
    # Any edge schema from _FTM_EDGE_SCHEMAS, wherever it is nested
    # (ownershipOwner, ownershipAsset, directorshipOrganization,
    # directorshipDirector, membershipMember, agencyClient, ...).
    _ftm_edge_relationships(
        payload,
        subject_sid=subject_sid,
        subject_type=subject_type,
        source_id=source_id,
        source_url_builder=source_url_builder,
        result=result,
    )

    # A party named by several edges (owner of two stakes, owner and
    # director) is mapped once per edge, to the same statementId. Keep one
    # (Phase 235 — Rosneft's OpenSanctions record repeated 13 ids).
    result.statements = unique_statements(result.statements)
    return result


#: FtM datasets that are Global Energy Monitor's Global Energy Ownership
#: Tracker as OpenSanctions republishes it. OpenCheck reads the tracker
#: directly (the ``climatetrace`` source), so an edge carried by these
#: datasets alone is GEM's claim, not a second one (the undated-relationships
#: ticket, 11 Nov 2026). ``bods.republished`` folds them into GEM's own read.
GEM_REPUBLISHED_DATASETS: frozenset[str] = frozenset({"gem_energy_ownership"})

#: ``source.assertedBy`` on such an edge — BODS v0.4's own field for who
#: makes the claim, so a reader of the export sees GEM without an extension.
GEM_ASSERTED_BY: dict[str, str] = {
    "name": "Global Energy Monitor",
    "uri": "https://globalenergymonitor.org/projects/global-energy-ownership-tracker/",
}

#: The note on a republished edge. ``{publisher}`` is the FtM source's name.
GEM_REPUBLISHED_NOTE = (
    "{publisher} republishes this relationship from Global Energy Monitor's "
    "Global Energy Ownership Tracker; OpenCheck also reads the tracker "
    "directly, as the Global Energy Monitor / Climate TRACE source."
)

#: The claim-age note on an undated edge, from the publisher's ``first_seen``.
FIRST_SEEN_NOTE = "{publisher} first recorded this relationship on {day}."

_FTM_PUBLISHER_NAMES: dict[str, str] = {
    "opensanctions": "OpenSanctions",
    "openaleph": "OpenAleph",
    "everypolitician": "EveryPolitician",
}


def is_gem_republished(entry: dict[str, Any]) -> bool:
    """True when an FtM edge is carried by GEM's republished tracker alone.

    Reads the edge's own ``datasets`` — never the subject's: Rosneft's record
    is in a dozen datasets, its BP edge in one. An edge another dataset also
    carries (OFAC naming the same holding) is that dataset's claim too, and
    stays.
    """
    datasets = {str(d) for d in entry.get("datasets") or [] if d}
    return bool(datasets) and datasets <= GEM_REPUBLISHED_DATASETS


def _ftm_label_edge(rel: dict[str, Any], entry: dict[str, Any], source_id: str) -> None:
    """Say who asserts an edge, and since when, on its relationship statement.

    A GEM-republished edge gets ``source.assertedBy`` GEM, a note saying so
    and GEM's citation (the same words as the ``climatetrace`` mapper). An
    edge with no start or end date gets the day the publisher first recorded
    it — the only age a reader has for it.
    """
    publisher = _FTM_PUBLISHER_NAMES.get(source_id, source_id)
    if is_gem_republished(entry):
        rel.setdefault("source", {})["assertedBy"] = [dict(GEM_ASSERTED_BY)]
        notes = [
            _annotations.commenting(
                "/source", GEM_REPUBLISHED_NOTE.format(publisher=publisher)
            )
        ]
        urls = [
            str(u) for u in (entry.get("properties") or {}).get("sourceUrl") or [] if u
        ]
        if urls:
            notes.append(
                _annotations.commenting(
                    "/recordDetails/interests/0",
                    "Global Energy Monitor cites: " + "; ".join(urls),
                )
            )
        rel.setdefault("annotations", []).extend(notes)
    interests = (rel.get("recordDetails") or {}).get("interests") or []
    dated = any(i.get("startDate") or i.get("endDate") for i in interests if isinstance(i, dict))
    first_seen = record_date(entry.get("first_seen"))
    if not dated and first_seen:
        rel.setdefault("annotations", []).append(
            _annotations.commenting(
                "/source", FIRST_SEEN_NOTE.format(publisher=publisher, day=first_seen)
            )
        )


def _ftm_last_change(record: dict[str, Any]) -> str | None:
    """The day the FtM publisher last changed this record (Phase 315).

    OpenSanctions (and EveryPolitician, its subset) stamp every entity —
    nested parties and edge entities included — with ``first_seen``,
    ``last_seen`` and ``last_change``. ``last_change`` is the publisher's
    assertion date: when the record's content last moved. ``last_seen`` is
    only the latest crawl that saw it unchanged, and ``first_seen`` when it
    appeared, so neither is used. OpenAleph entities carry none of the three
    and fall back to the retrieval date.
    """
    return record_date(record.get("last_change"))


def _ftm_statement(
    payload: dict[str, Any],
    *,
    source_id: str,
    source_url_builder: Any,
) -> dict[str, Any] | None:
    ftm_id = payload.get("id")
    if not ftm_id:
        return None
    schema = payload.get("schema") or ""
    props = payload.get("properties") or {}

    source_url = source_url_builder(ftm_id) if callable(source_url_builder) else None

    if schema in _FTM_PERSON_SCHEMAS:
        return _ftm_person_statement(payload, source_id, source_url)
    # Everything else — including unknown schemas — becomes an entity.
    return _ftm_entity_statement(payload, source_id, source_url)


def ftm_display_name(record: dict[str, Any]) -> str | None:
    """The name an FtM record is shown under: its ``caption``, else the first
    ``name``, else None.

    The publisher picks the caption for display. ``name`` is an unordered
    list of every spelling in every script, so its first entry is no one's
    choice: OpenSanctions' Bank Mellat record opens with the Hebrew one, and
    OpenCheck showed the bank to every reader as "בנק מלת". The names not
    chosen are kept by ``_ftm_other_names``.
    """
    caption = str(record.get("caption") or "").strip()
    if caption:
        return caption
    names = (record.get("properties") or {}).get("name") or []
    if isinstance(names, str):
        names = [names]
    return next((str(n).strip() for n in names if str(n or "").strip()), None)


def _ftm_other_names(
    props: dict[str, Any], primary: str
) -> list[tuple[str, str]]:
    """Every other name the record carries, as ``(fullName, bods_type)``.

    Order is `FTM_NAME_PROPS` order, then source order within a property, so
    the output is deterministic for a given payload. Deduplication is on case
    and spacing (`names.display_name_key`) while the original string is what
    gets stored — "ROSNEFT" and "Rosneft" are one name, and the one we keep is
    the one the source wrote first. Deliberately **not** `normalise_name`,
    which folds scripts and would erase the Cyrillic original of a name it
    also publishes in Latin.

    ``weakAlias`` never appears here. It is excluded by
    `names.FTM_NAME_PROPS_EXCLUDED` for the reason Phase 174 recorded: upstream
    files a name there precisely when it should not be trusted on its own, and
    a BODS statement is a published assertion that this *is* a name of this
    party. (Measured 2026-09-07: Putin's OpenSanctions record carries 32 of
    them, against 93 names this function does return.)

    No cap. A sanctioned person really does carry ~100 published names, and
    truncating a name list in a screening tool hides matches while leaving
    "which ones did we keep?" unanswerable. Volume is a display problem, to be
    solved where it shows.
    """
    out: list[tuple[str, str]] = []
    seen = {_names.display_name_key(primary)}
    seen.discard("")
    for prop in _names.FTM_NAME_PROPS:
        values = props.get(prop) or []
        if isinstance(values, str):
            values = [values]
        for value in values:
            text = str(value).strip()
            if not text:
                continue
            key = _names.display_name_key(text)
            if not key or key in seen:
                continue
            seen.add(key)
            out.append((text, _FTM_NAME_TYPE[prop]))
    return out


def _ftm_entity_statement(
    payload: dict[str, Any], source_id: str, source_url: str | None
) -> dict[str, Any]:
    ftm_id = payload.get("id") or ""
    props = payload.get("properties") or {}
    name = ftm_display_name(payload) or f"Entity {ftm_id}"

    jurisdiction = _ftm_jurisdiction(props)
    identifiers = _ftm_identifiers(ftm_id, source_id, props, read_address=True)
    addresses = _ftm_addresses(props)
    founding_date = (props.get("incorporationDate") or [None])[0]
    state_basis = _ftm_state_body_basis(payload.get("schema") or "", props)

    stmt = make_entity_statement(
        source_id=source_id,
        local_id=ftm_id,
        statement_date=_ftm_last_change(payload),
        name=name,
        entity_type="stateBody" if state_basis else "registeredEntity",
        entity_details=state_basis,
        jurisdiction=jurisdiction,
        identifiers=identifiers,
        addresses=addresses,
        founding_date=founding_date,
        # BODS entity names are untyped, so alias / previousName /
        # abbreviation all land in the same list; the type only survives on
        # the person side below.
        alternate_names=[text for text, _type in _ftm_other_names(props, name)],
        source_url=source_url,
    )
    _annotate_address_registration_country(stmt, props, source_id)
    _annotate_several_countries(stmt, props, source_id)
    # FtM ``dissolutionDate`` / ``status`` (Phase 151). Only a dissolution date
    # is a positive statement; FtM ``status`` is free text from whichever
    # upstream dataset produced the record, so it travels as the raw label
    # but is not classified on its own.
    ftm_dissolved = (props.get("dissolutionDate") or [None])[0]
    if ftm_dissolved:
        _liveness.apply_register_status(
            stmt,
            source_label=SOURCE_NAMES.get(source_id, source_id),
            liveness=_liveness.TERMINAL,
            raw=(props.get("status") or [None])[0],
            since=str(ftm_dissolved)[:10],
        )
    return stmt


def _annotate_address_registration_country(
    stmt: dict[str, Any], props: dict[str, Any], source_id: str
) -> None:
    """Say where a ``REG-<cc>`` scheme came from when it was read from an address.

    The source names no jurisdiction or country for the record; the country is
    OpenCheck's reading of its structured address, so the identifier carries a
    ``transformation`` note in the source's own terms. Scheme only — the
    statement's ``jurisdiction`` stays empty, so an address country never
    reaches the FATF / EU high-risk / non-EU checks (Stephen, 26 Oct 2026).
    """
    country, basis = ftm_registration_country(props, read_address=True)
    if basis != "address" or not country:
        return
    scheme = f"REG-{country}"
    number = (props.get("registrationNumber") or [None])[0]
    for index, ident in enumerate(
        (stmt.get("recordDetails") or {}).get("identifiers") or []
    ):
        if ident.get("scheme") == scheme and ident.get("id") == number:
            source = SOURCE_NAMES.get(source_id, source_id)
            _annotations.annotate(
                stmt,
                _annotations.transformation(
                    _annotations.pointer("recordDetails", "identifiers", index, "scheme"),
                    f"{source} publishes registration number {number} with no "
                    "jurisdiction or country. OpenCheck reads the country "
                    f"({country}) from the record's structured address "
                    "(addressEntity country), which every address on the record "
                    "gives as the same; the source does not name the register "
                    "that issued the number.",
                    transformed_content="REG",
                ),
            )
            return


def _ftm_person_statement(
    payload: dict[str, Any], source_id: str, source_url: str | None
) -> dict[str, Any]:
    ftm_id = payload.get("id") or ""
    props = payload.get("properties") or {}
    full_name = ftm_display_name(payload) or f"Person {ftm_id}"
    nationalities, from_citizenship = ftm_person_nationalities(props)
    birth_date = (props.get("birthDate") or [None])[0]
    addresses = _ftm_addresses(props)
    identifiers = _ftm_identifiers(ftm_id, source_id, props)

    stmt = make_person_statement(
        source_id=source_id,
        local_id=ftm_id,
        statement_date=_ftm_last_change(payload),
        full_name=full_name,
        nationalities=nationalities,
        birth_date=birth_date,
        addresses=addresses,
        identifiers=identifiers,
        other_names=_ftm_other_names(props, full_name),
        source_url=source_url,
    )
    _annotations.annotate(stmt, citizenship_annotation(from_citizenship))
    return stmt


#: FtM country codes that are neither ISO 3166-1 nor a pycountry historic
#: country, with the name FtM gives them. Name only: no ISO code exists, and
#: the conftest guard refuses a code that is not ISO 3166.
_FTM_NON_ISO_COUNTRIES = {"xk": "Kosovo"}


def _ftm_resolve_nationality(raw: str) -> dict[str, str]:
    """Resolve a FtM nationality string (ISO code or full name) to a BODS entry.

    Returns ``{"name": ..., "code": ...}`` when the one country resolver
    (``_country_obj`` → ``countries.country_code``) reads the value as a
    current ISO 3166-1 country. Only when it finds no code does this fall
    back to FtM's own name-only spellings below. A former state — FtM writes the
    Soviet Union as ``suhh``, its ISO 3166-3 code — gets its name alone from
    pycountry's historic list, never a code: it is said, and never compared
    (``cross_check`` reads codes only). Anything else keeps the source's
    text as the name.
    """
    text = raw.strip()
    entry = _country_obj(text) or {"name": text}
    if entry.get("code"):
        return entry
    if text.lower() in _FTM_NON_ISO_COUNTRIES:
        return {"name": _FTM_NON_ISO_COUNTRIES[text.lower()]}
    try:
        former = pycountry.historic_countries.lookup(text)
        return {"name": former.name}
    except LookupError:
        return {"name": text}


def _nationality_key(entry: dict[str, str]) -> str:
    return entry.get("code") or "name:" + (entry.get("name") or "").casefold()


def ftm_person_nationalities(
    props: dict[str, Any],
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    """A FtM Person's ``nationality`` and ``citizenship``, as BODS nationalities.

    BODS has one list; FtM keeps two properties, and OpenSanctions fills
    ``citizenship`` for many people whose ``nationality`` is empty or
    shorter. Both are read, ``nationality`` first, deduplicated on the ISO
    code (then, for a name-only entry, on the name). Returns the list and the
    entries that came from ``citizenship`` alone, which the statement says in
    an annotation. ``country`` is never read: on a Person it is unscoped.
    """
    out: list[dict[str, str]] = []
    from_citizenship: list[dict[str, str]] = []
    seen: set[str] = set()
    for prop in ("nationality", "citizenship"):
        for raw in props.get(prop) or []:
            if not isinstance(raw, str) or not raw.strip():
                continue
            entry = _ftm_resolve_nationality(raw)
            key = _nationality_key(entry)
            if key in seen:
                continue
            seen.add(key)
            out.append(entry)
            if prop == "citizenship":
                from_citizenship.append(entry)
    return out, from_citizenship


def citizenship_annotation(
    entries: list[dict[str, str]],
) -> dict[str, Any] | None:
    """Say which nationalities came from FtM ``citizenship``, not ``nationality``."""
    if not entries:
        return None
    named = [
        f"{e['name']} ({e['code']})" if e.get("code") else e["name"] for e in entries
    ]
    # "; " not ", ": pycountry names a former state with a comma
    # ("USSR, Union of Soviet Socialist Republics"), which a comma list splits.
    listed = "; ".join(named)
    verb = "is" if len(named) == 1 else "are"
    return _annotations.commenting(
        _annotations.pointer("recordDetails", "nationalities"),
        f"{listed} {verb} read from the record's FollowTheMoney citizenship "
        "property, not its nationality property. FollowTheMoney keeps the two "
        "apart; BODS has one list of nationalities, so OpenCheck lists both.",
    )


def _ftm_resolve_jurisdiction(raw: str) -> tuple[str, str | None]:
    """Resolve one FtM jurisdiction/country string to ``(name, code)``.

    FtM stores the value as an ISO 3166-1 alpha-2 code (``"RU"``), a
    lowercase code (``"ru"``) or a country name. The name is pycountry's,
    so ``jurisdiction.name`` is always readable.
    """
    text = raw.strip()
    try:
        country = pycountry.countries.lookup(text)
        return (country.name, country.alpha_2)
    except LookupError:
        # Unknown/custom jurisdiction — keep the name so it is not silently
        # lost, but give a code only when one resolves: ``jurisdiction.code``
        # is ISO 3166 or absent (Phase 239). This used to fall back to the raw
        # string, so an OpenAleph "BVI" went out as ``code: "BVI"`` and the
        # EU high-risk / non-EU checks skipped it.
        # A subdivision ("US-DE") is a valid ``jurisdiction.code`` in its own
        # right and is kept as it is, before the shared resolver reduces it
        # to its country.
        if pycountry.subdivisions.get(code=text.upper()):
            return (text, text.upper())
        code = _country_code(text)
        return (text, code or None)


def _ftm_jurisdiction_reading(
    props: dict[str, Any],
) -> tuple[tuple[str, str | None] | None, str, list[tuple[str, str | None]]]:
    """Read a FtM record's jurisdiction, refusing to choose between countries.

    Returns ``(jurisdiction, basis, several)``. The first property the record
    fills decides — ``jurisdiction``, then ``country`` — the rule
    ``ftm_registration_country`` follows. When its values name **exactly one**
    country (a subdivision and its own country, ``US-DE`` beside ``US``, are
    one), that is the jurisdiction. When they name several, there is none and
    ``several`` lists them, in the source's order: FtM's ``country`` is the
    record's associated countries, and OpenSanctions' record of Bank Saderat
    PLC, an English company, says ``["ir", "gb"]`` (the jurisdiction ticket,
    24 Nov 2026). Until then the first value won, and the FATF / EU high-risk
    / non-EU checks read the subject as Iranian.
    """
    for key in ("jurisdiction", "country"):
        values = [v for v in props.get(key) or [] if isinstance(v, str) and v.strip()]
        if not values:
            continue
        readings: list[tuple[str, str | None]] = []
        distinct: dict[str, tuple[str, str | None]] = {}
        for raw in values:
            name, code = _ftm_resolve_jurisdiction(raw)
            # Compare on the country; a value with no code is compared on its
            # own name, so two unreadable names are still two.
            key_ = code.split("-", 1)[0] if code else f"name:{name.casefold()}"
            if key_ not in distinct:
                distinct[key_] = (name, code)
                readings.append((name, code))
        if len(distinct) == 1:
            # The most specific spelling of the one country: a subdivision
            # wins over its country, else the first value.
            resolved = [_ftm_resolve_jurisdiction(raw) for raw in values]
            best = next((r for r in resolved if r[1] and "-" in r[1]), resolved[0])
            return best, key, []
        return None, key, readings
    return None, "", []


def _ftm_jurisdiction(props: dict[str, Any]) -> tuple[str, str | None] | None:
    """The one jurisdiction a FtM record names, or ``None`` (see above)."""
    return _ftm_jurisdiction_reading(props)[0]


def _annotate_several_countries(
    stmt: dict[str, Any], props: dict[str, Any], source_id: str
) -> None:
    """Say which countries a record named when none could be its jurisdiction."""
    _jur, basis, several = _ftm_jurisdiction_reading(props)
    if not several:
        return
    source = SOURCE_NAMES.get(source_id, source_id)
    listed = "; ".join(f"{name} ({code})" if code else name for name, code in several)
    _annotations.annotate(
        stmt,
        _annotations.commenting(
            _annotations.pointer("recordDetails"),
            f"{source} names {len(several)} countries for this record in its "
            f"{basis} property: {listed}. They do not say which one the entity "
            "is registered in, so OpenCheck gives the record no jurisdiction "
            "rather than take the first.",
        ),
    )


def _ftm_country_set(values: Any) -> set[str] | None:
    """The distinct ISO alpha-2 codes a list of FtM country strings names.

    ``None`` when any value does not resolve: an unreadable country is not
    evidence for the others.
    """
    codes: set[str] = set()
    for raw in values or []:
        if not isinstance(raw, str) or not raw.strip():
            continue
        try:
            code: str | None = pycountry.countries.lookup(raw.strip()).alpha_2
        except LookupError:
            code = _country_code(raw)
        if not code:
            return None
        codes.add(code.upper())
    return codes


def ftm_registration_country(
    props: dict[str, Any], *, read_address: bool = False
) -> tuple[str | None, str]:
    """The one country a FtM record's ``registrationNumber`` belongs to, and why.

    Returns ``(alpha2, basis)`` with ``basis`` one of ``"jurisdiction"``,
    ``"country"``, ``"address"`` or ``""`` (none). The first property the
    record fills decides — ``jurisdiction``, then ``country`` — and it must
    name **exactly one** country; two different ones leave the number bare
    rather than pick the first (until the bare-REG ticket, 26 Oct 2026, the
    first value won).

    With ``read_address`` (entities only), a record that fills neither may be
    read from its **structured** addresses: every ``addressEntity`` that is an
    expanded Address must carry a ``country``, and all of them the same one.
    Stephen's decision (26 Oct 2026): the structured address only — never a
    country name at the end of free-text ``address``, never the collection
    (``gb_coh_psc`` and ``gb_ocds_find_a_tender_service`` name the register
    that filed the record, not the company's), never a name match. Found on
    Regulatory DataCorp's UK Find a Tender party record (``REG 08739364``,
    ``addressEntity.country: gb``), which never joined the subject's
    referent group. Mærsk's overseas-entity PSC record (``REG 22756214``)
    carries its country only in free text and stays bare.
    """
    for key in ("jurisdiction", "country"):
        values = props.get(key) or []
        if values:
            codes = _ftm_country_set(values)
            if codes is not None and len(codes) == 1:
                return next(iter(codes)), key
            return None, ""
    if not read_address:
        return None, ""
    countries: set[str] = set()
    expanded = 0
    for entry in props.get("addressEntity") or []:
        if not isinstance(entry, dict):
            # An unexpanded reference (a bare entity id) says nothing.
            continue
        expanded += 1
        codes = _ftm_country_set((entry.get("properties") or {}).get("country"))
        if not codes:
            # No country, or one that does not resolve: not every address
            # names one, so none of them decides.
            return None, ""
        countries |= codes
    if expanded and len(countries) == 1:
        return next(iter(countries)), "address"
    return None, ""


def _ftm_identifiers(
    ftm_id: str, source_id: str, props: dict[str, Any], *, read_address: bool = False
) -> list[dict[str, str]]:
    scheme_name = "OpenSanctions" if source_id == "opensanctions" else "OpenAleph"
    scheme_code = "OPENSANCTIONS" if source_id == "opensanctions" else "OPENALEPH"
    identifiers: list[dict[str, str]] = [
        {"id": ftm_id, "scheme": scheme_code, "schemeName": scheme_name}
    ]

    # Qualify registrationNumber with its country ("REG-RU" instead of the
    # generic "REG") when the record says which one, so reconcilers bridge to
    # other sources on the same number without guessing the registry.
    country, _basis = ftm_registration_country(props, read_address=read_address)
    reg_scheme = f"REG-{country}" if country else "REG"

    for key, scheme, name in (
        ("leiCode", "XI-LEI", "Legal Entity Identifier"),
        ("wikidataId", "WIKIDATA", "Wikidata"),
        ("registrationNumber", reg_scheme, "Local registry identifier"),
        ("ogrnCode", "RU-OGRN", "Russian OGRN"),
        ("innCode", "RU-INN", "Russian INN"),
        # FtM 4.11.3: cikCode on LegalEntity (OpenSanctions publishes it),
        # irsCode as a US EIN on Organization. Scheme spellings are
        # bods-ftm's.
        ("cikCode", "US-SEC-CIK", "SEC Central Index Key"),
        ("irsCode", "US-EIN", "US Employer Identification Number"),
    ):
        values = props.get(key) or []
        if values:
            identifiers.append(
                {"id": values[0], "scheme": scheme, "schemeName": name}
            )
    return identifiers


#: The BODS ``addressType`` every FtM address is filed under (Phase 274).
#: An FtM ``address`` / ``addressEntity`` says nothing about what the address
#: is for — a sanctions-list or leak address is neither known to be a
#: company's registered office nor a person's home. ``alternative`` is the one
#: v0.4 code that claims neither ("neither a service nor a registered
#: address") and is valid on both record kinds: a person allows only
#: ``residence | service | alternative`` and an entity only
#: ``registered | business | alternative``. Until Phase 274 this was
#: ``registered`` for both, which is a schema error on every person with an
#: address (Igor Sechin on Rosneft Deutschland, 28 Sept 2026) and an
#: unsupported claim on every entity.
FTM_ADDRESS_TYPE = "alternative"


def _ftm_addresses(props: dict[str, Any]) -> list[dict[str, Any]]:
    raw = props.get("address") or props.get("addressEntity") or []
    result: list[dict[str, Any]] = []
    for entry in raw:
        if isinstance(entry, str):
            # No country available — omit country key.
            result.append({"type": FTM_ADDRESS_TYPE, "address": entry})
        elif isinstance(entry, dict):
            p = entry.get("properties") or {}
            parts = [
                *(p.get("street") or []),
                *(p.get("city") or []),
                *(p.get("region") or []),
                *(p.get("postalCode") or []),
                *(p.get("country") or []),
            ]
            joined = ", ".join([str(x) for x in parts if x])
            if joined:
                result.append(
                    _addr(FTM_ADDRESS_TYPE, joined, (p.get("country") or [""])[0])
                )
    return result


@content_addressed
def map_opensanctions(bundle: dict[str, Any]) -> BODSBundle:
    """Convenience wrapper: ``bundle`` is the adapter's fetch output."""
    entity = bundle.get("entity") or bundle
    return map_ftm(
        entity,
        source_id="opensanctions",
        source_url_builder=lambda _id: f"https://www.opensanctions.org/entities/{_id}/",
    )


@content_addressed
def map_openaleph(bundle: dict[str, Any]) -> BODSBundle:
    """Convenience wrapper: ``bundle`` is the adapter's fetch output."""
    entity = bundle.get("entity") or bundle
    return map_ftm(
        entity,
        source_id="openaleph",
        source_url_builder=lambda _id: f"https://darc.zone/entities/{_id}",
    )


@content_addressed
def map_everypolitician(bundle: dict[str, Any]) -> BODSBundle:
    """Convenience wrapper for EveryPolitician — same FtM shape as OpenSanctions.

    Politicians never carry ownership data, so the mapper simply emits
    a single ``personStatement``. ``positions held`` is intentionally
    *not* converted to BODS interests — those are PEP signals, surfaced
    separately by the risk engine.
    """
    entity = bundle.get("entity") or bundle
    return map_ftm(
        entity,
        source_id="everypolitician",
        source_url_builder=lambda _id: f"https://www.opensanctions.org/entities/{_id}/",
    )
