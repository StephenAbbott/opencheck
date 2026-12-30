"""UK Companies House (profile, officers, PSCs) → BODS.

Split out of ``mapper.py`` in Phase 246, unchanged; ``mapper.py``
re-exports every name defined here.
"""

from __future__ import annotations

from ... import instance as _instance

import hashlib
import re
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

import pycountry

from ...default_address import is_default_address as _is_default_address
from ...identifiers import ch_identification_is_uk, ch_psc_item_id, normalise_ch_company_number
from .. import ch_filings as _ch_filings
from .. import former_names as _former_names, identity_verification as _idv, liveness as _liveness
from ..annotations import annotate, commenting, identifying, pointer, transformation
from ..ch_constants import describe_company_type, describe_officer_role
from ..nationality import ch_nationalities
from ..officer_roles import mark_officer
from ..oor import mark_role
from ..psc_natures import describe_statement, describe_super_secure
from ..residence import residence_address, residence_note
from ..statements import (
    content_addressed,
    BODSBundle,
    SOURCE_NAMES,
    _addr,
    _birth_date_precision_note,
    _country_code,
    _parse_nature,
    _today,
    is_majority_stake,
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    set_beneficial_ownership,
)


@content_addressed
def map_companies_house(bundle: dict[str, Any]) -> BODSBundle:
    """Map a Companies House bundle to BODS.

    Two dispatch shapes:

    * ``{"company_number": ..., "profile": ..., "officers": ..., "pscs": ...,
         "related_companies": {...}}``
      — produced by ``_fetch_company_bundle``. Yields the company entity
      + a personStatement / entityStatement per active PSC, plus an
      ownership-or-control relationship per PSC. UK corporate PSC chains
      (up to ``max_depth`` hops, fetched recursively by the adapter) are
      emitted from ``related_companies``.
    * ``{"officer_id": ..., "appointments": {...}}`` — produced by
      ``_fetch_officer_bundle``. Yields the officer as a
      personStatement, plus a "boardMember" relationship for every
      appointment (both current and historical).
    """
    if "officer_id" in bundle:
        return _map_companies_house_officer(bundle)

    result = BODSBundle()
    # Track statement IDs emitted so far to avoid duplicates when a UK
    # corporate PSC appears both as a PSC reference and as a related company.
    seen_sids: set[str] = set()

    # One ``_ChCompany`` per company mapped, keyed on the normalised number the
    # adapter keys ``related_companies`` on, so the chain roll-up below can
    # follow a corporate PSC to the company it names.
    companies: dict[str, _ChCompany] = {}
    root = _emit_company_statements(bundle, result, seen_sids)
    companies[root.number] = root

    for sub_bundle in (bundle.get("related_companies") or {}).values():
        sub = _emit_company_statements(sub_bundle, result, seen_sids)
        companies.setdefault(sub.number, sub)

    _rollup_ch_chains(root, companies, result, seen_sids)
    _annotate_verified_people(result)

    return result


def _ch_company_active(profile: dict[str, Any]) -> bool:
    """Whether a verification due date still binds: the company is active.

    A dissolved company's officers are not resigned on the register and keep
    the due date they had, so an "overdue" there would be a stale fact. A
    missing status (an appointment row without one) is not evidence of an
    active company.
    """
    return str(profile.get("company_status") or "").strip().lower() == "active"


def _annotate_verified_people(result: BODSBundle) -> None:
    """Phase 203: annotate each person whose identity Companies House verified.

    Runs after every company in the bundle is mapped, and reads the
    per-role annotations the relationships already carry — so a person is
    marked verified from exactly the roles the output shows, and a director
    whose verification statement is in place on a parent's board but not yet on
    the subject's is still marked, although the subject's copy of the person
    statement was written first (Phase 193's first-writer-wins).
    """
    roles: dict[str, list[_idv.Verification]] = {}
    # The early-filing ticket (16 Dec 2026): roles whose statement is overdue,
    # read back the same way, so the person and the roles cannot disagree.
    overdue: dict[str, list[str]] = {}
    for stmt in result.statements:
        if stmt.get("recordType") != "relationship":
            continue
        party = (stmt.get("recordDetails") or {}).get("interestedParty")
        if not isinstance(party, str):
            continue
        for annotation in stmt.get("annotations") or []:
            verification = _idv.role_verification_from_annotation(annotation)
            if verification:
                roles.setdefault(party, []).append(verification)
            due_on = _idv.role_overdue_from_annotation(annotation)
            if due_on:
                overdue.setdefault(party, []).append(due_on)
    if not roles and not overdue:
        return
    for stmt in result.statements:
        if stmt.get("recordType") != "person":
            continue
        url = (stmt.get("source") or {}).get("url")
        found = roles.get(stmt.get("recordId"))
        if found:
            annotate(
                stmt,
                _idv.person_annotation(pointer("recordDetails"), found, url=url),
            )
        late = overdue.get(str(stmt.get("recordId") or ""))
        if late:
            annotate(
                stmt,
                _idv.overdue_person_annotation(
                    pointer("recordDetails"), late, url=url
                ),
            )


@dataclass
class _ChPscHop:
    """One PSC relationship a company bundle produced, as the roll-up sees it."""

    ip_sid: str
    ip_type: str  # "entity" | "person"
    uk_number: str | None  # the related company a corporate PSC names, if UK
    natures: list[str]
    ceased: bool
    relationship: dict[str, Any]


@dataclass
class _ChCompany:
    number: str
    entity: dict[str, Any]
    url: str
    hops: list[_ChPscHop] = field(default_factory=list)


def _rollup_ch_chains(
    root: _ChCompany,
    companies: dict[str, _ChCompany],
    result: BODSBundle,
    seen_sids: set[str],
) -> None:
    """Fix 2 (Phase 183): the primary-plus-components structure for UK chains.

    Where the subject's corporate PSC is itself a UK company whose PSCs the
    adapter fetched (``related_companies``), and an *individual* is reached
    through that chain, the BODS modelling guidance (*Representing beneficial
    ownership*) wants one **primary** relationship from the person to the
    subject — ``directOrIndirect: "indirect"``, ``beneficialOwnershipOrControl:
    true``, ``isComponent: false`` — whose ``componentRecords`` list the
    ``recordId`` of every intermediary entity and every hop relationship, all
    of which are marked ``isComponent: true`` and published before it.

    This is only assembled where the register's own regime says the person is
    a PSC of the subject: under the Companies Act 2006, Sch 1A paras 18–19, an
    interest is held indirectly only through a chain of entities in each of
    which the holder has a **majority stake** (``is_majority_stake``). The
    first hop — the RLE's own interest in the subject — can be any PSC nature;
    it is *that* interest the person holds indirectly, so the primary carries
    the first hop's interest types. A chain with a sub-majority upper hop
    (a person holding 30 % of the holding company) yields no primary: the hops
    stay as the register filed them, ``isComponent`` untouched. Ceased hops,
    super-secure PSCs and corporate PSCs registered outside the UK (or beyond
    the adapter's depth) end a chain without a primary.

    The primary is OpenCheck's assembly, not a Companies House filing:
    ``source.type`` is ``thirdParty``, ``source.assertedBy`` names OpenCheck,
    and a ``transformation`` annotation says which component records it was
    derived from. The hops keep their register-sourced flags.
    """
    root_sid = root.entity["recordId"]
    primaries: dict[str, dict[str, Any]] = {}  # person sid -> primary statement

    def walk(
        company: _ChCompany,
        depth: int,
        visited: frozenset[str],
        first_hop: _ChPscHop | None,
        entities: tuple[dict[str, Any], ...],
        rels: tuple[dict[str, Any], ...],
    ) -> None:
        for hop in company.hops:
            if hop.ceased:
                continue
            if depth > 0 and not is_majority_stake(hop.natures):
                continue
            head = first_hop or hop
            if hop.ip_type == "person":
                if depth == 0:
                    continue  # a direct PSC of the subject: nothing to roll up
                _add_primary(head, hop, entities, rels + (hop.relationship,))
                continue
            if hop.ip_type != "entity" or not hop.uk_number:
                continue
            nxt = companies.get(hop.uk_number)
            if nxt is None or nxt.number in visited or nxt.number == root.number:
                continue
            walk(
                nxt,
                depth + 1,
                visited | {nxt.number},
                head,
                entities + (nxt.entity,),
                rels + (hop.relationship,),
            )

    def _add_primary(
        first_hop: _ChPscHop,
        person_hop: _ChPscHop,
        entities: tuple[dict[str, Any], ...],
        rels: tuple[dict[str, Any], ...],
    ) -> None:
        for stmt in entities + rels:
            stmt["recordDetails"]["isComponent"] = True
        components = [s["recordId"] for s in entities] + [r["recordId"] for r in rels]
        person_sid = person_hop.ip_sid
        existing = primaries.get(person_sid)
        if existing is not None:
            # A second chain to the same person: one primary, the union of
            # the component records, in first-seen order.
            have = existing["recordDetails"]["componentRecords"]
            have.extend(c for c in components if c not in have)
            return

        first_interests = first_hop.relationship["recordDetails"].get("interests") or []
        interests: list[dict[str, Any]] = []
        seen_types: set[str] = set()
        for interest in first_interests:
            itype = interest.get("type") or "unknownInterest"
            if itype in seen_types:
                continue
            seen_types.add(itype)
            interests.append(
                {
                    "type": itype,
                    "directOrIndirect": "indirect",
                    "beneficialOwnershipOrControl": True,
                    # Names one chain; a second chain to the same person only
                    # extends componentRecords, which is the complete list.
                    "details": (
                        "Held indirectly along the chain "
                        + " → ".join(e["recordDetails"].get("name", "?") for e in entities)
                        + "; every intermediary entity and hop is listed in "
                        "componentRecords. The share band is the intermediary's "
                        "and is not restated here."
                    ),
                }
            )
        if not interests:
            interests = [
                {
                    "type": "unknownInterest",
                    "directOrIndirect": "indirect",
                    "beneficialOwnershipOrControl": True,
                }
            ]

        dates = [r.get("statementDate") for r in rels if r.get("statementDate")]
        primary = make_relationship_statement(
            source_id="companies_house",
            local_id=f"{root.number}:{person_sid}:indirect",
            subject_statement_id=root_sid,
            interested_party_statement_id=person_sid,
            interested_party_type="person",
            interests=interests,
            source_url=root.url,
            statement_date=max(dates) if dates else None,
            component_records=components,
        )
        # OpenCheck's assembly, not a Companies House filing.
        primary["source"]["type"] = ["thirdParty"]
        primary["source"]["assertedBy"] = [
            _instance.party()
        ]
        annotate(
            primary,
            transformation(
                pointer("recordDetails", "componentRecords"),
                (
                    "Assembled by OpenCheck from the Companies House PSC filings "
                    "listed in componentRecords: the person is a registered PSC "
                    "of the last intermediary, and holds — or controls a trust "
                    "or firm that holds — a majority stake (Companies Act 2006, "
                    "Sch 1A para 18) in every entity above the subject, so under "
                    "the PSC regime the intermediary's interest in the subject "
                    "is held indirectly by the person. No single filing states "
                    "this relationship."
                ),
                creation_date=_today(),
            ),
        )
        primaries[person_sid] = primary

    walk(root, 0, frozenset({root.number}), None, (), ())

    for primary in primaries.values():
        if primary["recordId"] not in seen_sids:
            result.statements.append(primary)
            seen_sids.add(primary["recordId"])


def _ch_officer_id(officer: dict[str, Any]) -> str | None:
    """Companies House's own officer id, from ``links.officer.appointments``.

    The path has the form ``/officers/{id}/appointments``, and that id is the
    register's **own grouping of one person's appointments** — its view of who
    is the same human, based on the name, date of birth and address it holds.
    It is the only source-provided key a natural person has here, and it is
    not an identity guarantee: Companies House itself sometimes holds two ids
    for one person. Everything downstream treats it as the register's grouping
    rather than as an assertion of identity.
    """
    links_path: str = (
        (officer.get("links") or {})
        .get("officer", {})
        .get("appointments", "")
    )
    parts = [p for p in links_path.split("/") if p]
    if "officers" in parts:
        idx = parts.index("officers")
        if idx + 1 < len(parts):
            return parts[idx + 1] or None
    return None


def _ch_officer_local_id(company_number: str, officer: dict[str, Any]) -> str:
    """A stable local_id for one officer *appointment* — a person at a company.

    This keys the relationship statement, which is company-scoped by nature:
    the same director on two boards holds two appointments. The person's own
    key is :func:`_ch_officer_person_local_id`, which is not company-scoped.

    Falls back to a SHA-256 digest of ``{company_number}|{name}|{appointed_on}``
    when the links block is absent, so ids stay stable either way.
    """
    officer_id = _ch_officer_id(officer)
    if officer_id:
        return f"{company_number}:director:{officer_id}"
    # Fallback: hash of stable fields
    name = officer.get("name") or ""
    appointed_on = officer.get("appointed_on") or ""
    digest = hashlib.sha256(
        f"{company_number}|{name}|{appointed_on}".encode("utf-8")
    ).hexdigest()[:16]
    return f"{company_number}:director:{digest}"


def _ch_officer_person_local_id(company_number: str, officer: dict[str, Any]) -> str:
    """The key for the *person*: the register's officer id, with no company in it.

    Phase 193. Before this, a person was keyed on ``{company}:director:{id}``,
    so one director sitting on a subject's board and its parent's board became
    two person statements — and the FullCheck canvas drew two nodes for one
    human. Measured on Lloyds Bank PLC and Lloyds Banking Group plc: 13
    directors serve both boards, and Companies House gives 12 of the 13 the
    same officer id. Keying the person on that id alone collapses them without
    any name matching.

    It is deliberately the same key ``_map_companies_house_officer`` already
    uses (``officer:{id}``), so a person reached through a company lookup and
    the same person reached through an officer lookup are one statement.

    Without a links block there is nothing to group on, so the fallback stays
    company-scoped: two records of the same human stay two people rather than
    being merged on a name, which is the merge ``reconcile.ts`` refuses to
    make for the same reason.
    """
    officer_id = _ch_officer_id(officer)
    if officer_id:
        return f"officer:{officer_id}"
    return _ch_officer_local_id(company_number, officer)


#: The scheme the PSC item id is published under — in an ``identifying``
#: annotation, never ``recordDetails.identifiers`` (Phase 255: BODS keeps a
#: person's identifiers for identity documents; a corporate PSC's asserted
#: identifier stays its registration number).
PSC_ITEM_SCHEME = "GB-COH-PSC"
PSC_ITEM_SCHEME_NAME = "Companies House PSC item id"
_CH_PUBLIC = "https://find-and-update.company-information.service.gov.uk"


def _ch_psc_local_id(company_number: str, psc: dict[str, Any], kind: str) -> str:
    """The key for a PSC party — ``{company}:{kind}:{item id}`` on the item's
    own id (``identifiers.ch_psc_item_id``, the tail of ``links.self``), else
    the pre-fix ``{company}:{kind}:{etag}`` for a record without a self link.

    Until the pKYC stage E prerequisite the key was the item's **etag**, which
    Companies House reissues whenever the item is edited: a share band moving
    on the same PSC gave the party a new ``recordId``, so the graph drew a
    second node and a statement-level diff read one ended + one added where
    the register recorded one change. The item id is the register's address
    for the item and survives edits. ``psc_stream.psc_id_of`` reads the same
    field from a stream event, so the watchlist's PSC trigger and the mapped
    statement name an item by one key (`tests/test_ch_psc_item_id.py` pins
    the two together).

    The company number stays in the key: an item id addresses a filing at
    one company, and the same person named at two companies is two items —
    as the register has it. Grouping across companies is the officer id's
    job (Phase 193), not this one's.
    """
    item_id = ch_psc_item_id(psc)
    if item_id:
        return f"{company_number}:{kind}:{item_id}"
    etag = psc.get("etag") or psc.get("name", "")
    return f"{company_number}:{kind}:{etag}"


def _ch_psc_item_identifier(psc: dict[str, Any]) -> list[dict[str, str]]:
    """The PSC item id in the ``{id, scheme, schemeName, uri}`` shape
    ``make_person_statement`` turns into an ``identifying`` annotation
    (``annotations.person_identifier_note``), so the exports and
    BackgroundCheck group on ``GB-COH-PSC:<id>`` as they do on an officer id.
    Empty for a record without a self link."""
    item_id = ch_psc_item_id(psc)
    if not item_id:
        return []
    self_link = str((psc.get("links") or {}).get("self") or "")
    return [
        {
            "id": item_id,
            "scheme": PSC_ITEM_SCHEME,
            "schemeName": PSC_ITEM_SCHEME_NAME,
            "uri": f"{_CH_PUBLIC}{self_link}",
        }
    ]


def _ch_psc_item_note(psc: dict[str, Any]) -> dict[str, Any] | None:
    """The same id on a corporate PSC's entity statement, as an ``identifying``
    annotation in words: an entity's ``identifiers`` are asserted, and the item
    id is the register's key for the filing, not for the company."""
    ident = _ch_psc_item_identifier(psc)
    if not ident:
        return None
    note = identifying(
        pointer("recordDetails"),
        (
            f"Companies House PSC item id {ident[0]['id']} (scheme {PSC_ITEM_SCHEME}): "
            "the register's own key for this PSC filing, which this statement is "
            "keyed on. It addresses the filing at the company, not the company "
            "itself — the registration number above is the company's identifier."
        ),
    )
    note["url"] = ident[0]["uri"]
    return note


def _ch_officer_grouping_note(officer_id: str | None) -> dict[str, Any] | None:
    """Publish the officer id the person was grouped on, as an annotation.

    Not as ``recordDetails.identifiers``: BODS reserves that array for
    identity documents and lib-cove-bods enforces it — a person identifier's
    scheme must read ``<ISO 3166-1 alpha-3>-{PASSPORT|TAXID|IDCARD}``. A
    register's internal key for a person is none of those, so putting it there
    produces a conformant-looking file that fails the standard's own checks.
    (``GB-COH-OFFICER``, which the officer-appointments path published until
    Phase 193, failed three of them; nothing validated that path, so it went
    unseen.)

    The ``identifying`` motivation is the construct that fits: it states what
    the grouping was made on, in words that stop short of asserting identity —
    which is exactly as far as the register itself goes. The id is also in the
    statement's ``source.url``, so a consumer can regroup or reject it.
    """
    if not officer_id:
        return None
    return identifying(
        pointer("recordDetails"),
        (
            f"Grouped on Companies House officer id {officer_id}: the register's "
            "own grouping of one person's appointments, published so this "
            "statement can be regrouped or rejected. Companies House derives it "
            "from the name, date of birth and address it holds, and it is not "
            "an assertion of identity — the register sometimes holds two ids "
            "for one person."
        ),
    )


def _ch_officer_url(officer_id: str | None, company_url: str) -> str:
    """Where a reader verifies the person: their own appointments page when the
    register gives one, the company otherwise."""
    if not officer_id:
        return company_url
    return (
        "https://find-and-update.company-information.service.gov.uk/officers/"
        f"{officer_id}/appointments"
    )


# Officer roles that constitute a senior managing official, mapped from the
# official CH officer_role enumeration (constants.yml). Excludes purely
# administrative or non-managing roles — secretaries, limited partners,
# supervisory-organ members, and persons merely authorised to accept/represent.
_MANAGING_OFFICIAL_ROLES = frozenset({
    "director",
    "corporate-director",
    "nominee-director",
    "corporate-nominee-director",
    "managing-officer",
    "corporate-managing-officer",
    "member-of-a-management-organ",
    "corporate-member-of-a-management-organ",
    "member-of-an-administrative-organ",
    "corporate-member-of-an-administrative-organ",
    "manager-of-an-eeig",
    "corporate-manager-of-an-eeig",
    "cic-manager",
    "llp-member",
    "corporate-llp-member",
    "llp-designated-member",
    "corporate-llp-designated-member",
    "general-partner-in-a-limited-partnership",
    "corporate-general-partner-in-a-limited-partnership",
    "judicial-factor",
    "receiver-and-manager",
})


#: Companies House company type (``profile.type``) → ISO 20275 ELF code, for
#: the types ISO 5009 lists roles under. Other types (unlimited, overseas,
#: charitable incorporated organisations, Scottish partnerships …) have no
#: ISO 5009 rows and get no role code.
CH_TYPE_ELF: dict[str, str] = {
    "ltd": "H0PO",
    "plc": "B6ES",
    "private-limited-guarant-nsc": "G12F",
    "private-limited-guarant-nsc-limited-exemption": "G12F",
    "llp": "Z0EY",
    "limited-partnership": "ID30",
}

#: (ELF, Companies House ``officer_role`` or ``psc``) → ISO 5009 code
#: (GLEIF list 1.0.0). A corporate or nominee director is a director in law
#: (Companies Act 2006 s.250), so it takes the Director code. Checked against
#: the vendored list by ``tests/test_oor_codes.py``.
CH_OOR: dict[tuple[str, str], str] = {
    ("H0PO", "director"): "UDU176",
    ("H0PO", "corporate-director"): "UDU176",
    ("H0PO", "nominee-director"): "UDU176",
    ("H0PO", "corporate-nominee-director"): "UDU176",
    ("H0PO", "psc"): "DIUHJM",
    ("B6ES", "director"): "VXSNEB",
    ("B6ES", "corporate-director"): "VXSNEB",
    ("B6ES", "nominee-director"): "VXSNEB",
    ("B6ES", "corporate-nominee-director"): "VXSNEB",
    ("B6ES", "psc"): "F7OSXY",
    ("G12F", "director"): "JKPKHT",
    ("G12F", "corporate-director"): "JKPKHT",
    ("G12F", "nominee-director"): "JKPKHT",
    ("G12F", "corporate-nominee-director"): "JKPKHT",
    ("G12F", "psc"): "IVYF9L",
    ("Z0EY", "llp-member"): "L02DFG",
    ("Z0EY", "corporate-llp-member"): "L02DFG",
    ("Z0EY", "llp-designated-member"): "FKY9GU",
    ("Z0EY", "corporate-llp-designated-member"): "FKY9GU",
    ("ID30", "general-partner-in-a-limited-partnership"): "WKICVF",
    ("ID30", "corporate-general-partner-in-a-limited-partnership"): "WKICVF",
}


def ch_company_elf(profile: dict[str, Any]) -> str | None:
    """The ELF code of a Companies House company, from its type, or None."""
    return CH_TYPE_ELF.get(str(profile.get("type") or profile.get("company_type") or "").strip().lower())


def _ch_director_statements(
    company_number: str,
    officers_payload: dict[str, Any],
    entity_sid: str,
    company_url: str,
    seen_sids: set[str],
    elf: str | None = None,
    company_active: bool = True,
) -> list[dict[str, Any]]:
    """Emit person + relationship statements for active managing-official officers.

    Includes active officers whose ``officer_role`` is a senior managing official
    per the official CH enumeration (``_MANAGING_OFFICIAL_ROLES``, from
    constants.yml) — directors, managing officers, LLP (designated) members,
    general partners, management/administrative-organ members, etc. Resigned
    officers and non-managing roles (secretary, limited partner, …) are skipped.
    Each becomes:

    * A ``personStatement`` (``knownPerson``) with name, DOB, nationality,
      service address and — where the register gives one — its own officer id
      as a published identifier. The person is keyed on that id alone, so one
      director on several boards is one statement with several relationships
      (see :func:`_ch_officer_person_local_id`).
    * A ``relationship`` statement with:
      - ``type: seniorManagingOfficial``
      - ``beneficialOwnershipOrControl: false``
      - ``startDate`` = ``appointed_on`` (when present)

    Already-seen ``statementId``\\s are skipped so duplicates are suppressed
    when the same director appears across the root + related-company passes.

    A ``corporate-*`` role (a corporate director, LLP member, general partner
    …) is a company, not a person, and becomes an ``entityStatement``
    (Phase 293, :func:`_ch_corporate_officer_statements`).
    """
    stmts: list[dict[str, Any]] = []
    items = officers_payload.get("items") or []

    for officer in items:
        # Only active directors — skip resignations and non-director roles.
        if officer.get("resigned_on"):
            continue
        role = (officer.get("officer_role") or "").lower()
        if role not in _MANAGING_OFFICIAL_ROLES:
            continue
        role_label = describe_officer_role(role) or "Managing official"
        if role.startswith("corporate-"):
            # Phase 293: a corporate director, LLP member or general partner
            # is a company, and is published as one — see
            # :func:`_ch_corporate_officer_statements`.
            stmts.extend(
                _ch_corporate_officer_statements(
                    company_number, officer, entity_sid, company_url, seen_sids, role_label,
                    elf=elf, role=role,
                )
            )
            continue

        name: str = officer.get("name") or "Unknown director"

        # Date of birth: CH returns {"year": int, "month": int} or {"year": int}.
        dob = officer.get("date_of_birth")
        birth_date: str | None = None
        if isinstance(dob, dict) and "year" in dob:
            if "month" in dob:
                birth_date = f"{dob['year']:04d}-{dob['month']:02d}"
            else:
                birth_date = f"{dob['year']:04d}"

        nationalities = ch_nationalities(officer.get("nationality"))

        # Service address — same structure as individual PSC address.
        address_block = officer.get("address") or {}
        addresses: list[dict[str, str]] = []
        if address_block:
            addr_parts = [
                address_block.get("premises"),
                address_block.get("address_line_1"),
                address_block.get("address_line_2"),
                address_block.get("locality"),
                address_block.get("region"),
                address_block.get("postal_code"),
                address_block.get("country"),
            ]
            joined = ", ".join([p for p in addr_parts if p])
            if joined:
                addresses.append(
                    _addr("service", joined, address_block.get("country", ""))
                )
        residence_annotation = _ch_add_residence(
            addresses, officer.get("country_of_residence")
        )

        local_id = _ch_officer_local_id(company_number, officer)
        officer_id = _ch_officer_id(officer)
        person = make_person_statement(
            source_id="companies_house",
            local_id=_ch_officer_person_local_id(company_number, officer),
            full_name=name,
            person_type="knownPerson",
            nationalities=nationalities,
            birth_date=birth_date,
            addresses=addresses,
            source_url=_ch_officer_url(officer_id, company_url),
        )
        annotate(
            person,
            _birth_date_precision_note(birth_date),
            _ch_officer_grouping_note(officer_id),
            residence_annotation,
        )
        person_sid = person["recordId"]
        # First writer wins, and the subject is always mapped first
        # (``map_companies_house`` emits the root bundle before any related
        # company), so where two boards file different details for one person
        # — a different service address, a nationality spelt differently — the
        # subject's own filing is the one published. A parent's copy fills in
        # only for a director the subject does not name.
        if person_sid not in seen_sids:
            stmts.append(person)
            seen_sids.add(person_sid)

        appointed_on = officer.get("appointed_on")
        details = role_label + (f", from {appointed_on}" if appointed_on else "")
        # No beneficialOwnershipOrControl key: the officers register is not
        # a BO declaration, so the flag stays unset ("not stated") —
        # bo_regimes: companies_house/officer_director -> omit
        # (decision 2026-08-28; was an over-claiming explicit False).
        interest: dict[str, Any] = {
            "type": "seniorManagingOfficial",
            "directOrIndirect": "direct",
            "details": details,
        }
        if appointed_on:
            interest["startDate"] = appointed_on
        mark_role(interest, CH_OOR, elf, role)

        rel = make_relationship_statement(
            source_id="companies_house",
            local_id=f"{local_id}:rel",
            subject_statement_id=entity_sid,
            interested_party_statement_id=person_sid,
            interested_party_type="person",
            interests=[interest],
            source_url=company_url,
            # appointed_on is when the appointment BEGAN — already carried as
            # interest.startDate above. It is neither when the register
            # declared it (Companies House publishes no per-officer
            # notification date) nor when OpenCheck published, so it belongs in
            # neither statementDate nor publicationDate. Emitting it as a
            # publication date meant a director appointed in 1998 produced a
            # statement OpenCheck "published" in 1998. statementDate falls back
            # to the retrieval date; publicationDate is today.
        )
        # Phase 203: the register's "Verified" label is per role, so the
        # verification statement is recorded on the appointment. The person is
        # annotated from these in ``_annotate_verified_people``.
        verification = _idv.read_verification(officer)
        if verification:
            annotate(
                rel,
                _idv.role_annotation(
                    pointer("recordDetails", "interestedParty"),
                    verification,
                    url=_ch_officer_url(officer_id, company_url),
                ),
            )
        elif company_active:
            due_on = _idv.read_overdue(officer)
            if due_on:
                annotate(
                    rel,
                    _idv.overdue_role_annotation(
                        pointer("recordDetails", "interestedParty"),
                        due_on,
                        url=_ch_officer_url(officer_id, company_url),
                    ),
                )

        rel_sid = rel["recordId"]
        if rel_sid not in seen_sids:
            stmts.append(rel)
            seen_sids.add(rel_sid)

    return stmts


# --- Corporate officers (Phase 293) ----------------------------------------
#
# METASTAR INVEST LLP (OC346224), an Azerbaijani Laundromat vehicle, has two
# designated members, ADVANCE DEVELOPMENTS LIMITED and CORPORATE SOLUTIONS
# LIMITED — Belize IBCs. Until Phase 293 both were mapped as people, so they
# were screened as people, the knowability chain stopped at GB, the graph read
# "1 company, 2 people", and every export carried a company as a Person.
# Laundromat LLPs and SLPs are run through corporate members almost without
# exception, so that was the shape of the whole dataset.
#
# The officers register files a corporate officer's ``identification`` block
# as ``identification_type`` (``uk-limited-company``, ``eea``, ``non-eea``,
# ``other-corporate-body-or-firm``, …), ``legal_authority``, ``legal_form``,
# ``place_registered`` and ``registration_number`` — and, unlike a corporate
# PSC, **no** ``country_registered``. The country is read from the free text,
# in this order (Stephen, 6 Oct 2026): the law it is governed by, then the
# place it is registered, then the service address. Only a country read from
# the registration fields keys a ``REG-<country>`` identifier; an address says
# where the company receives post, not which register holds the number.

#: Free-text names the officers register uses for a country that pycountry's
#: names do not cover. Matched as whole words; the longest match wins, which is
#: what keeps "New South Wales" and "New Jersey" from reading as Wales/Jersey.
_COUNTRY_TEXT_ALIASES: dict[str, str] = {
    "united kingdom": "GB",
    "great britain": "GB",
    "england": "GB",
    "england and wales": "GB",
    "scotland": "GB",
    "wales": "GB",
    "northern ireland": "GB",
    "new south wales": "AU",
    "new jersey": "US",
    "british virgin islands": "VG",
    "bvi": "VG",
    "nevis": "KN",
    "st kitts": "KN",
    "st. kitts": "KN",
    "st vincent": "VC",
    "st. vincent": "VC",
    "st lucia": "LC",
    "st. lucia": "LC",
    "usa": "US",
    "uae": "AE",
    "hong kong": "HK",
    "macau": "MO",
    "taiwan": "TW",
    "russia": "RU",
    "south korea": "KR",
    "czech republic": "CZ",
    "turkey": "TR",
    "moldova": "MD",
    "iran": "IR",
    "syria": "SY",
    "laos": "LA",
    "vietnam": "VN",
    "bolivia": "BO",
    "venezuela": "VE",
    "tanzania": "TZ",
}


@lru_cache(maxsize=1)
def _country_text_index() -> tuple[tuple[str, str], ...]:
    """(lower-case name, alpha-2) pairs for every name pycountry knows plus
    the aliases, longest first — so a scan takes the longest match."""
    pairs: dict[str, str] = {}
    for c in pycountry.countries:
        for attr in ("name", "official_name", "common_name"):
            value = getattr(c, attr, None)
            if value:
                pairs.setdefault(value.lower(), c.alpha_2)
    pairs.update(_COUNTRY_TEXT_ALIASES)
    return tuple(sorted(pairs.items(), key=lambda kv: -len(kv[0])))


def _country_in_text(text: str | None) -> str:
    """The ISO 3166-1 alpha-2 country a free-text registration field names, or
    ``""``. ``INTERNATIONAL BUSINESS COMPANIES ACT 1990, BELIZE`` → ``BZ``,
    ``REG INTL BUS COMP BELIZE`` → ``BZ``, ``COMMONWEALTH OF DOMINICA`` →
    ``DM``; ``REGISTRAR OF INTERNATIONAL BUSINESS COMPANIES`` (no country) →
    ``""``. Whole words only, longest name first, and two names that resolve
    to different countries are ambiguous and read as none."""
    if not text or not str(text).strip():
        return ""
    raw = str(text).strip()
    whole = _country_code(raw)
    if whole:
        return whole
    lowered = re.sub(r"\s+", " ", raw.lower())
    found: list[tuple[int, int, str]] = []
    for name, code in _country_text_index():
        for m in re.finditer(r"(?<![a-z])" + re.escape(name) + r"(?![a-z])", lowered):
            span = (m.start(), m.end())
            # A shorter name inside a longer match already taken ("wales" in
            # "new south wales") is part of that name, not a second country.
            if any(s <= span[0] and span[1] <= e for s, e, _ in found):
                continue
            found.append((span[0], span[1], code))
    codes = {code for _s, _e, code in found}
    return codes.pop() if len(codes) == 1 else ""


def _country_name(code: str) -> str:
    country = pycountry.countries.get(alpha_2=code)
    return getattr(country, "name", None) or code


def _corporate_officer_registration_number(value: Any) -> str | None:
    """The filed number with display grouping removed (``36,265`` → ``36265``);
    leading zeros are part of the number (``096479``) and stay."""
    text = str(value or "").strip()
    if not text:
        return None
    if re.fullmatch(r"\d{1,3}(,\d{3})+", text):
        text = text.replace(",", "")
    return text


def _ch_corporate_officer_entity(
    company_number: str, officer: dict[str, Any], company_url: str
) -> dict[str, Any]:
    """Map one corporate officer to a BODS ``entityStatement``.

    * **UK company** (``identification_type`` ``uk-limited-company``, or the
      registration text names the UK register): jurisdiction GB and a
      ``GB-COH`` identifier with the canonical eight-character number, keyed
      on that number — the same ``statementId`` the related-company pass and a
      corporate PSC produce for it, and an identifier the FullCheck frontier
      can hop on (Phase 182).
    * **Elsewhere**: the country from ``legal_authority`` then
      ``place_registered`` keys ``REG-<country>``; with neither naming one,
      the service address gives the jurisdiction only and the number is
      published under ``REG``. Keyed on the register's officer id, so one
      corporate member of ten LLPs is one entity with ten appointments.

    Either way an inferred jurisdiction carries a ``commenting`` annotation
    quoting what the register filed, because the register files no country.
    """
    ident = officer.get("identification") or {}
    name = (officer.get("name") or "").strip() or "Unknown corporate officer"
    ident_type = str(ident.get("identification_type") or "").strip().lower()
    reg_number = _corporate_officer_registration_number(ident.get("registration_number"))
    place = str(ident.get("place_registered") or "").strip()
    authority = str(ident.get("legal_authority") or "").strip()
    legal_form = str(ident.get("legal_form") or "").strip()

    address_block = officer.get("address") or {}
    addresses: list[dict[str, Any]] = []
    address_country_text = str(address_block.get("country") or "").strip()
    if address_block:
        parts = [
            address_block.get("premises"),
            address_block.get("address_line_1"),
            address_block.get("address_line_2"),
            address_block.get("locality"),
            address_block.get("region"),
            address_block.get("postal_code"),
            address_block.get("country"),
        ]
        joined = ", ".join([p for p in parts if p])
        if joined:
            # BODS allows registered, business or alternative for an entity;
            # the register calls this a correspondence address, which is none
            # of its registered office, so it is published as "alternative".
            addresses.append(_addr("alternative", joined, address_country_text))

    uk_number = (
        normalise_ch_company_number(reg_number)
        if reg_number
        and (ident_type == "uk-limited-company" or ch_identification_is_uk(ident))
        else None
    )
    identifiers: list[dict[str, str]] = []
    jurisdiction: tuple[str, str | None] | None = None
    note: str | None = None
    if uk_number:
        identifiers.append(
            {"id": uk_number, "scheme": "GB-COH", "schemeName": "UK Companies House"}
        )
        jurisdiction = ("United Kingdom", "GB")
        local_id = uk_number
    else:
        code, field_name, field_text = "", "", ""
        for key, text in (("legal authority", authority), ("place registered", place)):
            code = _country_in_text(text)
            if code:
                field_name, field_text = key, text
                break
        if code:
            jurisdiction = (_country_name(code), code)
            note = (
                "Companies House files no country for this corporate officer; "
                f"the jurisdiction is read from its {field_name}, '{field_text}'."
            )
            if reg_number:
                identifiers.append({
                    "id": reg_number,
                    "scheme": f"REG-{code}",
                    "schemeName": place or f"{_country_name(code)} company register",
                })
        else:
            addr_code = _country_code(address_country_text) if address_country_text else ""
            if addr_code:
                jurisdiction = (_country_name(addr_code), addr_code)
                note = (
                    "Companies House files no country for this corporate officer and "
                    "its registration details name none; the jurisdiction is inferred "
                    f"from its service address ('{address_country_text}'), which says "
                    "where it receives post, not which register holds it."
                )
            if reg_number:
                identifiers.append({
                    "id": reg_number,
                    "scheme": "REG",
                    "schemeName": place or "Company register",
                })
        local_id = _ch_officer_person_local_id(company_number, officer)

    details = [
        f"Legal form: {legal_form}" if legal_form else "",
        f"Governed by: {authority}" if authority else "",
    ]
    entity = make_entity_statement(
        source_id="companies_house",
        local_id=local_id,
        name=name,
        jurisdiction=jurisdiction,
        identifiers=identifiers,
        addresses=addresses,
        entity_details="; ".join(d for d in details if d) or None,
        source_url=_ch_officer_url(_ch_officer_id(officer), company_url),
    )
    if note:
        annotate(entity, commenting(pointer("recordDetails", "jurisdiction"), note))
    return entity


def _ch_corporate_officer_statements(
    company_number: str,
    officer: dict[str, Any],
    entity_sid: str,
    company_url: str,
    seen_sids: set[str],
    role_label: str,
    *,
    elf: str | None = None,
    role: str | None = None,
) -> list[dict[str, Any]]:
    """The entity and appointment statements for one corporate officer.

    The relationship is the natural-person one with an entity interested
    party: ``seniorManagingOfficial`` with the role detail and ``startDate``,
    no ``beneficialOwnershipOrControl`` (the officers register is not a BO
    declaration). Identity verification (Phase 203) is a natural person's,
    so it is not read here; neither is the officer-id grouping annotation,
    which is worded for people.
    """
    out: list[dict[str, Any]] = []
    entity = _ch_corporate_officer_entity(company_number, officer, company_url)
    party_sid = entity["recordId"]
    if party_sid not in seen_sids:
        out.append(entity)
        seen_sids.add(party_sid)

    appointed_on = officer.get("appointed_on")
    interest: dict[str, Any] = {
        "type": "seniorManagingOfficial",
        "directOrIndirect": "direct",
        "details": role_label + (f", from {appointed_on}" if appointed_on else ""),
    }
    if appointed_on:
        interest["startDate"] = appointed_on
    mark_role(interest, CH_OOR, elf, role)
    rel = make_relationship_statement(
        source_id="companies_house",
        local_id=f"{_ch_officer_local_id(company_number, officer)}:rel",
        subject_statement_id=entity_sid,
        interested_party_statement_id=party_sid,
        interested_party_type="entity",
        interests=[interest],
        source_url=company_url,
    )
    if rel["recordId"] not in seen_sids:
        out.append(rel)
        seen_sids.add(rel["recordId"])
    return out


# CH PSC statement code → BODS unspecifiedReason. Only codes that represent
# *missing* beneficial ownership information are mapped; "positive" update-period
# declarations (e.g. all-beneficial-owners-identified, no-change-…) are absent
# and produce no statement. See data-standard issue #389.
_PSC_STATEMENT_NO_BO = "noBeneficialOwners"
_PSC_STATEMENT_REASON: dict[str, str] = {
    # "There is no beneficial owner" — no party, no interest.
    "no-individual-or-entity-with-signficant-control": _PSC_STATEMENT_NO_BO,
    "no-individual-or-entity-with-signficant-control-partnership": _PSC_STATEMENT_NO_BO,
    "no-beneficial-owner-identified": _PSC_STATEMENT_NO_BO,
    # "A PSC exists but the company cannot identify/confirm them."
    "psc-exists-but-not-identified": "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    "psc-exists-but-not-identified-partnership": "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    "psc-details-not-confirmed": "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    "psc-details-not-confirmed-partnership": "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    "steps-to-find-psc-not-yet-completed": "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    "steps-to-find-psc-not-yet-completed-partnership": "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    "awaiting-confirmation-from-psc": "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    "at-least-one-beneficial-owner-unidentified": "subjectUnableToConfirmOrIdentifyBeneficialOwner",
    # "A PSC was contacted/required to disclose but the information wasn't provided."
    "psc-contacted-but-no-response": "interestedPartyHasNotProvidedInformation",
    "psc-contacted-but-no-response-partnership": "interestedPartyHasNotProvidedInformation",
    "psc-has-failed-to-confirm-changed-details": "interestedPartyHasNotProvidedInformation",
    "psc-has-failed-to-confirm-changed-details-partnership": "interestedPartyHasNotProvidedInformation",
    "restrictions-notice-issued-to-psc": "interestedPartyHasNotProvidedInformation",
    "restrictions-notice-issued-to-psc-partnership": "interestedPartyHasNotProvidedInformation",
    "information-not-provided-for-at-least-one-beneficial-owner": "interestedPartyHasNotProvidedInformation",
    "at-least-one-beneficial-owner-unidentified-and-information-not-provided-for-at-least-one-beneficial-owner": "interestedPartyHasNotProvidedInformation",
}


def _ch_psc_statement_statements(
    number: str,
    statements: list[dict[str, Any]],
    entity_sid: str,
    company_url: str,
) -> list[dict[str, Any]]:
    """Map CH PSC *statements* to BODS ownership-or-control statements with an
    unspecified ``interestedParty`` (BODS missing-information modelling, #389).

    "No beneficial owner" cases carry **no** interest (there is no owner, so no
    phantom party is invented); "exists but unidentified/undisclosed" cases carry
    a single ``unknownInterest`` (an owner exists, identity unknown). The CH
    statement code becomes the ``reason`` and its official text the ``description``.
    """
    out: list[dict[str, Any]] = []
    for item in statements:
        code = (item.get("statement") or "").strip()
        reason = _PSC_STATEMENT_REASON.get(code.lower())
        if not reason:
            continue  # positive / update-period declaration → no missing info
        description = describe_statement(code) or code
        linked = item.get("linked_psc_name")
        if linked and "{linked_psc_name}" in description:
            description = description.replace("{linked_psc_name}", linked)

        ceased_on = item.get("ceased_on")
        interests: list[dict[str, Any]] = []
        if reason != _PSC_STATEMENT_NO_BO:
            # Deliberately NOT routed through the regimes registry: PSC
            # statements are per-code decisions (bo_regimes:
            # companies_house/psc_statement -> per_statement_code) — this
            # branch IS the policy: any statement short of "no BO exists"
            # asserts that a beneficial owner exists but is not identified.
            interests = [{
                "type": "unknownInterest",
                "directOrIndirect": "unknown",
                "beneficialOwnershipOrControl": True,
            }]
        if ceased_on:
            for interest in interests:
                interest["endDate"] = ceased_on

        out.append(
            make_relationship_statement(
                source_id="companies_house",
                local_id=f"{number}:psc-statement:{code}:{item.get('etag', '0')}",
                subject_statement_id=entity_sid,
                interested_party_unspecified={"reason": reason, "description": description},
                interests=interests,
                source_url=company_url,
                # When the register was told, not when we published. A closed
                # record is declared at cessation, so ceased_on wins.
                statement_date=(ceased_on or item.get("notified_on") or None),
                record_status="closed" if ceased_on else "new",
            )
        )
    return out


def _emit_company_statements(
    bundle: dict[str, Any],
    result: BODSBundle,
    seen_sids: set[str],
) -> _ChCompany:
    """Emit entity + PSC + director statements for one company bundle into *result*.

    *seen_sids* is updated in place; statements whose ``statementId`` is
    already present are silently skipped so the same entity/relationship is
    never duplicated across the root + related-company passes. Returns the
    company and its PSC hops for ``_rollup_ch_chains``.
    """
    number = str(bundle.get("company_number", ""))
    profile = bundle.get("profile") or {}
    pscs = (bundle.get("pscs") or {}).get("items") or []
    officers_payload = bundle.get("officers") or {}

    company_url = (
        f"https://find-and-update.company-information.service.gov.uk/company/{number}"
    )
    company_name = profile.get("company_name", f"Company {number}")
    company_elf = ch_company_elf(profile)

    # Previous names the company traded under → BODS alternateNames.
    # Companies House publishes these in ``profile.previous_company_names``
    # as ``[{"name": ..., "effective_from": ..., "ceased_on": ...}, ...]``.
    seen_names: set[str] = {company_name}
    alternate_names: list[str] = []
    # Phase 309: each is a former legal name, dated by the register itself
    # (``ceased_on`` / ``effective_from``) — said so on the statement.
    former_legal_names: list[tuple[str, Any, Any]] = []
    for prev in profile.get("previous_company_names") or []:
        prev_name = (prev.get("name") or "").strip()
        if prev_name and prev_name not in seen_names:
            seen_names.add(prev_name)
            alternate_names.append(prev_name)
            former_legal_names.append((prev_name, prev.get("ceased_on"), prev.get("effective_from")))

    entity = make_entity_statement(
        source_id="companies_house",
        local_id=number,
        name=company_name,
        jurisdiction=("United Kingdom", "GB"),
        identifiers=[
            {"id": number, "scheme": "GB-COH", "schemeName": "Companies House"}
        ],
        founding_date=profile.get("date_of_creation"),
        # Official company-type label (constants.yml) on entityType.details; the
        # type stays registeredEntity (all CH companies are registered entities).
        # CH profiles carry the type code in ``type`` (e.g. "ltd", "plc", "llp").
        entity_details=describe_company_type(profile.get("type") or profile.get("company_type")),
        addresses=_profile_addresses(profile),
        alternate_names=alternate_names,
        source_url=company_url,
    )
    annotate(entity, *_former_names.former_name_annotations(alternate_names, former_legal_names))
    if _is_default_address(profile.get("registered_office_address")):
        annotate(
            entity,
            commenting(
                pointer("recordDetails", "addresses", 0),
                "This is Companies House's own default address, not an address the "
                "company gave. The registrar moves a company's registered office "
                "there when satisfied that the office is not an appropriate address "
                "(SI 2024/233).",
            ),
        )
    # Register status → liveness (Phase 151). The Companies House
    # ``company_status`` codelist (constants.yml) distinguishes the closed
    # states from the insolvency processes; only the former end the company.
    _liveness.apply_register_status(
        entity,
        source_label=SOURCE_NAMES["companies_house"],
        liveness=_liveness.classify(
            profile.get("company_status"),
            live=("active", "open", "registered"),
            pending=(
                "liquidation",
                "receivership",
                "administration",
                "voluntary-arrangement",
                "insolvency-proceedings",
            ),
            terminal=("dissolved", "converted-closed", "closed", "removed"),
        ),
        raw=profile.get("company_status"),
        since=profile.get("date_of_cessation"),
    )
    entity_sid = entity["recordId"]
    if entity_sid not in seen_sids:
        result.statements.append(entity)
        seen_sids.add(entity_sid)
    else:
        # The related-company pass re-emits an entity the PSC pass already
        # produced; the roll-up must flag the statement that is in the bundle.
        # That one was written from a PSC filing, whose legal form is the
        # filer's own words ("Limited By Shares"): the register's company type,
        # now that the profile is here, replaces them.
        register_type = entity["recordDetails"]["entityType"].get("details")
        entity = next(s for s in result.statements if s["recordId"] == entity_sid)
        if register_type:
            entity["recordDetails"]["entityType"]["details"] = register_type
    company = _ChCompany(number=number, entity=entity, url=company_url)

    for psc in pscs:
        # Ceased PSCs are no longer dropped: per the BODS Information updates
        # modelling requirements a no-longer-current element is represented by a
        # statement with recordStatus 'closed' (stable recordId, distinct
        # statementId), not by omission.
        ceased_on = psc.get("ceased_on")
        psc_kind = (psc.get("kind") or "").lower()

        if "corporate-entity" in psc_kind or "legal-person" in psc_kind:
            # Detect UK CH registration numbers so the entity statementId
            # produced here aligns with the statementId the related-company
            # pass emits for the same company (both use local_id = the
            # canonical eight-character number). Phase 177: the filed number
            # is normalised first — PSC filings drop leading zeros
            # (``2999029``), and the adapter now keys ``related_companies`` on
            # the normalised form, so the two sides must agree on it. The same
            # predicate and normaliser the adapter uses; a second copy of the
            # gate is how the old one survived.
            ident = psc.get("identification") or {}
            uk_number = (
                normalise_ch_company_number(ident.get("registration_number"))
                if ch_identification_is_uk(ident)
                else None
            )
            ip = _map_corporate_psc(number, psc, company_url, uk_number=uk_number)
            ip_type = "entity"
        elif "individual" in psc_kind:
            ip = _map_individual_psc(number, psc, company_url)
            ip_type = "person"
        else:
            # super-secure-person / unknown — a known person whose particulars are
            # withheld by court order → anonymousPerson. The official explanation
            # rides on the relationship interest (below), not a placeholder name.
            ip = make_person_statement(
                source_id="companies_house",
                local_id=_ch_psc_local_id(number, psc, "anon"),
                full_name="Super-secure person",
                person_type="anonymousPerson",
                identifiers=_ch_psc_item_identifier(psc),
                source_url=company_url,
            )
            ip_type = "person"

        ip_sid = ip["recordId"]
        if ip_sid not in seen_sids:
            result.statements.append(ip)
            seen_sids.add(ip_sid)

        natures = psc.get("natures_of_control") or []
        if "super-secure" in psc_kind:
            # Particulars withheld by court order → a single `unpublishedInterest`
            # carrying CH's official explanatory text, not a bare unknownInterest.
            ss_code = psc.get("description") or next(
                (n for n in natures if "super-secure" in (n or "").lower()), None
            )
            interests = [
                {
                    "type": "unpublishedInterest",
                    "directOrIndirect": "unknown",
                    "details": describe_super_secure(ss_code),
                }
            ]
        else:
            interests = [_parse_nature(n) for n in natures] or [
                {
                    "type": "unknownInterest",
                    "directOrIndirect": "unknown",
                }
            ]
        # beneficialOwnershipOrControl comes from the regimes registry
        # (bo_regimes.py), not from per-interest literals: an individual PSC
        # record is a BO declaration under the UK regime (psc_individual ->
        # true); a corporate / legal-person PSC (RLE) is an entity interested
        # party and never the beneficial owner (psc_corporate_rle -> false) —
        # the BO relationship is further up the chain.
        psc_record_kind = (
            "psc_corporate_rle" if ip_type == "entity" else "psc_individual"
        )
        for interest in interests:
            set_beneficial_ownership(
                interest, "companies_house", record_kind=psc_record_kind
            )
            # ISO 5009 "Person with significant control" — a natural person
            # on the register (super-secure included). A corporate PSC is a
            # relevant legal entity, not a person with significant control,
            # and gets no code.
            if ip_type == "person":
                mark_role(interest, CH_OOR, company_elf, "psc")

        # A ceased PSC closes the relationship: stamp each interest with the
        # cessation date and emit the statement with recordStatus 'closed'. The
        # closed statement shares the original's stable recordId — which is how
        # BODS 0.4 links a record's versions (replacesStatements was removed).
        if ceased_on:
            for interest in interests:
                interest["endDate"] = ceased_on

        rel = make_relationship_statement(
            source_id="companies_house",
            local_id=f"{number}:{ip_sid}",
            subject_statement_id=entity_sid,
            interested_party_statement_id=ip_sid,
            interested_party_type=ip_type,
            interests=interests,
            source_url=company_url,
            # When the register was told, not when we published. A closed
            # record is declared at cessation, so ceased_on wins.
            statement_date=(ceased_on or psc.get("notified_on") or None),
            record_status="closed" if ceased_on else "new",
        )
        # The register's own nature-of-control codes. mapper._INTEREST_PREFIX
        # deliberately does not model them as BODS interest types (nominee
        # arrangements need an intermediary `arrangement` entity, which is not
        # implemented), so the code identity survived only inside an English
        # prose descriptor. That made the NOMINEE risk signal depend on the word
        # "nominee" appearing in a sentence. Recording the codes machine-readably
        # costs one annotation and does not pre-empt the arrangement modelling.
        for interest_idx, nature in enumerate(natures):
            if interest_idx >= len(rel["recordDetails"].get("interests", [])):
                break
            emitted = rel["recordDetails"]["interests"][interest_idx]
            annotate(
                rel,
                transformation(
                    pointer("recordDetails", "interests", interest_idx, "type"),
                    (
                        "Companies House nature-of-control code "
                        f"'{nature}', mapped to the closest BODS interest type."
                    ),
                    transformed_content=emitted.get("type"),
                    creation_date=_today(),
                ),
            )

        # Which filing notified (and ceased) this PSC, from the company's
        # filing history (the declarant-and-filing-provenance ticket): one
        # commenting annotation per event, or a stated absence. Nothing when
        # the history was not read.
        annotate(
            rel,
            *_ch_filings.psc_annotations(
                psc,
                bundle.get("filing_history"),
                number=number,
                date_of_creation=profile.get("date_of_creation"),
            ),
        )

        # Phase 203: an individual PSC's identity verification statement, on
        # the notification it was supplied for. Corporate PSCs (relevant legal
        # entities) have no verification requirement yet and carry no block; a
        # ceased notification is no longer a role, so it earns no mark.
        if ip_type == "person" and "individual" in psc_kind and not ceased_on:
            verification = _idv.read_verification(psc)
            if verification:
                annotate(
                    rel,
                    _idv.role_annotation(
                        pointer("recordDetails", "interestedParty"),
                        verification,
                        url=f"{company_url}/persons-with-significant-control",
                    ),
                )
            elif _ch_company_active(profile):
                due_on = _idv.read_overdue(psc)
                if due_on:
                    annotate(
                        rel,
                        _idv.overdue_role_annotation(
                            pointer("recordDetails", "interestedParty"),
                            due_on,
                            url=f"{company_url}/persons-with-significant-control",
                        ),
                    )

        rel_sid = rel["recordId"]
        if rel_sid not in seen_sids:
            result.statements.append(rel)
            seen_sids.add(rel_sid)
        else:
            rel = next(s for s in result.statements if s["recordId"] == rel_sid)
        company.hops.append(
            _ChPscHop(
                ip_sid=ip_sid,
                ip_type=ip_type,
                uk_number=uk_number if ip_type == "entity" else None,
                natures=list(natures),
                ceased=bool(ceased_on),
                relationship=rel,
            )
        )

    # PSC statements ("no PSC exists", "PSC not yet identified", …) → ownership-
    # or-control statements with an unspecified interestedParty (BODS missing-
    # information modelling, data-standard issue #389).
    statement_items = (bundle.get("psc_statements") or {}).get("items") or []
    for stmt in _ch_psc_statement_statements(number, statement_items, entity_sid, company_url):
        if stmt["recordId"] not in seen_sids:
            result.statements.append(stmt)
            seen_sids.add(stmt["recordId"])

    # Directors → seniorManagingOfficial person + relationship statements.
    director_stmts = _ch_director_statements(
        number, officers_payload, entity_sid, company_url, seen_sids, company_elf,
        company_active=_ch_company_active(profile),
    )
    result.statements.extend(director_stmts)
    return company


def _profile_addresses(profile: dict[str, Any]) -> list[dict[str, str]]:
    ra = profile.get("registered_office_address")
    if not ra:
        return []
    parts = [
        ra.get("care_of"),
        ra.get("po_box"),
        ra.get("address_line_1"),
        ra.get("address_line_2"),
        ra.get("locality"),
        ra.get("region"),
        ra.get("postal_code"),
        ra.get("country"),
    ]
    joined = ", ".join([p for p in parts if p])
    if not joined:
        return []
    return [_addr("registered", joined, ra.get("country", ""))]


#: How a residence annotation names the register.
_CH_REGISTER = "Companies House"


def _ch_add_residence(
    addresses: list[dict[str, Any]], filed: Any
) -> dict[str, Any] | None:
    """Append the residence country Companies House files for a person to
    *addresses* and return its annotation (or ``None``). Country only — the
    register publishes no residential street, and the service address beside
    it is usually the company's own office (Phase 282)."""
    residence = residence_address(filed if isinstance(filed, str) else None)
    if residence is None:
        return None
    addresses.append(residence)
    return residence_note(filed, len(addresses) - 1, register=_CH_REGISTER)


def _map_individual_psc(
    company_number: str, psc: dict[str, Any], source_url: str
) -> dict[str, Any]:
    nd = psc.get("name_elements") or {}
    full_name = psc.get("name") or " ".join(
        [nd.get("forename", ""), nd.get("middle_name", ""), nd.get("surname", "")]
    ).strip()

    dob = psc.get("date_of_birth")
    birth_date = None
    if isinstance(dob, dict) and "year" in dob:
        # Companies House exposes month/year only — emit YYYY-MM or YYYY.
        if "month" in dob:
            birth_date = f"{dob['year']:04d}-{dob['month']:02d}"
        else:
            birth_date = f"{dob['year']:04d}"

    nationalities = ch_nationalities(psc.get("nationality"))

    # Companies House returns addresses for PSCs under "address".
    address_block = psc.get("address") or {}
    addresses: list[dict[str, str]] = []
    if address_block:
        parts = [
            address_block.get("premises"),
            address_block.get("address_line_1"),
            address_block.get("address_line_2"),
            address_block.get("locality"),
            address_block.get("region"),
            address_block.get("postal_code"),
            address_block.get("country"),
        ]
        joined = ", ".join([p for p in parts if p])
        if joined:
            addresses.append(_addr("service", joined, address_block.get("country", "")))
    residence_annotation = _ch_add_residence(addresses, psc.get("country_of_residence"))

    return annotate(
        make_person_statement(
            source_id="companies_house",
            local_id=_ch_psc_local_id(company_number, psc, "psc"),
            full_name=full_name,
            person_type="knownPerson",
            nationalities=nationalities,
            birth_date=birth_date,
            addresses=addresses,
            identifiers=_ch_psc_item_identifier(psc),
            source_url=source_url,
        ),
        _birth_date_precision_note(birth_date),
        residence_annotation,
    )


def _ch_appointments_are_corporate(
    appointments: dict[str, Any], items: list[dict[str, Any]]
) -> bool:
    """Whether an officer-appointments list belongs to a corporate officer.

    The register says so twice: ``is_corporate_officer`` on the list, and a
    ``corporate-*`` ``officer_role`` on each appointment. Either is enough;
    the flag is absent from some cached payloads, the roles never are.
    """
    if appointments.get("is_corporate_officer") is True:
        return True
    roles = [str(a.get("officer_role") or "").lower() for a in items]
    return bool(roles) and all(r.startswith("corporate-") for r in roles)


def _ch_appointments_residence(
    appointments: dict[str, Any], items: list[dict[str, Any]]
) -> str | None:
    """The country of residence for an officer looked up by officer id.

    The appointments list's envelope carries no ``country_of_residence``
    (checked against cached live answers, 3 Nov 2026); each appointment
    does, as filed for that company, and a person who moved files different
    countries on different boards. The current appointments are read first,
    latest appointment first, then the resigned ones latest first — the
    most recent filing wins. An envelope value, should the register add one,
    is taken before any of them.
    """
    envelope = appointments.get("country_of_residence")
    if isinstance(envelope, str) and envelope.strip():
        return envelope

    current = [i for i in items if not i.get("resigned_on")]
    resigned = [i for i in items if i.get("resigned_on")]
    current.sort(key=lambda i: str(i.get("appointed_on") or ""), reverse=True)
    resigned.sort(key=lambda i: str(i.get("resigned_on") or ""), reverse=True)
    for item in current + resigned:
        value = item.get("country_of_residence")
        if isinstance(value, str) and value.strip():
            return value
    return None


def _ch_appointments_nationalities(
    appointments: dict[str, Any], items: list[dict[str, Any]]
) -> list[dict[str, str]]:
    """Every nationality an officer looked up by officer id has filed.

    The appointments list's envelope carries no ``nationality`` (checked
    against cached live answers, 3 Nov 2026); each appointment does, as filed
    for that company, and one person can file "British" on one board and
    "Irish,British" on another. Every distinct value is kept (the officer
    nationality ticket, 4 Nov 2026), in the residence order — current
    appointments latest first, then resigned latest first — with an envelope
    value, should the register add one, before them all.
    """
    current = [i for i in items if not i.get("resigned_on")]
    resigned = [i for i in items if i.get("resigned_on")]
    current.sort(key=lambda i: str(i.get("appointed_on") or ""), reverse=True)
    resigned.sort(key=lambda i: str(i.get("resigned_on") or ""), reverse=True)
    return ch_nationalities(
        [appointments.get("nationality")] + [i.get("nationality") for i in current + resigned]
    )


def _map_companies_house_officer(bundle: dict[str, Any]) -> BODSBundle:
    """Map a Companies House officer-appointments bundle to BODS.

    The officer becomes a single ``personStatement`` — or, for a corporate
    officer, an ``entityStatement`` (follow-up to Phase 293); each appointment
    becomes an ``entityStatement`` (the company appointed-to) plus a
    ``relationship`` statement with a ``boardMember`` interest. Resigned
    appointments carry ``endDate`` so consumers can distinguish current
    from historical board membership.

    The Companies House appointments endpoint returns the officer's
    canonical name + DOB on the *appointments envelope* — those fields
    are used for the personStatement. Nationality, occupation and
    country of residence are on each appointment, not the envelope;
    the residence and nationalities are read from the appointments
    (:func:`_ch_appointments_residence`,
    :func:`_ch_appointments_nationalities`).
    """
    result = BODSBundle()

    officer_id = str(bundle.get("officer_id", ""))
    appointments = bundle.get("appointments") or {}
    items = appointments.get("items") or []

    full_name = appointments.get("name") or "Unknown officer"
    dob = appointments.get("date_of_birth")
    birth_date = None
    if isinstance(dob, dict) and "year" in dob:
        if "month" in dob:
            birth_date = f"{dob['year']:04d}-{dob['month']:02d}"
        else:
            birth_date = f"{dob['year']:04d}"

    nationalities = _ch_appointments_nationalities(appointments, items)

    person_url = (
        f"https://find-and-update.company-information.service.gov.uk/officers/"
        f"{officer_id}/appointments"
    )

    corporate = _ch_appointments_are_corporate(appointments, items)
    if corporate:
        # A corporate officer looked up by its officer id is a company, as it
        # is when reached through a company's officers list (Phase 293). It is
        # built by the same function, from the identification block of its
        # first appointment that carries one, so the two paths produce the
        # same statementId: the canonical GB-COH number for a UK company, the
        # register's officer id otherwise.
        first = next((a for a in items if a.get("identification")), items[0] if items else {})
        officer_like = {
            "name": full_name,
            "identification": first.get("identification") or {},
            "address": first.get("address") or {},
            "links": {"officer": {"appointments": f"/officers/{officer_id}/appointments"}},
        }
        anchor_number = str((first.get("appointed_to") or {}).get("company_number") or "")
        person = _ch_corporate_officer_entity(anchor_number, officer_like, person_url)
        party_type = "entity"
    else:
        addresses: list[dict[str, Any]] = []
        residence_annotation = _ch_add_residence(
            addresses, _ch_appointments_residence(appointments, items)
        )
        person = make_person_statement(
            source_id="companies_house",
            local_id=f"officer:{officer_id}",
            full_name=full_name,
            person_type="knownPerson",
            nationalities=nationalities,
            birth_date=birth_date,
            addresses=addresses,
            source_url=person_url,
        )
        annotate(
            person,
            _birth_date_precision_note(birth_date),
            _ch_officer_grouping_note(officer_id),
            residence_annotation,
        )
        party_type = "person"
    result.statements.append(person)
    person_sid = person["recordId"]

    for idx, appointment in enumerate(items):
        appointed_to = appointment.get("appointed_to") or {}
        company_number = str(appointed_to.get("company_number") or f"unknown-{idx}")
        company_name = (
            appointed_to.get("company_name")
            or f"Company {company_number}"
        )
        company_url = (
            f"https://find-and-update.company-information.service.gov.uk/company/"
            f"{company_number}"
        )

        entity = make_entity_statement(
            source_id="companies_house",
            local_id=f"officer:{officer_id}:co:{company_number}",
            name=company_name,
            jurisdiction=("United Kingdom", "GB"),
            identifiers=[
                {
                    "id": company_number,
                    "scheme": "GB-COH",
                    "schemeName": "Companies House",
                }
            ],
            source_url=company_url,
        )
        result.statements.append(entity)
        entity_sid = entity["recordId"]

        # Map the officer role to a BODS interest. Directors and
        # secretaries become boardMember; LLP members are otherInfluence
        # (no board) — but everyone gets the appointment surfaced.
        role = (appointment.get("officer_role") or "").lower()
        if "director" in role:
            interest_type = "boardMember"
        elif "chair" in role:
            interest_type = "boardChair"
        else:
            interest_type = "otherInfluenceOrControl"

        # Use the official CH label rather than passing the raw role code through.
        details_bits = [describe_officer_role(role) or appointment.get("officer_role") or "appointment"]
        if appointment.get("appointed_on"):
            details_bits.append(f"from {appointment['appointed_on']}")
        if appointment.get("resigned_on"):
            details_bits.append(f"to {appointment['resigned_on']}")

        interest: dict[str, Any] = {
            "type": interest_type,
            "directOrIndirect": "direct",
            "details": " ".join(details_bits),
        }
        if appointment.get("appointed_on"):
            interest["startDate"] = appointment["appointed_on"]
        if appointment.get("resigned_on"):
            interest["endDate"] = appointment["resigned_on"]
        if interest_type == "otherInfluenceOrControl":
            # A secretary or LLP member is an appointment, not control: say so
            # on the interest, so no reader draws it as a controller.
            mark_officer(interest, describe_officer_role(role) or appointment.get("officer_role"))

        rel = make_relationship_statement(
            source_id="companies_house",
            local_id=f"officer-rel:{officer_id}:{company_number}:{idx}",
            subject_statement_id=entity_sid,
            interested_party_statement_id=person_sid,
            interested_party_type=party_type,
            interests=[interest],
            source_url=person_url,
        )
        if not corporate and not appointment.get("resigned_on"):
            verification = _idv.read_verification(appointment)
            if verification:
                annotate(
                    rel,
                    _idv.role_annotation(
                        pointer("recordDetails", "interestedParty"),
                        verification,
                        url=person_url,
                    ),
                )
            elif _ch_company_active(appointed_to):
                due_on = _idv.read_overdue(appointment)
                if due_on:
                    annotate(
                        rel,
                        _idv.overdue_role_annotation(
                            pointer("recordDetails", "interestedParty"),
                            due_on,
                            url=person_url,
                        ),
                    )
        result.statements.append(rel)

    _annotate_verified_people(result)
    return result


def _map_corporate_psc(
    company_number: str,
    psc: dict[str, Any],
    source_url: str,
    *,
    uk_number: str | None = None,
) -> dict[str, Any]:
    """Map a corporate / legal-person PSC to a BODS entityStatement.

    When *uk_number* is provided it is used as the ``local_id`` so that the
    ``statementId`` produced here matches the one emitted when the same
    company is processed as a related-company root (both sides use
    ``local_id = company_number``).  Without this alignment, the dagre
    visualiser can't connect the PSC node to the full ownership subgraph.

    The filed ``legal_form`` goes to ``entityType.details``, as it does for a
    corporate officer. The filed ``legal_authority`` does not: it names a law,
    and a "Trusts Act" there would read as the entity being a trust.
    """
    identification = psc.get("identification") or {}
    legal_form = str(identification.get("legal_form") or "").strip()
    identifiers: list[dict[str, str]] = []
    # Publish the canonical Companies House number (``02999029``) rather than
    # the filed spelling (``2999029``): GB-COH is defined as the eight-character
    # form, GLEIF's ``registeredAs`` carries it that way, and the reconciler
    # merges on it — a dropped leading zero would leave the same company as
    # two nodes. The filed text is still on the raw PSC record.
    reg_number = uk_number or identification.get("registration_number")
    reg_country = identification.get("country_registered")
    if reg_number:
        alpha2 = _country_code(reg_country)
        place = (identification.get("place_registered") or "").lower()
        # Map well-known registries to their canonical BODS scheme codes;
        # fall back to REG-{alpha2} (2-letter, not the old 3-letter truncation)
        # so reconcilers can bridge to other sources on the same identifier.
        if alpha2 == "GB" and ("companies house" in place or not place):
            scheme = "GB-COH"
            scheme_name = "UK Companies House"
        elif alpha2:
            scheme = f"REG-{alpha2}"
            scheme_name = identification.get("place_registered") or f"{alpha2} company register"
        else:
            scheme = "REG"
            scheme_name = identification.get("place_registered") or "Company register"
        identifiers.append(
            {
                "id": reg_number,
                "scheme": scheme,
                "schemeName": scheme_name,
            }
        )

    # Use the UK company number as local_id when available so that the
    # statementId here aligns with the entity statement emitted by the
    # related-company pass for the same company.
    # A UK company is keyed on its number and shared with the related-company
    # pass, so the item id is noted only where it is the key: a foreign or
    # unnumbered corporate PSC.
    item_note = None
    if uk_number:
        local_id = uk_number
    else:
        local_id = _ch_psc_local_id(company_number, psc, "psc-corp")
        item_note = _ch_psc_item_note(psc)

    return annotate(
        make_entity_statement(
            source_id="companies_house",
            local_id=local_id,
            name=psc.get("name", "Corporate PSC"),
            jurisdiction=(
                (reg_country, _country_code(reg_country))
                if reg_country
                else None
            ),
            identifiers=identifiers,
            entity_details=f"Legal form: {legal_form}" if legal_form else None,
            source_url=source_url,
        ),
        item_note,
    )
