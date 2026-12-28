"""Cross-source ranking for ``/search`` and ``opencheck_search`` (Phase 292).

Why this exists
---------------
Until Phase 292 ``/search`` returned hits grouped by source in registry
order, with no ranking across sources. ``opencheck_search("Metastar Invest")``
on 5 Oct 2026 returned 44 candidates with the exact match — ``METASTAR INVEST
LLP`` (Companies House OC346224) — at position 21, behind twenty fuzzy
``abr_australia`` and ``brreg`` rows such as ":-) INVEST AS" and "M GROW
INVEST". An agent reading the top ten saw nothing relevant.

The ladder
----------
Each hit gets a *match tier* measured from the query's side — what matters is
whether the candidate is what was asked for, not whether the two names are
symmetrically similar:

0. ``exact`` — equal under :func:`names.org_comparable_name` (legal forms
   collapsed to a cross-language class, so "Unilever Public Limited Company"
   ≡ "Unilever PLC"), or under its despaced form ("Ørsted A/S" ≡ "Orsted AS").
1. ``same_name`` — the names are equal once legal forms are removed
   entirely (:func:`names.org_name_residue`): the query "Metastar Invest"
   against "METASTAR INVEST LLP". The query named no form, so any form is
   the same name.
2. ``all_tokens`` — every token of the query appears verbatim in the
   candidate ("Bentcard Import" in "BENTCARD IMPORT AND EXPORT LTD").
3. ``distinctive_tokens`` — every *distinctive* token of the query (filler
   such as "holdings" or "international" dropped, the same list the Phase 120
   gate uses) agrees with a candidate token, exactly or within a single edit;
   numeric and single-letter discriminators must be identical.
4. ``fuzzy`` — anything else the source returned.

The direction is deliberate and differs from
:func:`names.distinctive_token_agreement`, which is symmetric (the shorter
residue must be covered by the longer): that rule is right for "are these
two records the same company?" but wrong for ranking, where ":-) INVEST AS"
would pass against "Metastar Invest" because {invest} ⊆ {metastar, invest}.

A query that names no legal form ("Volkswagen") asks for the company under any
form, so its ``exact`` and ``same_name`` rows are one *band*: until the
Volkswagen ticket (24 Dec 2026) every row filed as plain "VOLKSWAGEN" (a sole
trader's trading name, a party to a tender, a brand) came before VOLKSWAGEN
AKTIENGESELLSCHAFT. A query that names a form ("Acme Ltd") keeps them apart.
The label on the row does not change.

Ties within a band are broken, in order, by

1. whether the row is a company record at all (:func:`is_company_record`: a
   tender party or a Wikidata town is not);
2. register status as the source's own summary line states it (live or
   unstated → in a terminal process → dissolved);
3. what identifies it (:func:`_standing`: a current LEI, its own or the one
   GLEIF files for its register number → a lapsed LEI → a register number →
   neither);
4. evidence of size (:class:`LeiEvidence`): GLEIF subsidiaries, then a listing;
5. the match tier, whole-name similarity, whether that LEI is the hit's own,
   and finally the original order (registry order, then the source's own
   order), so the sort is stable and deterministic.

One row may leave its band: **the group parent** (:func:`_group_parent`).
"Samsung" is nobody's legal name, so SAMSUNG ELECTRONICS sat below an
Australian trader called Samsung. The largest group whose name contains every
word of the query goes after the rows of that exact name that have an LEI and
before those that do not. One row only, so a small company searched by its
exact name loses one place at most.

Status is read from the hit's ``summary`` segments only, against a short
vocabulary of the labels adapters actually print there (Companies House
``company_status`` codes, Brreg's "in liquidation"/"bankrupt", GLEIF
``entity.status``). An unrecognised or absent status ranks with live — the
:mod:`opencheck.bods.liveness` rule that absence of a status is not a
finding, and an unclassified status must not be guessed either way.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import astuple, dataclass, replace
from functools import cache
from typing import Any

from . import names
from .names import _distinctive_tokens, _token_agrees

#: Match-tier labels, in rank order. Exposed on MCP candidates as ``match``.
MATCH_TIERS: tuple[str, ...] = (
    "exact",
    "same_name",
    "all_tokens",
    "distinctive_tokens",
    "fuzzy",
)

#: Summary segments that mean the register no longer treats the entity as a
#: legal person. Whole-segment, case-insensitive matches only — "inactive"
#: must never be found inside "active", nor vice versa.
_TERMINAL_STATUS = frozenset(
    {
        "dissolved",
        "struck off",
        "removed",
        "closed",
        "converted-closed",
        "converted closed",
        "cancelled",
        "deregistered",
        "inactive",
        "ceased",
        "liquidated",
        "retired",
        "merged",
    }
)

#: Summary segments for a terminal process that is under way but not complete.
_PENDING_STATUS = frozenset(
    {
        "liquidation",
        "in liquidation",
        "bankrupt",
        "receivership",
        "administration",
        "insolvency-proceedings",
        "insolvency proceedings",
        "voluntary-arrangement",
        "voluntary arrangement",
    }
)


def status_rank(summary: str | None) -> int:
    """0 = live or unstated, 1 = in a terminal process, 2 = dissolved.

    Reads the `` · ``-separated segments of a hit's summary. A terminal
    segment wins over a pending one when both appear."""
    segments = {
        " ".join(seg.split()).lower()
        for seg in str(summary or "").split("·")
    }
    if segments & _TERMINAL_STATUS:
        return 2
    if segments & _PENDING_STATUS:
        return 1
    return 0


def status_segment(summary: str | None) -> str | None:
    """The summary segment :func:`status_rank` read as terminal or pending
    ("dissolved", "in liquidation"), as the source wrote it; ``None`` when
    the summary states neither (live, or not said)."""
    terminal = pending = None
    for seg in str(summary or "").split("·"):
        text = " ".join(seg.split())
        key = text.lower()
        if key in _TERMINAL_STATUS and terminal is None:
            terminal = text
        elif key in _PENDING_STATUS and pending is None:
            pending = text
    return terminal or pending


#: Legal forms ``rigour``'s table does not know: the Nordic public and private
#: ones ("AS" and "ApS" it does), so "EQUINOR ASA" was not the same name as
#: "Equinor" and ranked with the funds named after it, and "Corporation"
#: ("Microsoft Corporation"), and the Bulgarian ones ("Тракия ООД"; not the
#: Latin "AD", which is also a word). Read only as the last word of a longer name:
#: "Asa Foods Ltd" keeps its "Asa". Kept here rather than in ``names``, whose
#: legal-form test also decides whether a party is screened as a person
#: ("Kim Asa").
_FORM_TAIL = re.compile(
    r"(?<=\S)\s+(?:asa|a/s|aksjeselskap|allmennaksjeselskap|aktieselskab|corporation|corp"
    r"|еоод|оод|еад|ад|eood|ood|ead)"
    r"\.?\s*$",
    re.IGNORECASE,
)


def _residue(name: str) -> str:
    """:func:`names.org_name_residue`, with a trailing form it does not
    know removed as well (:data:`_FORM_TAIL`)."""
    return names.org_name_residue(_FORM_TAIL.sub("", name or ""))


def names_a_form(query: str) -> bool:
    """Whether the query says which legal form it wants ("Shell plc")."""
    residue = _residue(query)
    return bool(residue) and names.despace(residue) != names.despace(names.normalise_name(query))


def _query_tokens(query: str) -> list[str]:
    """The query's own tokens with legal forms removed — the query "BP plc"
    asks for BP, and must not require "plc" in the candidate. Falls back to
    the plain normalised tokens when the query is all legal form."""
    residue = _residue(query)
    return (residue or names.normalise_name(query)).split()


def match_tier(query: str, name: str, *, person: bool = False) -> int:
    """Index into :data:`MATCH_TIERS` for one candidate name."""
    if person:
        qa, qb = names.person_name_key(query), names.person_name_key(name)
        if not qa or not qb:
            return len(MATCH_TIERS) - 1
        if qa == qb or sorted(qa.split()) == sorted(qb.split()):
            return 0
        if set(qa.split()) <= set(qb.split()):
            return 2
        return len(MATCH_TIERS) - 1

    qc, nc = names.org_comparable_name(query), names.org_comparable_name(name)
    if not qc or not nc:
        return len(MATCH_TIERS) - 1
    if qc == nc or names.despace(qc) == names.despace(nc):
        return 0

    qr, nr = _residue(query), _residue(name)
    if qr and nr and (qr == nr or names.despace(qr) == names.despace(nr)):
        return 1

    cand_tokens = set(names.normalise_name(name).split()) | set(nr.split())
    q_tokens = _query_tokens(query)
    if q_tokens and all(t in cand_tokens for t in q_tokens):
        return 2

    q_distinct = _distinctive_tokens(qr) if qr else []
    if q_distinct:
        cand_list = sorted(cand_tokens | set(_distinctive_tokens(nr)))
        discriminators_ok = all(
            t in cand_tokens for t in q_distinct if len(t) == 1 or t.isdigit()
        )
        if discriminators_ok and all(_token_agrees(t, cand_list) for t in q_distinct):
            return 3

    return len(MATCH_TIERS) - 1


@dataclass(frozen=True)
class LeiEvidence:
    """What GLEIF's records say about one LEI (``opencheck.search_evidence``)."""

    #: The LEI's own registration status ("ISSUED", "LAPSED", "RETIRED"…).
    registration_status: str | None = None
    #: Companies GLEIF files as consolidated by it, directly or ultimately.
    subsidiaries: int = 0


@dataclass(frozen=True)
class RankKey:
    """Sort key for one hit, compared field by field in this order. Exposed
    so tests can pin each component."""

    stub: int
    band: int
    not_company: int
    status: int
    standing: int
    neg_subsidiaries: int
    not_listed: int
    tier: int
    neg_similarity: float
    lei_not_own: int
    position: int


#: :func:`_standing` values.
LEI_CURRENT, LEI_LAPSED, GROUP_PARENT, REGISTER_NUMBER, UNIDENTIFIED = range(5)

#: Fewest GLEIF subsidiaries for a company to be read as the group's parent.
GROUP_PARENT_MIN_SUBSIDIARIES = 5

#: LEI registration statuses under which the LEI no longer names a company:
#: such a row stands on its register number alone. LAPSED is not one: a fee
#: not renewed says nothing about the company (Phase 242).
_ENDED_LEI = frozenset({"RETIRED", "ANNULLED", "CANCELLED", "DUPLICATE", "MERGED", "TRANSFERRED"})

#: What a Wikidata description calls a company. The search answer carries no
#: type, only this line ("Japanese electronics manufacturer", "town in
#: northwestern Hungary").
_WIKIDATA_COMPANY = re.compile(
    r"\b(?:compan(?:y|ies)|corporation|conglomerate|enterprise|manufacturer|bank|insurer|"
    r"airline|retailer|automaker|business|firm|(?:defen[cs]e|industrial|energy) group)\b",
    re.IGNORECASE,
)
#: What follows describes something else: "pale lager beer *by* the Dutch
#: brewing company…", "registered trademark *owned by* Apple".
_WIKIDATA_ASIDE = re.compile(r"\b(?:by|of|from|for)\b|[.;]", re.IGNORECASE)


def is_company_record(hit: Any) -> bool:
    """Whether the source's row is a record of a company, as far as the row
    itself says: not a party named in an OpenAleph procurement collection,
    and not a Wikidata item unless its description calls it a company."""
    raw = hit.raw if isinstance(getattr(hit, "raw", None), dict) else {}
    if hit.source_id == "openaleph":
        return (raw.get("collection") or {}).get("category") != "procurement"
    if hit.source_id == "wikidata":
        head = _WIKIDATA_ASIDE.split(str(raw.get("description") or ""), maxsplit=1)[0]
        return bool(_WIKIDATA_COMPANY.search(head)) and "brand" not in head.lower()
    return True


@cache
def _register_keys() -> frozenset[str]:
    """Identifier keys that are a register number OpenCheck can look up."""
    from .register_hops import hop_schemes

    return frozenset(hop.derived_key for hop in hop_schemes().values() if hop.derived_key)


def lei_of_hit(hit: Any, bridged: Mapping[tuple[str, str], Mapping[str, Any]]) -> str | None:
    """The hit's own LEI, else the one GLEIF files for its register number."""
    own = hit.identifiers.get("lei") or (hit.hit_id if hit.source_id == "gleif" else None)
    return own or (bridged.get((hit.source_id, hit.hit_id)) or {}).get("lei")


def _standing(hit: Any, lei: str | None, lei_status: str | None) -> int:
    status = str(lei_status or "").upper()
    if lei and status not in _ENDED_LEI:
        return LEI_LAPSED if status == "LAPSED" else LEI_CURRENT
    if lei or any(hit.identifiers.get(k) for k in _register_keys()):
        return REGISTER_NUMBER
    return UNIDENTIFIED


def _has_lei(hit: Any) -> bool:
    return bool(hit.identifiers.get("lei") or hit.source_id == "gleif")


def former_names_of_hit(hit: Any) -> list[str]:
    """The former legal names a search hit's own payload carries (Phase 309):
    GLEIF's ``otherNames`` of type ``PREVIOUS_LEGAL_NAME`` (the hit's ``raw``
    is the ``lei-records`` item), or a register's ``previous_company_names``
    / ``former_names`` list when its raw payload has one. Trading names and
    translations are never former. ``[]`` for a person hit or a raw payload
    with no such list."""
    raw = getattr(hit, "raw", None)
    if not isinstance(raw, dict):
        return []
    out: list[str] = []
    entity = ((raw.get("attributes") or {}).get("entity") or {}) if "attributes" in raw else raw.get("entity") or {}
    for other in (entity.get("otherNames") or []) if isinstance(entity, dict) else []:
        if isinstance(other, dict) and str(other.get("type") or "").upper() == "PREVIOUS_LEGAL_NAME":
            name = " ".join(str(other.get("name") or "").split())
            if name:
                out.append(name)
    for key in ("previous_company_names", "former_names"):
        for prev in raw.get(key) or []:
            value = prev.get("name") if isinstance(prev, dict) else prev
            name = " ".join(str(value or "").split())
            if name:
                out.append(name)
    seen: set[str] = set()
    unique: list[str] = []
    for name in out:
        key = names.display_name_key(name)
        if key and key not in seen:
            seen.add(key)
            unique.append(name)
    return unique


#: Registers that publish the company's name without its legal form beside
#: the full name, keyed by source id → the hit's ``raw`` field holding it.
#: ``names`` strips the legal forms ``rigour`` knows; Latvian forms written
#: out in full ("Akciju sabiedrība", "Sabiedrība ar ierobežotu atbildību")
#: are not among them, so 'Akciju sabiedrība "Latvenergo"' ranked a tier
#: below every other source's "Latvenergo" until the register's own bare
#: name was read (the ur_latvia name-ranking follow-up, 6 Nov 2026).
BARE_NAME_FIELDS: dict[str, str] = {"ur_latvia": "name_in_quotes"}


def clean_bare_name(value: Any) -> str:
    """A register's bare-name field, tidied: UR writes a few with the
    quotes and trailing comma of the full name still on
    ('"Air Baltic Training",')."""
    return " ".join(str(value or "").split()).strip().strip('",').strip()


#: Registers that publish the current name in Latin letters beside the filed
#: one, keyed as :data:`BARE_NAME_FIELDS` is. Without it "windbg" found
#: УИНДБГ (WINDBG OOD) in the index and lost it as a ``fuzzy`` match.
LATIN_NAME_FIELDS: dict[str, str] = {"bg_tr": "transliteration", "ica_israel": "name_en"}


def bare_names_of_hit(hit: Any) -> list[str]:
    """The name without its legal form, or in Latin letters, as the hit's own
    register publishes it (:data:`BARE_NAME_FIELDS`,
    :data:`LATIN_NAME_FIELDS`) — ``[]`` for any other source, a blank
    field, or one equal to the full name. It is the *current* name, so a
    match on it is never reported as a former name."""
    source_id = getattr(hit, "source_id", "")
    key = BARE_NAME_FIELDS.get(source_id) or LATIN_NAME_FIELDS.get(source_id)
    raw = getattr(hit, "raw", None)
    if not key or not isinstance(raw, dict):
        return []
    bare = clean_bare_name(raw.get(key))
    full = {names.display_name_key(hit.name), names.display_name_key(clean_bare_name(hit.name))}
    if not bare or names.display_name_key(bare) in full:
        return []
    return [bare]


def best_match(query: str, hit: Any, *, person: bool = False) -> tuple[int, str | None]:
    """The best tier across the hit's name and its former names (Phase 309),
    with the former name that won — ``None`` when the current name matched
    at least as well. The Barrick case: "Barrick Gold Corporation" reaches
    BARRICK MINING CORPORATION only through its PREVIOUS_LEGAL_NAME, and the
    row must say so rather than show a fuzzy match."""
    tier = match_tier(query, hit.name, person=person)
    matched: str | None = None
    if not person:
        for bare in bare_names_of_hit(hit):
            tier = min(tier, match_tier(query, bare, person=False))
        for former in former_names_of_hit(hit):
            candidate = match_tier(query, former, person=False)
            if candidate < tier:
                tier, matched = candidate, former
    return tier, matched


def rank_key(
    query: str,
    hit: Any,
    position: int,
    *,
    person: bool = False,
    bridged: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
    evidence: Mapping[str, LeiEvidence] | None = None,
    listed: frozenset[str] = frozenset(),
) -> RankKey:
    bridged = bridged or {}
    own_lei = _has_lei(hit)
    tier, matched = best_match(query, hit, person=person)
    if matched:
        similarity = names.name_similarity(query, matched)
    else:
        similarity = max(
            names.name_similarity(query, n)
            for n in [hit.name, *([] if person else bare_names_of_hit(hit))]
        )
    lei = lei_of_hit(hit, bridged)
    known = (evidence or {}).get(lei or "") or LeiEvidence()
    lei_status = known.registration_status or (
        bridged.get((hit.source_id, hit.hit_id)) or {}
    ).get("lei_registration_status")
    return RankKey(
        stub=1 if getattr(hit, "is_stub", False) else 0,
        band=0 if tier == 1 and not person and not names_a_form(query) else tier,
        not_company=0 if person or is_company_record(hit) else 1,
        status=status_rank(hit.summary),
        standing=_standing(hit, lei, lei_status),
        neg_subsidiaries=-known.subsidiaries,
        not_listed=0 if lei in listed else 1,
        tier=tier,
        neg_similarity=-round(similarity, 4),
        lei_not_own=0 if own_lei else 1,
        position=position,
    )


def _listed_leis(
    hits: Iterable[Any], bridged: Mapping[tuple[str, str], Mapping[str, Any]]
) -> frozenset[str]:
    """LEIs a source among the hits calls a public listed company
    (OpenSanctions' topic, as its summary line words it)."""
    return frozenset(
        lei
        for hit in hits
        if "public listed company" in str(hit.summary or "") and (lei := lei_of_hit(hit, bridged))
    )


def _group_parent(keys: list[RankKey]) -> int | None:
    """Index of the one row to raise into the first band: the largest group
    among the live rows with a current LEI whose names contain the whole
    query. ``None`` when none has :data:`GROUP_PARENT_MIN_SUBSIDIARIES`."""
    parents = [
        i
        for i, k in enumerate(keys)
        if k.tier == 2
        and not (k.stub or k.not_company or k.status)
        and k.standing == LEI_CURRENT
        and -k.neg_subsidiaries >= GROUP_PARENT_MIN_SUBSIDIARIES
    ]
    return min(parents, key=lambda i: astuple(keys[i]), default=None)


def rank_hits(
    query: str,
    hits: Iterable[Any],
    *,
    person: bool = False,
    bridged: Mapping[tuple[str, str], Mapping[str, Any]] | None = None,
    evidence: Mapping[str, LeiEvidence] | None = None,
) -> list[Any]:
    """Return ``hits`` ordered best-first across sources. Stubs (placeholder
    rows from an adapter without live access) always sink to the bottom.

    ``bridged`` holds, by ``(source_id, hit_id)``, the rows of
    ``register_search.register_leis`` that found one LEI for the hit's
    register number. ``evidence`` is what GLEIF's mirror says about each LEI
    (``search_evidence.for_leis``); without it size is not compared and no
    group parent is raised."""
    hits = list(hits)
    listed = frozenset() if person else _listed_leis(hits, bridged or {})
    keys = [
        rank_key(query, h, i, person=person, bridged=bridged, evidence=evidence, listed=listed)
        for i, h in enumerate(hits)
    ]
    if not person and (parent := _group_parent(keys)) is not None:
        keys[parent] = replace(keys[parent], band=0, standing=GROUP_PARENT)
    return [hits[k.position] for k in sorted(keys, key=astuple)]


def match_label(query: str, name: str, *, person: bool = False) -> str:
    return MATCH_TIERS[match_tier(query, name, person=person)]
