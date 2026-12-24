"""The entities in the ownership chain, one record each (the T-Rank AMLR
ticket, item 3, 22 Dec 2026).

``opencheck_ownership_map`` and the report diagrams give the *links*; a
reader who has to file what each company between the subject and its owners
is had to take it from the BODS. This lists those companies: name, register
number, legal form, jurisdiction, and what each holds, in which company, by
which source and since when. It is the information Article 11(2) of AMLA's
draft CDD RTS names for each intermediate entity, as far as the sources give
it (``docs/risk-signals.md``, regulatory crosswalk), and it makes no claim to
meet that article: nominees, the governing law of a trust, share classes and
the listing of an intermediate are not here.

Pure: the run's BODS, its subject ids and its date in, plain data out, so a
saved report prints from what was frozen with it. Context, never a signal:
``risk``, ``verdict``, ``signalstats`` and ``narrative`` do not import it.

What is listed:

- Every **named entity above the subject**, reached by current links, nearest
  first. Officers and board seats are not links (the ownership map's rule).
- GLEIF's accounting parents are listed, worded as consolidation, never as a holding.
- A state or state body is an owner, not an intermediate, and is left out. So
  is a holder no source names (a withheld parent, an unnamed shareholder).
- Whether the last entity in a chain has owners of its own is not something
  this can tell; the note says so.

An empty field is said, never guessed or left blank: ``NOT_PUBLISHED``.
Figures are one source's, never added or merged across sources.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from . import integrated_ownership as io
from .bods.consolidation import consolidation_levels, parent_words
from .bods.identifier_kinds import LEI, REGISTER, TAX, identifier_kind
from .bods.lifecycle import interest_ended, record_closed, statement_lifecycle
from .bods.refs import resolver
from .latin_names import LatinNames, shown_name
from .ownership_math import figure_text, share_bounds
from .ui_dates import ui_date, ui_dates_in

#: The words for an empty field.
NOT_PUBLISHED = "Not published by this source"
NOT_PUBLISHED_PLURAL = "Not published by these sources"
#: A holding the source states without saying how large it is.
SIZE_NOT_PUBLISHED = "held, size not published"
NO_DATE = "no date given"
#: A source's own words for an interest, up to this length.
_OTHER_MAX = 90
_COMPANIES_HOUSE = "UK Companies House"

#: Entity types that are not an intermediate: an owner at the top of its
#: chain, or nobody the source names.
_LEFT_OUT_TYPES = frozenset({"state", "stateBody", "unknownEntity", "anonymousEntity"})

NOTE = (
    "Each company or arrangement the sources place above this one by a current "
    "link, nearest first, with what each source publishes about it. States, "
    "people and holders no source names are left out. Two records are treated as "
    "one entity only where they share an identifier from a named register. An empty field means the "
    "source's record gave OpenCheck no value, not that there is none. The last "
    "entity in a chain may have owners these sources do not show."
)

REPORT_HEADING = "Entities in the ownership chain"
REPORT_COLUMNS = (
    "Entity", "Legal form", "Jurisdiction", "Holds in", "Shares", "Votes", "Source and date",
)
#: Entities printed in a report or an MCP answer; the rest are counted.
LIMIT = 40


# ----------------------------------------------------------------------
# One entity
# ----------------------------------------------------------------------
def _details(stmt: Mapping[str, Any]) -> Mapping[str, Any]:
    rd = stmt.get("recordDetails")
    return rd if isinstance(rd, Mapping) else {}


#: How the Companies House mapper opens what a corporate party filed of itself.
_FILED_FORM = "Legal form: "


def _filed_form(stmt: Mapping[str, Any]) -> bool:
    etype = _details(stmt).get("entityType")
    return isinstance(etype, Mapping) and str(etype.get("details") or "").startswith(_FILED_FORM)


def _legal_form(stmt: dict[str, Any]) -> str | None:
    """The subject profile's reading, without the labels Companies House's
    corporate parties carry ("Legal form: …; Governed by: …")."""
    from .subject_profile import _legal_form as stated

    text = stated(stmt)
    if text and text.startswith("Governed by"):
        return None  # the law it is under, not its form
    if text and text.startswith(_FILED_FORM):
        text = text.removeprefix(_FILED_FORM).split("; Governed by: ")[0].strip()
    return text or None


def _jurisdiction(stmt: Mapping[str, Any]) -> tuple[str, str] | None:
    from .entity_pages import country_name

    jur = _details(stmt).get("jurisdiction")
    if not isinstance(jur, Mapping):
        return None
    code = str(jur.get("code") or "").strip().upper()
    # The country's one name where its code is known: registers file the same
    # country as "England", "United Kingdom (England & Wales)" and more.
    name = str(jur.get("name") or "").strip()
    known = country_name(code) if len(code) == 2 else None
    if known and known != code:
        name = known
    name = name or code
    return (name, code) if name else None


def _numbers(stmts: Iterable[Mapping[str, Any]]) -> tuple[str | None, list[dict[str, str]]]:
    """(the LEI, the register numbers). A tax number stands in only where no
    source gives a register number: some registers use it as one."""
    lei: str | None = None
    found: dict[str, list[dict[str, str]]] = {REGISTER: [], TAX: []}
    seen: set[tuple[str, str]] = set()
    for stmt in stmts:
        for i in _details(stmt).get("identifiers") or []:
            if not isinstance(i, dict):
                continue
            value = str(i.get("id") or "").strip()
            kind = identifier_kind(i)
            if not value:
                continue
            if kind == LEI:
                lei = lei or value.upper()
            if kind not in found:
                continue
            scheme = str(i.get("scheme") or "").strip()
            key = (scheme.upper(), value.upper())
            if key in seen:
                continue
            seen.add(key)
            found[kind].append({
                "id": value, "scheme": scheme,
                # Sources name this one register two ways.
                "register": _COMPANIES_HOUSE if scheme.upper() == "GB-COH"
                else str(i.get("schemeName") or "").strip() or scheme,
            })
    # The same number under a named register makes GLEIF's or a filing's
    # unnamed "REG-<country>" copy of it redundant.
    named = {n["id"].upper() for n in found[REGISTER] if not n["scheme"].upper().startswith("REG")}
    registers = [
        n for n in found[REGISTER]
        if not n["scheme"].upper().startswith("REG") or n["id"].upper() not in named
    ]
    return lei, registers or found[TAX]


def _describe(stmts: list[dict[str, Any]]) -> dict[str, Any]:
    """What the sources publish about one entity: a national register's value
    first, then GLEIF's, then any other (``subject_profile._pick``). What a
    foreign company wrote on another register's filing ("Legal form:
    Corporate", Banco Santander's on Companies House) ranks with the others,
    and a jurisdiction with no country code gives way to one that has it."""
    from .sources.lineage import national_register_ids
    from .subject_profile import _norm_text, _pick

    registers = national_register_ids()
    forms: list[tuple[str, str]] = []
    places: list[tuple[str, str]] = []
    codes: dict[str, str] = {}
    sources: list[str] = []
    for stmt in stmts:
        sid, label = io.source_key(stmt)
        if label and label not in sources:
            sources.append(label)
        form = _legal_form(stmt)
        if form:
            forms.append((sid if not _filed_form(stmt) else f"filed:{sid}", form))
        place = _jurisdiction(stmt)
        if place:
            places.append((sid, place[0]))
            codes.setdefault(place[0], place[1])

    places = [p for p in places if codes[p[1]]] or places

    def same(a: str, b: str) -> bool:
        return _norm_text(a) == _norm_text(b)

    chosen_form = _pick(forms, registers, same=same)
    chosen_place = _pick(places, registers, same=same)
    lei, numbers = _numbers(stmts)
    name = chosen_place["value"] if chosen_place else None
    return {
        "lei": lei,
        "register_numbers": numbers,
        "legal_form": chosen_form["value"] if chosen_form else None,
        "jurisdiction": name,
        "jurisdiction_code": codes.get(name) or None if name else None,
        "described_by": sources,
    }


# ----------------------------------------------------------------------
# One link
# ----------------------------------------------------------------------
def _size(interests: Sequence[Mapping[str, Any]], kind: str) -> str | None:
    """"77.6%" / "75–100%" for one kind of interest, the largest where one
    record repeats it (``integrated_ownership._edge_kind``'s rule);
    ``SIZE_NOT_PUBLISHED`` where it is held but not sized; None where the
    source states no such interest."""
    held = [i for i in interests if i.get("type") == kind]
    if not held:
        return None
    lo: float | None = None
    hi: float | None = 0.0
    for i in held:
        share = i.get("share")
        b = share_bounds(share if isinstance(share, dict) else None)
        if b is None:
            continue
        lo = b[0] if lo is None else max(lo, b[0])
        hi = None if hi is None or b[1] is None else max(hi, b[1])
    if lo is None:
        return SIZE_NOT_PUBLISHED
    return figure_text({
        "minimum": round(lo * 100, 6), "maximum": None if hi is None else round(hi * 100, 6),
    })


def _other_words(interest: Mapping[str, Any]) -> str:
    """An interest that is neither shares nor votes, in the source's words
    where they are short ("Right to appoint or remove directors"), else its
    BODS type in words; its size where it has one."""
    from .reporting.diagram import interest_words

    # The reference behind a Wikidata claim is in the BODS, not in a cell.
    words = interest_words(interest).split("; source: ")[0]
    if len(words) > _OTHER_MAX:
        words = interest_words({"type": interest.get("type")})
    size = _size([interest], str(interest.get("type")))
    if size and size != SIZE_NOT_PUBLISHED and "%" not in words:
        words = f"{words}, {size}"
    return ui_dates_in(words.rstrip("."))


def _link(stmt: dict[str, Any], as_of: str) -> dict[str, Any] | None:
    """What one current relationship says is held, or None when it is ended,
    an appointment, or a GLEIF exception that names nobody."""
    from .bods.mapper import gleif_reporting_exception
    from .reporting.diagram import categorise

    if statement_lifecycle(stmt, as_of).ended or gleif_reporting_exception(stmt):
        return None
    closed = record_closed(stmt)
    interests = [
        i for i in _details(stmt).get("interests") or []
        if isinstance(i, dict) and not interest_ended(i, closed, as_of)
    ]
    if categorise(interests) == "role":
        return None
    other: list[str] = []
    for i in interests:
        if i.get("type") in (io.SHAREHOLDING, io.VOTING_RIGHTS):
            continue
        levels = consolidation_levels(i)
        words = f"Consolidates its accounts ({parent_words(levels)})" if levels else _other_words(i)
        if words not in other:
            other.append(words)
    starts = sorted(str(i["startDate"])[:10] for i in interests if i.get("startDate"))
    source = stmt.get("source")
    retrieved = source.get("retrievedAt") if isinstance(source, Mapping) else None
    return {
        "shares": _size(interests, io.SHAREHOLDING),
        "votes": _size(interests, io.VOTING_RIGHTS),
        "other": other,
        "since": starts[0] if starts else None,
        "record_date": str(stmt.get("statementDate") or "")[:10] or None,
        "source": io.source_key(stmt)[1],
        "retrieved_at": retrieved,
    }


# ----------------------------------------------------------------------
# The chain
# ----------------------------------------------------------------------
def compute(
    bods: list[dict[str, Any]],
    subject_ids: Iterable[str],
    as_of: str,
    source: str | None = None,
) -> list[dict[str, Any]]:
    """Every entity above the subject, nearest first. ``source`` (an id or a
    name) keeps one source's links, as the ownership map's argument does."""
    canon = io.lookup_canon(bods)
    resolve = resolver(bods)
    want = (source or "").strip().casefold() or None

    def c(x: str) -> str:
        return canon.get(x, x)

    described: dict[str, list[dict[str, Any]]] = {}
    for s in bods:
        if s.get("recordType") == "entity" and isinstance(s.get("statementId"), str):
            described.setdefault(c(s["statementId"]), []).append(s)

    above: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    for s in bods:
        if s.get("recordType") != "relationship":
            continue
        if want and want not in {k.casefold() for k in io.source_key(s)}:
            continue
        owned = resolve(_details(s).get("subject"))
        party = resolve(_details(s).get("interestedParty"))
        if not owned or not party or c(party) not in described or c(party) == c(owned):
            continue
        link = _link(s, as_of)
        if link is not None:
            above.setdefault(c(owned), []).append((c(party), link))

    names = io.canonical_names(bods, c)
    latin = LatinNames(bods, c, names)

    def name_of(node: str) -> str:
        return names.get(node, "")

    def listed(node: str) -> bool:
        types = {
            (_details(s).get("entityType") or {}).get("type") for s in described[node]
        }
        return bool(name_of(node)) and not types & _LEFT_OUT_TYPES

    subject = {c(s) for s in subject_ids}
    rows: dict[str, dict[str, Any]] = {}
    seen = set(subject)
    frontier, layer = sorted(subject), 0
    while frontier:
        layer += 1
        following: list[str] = []
        for owned in frontier:
            for party, link in above.get(owned, []):
                if party in subject or not listed(party):
                    continue
                if party not in seen:
                    seen.add(party)
                    following.append(party)
                    rows[party] = {
                        **latin.fields(name_of(party), "name", party), "layer": layer,
                        **_describe(described[party]), "holdings": [],
                    }
                holding = {**latin.fields(name_of(owned), "in", owned), **link}
                if holding not in rows[party]["holdings"]:
                    rows[party]["holdings"].append(holding)
        frontier = following
    return list(rows.values())


def block(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """The MCP form: the rows, how many there are, and the note. A null is a
    field the sources did not publish."""
    return {
        "entities": rows[:LIMIT],
        "total": len(rows),
        "omitted": max(0, len(rows) - LIMIT),
        "note": NOTE + " A null value is such an empty field: say it was not published by the source.",
    }


# ----------------------------------------------------------------------
# The reports
# ----------------------------------------------------------------------
def for_report(report: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The chain of a frozen run. Its subject and date are read from the
    ``integrated_ownership`` payload; a run from before that existed has no
    table, since a clock read now would be a different claim."""
    payload = report.get("integrated_ownership")
    if not isinstance(payload, Mapping):
        return []
    ids, as_of = payload.get("subject_ids") or [], payload.get("as_of")
    if not ids or not as_of:
        return []
    return compute(list(report.get("bods") or []), ids, str(as_of))


def _register_words(register: str) -> str:
    """GLEIF names a register OpenCheck has no name for by its list and code."""
    _list, found, code = register.partition("GLEIF Registration Authorities List — ")
    return f"GLEIF register code {code}" if found and code else register


_WEB_ADDRESS = re.compile(r"\s*\([\w-]+(?:\.[\w-]+)+\)$")


def _source_words(label: str) -> str:
    """A source's name in a cell. The drawn map says "UR" for "UR — Latvian
    Register of Enterprises (data.gov.lv)" because a line label is short; a
    table has room for the name, so an abbreviation or a local name gives way
    to what follows it. GLEIF is known by its own, and a country name
    ("Mongolia — General Authority…") is not an abbreviation."""
    from .bods.countries import country_code
    from .owners import short_source

    head, dash, rest = label.strip().partition(" — ")
    if dash and rest and " " not in head and head != "GLEIF" and not country_code(head):
        return _WEB_ADDRESS.sub("", rest)
    return short_source(label)


def report_groups(rows: list[dict[str, Any]]) -> list[tuple[list[str], list[tuple[str, ...]]]]:
    """Per entity: its three cells (the first in lines: name, register
    number, LEI; then legal form and jurisdiction), and one (holds in,
    shares, votes, source and date) for each holding."""
    out: list[tuple[list[str], list[tuple[str, ...]]]] = []
    for r in rows[:LIMIT]:
        empty = NOT_PUBLISHED if len(r["described_by"]) < 2 else NOT_PUBLISHED_PLURAL
        numbers = [f"{n['id']} ({_register_words(n['register'])})" for n in r["register_numbers"][:2]]
        entity = "\n".join([
            shown_name(r),
            *(numbers or [f"Register number: {empty[0].lower()}{empty[1:]}"]),
            *([f"LEI {r['lei']}"] if r["lei"] else []),
        ])
        holdings: list[tuple[str, ...]] = []
        for h in r["holdings"]:
            held_in = shown_name(h, "in") + (f" ({'; '.join(h['other'])})" if h["other"] else "")
            when = (
                f"since {ui_date(h['since'])}" if h["since"]
                else f"record dated {ui_date(h['record_date'])}" if h["record_date"]
                else NO_DATE
            )
            holdings.append((
                held_in, h["shares"] or NOT_PUBLISHED, h["votes"] or NOT_PUBLISHED,
                f"{_source_words(h['source'])}, {when}",
            ))
        out.append(([entity, r["legal_form"] or empty, r["jurisdiction"] or empty], holdings))
    return out


def report_footer(rows: list[dict[str, Any]], as_of: str | None) -> list[str]:
    """The notes under the table."""
    out = [NOTE]
    if as_of:
        out.append(f"From the sources as they stood on {ui_date(as_of)}.")
    extra = len(rows) - LIMIT
    if extra > 0:
        out.append(
            f"{extra} further {'entity' if extra == 1 else 'entities'} not shown; "
            "their statements are in the BODS export."
        )
    return out
