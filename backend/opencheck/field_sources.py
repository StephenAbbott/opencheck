"""Which OpenCheck source supplies which field, per jurisdiction.

The "Publish which source supplies which field, per country" ticket
(1 Dec 2026, after the Topograph comparison). Stephen approved the plan's
eight decisions (D1–D8) on the ticket the same day. One table per
jurisdiction: a row per field a reader asks about, each cell the sources that
supply it, with their tier and licence. The facts lived in five places
(``SourceInfo.country``, ``bo_regimes``, ``disclosure.DISCLOSES``,
``knowability.RECORD_ONLY_SOURCES`` and the History source list) and officers
lived in none.

Three rules, each a decision on the ticket:

1. **Declared on the adapter, checked against the mapper (D2).** Each adapter
   names what it supplies in ``SourceAdapter.supplies``. The conftest mapper
   guard records what each mapper actually draws across the whole test suite
   (:func:`observed_fields`), and a full-run test fails when the two differ
   in either direction — the ``RECORD_ONLY_SOURCES`` arrangement. ``history``
   is checked against the timeline emitters instead, because no BODS
   statement shows it.
2. **Seven fields, nothing typed (D1).** ``identity``, ``status``,
   ``officers``, ``shareholders``, ``beneficial_owners``, ``parent``,
   ``history``. Filed documents are left out: nothing in BODS shows one, so it
   would be the one hand-typed column.
3. **Beside knowability, not inside it (D8).** Knowability carries Stephen's
   legal facts from Notion; this is wholly derived from code. The two meet in
   the MCP pre-flight answer and in ``knowability.opencheck_reads``.

Where a source is placed: its national register country
(``SourceInfo.country``), else the countries it declares in
``SourceAdapter.countries`` (D3: SEC EDGAR under US shareholders), and a US
state register under its subdivision (``SourceAdapter.subdivision``, D7).
Sources that supply a field everywhere (GLEIF, OpenCorporates, OpenAleph,
Wikidata, MEIP) are one "every country" block, never repeated per country
(D4). A source that is neither placed nor in that block (the sanctions and PEP
screens, procurement, ESG) is not in the table: it describes a company's
risk or activity, not where its record comes from. It still declares what
its mapper draws, so the declaration is checked like every other.

``parent`` is GLEIF's accounting consolidation and is never worded as
ownership. ``beneficial_owners`` is said only of a source whose
``bo_regimes`` regime is a beneficial ownership register: SEC EDGAR's 13D/13G
filers are the SEC's beneficial owners of 5% or more of a class, holders of
shares, so ``shareholders`` (the ``disclosure.DISCLOSES`` reading).
"""

from __future__ import annotations

from functools import lru_cache
from typing import Any, Iterable, Literal

from pydantic import BaseModel, Field

FieldName = Literal[
    "identity",
    "status",
    "officers",
    "shareholders",
    "beneficial_owners",
    "parent",
    "history",
]

#: The fields, in the order the table lists them.
FIELDS: tuple[str, ...] = (
    "identity",
    "status",
    "officers",
    "shareholders",
    "beneficial_owners",
    "parent",
    "history",
)

#: How each field is named to a reader. Mirrored in
#: ``frontend/src/lib/fieldSources.ts`` (when the page lands) and checked
#: against ``knowability.BANNED_VOCABULARY`` by the tests.
FIELD_WORDS: dict[str, str] = {
    "identity": "Name, number, legal form and address",
    "status": "Register status",
    "officers": "Officers and directors",
    "shareholders": "Shareholders and registered holders",
    "beneficial_owners": "Beneficial owners",
    "parent": "Parent company (accounting consolidation)",
    "history": "Changes over time",
}

#: What a field means, one sentence each, for the generated page and the API.
FIELD_NOTES: dict[str, str] = {
    "identity": "The company's own record: its name, register number, legal form and address.",
    "status": "Whether the register records the company as live, in liquidation or dissolved.",
    "officers": "Directors, board members and other officers, as the register names them.",
    "shareholders": (
        "Shareholders, members or partners as a register or filing records them. "
        "A registered holding is not a beneficial ownership declaration."
    ),
    "beneficial_owners": (
        "Beneficial owners declared under the jurisdiction's own definition, "
        "from a beneficial ownership register."
    ),
    "parent": (
        "The company that consolidates it in its accounts, from GLEIF. "
        "Consolidation is not ownership, and no share is stated."
    ),
    "history": "Dated changes to the record, shown on the History tab.",
}

#: Fields that hold people or relationships. A national register that
#: supplies none of them is read for the entity's own record only.
PEOPLE_FIELDS: frozenset[str] = frozenset({"officers", "shareholders", "beneficial_owners"})

#: Interest types that name an officer rather than an owner.
OFFICER_INTEREST_TYPES: frozenset[str] = frozenset(
    {"seniorManagingOfficial", "boardMember", "boardChair"}
)

#: The details sentence the GLEIF mappers write on a Level 2 relationship.
_CONSOLIDATION_MARK = "accounting consolidation"

#: Sources that supply a field but are placed in no country and are not in
#: the every-country block: the sanctions and PEP screens, procurement, ESG,
#: and the EITI-collected registers (several countries each, decided by the
#: data rather than the adapter). Pinned by ``test_field_sources.py`` so a
#: new source is placed on purpose.
NOT_IN_TABLE: frozenset[str] = frozenset(
    {
        "austender",
        "chilecompra",
        "climatetrace",
        "bg_ppa",
        "compras_gov_br",
        "seao_quebec",
        "grants_canada",
        "fintrac_msb",
        "dgcp_dominican",
        "eiti",
        "eiti_assessment",
        "eiti_bo",
        "eiti_soe",
        "eiti_zambia",
        "estma",
        "everypolitician",
        "find_tender_uk",
        "kimdis_greece",
        "mtender_moldova",
        "nrgi_noc",
        "opensanctions",
        "prozorro_ukraine",
        "ted_eu",
        "wikirate",
    }
)

#: How each probe tier is named to a reader.
TIER_WORDS: dict[str, str] = {
    "live": "read live",
    "index": "read from an index OpenCheck builds",
    "snapshot": "read from a published dataset",
    "curated": "read from a curated set",
    "inactive": "not read at present",
}

#: Timeline readers that are not registered sources, with the country whose
#: History they feed. BODACC and the JOAFE are France's (decision F of the
#: BODACC ticket: not a source).
HISTORY_READERS: dict[str, dict[str, str]] = {
    "bodacc": {"name": "BODACC (Bulletin officiel des annonces civiles et commerciales)", "country": "FR", "licence": "Licence Ouverte / Open Licence 2.0"},
    "joafe": {"name": "JOAFE (Journal officiel des associations)", "country": "FR", "licence": "Licence Ouverte / Open Licence 2.0"},
}


#: Sources whose mapper draws people or relationships that none of the table's
#: fields describe, with why. Such a source is "record only" in the
#: knowability sentence (it supplies no people field), and the mapper contract
#: test names it here rather than reading it as a missing declaration.
PEOPLE_IN_NO_FIELD: dict[str, str] = {
    "cvr_denmark": (
        "fully liable partners (fuldt ansvarlige deltagere) of a partnership: "
        "a partnership interest CVR states no size for, neither an officer "
        "role nor a registered shareholding"
    ),
}

#: The same people in a few words, for the knowability coverage sentence
#: ("OpenCheck reads CVR for the register record and a partnership's
#: partners"). Keyed like ``PEOPLE_IN_NO_FIELD``; ``test_field_sources.py``
#: pins the two to the same sources. Without it the sentence said CVR was
#: read "for the register record only" while the CVR card listed the
#: partners (weekly production explorer, 14 Dec 2026, Marslund I/S).
PEOPLE_IN_NO_FIELD_SHORT: dict[str, str] = {
    "cvr_denmark": "a partnership's partners",
}


def timeline_sources() -> frozenset[str]:
    """Every source id the History tab reads, from the timeline emitters.

    The emitter modules in ``opencheck/timeline/`` are named after their
    source (``test_frontend_parity.py`` pins them to ``HISTORY_SOURCES`` in
    ``historyMode.ts``), so the module list is the list of History sources.
    """
    import pkgutil

    from . import timeline

    infrastructure = {"assemble", "model", "service"}
    return frozenset(
        info.name
        for info in pkgutil.iter_modules(timeline.__path__)
        if info.name not in infrastructure
    )


# ----------------------------------------------------------------------
# Observation: what a statement shows
# ----------------------------------------------------------------------
def _reads_bo_register(source_id: str) -> bool:
    """A source that publishes a beneficial ownership register: its
    ``bo_regimes`` regime is a ``bo_register``, or ``disclosure.DISCLOSES``
    says it discloses beneficial owners (the EITI-collected registers, which
    have no regime of their own)."""
    from .bods.bo_regimes import REGIMES
    from .disclosure import DISCLOSES

    regime = REGIMES.get(source_id)
    if regime is not None and regime.regime_kind == "bo_register":
        return True
    return "beneficial_owners" in DISCLOSES.get(source_id, ())


def statement_fields(source_id: str, stmt: Any) -> set[str]:
    """The fields one mapped statement shows, for the source that mapped it.

    ``history`` is never observed here (no statement shows it). A beneficial
    ownership flag counts as ``beneficial_owners`` only for a source whose
    regime is a beneficial ownership register; anywhere else it is a holding
    the source records (``shareholders``).
    """
    from .bods.liveness import _is_status_annotation
    from .bods.officer_roles import officer_position

    if not isinstance(stmt, dict):
        return set()
    out: set[str] = set()
    record_type = stmt.get("recordType")
    if record_type == "entity":
        out.add("identity")
        if any(
            isinstance(a, dict) and _is_status_annotation(a)
            for a in stmt.get("annotations") or []
        ):
            out.add("status")
        return out
    if record_type != "relationship":
        return out
    rd = stmt.get("recordDetails") or {}
    for interest in rd.get("interests") or []:
        if not isinstance(interest, dict):
            continue
        kind = interest.get("type")
        details = str(interest.get("details") or "")
        if _CONSOLIDATION_MARK in details:
            out.add("parent")
            continue
        if kind in OFFICER_INTEREST_TYPES or officer_position(interest):
            out.add("officers")
            continue
        flag = interest.get("beneficialOwnershipOrControl")
        if isinstance(flag, bool) and _reads_bo_register(source_id):
            # An entry on a beneficial ownership register, the flag set
            # either way: a person, or a registrable legal entity (a UK
            # corporate PSC carries ``false``). A holding with no flag is a
            # shareholder list the register also keeps (Estonia's osanikud).
            out.add("beneficial_owners")
            continue
        if flag is True:
            # The SEC's 13D/13G filers, Wikidata's owners: holders, never
            # the AML sense (the ``disclosure.DISCLOSES`` reading).
            out.add("shareholders")
            continue
        if kind == "shareholding":
            out.add("shareholders")
    return out


def observed_fields(source_id: str, statements: Iterable[Any]) -> set[str]:
    out: set[str] = set()
    for stmt in statements:
        out |= statement_fields(source_id, stmt)
    return out


# ----------------------------------------------------------------------
# The table
# ----------------------------------------------------------------------
class FieldSource(BaseModel):
    """One source in one cell of the table."""

    #: Adapter id (``SourceInfo.id``), or a timeline reader's id.
    source_id: str
    #: The source's name, as the Sources page shows it.
    name: str
    #: How OpenCheck reads it, from the source's health probe: ``live``,
    #: ``index``, ``snapshot``, ``curated`` or ``inactive``. A source read
    #: from an index first and live for what the index lacks lists both.
    tiers: list[str] = Field(default_factory=list)
    #: The tiers in words ("read live", "read from an index OpenCheck builds").
    tier_words: str
    #: The licence identifier the source declares.
    licence: str
    #: Whether the licence allows commercial reuse (``licensing.classify``):
    #: ``yes``, ``no`` or ``conditional`` (allowed on terms, such as a fee or
    #: an agreement).
    commercial_use: Literal["yes", "no", "conditional"]
    #: Whether the licence requires derived works to carry the same licence.
    share_alike: bool
    #: Whether a live read needs an API key configured on the server.
    requires_api_key: bool
    #: Source ids this one republishes (OpenCorporates mirrors the registers).
    derived_from: list[str] = Field(default_factory=list)


class FieldRow(BaseModel):
    """One field of the table and the sources that supply it."""

    #: Field id, one of ``FIELDS``.
    field: str
    #: The field in words.
    label: str
    #: What the field means, one sentence.
    note: str
    #: Sources in this jurisdiction that supply the field. Empty means no
    #: OpenCheck source does, which the table says rather than hides.
    sources: list[FieldSource] = Field(default_factory=list)


class FieldSourceTable(BaseModel):
    """Which source supplies which field, for one jurisdiction."""

    #: The code asked for, upper-cased (ISO 3166-1 alpha-2, or a US state
    #: as ISO 3166-2).
    code: str
    #: The place in words ("Norway"; "New York, United States"), or the code
    #: when it names no country.
    name: str
    #: One row per field, in ``FIELDS`` order.
    rows: list[FieldRow]
    #: Subdivisions with their own registers (``US`` → ``US-NY`` …), whose
    #: tables are asked for separately.
    subdivisions: list[str] = Field(default_factory=list)
    #: True when no OpenCheck source is placed in this jurisdiction.
    no_country_source: bool
    #: People a source here names that none of the fields describe, one
    #: sentence each (Denmark's fully liable partners).
    also_names: list[str] = Field(default_factory=list)


def _tiers(source_id: str) -> list[str]:
    from .sources.probes import PROBES

    probe = PROBES.get(source_id)
    if probe is None:
        return []
    tiers: list[str] = [probe.tier]
    # An index-first source that falls back to a live read (Estonia, Canada).
    if probe.tier == "index" and "live" in probe.expect_liveness:
        tiers.append("live")
    return tiers


def _source_entry(source_id: str) -> FieldSource:
    from . import licensing
    from .sources import REGISTRY

    if source_id in HISTORY_READERS:
        reader = HISTORY_READERS[source_id]
        terms = licensing.classify(reader["licence"])
        return FieldSource(
            source_id=source_id,
            name=reader["name"],
            tiers=["live"],
            tier_words=TIER_WORDS["live"],
            licence=reader["licence"],
            commercial_use=terms.commercial_use,
            share_alike=terms.share_alike,
            requires_api_key=False,
        )
    adapter = REGISTRY[source_id]
    info = adapter.info
    terms = licensing.classify(info.license)
    tiers = _tiers(source_id)
    return FieldSource(
        source_id=source_id,
        name=info.name,
        tiers=tiers,
        tier_words=", then ".join(TIER_WORDS[t] for t in tiers) or "not recorded",
        licence=info.license,
        commercial_use=terms.commercial_use,
        share_alike=terms.share_alike,
        requires_api_key=bool(info.requires_api_key),
        derived_from=sorted(getattr(adapter, "derived_from", frozenset())),
    )


def placement(source_id: str) -> frozenset[str]:
    """The jurisdiction codes a registered source is placed under.

    Empty for a source that supplies its fields everywhere (the every-country
    block) or a source with no fields in the table.
    """
    from .sources import REGISTRY

    adapter = REGISTRY[source_id]
    if adapter.subdivision:
        return frozenset({adapter.subdivision})
    country = (adapter.info.country or "").upper()
    if country:
        return frozenset({country}) | adapter.countries
    return frozenset(adapter.countries)


@lru_cache(maxsize=1)
def _index() -> tuple[dict[str, dict[str, list[str]]], dict[str, list[str]], dict[str, set[str]]]:
    """(code → field → source ids, everywhere field → source ids, country → subdivisions)."""
    from .sources import REGISTRY

    by_code: dict[str, dict[str, list[str]]] = {}
    everywhere: dict[str, list[str]] = {f: [] for f in FIELDS}
    subdivisions: dict[str, set[str]] = {}
    history = timeline_sources()
    for source_id in sorted(REGISTRY):
        adapter = REGISTRY[source_id]
        fields = set(adapter.supplies)
        if source_id in history:
            fields.add("history")
        if not fields:
            continue
        codes = placement(source_id)
        if adapter.subdivision:
            subdivisions.setdefault(adapter.subdivision.split("-")[0], set()).add(
                adapter.subdivision
            )
        if not codes:
            if adapter.everywhere:
                for f in FIELDS:
                    if f in fields:
                        everywhere[f].append(source_id)
            continue
        for code in codes:
            for f in FIELDS:
                if f in fields:
                    by_code.setdefault(code, {}).setdefault(f, []).append(source_id)
    for reader_id, reader in HISTORY_READERS.items():
        by_code.setdefault(reader["country"], {}).setdefault("history", []).append(reader_id)
    return by_code, everywhere, subdivisions


def _rows(cells: dict[str, list[str]]) -> list[FieldRow]:
    return [
        FieldRow(
            field=f,
            label=FIELD_WORDS[f],
            note=FIELD_NOTES[f],
            sources=[_source_entry(s) for s in sorted(set(cells.get(f, [])))],
        )
        for f in FIELDS
    ]


def field_sources(code: str) -> FieldSourceTable:
    """The table for one jurisdiction. An unknown code is answered, empty."""
    cc = (code or "").strip().upper()
    by_code, _everywhere, subdivisions = _index()
    cells = by_code.get(cc, {})
    rows = _rows(cells)
    placed = sorted({s.source_id for r in rows for s in r.sources})
    return FieldSourceTable(
        code=cc,
        name=_place_name(cc),
        rows=rows,
        subdivisions=sorted(subdivisions.get(cc, set())),
        no_country_source=not any(cells.values()),
        also_names=[also_names_sentence(sid) for sid in placed if sid in PEOPLE_IN_NO_FIELD],
    )


def also_names_sentence(source_id: str) -> str:
    """The sentence the page and the table say for a ``PEOPLE_IN_NO_FIELD`` source."""
    from .sources import REGISTRY

    name = REGISTRY[source_id].info.name if source_id in REGISTRY else source_id
    return f"{name} also names {PEOPLE_IN_NO_FIELD[source_id]}."


def place_names(codes: Iterable[str]) -> dict[str, str]:
    """Each code in words, for a picker."""
    return {c: _place_name(c) for c in codes}


def state_name(code: str) -> str:
    """A state or province as it reads in a sentence, without its country."""
    return "Washington, DC" if code == "US-DC" else _place_name(code).split(",")[0]


def everywhere() -> list[FieldRow]:
    """The sources that supply a field in every jurisdiction (D4)."""
    _by_code, every, _subdivisions = _index()
    return _rows(every)


def covered_codes() -> list[str]:
    """Every jurisdiction code with at least one placed source, sorted."""
    by_code, _everywhere, _subdivisions = _index()
    return sorted(c for c, cells in by_code.items() if any(cells.values()))


def as_json(codes: Iterable[str]) -> dict[str, Any]:
    """The shape served by ``GET /field-sources`` and the MCP pre-flight."""
    return {
        "jurisdictions": [field_sources(c).model_dump() for c in codes],
        "everywhere": [row.model_dump() for row in everywhere()],
    }


# ----------------------------------------------------------------------
# The generated page
# ----------------------------------------------------------------------
DOC_PATH = "docs/sources-by-country.md"

_DOC_HEADER = (
    "<!-- GENERATED by backend/scripts/generate_field_sources_doc.py from the "
    "adapter registry — declare a source's fields on its adapter "
    "(SourceAdapter.supplies), then regenerate. -->"
)


def _place_name(code: str) -> str:
    import pycountry

    try:
        if "-" in code:
            sub = pycountry.subdivisions.get(code=code)
            parent = pycountry.countries.get(alpha_2=code[:2])
            if sub is not None and parent is not None:
                return f"{sub.name}, {parent.name}"
        country = pycountry.countries.get(alpha_2=code)
        if country is not None:
            return getattr(country, "common_name", None) or country.name
    except (KeyError, LookupError, AttributeError):
        pass
    return code


def _cell(sources: list[FieldSource]) -> str:
    if not sources:
        return "— no OpenCheck source"
    parts = []
    for s in sources:
        terms = []
        terms.append(s.tier_words)
        licence = s.licence.replace("|", "\\|")
        notes = {
            "yes": [],
            "no": ["non-commercial"],
            "conditional": ["commercial use on conditions"],
        }[s.commercial_use]
        if s.share_alike:
            notes.append("share-alike")
        if s.requires_api_key:
            notes.append("needs an API key")
        if s.derived_from:
            notes.append("republishes registers")
        extra = f"; {', '.join(notes)}" if notes else ""
        parts.append(f"{s.name} (`{s.source_id}`; {', '.join(terms)}; {licence}{extra})")
    return "<br>".join(parts)


def _table(rows: list[FieldRow]) -> list[str]:
    out = ["| Field | Sources |", "|---|---|"]
    for row in rows:
        out.append(f"| {row.label} | {_cell(row.sources)} |")
    return out


def render_markdown() -> str:
    """``docs/sources-by-country.md``. Undated on purpose: an index's as-of
    date is a runtime fact (the Sources page reads it from ``/source-health``),
    and a dated page would drift every night."""
    lines = [
        "# Which source supplies which field, per country",
        "",
        _DOC_HEADER,
        "",
        "For each jurisdiction OpenCheck reads, the fields a reader asks about and the "
        "OpenCheck sources that supply them, with how each is read and its licence. "
        "Everything here is derived from the code: each source declares the fields its "
        "mapper draws, and a test checks the declaration against what the mapper actually "
        "draws, so the page cannot claim a field a source does not supply. The same table "
        "is served by `GET /field-sources` and by the MCP tool `opencheck_knowability`. "
        "What each jurisdiction's registers publish about beneficial owners, and who may "
        "see it, is on [What is knowable, per jurisdiction](knowability.md).",
        "",
        "## The fields",
        "",
        "| Field | What it means |",
        "|---|---|",
    ]
    for f in FIELDS:
        lines.append(f"| {FIELD_WORDS[f]} | {FIELD_NOTES[f]} |")
    lines += [
        "",
        "## Every country",
        "",
        "These sources supply a field wherever a company has a record in them, so they "
        "are listed once here rather than under each country. Whether a given company is "
        "in them is a fact about that company, not the country.",
        "",
    ]
    lines += _table(everywhere())
    lines += [
        "",
        "## By country",
        "",
        "A field with no OpenCheck source says so. A country not listed has no source "
        "placed in it: only the sources above.",
        "",
    ]
    for code in covered_codes():
        table = field_sources(code)
        lines += [f"### {table.name} ({code})", ""]
        if table.subdivisions:
            lines += [
                "State registers have their own tables: "
                + ", ".join(table.subdivisions)
                + ".",
                "",
            ]
        lines += _table(table.rows)
        for sentence in table.also_names:
            lines += ["", sentence]
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"
