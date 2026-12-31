"""Wikidata adapter.

Wikidata is OpenCheck's primary cross-source identifier bridge: a
Q-ID resolved from any one source can be reconciled against every
other source. Two endpoints are used:

* ``wbsearchentities`` (MediaWiki Action API) — cheap fuzzy name
  lookup, returns Q-IDs + labels + descriptions. Used for search.
* Wikidata Query Service (SPARQL) at
  ``WIKIDATA_SPARQL_ENDPOINT`` — used for fetch, a single query
  returns everything the BODS mapper and risk-signal layer need
  about a Q-ID (P31 instance, DOB/DOD, citizenship, positions held,
  LEI/OpenCorporates/ISIN identifiers, jurisdiction and inception).

Live-available whenever ``OPENCHECK_ALLOW_LIVE=true`` — Wikidata is
public, CC0, and requires no key. WDQS asks for a descriptive
User-Agent, which our shared ``build_client()`` already sets.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
from typing import Any

import httpx

from .. import degradation, identifiers
from ..bods.refs import OWN_SHARES, SHARE_NOT_STATED
from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from ..secret_scrub import describe_exception
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo

# 20-char ISO 17442 LEI shape (shared; see opencheck/identifiers.py).
_LEI_SHAPE = identifiers.LEI_PATH_SHAPE

_SEARCH_API = "https://www.wikidata.org/w/api.php"

#: The Query Service did not answer the main query (an HTTP error status, or
#: a 200 carrying WDQS's own error). Names the source, never the entity
#: (``degradation.record``).
_FETCH_FAILED_DETAIL = (
    "The Wikidata Query Service did not answer, so the entity's Wikidata "
    "record was not read."
)


class WikidataUnavailable(RuntimeError):
    """WDQS answered with an error instead of a result set.

    ``_sparql`` returns ``{}`` for that, which a caller must not read as "no
    match": a payload with no ``results`` key is a failed query. The message
    is fixed, so ``describe_exception`` has nothing to scrub.
    """

    def __init__(self) -> None:
        super().__init__("the Wikidata Query Service did not answer")
_CACHE_NS = "wikidata"

# Single SPARQL query that yields labels, classifying P31 (instance of),
# personal details, corporate identifiers, and incorporation info in one
# round-trip. OPTIONAL blocks mean rows are produced per combination of
# present values — the caller groups them client-side.
#
# The subject is written into every triple pattern as ``wd:Q…`` rather than
# bound once with ``BIND(wd:Q… AS ?qid)``: QLever (WDQS v2, which replaces
# Blazegraph by 30 June 2027) evaluates each OPTIONAL before it joins, so a
# BIND-ed subject left every OPTIONAL scanning the whole graph and the query
# ran past the 60-second limit. Written in place it answers in half a second
# with the same rows, and Blazegraph reads it the same way.
#
# P749 (parent organization) and P127 (owned by) are included so that the
# BODS mapper can emit lightweight relationship statements for entity subjects
# that declare a corporate parent on Wikidata.  Both are treated as "owning /
# controlling entity" relationships; the mapper emits ``otherInfluenceOrControl``
# interests with ``beneficialOwnershipOrControl: false``.
_FETCH_QUERY = """
SELECT ?label ?labelLang ?description ?instance ?instanceLabel
       ?dob ?dod ?citizenship ?citizenshipLabel ?citizenshipIso
       ?position ?positionLabel ?positionStart ?positionEnd
       ?lei ?openCorporates ?isin
       ?country ?countryLabel ?countryIso ?inception
       ?parentOrg ?parentOrgLabel ?ownedBy ?ownedByLabel
WHERE {
  OPTIONAL {
    wd:%(qid)s rdfs:label ?label
    FILTER(LANG(?label) IN ("en", "mul", "de", "fr", "es", "pt", "ru", "uk", "el", "zh", "ar"))
    BIND(LANG(?label) AS ?labelLang)
  }
  OPTIONAL { wd:%(qid)s schema:description ?description FILTER(LANG(?description) = "en") }
  OPTIONAL { wd:%(qid)s wdt:P31 ?instance }
  OPTIONAL { wd:%(qid)s wdt:P569 ?dob }
  OPTIONAL { wd:%(qid)s wdt:P570 ?dod }
  OPTIONAL {
    wd:%(qid)s wdt:P27 ?citizenship
    OPTIONAL { ?citizenship wdt:P297 ?citizenshipIso }
  }
  OPTIONAL {
    wd:%(qid)s p:P39 ?positionStmt .
    ?positionStmt ps:P39 ?position .
    OPTIONAL { ?positionStmt pq:P580 ?positionStart }
    OPTIONAL { ?positionStmt pq:P582 ?positionEnd }
  }
  OPTIONAL { wd:%(qid)s wdt:P1278 ?lei }
  OPTIONAL { wd:%(qid)s wdt:P1320 ?openCorporates }
  OPTIONAL { wd:%(qid)s wdt:P946 ?isin }
  OPTIONAL {
    wd:%(qid)s wdt:P17 ?country
    OPTIONAL { ?country wdt:P297 ?countryIso }
  }
  OPTIONAL { wd:%(qid)s wdt:P571 ?inception }
  OPTIONAL { wd:%(qid)s wdt:P749 ?parentOrg }
  OPTIONAL { wd:%(qid)s wdt:P127 ?ownedBy }
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en,mul" }
}
"""


# SPARQL query for *current* roleholders of an entity — people who hold
# well-known corporate governance roles (P169 CEO, P488 chair, P3320 board
# member, P6346 treasurer, P1037 director/manager) with no end-date qualifier.
# Each row carries its rank and the person's date of death (P570), which
# ``_current_role_rows`` reads: "no end date" alone is weak evidence.
# Run concurrently with _FETCH_QUERY for entity subjects only.
_ROLEHOLDER_QUERY = """
SELECT ?roleLabel ?person ?personLabel ?rank ?start ?dod ?dob ?dobPrecision WHERE {
  {
    wd:%(qid)s p:P169 ?stmt .
    ?stmt ps:P169 ?person ; wikibase:rank ?rank .
    BIND("chief executive officer" AS ?roleLabel)
    OPTIONAL { ?stmt pq:P580 ?start }
    OPTIONAL { ?stmt pq:P582 ?end }
  } UNION {
    wd:%(qid)s p:P488 ?stmt .
    ?stmt ps:P488 ?person ; wikibase:rank ?rank .
    BIND("chairperson" AS ?roleLabel)
    OPTIONAL { ?stmt pq:P580 ?start }
    OPTIONAL { ?stmt pq:P582 ?end }
  } UNION {
    wd:%(qid)s p:P3320 ?stmt .
    ?stmt ps:P3320 ?person ; wikibase:rank ?rank .
    BIND("board member" AS ?roleLabel)
    OPTIONAL { ?stmt pq:P580 ?start }
    OPTIONAL { ?stmt pq:P582 ?end }
  } UNION {
    wd:%(qid)s p:P6346 ?stmt .
    ?stmt ps:P6346 ?person ; wikibase:rank ?rank .
    BIND("treasurer" AS ?roleLabel)
    OPTIONAL { ?stmt pq:P580 ?start }
    OPTIONAL { ?stmt pq:P582 ?end }
  } UNION {
    wd:%(qid)s p:P1037 ?stmt .
    ?stmt ps:P1037 ?person ; wikibase:rank ?rank .
    BIND("director/manager" AS ?roleLabel)
    OPTIONAL { ?stmt pq:P580 ?start }
    OPTIONAL { ?stmt pq:P582 ?end }
  }
  FILTER(!BOUND(?end))
  FILTER(?rank != wikibase:DeprecatedRank)
  FILTER(ISIRI(?person))
  OPTIONAL { ?person wdt:P570 ?dod }
  OPTIONAL {
    ?person p:P569 ?dobStmt .
    ?dobStmt wikibase:rank ?dobRank ; psv:P569 ?dobNode .
    ?dobNode wikibase:timeValue ?dob ; wikibase:timePrecision ?dobPrecision .
    FILTER(?dobRank != wikibase:DeprecatedRank)
  }
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en,mul" }
}
"""


# Controlling-owner extraction (prototype — see docs/wikidata-ownership.md).
# One statement node per owner so qualifiers (P1107 proportion) and references
# (prov:wasDerivedFrom → P248 stated-in / P854 reference URL / P813 retrieved)
# come back alongside each ownership edge. P127 (owned by) and P749 (parent
# organization) are queried as two UNION branches so we can record which.
_OWNERSHIP_QUERY = """
SELECT ?st ?rank ?owner ?ownerLabel ?via ?ownerClass ?ownerIso ?ownerCountry
       ?proportion ?basis ?start ?end ?asOf ?statedIn ?statedInLabel ?refUrl ?retrieved
WHERE {
  {
    wd:%(qid)s p:P127 ?st . ?st ps:P127 ?owner . BIND("P127" AS ?via)
  } UNION {
    wd:%(qid)s p:P749 ?st . ?st ps:P749 ?owner . BIND("P749" AS ?via)
  }
  OPTIONAL { ?owner wdt:P31 ?ownerClass }
  OPTIONAL { ?owner wdt:P297 ?ownerIso }
  OPTIONAL { ?owner wdt:P17 ?ownerCountryItem . OPTIONAL { ?ownerCountryItem wdt:P297 ?ownerCountry } }
  OPTIONAL { ?st wikibase:rank ?rank }
  OPTIONAL { ?st pq:P1107 ?proportion }
  OPTIONAL { ?st pq:P1013|pq:P518|pq:P5102 ?basis }
  OPTIONAL { ?st pq:P585 ?asOf }
  OPTIONAL { ?st pq:P580 ?start }
  OPTIONAL { ?st pq:P582 ?end }
  OPTIONAL {
    # A subquery anchored on this entity's own P127/P749 statements: as a
    # nested OPTIONAL, QLever (WDQS v2) read every reference in Wikidata
    # before the join and took ~30 s; anchored, it takes ~0.5 s, same rows.
    SELECT ?st ?statedIn ?refUrl ?retrieved WHERE {
      wd:%(qid)s p:P127|p:P749 ?st .
      ?st prov:wasDerivedFrom ?ref .
      OPTIONAL { ?ref pr:P248 ?statedIn }
      OPTIONAL { ?ref pr:P854 ?refUrl }
      OPTIONAL { ?ref pr:P813 ?retrieved }
    }
  }
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en,mul" }
}
"""

# Phase 240: which of the classifier's root classes each owner class sits
# under (``P279*``). Asked once per *class*, not per owner, and cached per
# class: the ownership query above stays cheap on a slow WDQS, and the classes
# ("Ministry of Norway", "Federal Agency") recur across lookups. Wikidata
# rarely types a ministry as ``ministry`` itself — Equinor's owners are
# "ministry of trade" and "Ministry of Norway", Rosneft's are "executive
# branch" and "Federal Agency" — so a direct-P31 match classified every one of
# them as a company.
_CLASS_ROOTS_QUERY = """
SELECT ?cls ?root WHERE {
  VALUES ?cls { %(classes)s }
  VALUES ?root { %(roots)s }
  ?cls wdt:P279* ?root .
}
"""


#: Roles one person holds at a time, so that a preferred-rank statement speaks
#: for the others. Never a board seat, which many people hold at once.
_SINGLE_HOLDER_ROLES = frozenset({"chief executive officer", "chairperson"})


def _current_role_rows(bindings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The roleholder rows Wikidata itself does not show to be out of date.

    Wikidata often never dates a departure. Two things it does record settle
    some of them:

    * **The person has died** (P570). Volkswagen listed three board members who
      died in 1968, 1996 and 2003.
    * **Another holder has preferred rank**, for a role one person holds at a
      time. Maersk had Søren Skou (normal) beside Vincent Clerc (preferred). A
      normal-rank holder who started *after* every preferred one is kept: the
      rank is then the thing nobody updated.

    Preferred rank is not proof the holder still serves (NatWest's Alison Rose
    kept it three years after leaving); ``register_roles.mark_no_end_date``
    says so where no register names the person.
    """
    rows = [row for row in bindings if not _bv(row, "dod")]
    preferred: dict[str, list[str]] = {}
    for row in rows:
        role = _bv(row, "roleLabel") or ""
        if role in _SINGLE_HOLDER_ROLES and _is_preferred(row):
            preferred.setdefault(role, []).append(_bv(row, "start") or "")
    return [
        row
        for row in rows
        if (starts := preferred.get(_bv(row, "roleLabel") or "")) is None
        or _is_preferred(row)
        or (all(starts) and (_bv(row, "start") or "") > max(starts))
    ]


def _is_preferred(row: dict[str, Any]) -> bool:
    return (_bv(row, "rank") or "").endswith("#PreferredRank")


def _parse_roleholders(bindings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collapse roleholder SPARQL rows into a deduplicated per-person list.

    Returns a list of::

        {
          "qid":   "Q12345",
          "name":  "Jane Smith",
          "roles": [{"label": "chief executive officer", "start": "2021-04-01"}, ...]
        }

    Multiple rows for the same person (one per role) are merged into a
    single entry whose ``roles`` list carries each distinct role once.
    """
    by_person: dict[str, dict[str, Any]] = {}
    for row in _current_role_rows(bindings):
        person_uri = _bv(row, "person")
        if not person_uri:
            continue
        person_qid = _qid_from_uri(person_uri)
        if not person_qid or not person_qid.startswith("Q"):
            continue
        name = _bv(row, "personLabel") or person_qid
        role_label = _bv(row, "roleLabel") or "officeholder"
        start = _bv(row, "start")

        if person_qid not in by_person:
            by_person[person_qid] = {"qid": person_qid, "name": name, "roles": [], "_dobs": set()}
        dob = _dob_at_precision(_bv(row, "dob"), _bv(row, "dobPrecision"))
        if dob:
            by_person[person_qid]["_dobs"].add(dob)

        existing_labels = {r["label"] for r in by_person[person_qid]["roles"]}
        if role_label not in existing_labels:
            by_person[person_qid]["roles"].append(
                {"label": role_label, "start": start}
            )

    out: list[dict[str, Any]] = []
    for person in by_person.values():
        dobs = person.pop("_dobs")
        # Two different birth dates on one item is a dispute, not a fact:
        # publish none rather than pick one (Phase 250).
        if len(dobs) == 1:
            person["birth_date"] = next(iter(dobs))
        out.append(person)
    return out


def _dob_at_precision(value: str | None, precision: str | None) -> str | None:
    """A Wikidata P569 value at the precision Wikidata records it (Phase 250).

    SPARQL hands every date back as a full ``xsd:dateTime`` — a birth known
    only to the year arrives as ``1956-01-01T00:00:00Z``. Reading that as
    1 January would invent a month, and the FullCheck person merge keys on
    year **and month** (``reconcile.ts::personKey``), so a year-only date
    must stay ``YYYY``. Precision 11 = day, 10 = month, 9 = year; anything
    coarser (decade, century) is not a birth date worth publishing.
    """
    if not value:
        return None
    try:
        prec = int(precision) if precision is not None else 11
    except ValueError:
        return None
    m = re.match(r"^\+?(\d{4})-(\d{2})-(\d{2})", value)
    if not m:
        return None
    year, month, day = m.groups()
    if prec >= 11:
        return f"{year}-{month}-{day}"
    if prec == 10:
        return f"{year}-{month}"
    if prec == 9:
        return year
    return None


# ---------------------------------------------------------------------
# Controlling-owner classification + parsing (prototype)
# ---------------------------------------------------------------------

# Wikidata P31 class QIDs → owner category. An owner's class set is its
# direct P31 classes **plus** whichever of the roots below they sit under by
# ``P279*`` (``_CLASS_ROOTS_QUERY``, Phase 240); a name-hint fallback handles
# the cases where Wikidata's P31 is generic. Every QID here was checked against
# Wikidata on 24 Sept 2026 — the Phase 62 table carried four that named
# something else ("Lautenschläger" for sovereign wealth fund, "functional
# programming" and "athletic conference" for trust, a deleted item for noble
# family). ``test_wikidata_ownership.py`` pins the labels.
_PERSON_CLASSES = frozenset({"Q5"})                                 # human
_FOUNDATION_CLASSES = frozenset({"Q157031", "Q708676", "Q163740"})  # foundation, charity, nonprofit
# trust (legal arrangement); organisation constituted as a trust
_ARRANGEMENT_CLASSES = frozenset({"Q854022", "Q104637669"})
_STATE_CLASSES = frozenset({"Q3624078", "Q7275", "Q6256"})  # sovereign state, state, country
_STATEBODY_CLASSES = frozenset({
    "Q192350",   # ministry
    "Q327333",   # government agency
    "Q7188",     # government
    "Q35798",    # executive branch
})
# Anything that is a business, a company or a state-owned enterprise is a
# company, whatever else it is: a statutory corporation sits under both
# "government agency" and "company", and a state-owned enterprise under
# "government organization". BODS models an SOE as a registeredEntity that
# connects up to a state — never as a state body itself. "Government
# organization" (Q2659904) is deliberately NOT a state-body root: SOEs sit
# under it.
_COMPANY_CLASSES = frozenset({"Q4830453", "Q783794", "Q270791"})    # business, company, SOE
_GLIE_CLASSES = frozenset({"Q1061648"})                             # sovereign wealth fund
# family, noble family, royal family
_FAMILY_CLASSES = frozenset({"Q8436", "Q13417114", "Q2006518"})

#: The roots ``_CLASS_ROOTS_QUERY`` walks up to. Foundation / arrangement /
#: person stay direct-P31 (plus name hints): their subclass trees are wide and
#: the direct classes are what Wikidata actually uses for them.
_CLASS_ROOTS: frozenset[str] = (
    _STATE_CLASSES | _STATEBODY_CLASSES | _COMPANY_CLASSES | _GLIE_CLASSES
    | _FAMILY_CLASSES
)

_FOUNDATION_HINTS = ("foundation", "stiftung", "fondation", "fondazione", "stichting")
_ARRANGEMENT_HINTS = ("treuhand", " trust", "fiducie", "fideicomiso")

# category → (BODS statement kind, entityType.type). Persons have no entityType.
_CATEGORY_BODS: dict[str, tuple[str, str | None]] = {
    "person": ("person", None),
    "foundation": ("entity", "registeredEntity"),
    "arrangement": ("entity", "arrangement"),
    "company": ("entity", "registeredEntity"),
    "glie": ("entity", "registeredEntity"),
    "state": ("entity", "state"),
    "statebody": ("entity", "stateBody"),
}


#: Items used as the value of "owned by" that are kinds of holder, not holders,
#: with what each says of who holds the stake. Matched on the exact item, never
#: on a class or a name: a named fund is an "institutional investor" too. Read
#: on Wikidata on 26 Dec 2026, when "natural person" stood on 195 companies and
#: "treasury stock" on 8 (Nestlé's 3.3% was listed as a company of that name).
_HOLDER_KINDS: dict[str, str] = {
    "Q1516464": OWN_SHARES,  # treasury stock
    "Q283747": "Public float, not individually identified by Wikidata",
    "Q154954": "Natural person(s) not individually identified by Wikidata",
    "Q381136": "Shareholders, not individually identified by Wikidata",
    "Q557880": "Investors, not individually identified by Wikidata",
    "Q1665188": "Institutional investors, not individually identified by Wikidata",
    "Q703534": "Employees, not individually identified by Wikidata",
    "Q2823722": "Employee shareholders, not individually identified by Wikidata",
}


def _classify_owner(classes: set[str], name: str | None) -> str:
    """Map an owner's class set (+ name hints) to a controlling-owner category.

    ``classes`` is the owner's direct P31 classes together with the
    ``_CLASS_ROOTS`` they reach by ``P279*``. Order matters: a family is
    dropped before anything else, a sovereign wealth fund is an intermediary
    (BODS's government-linked investment entity), and a business beats a
    government class, because Wikidata files state-owned companies and
    statutory corporations under both.
    """
    name_l = (name or "").lower()
    if classes & _FAMILY_CLASSES:
        return "family"
    if classes & _PERSON_CLASSES:
        return "person"
    if classes & _GLIE_CLASSES:
        return "glie"
    # A business is never a state or a state body, whatever government class
    # it also sits under. It can still be a foundation or trust by name below
    # (all three are registeredEntity-or-arrangement anyway).
    if not classes & _COMPANY_CLASSES:
        if classes & _STATEBODY_CLASSES:
            return "statebody"
        if classes & _STATE_CLASSES:
            return "state"
    if classes & _FOUNDATION_CLASSES or any(h in name_l for h in _FOUNDATION_HINTS):
        return "foundation"
    if classes & _ARRANGEMENT_CLASSES or any(h in name_l for h in _ARRANGEMENT_HINTS):
        return "arrangement"
    return "company"


def _ownership_classes(bindings: list[dict[str, Any]]) -> set[str]:
    """Every direct P31 class the ownership rows name, for the roots query."""
    out: set[str] = set()
    for row in bindings:
        cls = _qid_from_uri(_bv(row, "ownerClass"))
        if cls and cls.startswith("Q") and cls[1:].isdigit():
            out.add(cls)
    return out


def _parse_class_roots(
    bindings: list[dict[str, Any]], classes: set[str]
) -> dict[str, list[str]]:
    """``{class: [roots it reaches]}`` for every asked class, ``[]`` for none."""
    out: dict[str, set[str]] = {c: set() for c in classes}
    for row in bindings:
        cls = _qid_from_uri(_bv(row, "cls"))
        root = _qid_from_uri(_bv(row, "root"))
        if cls in out and root:
            out[cls].add(root)
    return {c: sorted(r) for c, r in out.items()}


def _wikidata_date(value: str | None) -> str | None:
    """A WDQS time literal (``2021-12-31T00:00:00Z``) as ``YYYY-MM-DD``.

    WDQS drops the precision: a year-only value arrives as 1 January of that
    year, which BODS permits ("rounded to the first day"), and the relationship
    details say the dates are Wikidata's.
    """
    if not value:
        return None
    text = value.lstrip("+")
    if len(text) < 10 or text[4] != "-" or text[7] != "-":
        return None
    year, month, day = text[:4], text[5:7], text[8:10]
    if not (year.isdigit() and month.isdigit() and day.isdigit()):
        return None
    # A raw year- or month-precision value spells the unknown parts "00";
    # BODS asks for them rounded to the first.
    return f"{year}-{month if month != '00' else '01'}-{day if day != '00' else '01'}"


def _proportion_to_pct(value: str | None) -> float | None:
    """Wikidata P1107 is stored as a ratio (0.92) or, rarely, a percent. Normalise
    to a percentage. Indicative only, and never a shareholding by itself: what it
    is a proportion *of* is :func:`_statement_basis`'s to say."""
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    pct = f * 100 if f <= 1.0 else f
    return round(pct, 4)


#: What an ownership statement's figure (P1107) is a proportion of, where the
#: statement says: the items its "criterion used" (P1013), "applies to part"
#: (P518) or "nature of statement" (P5102) names. Read on Wikidata on 30 Dec
#: 2026. Robert Bosch Industrietreuhand's 93.2% is "voting interest"; Robert
#: Bosch Stiftung's 92% is "share capital".
_VOTES_ITEMS = frozenset({
    "Q2350092",    # voting interest
    "Q111949042",  # voting share
})
_CAPITAL_ITEMS = frozenset({
    "Q330601",  # share capital
    "Q144368",  # authorised capital
})
#: One class of a company's shares. A proportion of a class is not a
#: proportion of the company (Skechers: 75.2% of the B shares), so the figure
#: is not stated.
_SHARE_CLASS_ITEMS = frozenset({
    "Q1081659",  # common stock
    "Q622588",   # preferred stock
    "Q2823721",  # non-voting stock
    "Q277928",   # A share
    "Q4073859",  # B share
})

BASIS_VOTES = "votes"
BASIS_CAPITAL = "capital"

#: Why an owner has no figure although Wikidata gives one.
SHARE_CLASS_NOTE = (
    "Wikidata gives a proportion of one class of shares, not of the company, "
    + SHARE_NOT_STATED
)
SHARES_OR_VOTES_NOTE = (
    "Wikidata gives one figure and marks it as both shares and votes, "
    + SHARE_NOT_STATED
)
OVER_WHOLE_NOTE = (
    "the shares Wikidata gives for this company's current owners add up to more "
    "than 100%, " + SHARE_NOT_STATED
)

#: Percent the current owners' shares may add up to before they cannot all be
#: right. One point over, for rounding.
_WHOLE = 101.0


def _statement_basis(items: set[str]) -> str | None:
    """What a statement's figure is a proportion of: ``votes``, ``capital``, a
    reason not to state it, or None when Wikidata does not say."""
    votes, capital = bool(items & _VOTES_ITEMS), bool(items & _CAPITAL_ITEMS)
    if votes and capital:
        return SHARES_OR_VOTES_NOTE
    if votes:
        return BASIS_VOTES
    if capital:
        return BASIS_CAPITAL
    return SHARE_CLASS_NOTE if items & _SHARE_CLASS_ITEMS else None


def _withhold_impossible_shares(owners: list[dict[str, Any]], today: str) -> None:
    """Take the figure off shares that cannot all be right, in place.

    Wikidata often leaves an old holding undated beside the new one, or files
    a parent beside the company it holds through, so the shares of one
    company's current owners can add up to several times the company. Then a
    figure is kept only where Wikidata marks the statement as share capital or
    gives it preferred rank, and only while those fit in the whole. Where it
    prefers none and dates them all, the latest are kept (Nippon Steel's 100% of
    U.S. Steel, beside funds' stakes from five years before).
    """
    held = [
        o for o in owners
        if o["share_percent"] is not None
        and not (o["end_date"] and o["end_date"] <= today)
    ]

    def fits(rows: list[dict[str, Any]]) -> bool:
        return sum(o["share_percent"] for o in rows) <= _WHOLE

    if fits(held):
        return
    capital = [o for o in held if o["share_basis"] == BASIS_CAPITAL]
    marked = [o for o in held if o["share_basis"] == BASIS_CAPITAL or o["preferred"]]
    keep = marked if fits(marked) else capital if fits(capital) else []
    if not marked and all(o["share_date"] for o in held):
        latest = max(o["share_date"] for o in held)
        newest = [o for o in held if o["share_date"] == latest]
        keep = newest if fits(newest) else []
    kept = {o["qid"] for o in keep}
    for owner in held:
        if owner["qid"] not in kept:
            owner["share_percent"] = None
            owner["share_basis"] = None
            owner["share_note"] = OVER_WHOLE_NOTE


def _parse_ownership(
    bindings: list[dict[str, Any]],
    class_roots: dict[str, list[str]] | None = None,
    *,
    today: str | None = None,
) -> list[dict[str, Any]]:
    """Collapse ownership SPARQL rows into a per-owner list ready for BODS mapping.

    Each entry carries the owner's category (person / foundation / arrangement /
    company / glie / state / stateBody), an **indicative** share percentage, the
    relating property/properties (P127 / P749), the statement's references, the
    owner's country (ISO 3166-1 alpha-2, from its own P297 or its P17 country's)
    and — Phase 240 — the statement's P580 start / P582 end dates.
    **Family-typed owners are dropped** — a "family" is neither a legal entity nor
    a single natural person, so we do not fabricate a person or invent a group.

    ``class_roots`` maps each owner class to the ``_CLASS_ROOTS`` it reaches by
    ``P279*``; without it (a failed roots query, a cached payload) the owner is
    classified on its direct classes alone, as before Phase 240.

    **Ended ownership is kept and dated, never dropped** (Stephen, 24 Sept
    2026). Wikidata keeps a stake that moved between ministries as two P127
    statements, the old one closed by a P582 end time; reading neither date is
    how Equinor came to show three 67% holders. An owner with any statement
    still open is a current owner, dated from that statement; an owner whose
    every statement has ended carries the latest end date, and the mapper
    emits it as an ended relationship.

    **Votes are never a share** (the Bosch votes ticket, 30 Dec 2026).
    ``share_percent`` is a proportion of the company, ``voting_percent`` one of
    its votes, each from its own statement; ``share_basis`` is ``capital`` where
    Wikidata says so and None where it does not say. ``share_note`` is why a
    figure Wikidata gives is not stated.
    """
    from datetime import date as _date

    today = today or _date.today().isoformat()
    roots = class_roots or {}
    by: dict[str, dict[str, Any]] = {}
    for row in bindings:
        if (_bv(row, "rank") or "").endswith("#DeprecatedRank"):
            continue  # Wikidata's own mark for a statement that is wrong
        oqid = _qid_from_uri(_bv(row, "owner"))
        if not oqid or not oqid.startswith("Q"):
            continue
        rec = by.get(oqid)
        if rec is None:
            rec = {
                "qid": oqid, "name": _bv(row, "ownerLabel") or oqid,
                "via": set(), "classes": set(), "countries": set(),
                "statements": {}, "references": [], "_refseen": set(),
            }
            by[oqid] = rec
        via = _bv(row, "via")
        if via:
            rec["via"].add(via)
        cls = _qid_from_uri(_bv(row, "ownerClass"))
        if cls:
            rec["classes"].add(cls)
            rec["classes"].update(roots.get(cls) or ())
        # A state's own ISO code (P297) says which state it is; anything else
        # takes its P17 country's. Both are read so a state that also names a
        # P17 (itself) cannot land in two.
        own_iso = (_bv(row, "ownerIso") or "").strip().upper()
        country = own_iso or (_bv(row, "ownerCountry") or "").strip().upper()
        if len(country) == 2 and country.isalpha():
            rec["countries"].add(country)
        # One entry per ownership statement. Rows from before Phase 240 (a
        # cached payload, a test fixture) carry no ``st``: they collapse into
        # one undated statement, which is what they always meant.
        st_key = _bv(row, "st") or "_"
        st = rec["statements"].setdefault(
            st_key,
            {"proportion": None, "start": None, "end": None, "as_of": None,
             "basis": set(), "preferred": _is_preferred(row)},
        )
        basis = _qid_from_uri(_bv(row, "basis"))
        if basis:
            st["basis"].add(basis)
        as_of = _wikidata_date(_bv(row, "asOf"))
        if as_of and (st["as_of"] or "") < as_of:
            st["as_of"] = as_of
        prop = _bv(row, "proportion")
        if prop and st["proportion"] is None:
            st["proportion"] = prop
        start = _wikidata_date(_bv(row, "start"))
        if start and st["start"] is None:
            st["start"] = start
        end = _wikidata_date(_bv(row, "end"))
        if end and st["end"] is None:
            st["end"] = end
        url, stated, retrieved = _bv(row, "refUrl"), _bv(row, "statedInLabel"), _bv(row, "retrieved")
        if url or stated:
            key = (stated or "", url or "")
            if key not in rec["_refseen"]:
                rec["_refseen"].add(key)
                rec["references"].append(
                    {"stated_in": stated, "url": url, "retrieved": retrieved}
                )

    out: list[dict[str, Any]] = []
    for rec in by.values():
        category = _classify_owner(rec["classes"], rec["name"])
        if category == "family":
            continue  # decided: drop family owners (see docs/wikidata-ownership.md)
        bods_kind, entity_type = _CATEGORY_BODS[category]

        statements = list(rec["statements"].values())
        current = [s for s in statements if not s["end"] or s["end"] > today]
        pool = current or statements
        # Within one kind of figure: the statement Wikidata prefers, then the
        # most recent.
        def newest(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
            return max(
                rows,
                key=lambda s: (s["preferred"], max(s["start"] or "", s["as_of"] or "")),
                default=None,
            )

        sized = [s for s in pool if s["proportion"] is not None]
        by_basis: dict[str | None, list[dict[str, Any]]] = {}
        for s in sized:
            by_basis.setdefault(_statement_basis(s["basis"]), []).append(s)
        votes = newest(by_basis.get(BASIS_VOTES, []))
        shares = newest(by_basis.get(BASIS_CAPITAL, []))
        # A figure that does not say what it measures is read as a share only
        # where no other statement about this owner says: beside Mark
        # Zuckerberg's 52.9% of the votes, the unmarked 53.9% is votes too.
        if shares is None and votes is None:
            shares = newest(by_basis.get(None, []))
        # The statement the relationship is dated from.
        pick = shares or votes or newest(pool)
        assert pick is not None  # every owner has a statement
        note = None
        if shares is None and votes is None and sized:
            note = next(b for b in by_basis if b is not None)
        ends = [s["end"] for s in statements if s["end"]]
        end_date = None if current or not ends else max(ends)

        out.append({
            "qid": rec["qid"],
            "name": rec["name"],
            # Set when the item is a kind of holder: the mapper keeps the
            # stake and names no party.
            "unnamed_as": _HOLDER_KINDS.get(rec["qid"]),
            "category": category,
            "bods_kind": bods_kind,        # "person" | "entity"
            "entity_type": entity_type,    # BODS entityType.type, or None for persons
            "via": sorted(rec["via"]),     # ["P127"] owned-by / ["P749"] parent
            "share_percent": _proportion_to_pct(shares["proportion"]) if shares else None,  # INDICATIVE only
            "share_basis": (
                BASIS_CAPITAL if shares and _statement_basis(shares["basis"]) == BASIS_CAPITAL
                else None
            ),
            "share_note": note,
            "voting_percent": _proportion_to_pct(votes["proportion"]) if votes else None,
            "voting_start_date": votes["start"] if votes else None,
            # Whether Wikidata prefers the statement, and its latest date:
            # read by ``_withhold_impossible_shares``, never shown.
            "preferred": pick["preferred"],
            "share_date": max(pick["start"] or "", pick["as_of"] or "") or None,
            "start_date": pick["start"],
            "end_date": end_date,          # None while any statement is open
            # One country only: an owner Wikidata places in two is left
            # without one rather than assigned either.
            "country": next(iter(rec["countries"])) if len(rec["countries"]) == 1 else None,
            "references": rec["references"],
            "has_reference": bool(rec["references"]),
        })
    _withhold_impossible_shares(out, today)
    return out


def _slug(text: str) -> str:
    return hashlib.sha256(text.lower().strip().encode("utf-8")).hexdigest()[:16]


class WikidataAdapter(SourceAdapter):
    id = "wikidata"
    supplies = frozenset({"identity", "officers", "shareholders"})
    everywhere = True

    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name="Wikidata",
            homepage="https://www.wikidata.org/wiki/Wikidata:Main_Page",
            description=(
                "A free and open knowledge base that can be read and "
                "edited by both humans and machines."
            ),
            license="CC0-1.0",
            attribution="Wikidata structured data, CC0 1.0.",
            supports=[SearchKind.ENTITY, SearchKind.PERSON],
            requires_api_key=False,
            live_available=settings.allow_live,
        )

    # ------------------------------------------------------------------
    # Search
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        cache_key = f"{_CACHE_NS}/search/{kind.value}/{_slug(query)}"
        if not self.info.live_available and not self._cache.has(cache_key):
            return self._stub_search(query, kind)

        payload = await self._mediawiki_get(
            {
                "action": "wbsearchentities",
                "search": query,
                "language": "en",
                "format": "json",
                "type": "item",
                "limit": "10",
            },
            cache_key=cache_key,
        )

        hits: list[SourceHit] = []
        for item in payload.get("search", []):
            hit = self._hit(item, kind)
            if hit is not None:
                hits.append(hit)
        if kind == SearchKind.PERSON and hits:
            # wbsearchentities matches labels/aliases with no type filter,
            # so a person query returns paintings, songs and films named
            # after people ("Tony Blair", 1999 single by Chumbawamba) —
            # exact-name noise that a person screen must not rank as a
            # match. Keep only instance-of-human (Q5) items.
            hits = await self._filter_to_humans(hits)
        return hits

    # The advanced-search-filters ticket: birth year (P569) and citizenship
    # (P27 → its ISO code, P297) are read for the person hits in one batched
    # query. Unlike ``_filter_to_humans`` this fails CLOSED: a filter that
    # could not be checked must not return the unfiltered hits as if it had
    # been, so a failed query is an error the response names.
    search_filters = frozenset(("nationality", "birth_year"))

    async def search_filtered(
        self, query: str, kind: SearchKind, filters: Any
    ) -> list[SourceHit]:
        from .. import search_filters as sf

        hits = await self.search(query, kind)
        if kind != SearchKind.PERSON or not (filters.nationality or filters.birth_year):
            return hits
        qids = [h.hit_id for h in hits if h.hit_id.startswith("Q")]
        if not qids:
            return []
        values = " ".join(f"wd:{q}" for q in qids)
        sparql = (
            "SELECT ?item ?born ?cc WHERE { VALUES ?item { %s } "
            "OPTIONAL { ?item wdt:P569 ?born } "
            "OPTIONAL { ?item wdt:P27 ?c . ?c wdt:P297 ?cc } }" % values
        )
        payload = await self._sparql(
            sparql, cache_key=f"{_CACHE_NS}/person-facts/{_slug('|'.join(sorted(qids)))}"
        )
        bindings = payload.get("results", {}).get("bindings")
        if bindings is None:
            raise RuntimeError("Wikidata did not answer the birth-year and citizenship check")
        born: dict[str, list[str]] = {}
        countries: dict[str, list[str]] = {}
        for b in bindings:
            qid = (b.get("item") or {}).get("value", "").rsplit("/", 1)[-1]
            if (b.get("born") or {}).get("value"):
                born.setdefault(qid, []).append(b["born"]["value"].lstrip("+"))
            if (b.get("cc") or {}).get("value"):
                countries.setdefault(qid, []).append(b["cc"]["value"])
        kept: list[SourceHit] = []
        for hit in hits:
            if filters.birth_year and not sf.birth_year_matches(born.get(hit.hit_id, []), filters.birth_year):
                continue
            if filters.nationality and not sf.nationality_matches(
                countries.get(hit.hit_id, []), filters.nationality
            ):
                continue
            kept.append(hit)
        return kept

    async def _filter_to_humans(self, hits: list[SourceHit]) -> list[SourceHit]:
        """Keep only hits whose item is an instance of human (P31 → Q5).

        One batched SPARQL VALUES query for the whole hit list. Fails
        OPEN: if the query errors or times out (``_sparql`` returns an
        empty dict), the unfiltered hits are returned — a Wikidata outage
        must degrade to "noisier results", never to "person vanished".
        """
        qids = [h.hit_id for h in hits if h.hit_id.startswith("Q")]
        if not qids:
            return hits
        cache_key = f"{_CACHE_NS}/humans/{_slug('|'.join(sorted(qids)))}"
        values = " ".join(f"wd:{q}" for q in qids)
        query = (
            "SELECT ?item WHERE { VALUES ?item { %s } ?item wdt:P31 wd:Q5 }"
            % values
        )
        try:
            payload = await self._sparql(query, cache_key=cache_key)
        except Exception:  # noqa: BLE001 — transport errors also fail open
            return hits
        bindings = payload.get("results", {}).get("bindings")
        if bindings is None:
            return hits  # SPARQL failure — fail open
        humans = {
            b["item"]["value"].rsplit("/", 1)[-1]
            for b in bindings
            if isinstance(b.get("item"), dict) and b["item"].get("value")
        }
        return [h for h in hits if not h.hit_id.startswith("Q") or h.hit_id in humans]

    # ------------------------------------------------------------------
    # LEI → Q-ID lookup (used by the LEI-anchored /lookup endpoint)
    # ------------------------------------------------------------------

    async def find_qid_by_lei(self, lei: str) -> str | None:
        """Find the Wikidata Q-ID for an entity carrying a given LEI.

        Wikidata stores LEIs under property P1278. We run a tiny SPARQL
        query and return the first matching Q-ID — or ``None`` when
        Wikidata has no LEI/QID mapping for this entity yet.

        Result is cached under ``wikidata/by_lei/<LEI>`` so repeat
        lookups for the same LEI don't hit the SPARQL endpoint.
        """
        lei = lei.strip().upper()
        if not _LEI_SHAPE.match(lei):
            return None
        # Additionally drop check-digit-invalid LEIs when enforcement is on —
        # P1278 values are hand-entered and typos happen.
        if identifiers.checksums_enforced() and not identifiers.is_valid_lei(
            lei, checksum=True
        ):
            return None

        cache_key = f"{_CACHE_NS}/by_lei/{lei}"
        if not self.info.live_available and not self._cache.has(cache_key):
            return None

        query = (
            'SELECT ?item WHERE { ?item wdt:P1278 "%s" } LIMIT 1' % lei
        )
        payload = await self._sparql(query, cache_key=cache_key)
        if "results" not in payload:
            # An HTTP error status or a WDQS error body, not "no mapping":
            # raised, so `_resolve_ctx` reports Wikidata as not answering
            # (the Phase 244 path) instead of a lookup with no Wikidata card.
            raise WikidataUnavailable()
        bindings = payload.get("results", {}).get("bindings") or []
        if not bindings:
            return None
        item_uri = bindings[0].get("item", {}).get("value", "")
        # The binding is a full Wikidata URI; the QID is the last segment.
        qid = item_uri.rsplit("/", 1)[-1] if item_uri else ""
        return qid or None

    # ------------------------------------------------------------------
    # Fetch
    # ------------------------------------------------------------------

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        """Return bindings + a normalised summary for a Q-ID.

        For entity subjects, the roleholder query (P169/P488/P3320/P6346/P1037)
        is run concurrently with the main fetch query so we add only one
        SPARQL round-trip rather than two sequential ones.
        """
        qid = hit_id.strip().upper()
        cache_key = f"{_CACHE_NS}/fetch-v2/{qid}"
        if not self.info.live_available and not self._cache.has(cache_key):
            return {"source_id": self.id, "hit_id": hit_id, "is_stub": True}

        if not qid.startswith("Q") or not qid[1:].isdigit():
            # Defensively reject anything that isn't a Q-ID — prevents
            # SPARQL injection via the ``%(qid)s`` interpolation below.
            return {
                "source_id": self.id,
                "qid": qid,
                "bindings": [],
                "summary": {},
            }

        main_query = _FETCH_QUERY % {"qid": qid}
        rh_query   = _ROLEHOLDER_QUERY % {"qid": qid}
        own_query  = _OWNERSHIP_QUERY % {"qid": qid}
        # v4: rows carry ?rank and ?dod (the departed-leaders ticket).
        rh_cache_key  = f"{_CACHE_NS}/roleholders-v4/{qid}"
        # v2 (Phase 240): the payload now carries statement ids, P580/P582
        # dates and owner countries. A cached v1 payload has none of them and
        # would keep serving Equinor its three concurrent 67% holders. v4: rows
        # carry ?rank, ?basis (votes or capital) and ?asOf.
        own_cache_key = f"{_CACHE_NS}/ownership-v4/{qid}"

        # Run all three SPARQL queries concurrently — roleholders (P169/P488…)
        # and controlling owners (P127/P749) are separate queries because they
        # carry statement-level qualifiers/references the main query can't.
        main_payload, rh_payload, own_payload = await asyncio.gather(
            self._sparql(main_query, cache_key=cache_key),
            self._sparql(rh_query,   cache_key=rh_cache_key),
            self._sparql(own_query,  cache_key=own_cache_key),
        )

        bindings     = main_payload.get("results", {}).get("bindings", [])
        rh_bindings  = rh_payload.get("results",  {}).get("bindings", [])
        own_bindings = own_payload.get("results", {}).get("bindings", [])

        if not bindings:
            # The main SPARQL query returned nothing. With no ``results`` key
            # WDQS did not answer (an HTTP error status, or a 200 carrying its
            # own error): that is recorded, so the source reads "did not
            # answer" rather than "no record" (the PR 653 class). Either way a
            # stub, so the lookup router suppresses this source card rather
            # than showing an entity named "Q157062" with all-null fields.
            if "results" not in main_payload:
                degradation.record(self.id, _FETCH_FAILED_DETAIL)
            import logging
            logging.getLogger(__name__).warning(
                "Wikidata SPARQL returned empty bindings for %s — marking stub",
                qid,
            )
            return {
                "source_id": self.id,
                "qid": qid,
                "bindings": [],
                "summary": {},
                "is_stub": True,
            }

        summary = _summarise_bindings(qid, bindings)
        # Only parse roleholders + controlling owners for entity subjects
        # (companies/orgs). Person pages don't carry P169/P488 or P127/P749 so
        # both queries return nothing.
        is_entity = summary.get("is_entity")
        summary["roleholders"] = _parse_roleholders(rh_bindings) if is_entity else []
        if is_entity:
            class_roots = await self._class_roots(_ownership_classes(own_bindings))
            summary["controlling_owners"] = _parse_ownership(own_bindings, class_roots)
        else:
            summary["controlling_owners"] = []

        return {
            "source_id": self.id,
            "qid": qid,
            "bindings": bindings,
            "summary": summary,
        }

    # ------------------------------------------------------------------
    # Controlling-owner extraction (prototype — not yet on the main fetch path)
    # ------------------------------------------------------------------

    async def fetch_ownership(self, hit_id: str) -> list[dict[str, Any]]:
        """Return the entity's classified controlling owners (P127 / P749).

        Prototype for the unified Wikidata ownership enrichment (see
        docs/wikidata-ownership.md): foundation / family / SOE owners come from
        the same extraction, classified and mapped toward BODS. Family owners are
        dropped. Shares are indicative; references are captured for provenance.
        """
        qid = hit_id.strip().upper()
        if not qid.startswith("Q") or not qid[1:].isdigit():
            return []
        cache_key = f"{_CACHE_NS}/ownership-v4/{qid}"
        if not self.info.live_available and not self._cache.has(cache_key):
            return []
        payload = await self._sparql(_OWNERSHIP_QUERY % {"qid": qid}, cache_key=cache_key)
        bindings = payload.get("results", {}).get("bindings", [])
        class_roots = await self._class_roots(_ownership_classes(bindings))
        return _parse_ownership(bindings, class_roots)

    async def _class_roots(self, classes: set[str]) -> dict[str, list[str]]:
        """The ``_CLASS_ROOTS`` each class reaches by ``P279*`` (Phase 240).

        Cached per class, so a class seen in any earlier lookup costs nothing;
        only the unseen ones go to WDQS, in one query. A failed query leaves
        those classes out of the answer — the owner is then classified on its
        direct classes, as before — and caches nothing, so the next lookup
        asks again.
        """
        out: dict[str, list[str]] = {}
        missing: list[str] = []
        for cls in sorted(classes):
            hit = self._cache.get_payload(f"{_CACHE_NS}/class-roots/{cls}")
            if hit is not None and isinstance(hit[0], dict):
                out[cls] = list(hit[0].get("roots") or [])
            else:
                missing.append(cls)
        if not missing:
            return out
        if not self.info.live_available:
            return out
        query = _CLASS_ROOTS_QUERY % {
            "classes": " ".join(f"wd:{c}" for c in missing),
            "roots": " ".join(f"wd:{r}" for r in sorted(_CLASS_ROOTS)),
        }
        # A throwaway cache key: the per-class entries below are what is kept.
        # Phase 244: a transport failure (a WDQS ReadTimeout) is a failed
        # query like any other — the docstring's promise — rather than an
        # exception that throws away the main fetch it was enriching.
        try:
            payload = await self._sparql(
                query, cache_key=f"{_CACHE_NS}/class-roots-query/{_slug(query)}"
            )
        except Exception as exc:  # noqa: BLE001
            import logging
            logging.getLogger(__name__).warning(
                "Wikidata class-roots query failed (%s) — classifying owners "
                "on their direct classes",
                describe_exception(exc),
            )
            return out
        if "results" not in payload:
            return out
        parsed = _parse_class_roots(payload["results"].get("bindings", []), set(missing))
        for cls, cls_roots in parsed.items():
            self._cache.put(f"{_CACHE_NS}/class-roots/{cls}", {"roots": cls_roots})
            out[cls] = cls_roots
        return out

    # ------------------------------------------------------------------
    # HTTP with caching
    # ------------------------------------------------------------------

    async def _mediawiki_get(
        self, params: dict[str, str], *, cache_key: str
    ) -> dict[str, Any]:
        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            return cached[0]

        async with build_client() as client:
            response = await client.get(_SEARCH_API, params=params)
            if not response.is_success:
                import logging
                logging.getLogger(__name__).warning(
                    "Wikidata MediaWiki API returned %s — skipping", response.status_code
                )
                return {}
            payload = response.json()

        self._cache.put(cache_key, payload)
        return payload

    async def _sparql(
        self, query: str, *, cache_key: str
    ) -> dict[str, Any]:
        """Run a SPARQL query against the Wikidata Query Service.

        Returns an empty dict (rather than raising) on an HTTP error
        *status* — a 429 ("1 req / min") is the most common failure mode on
        the free Render tier. A *transport* failure (``httpx.ReadTimeout``
        when WDQS is slow, a refused connection) is raised, deliberately:
        an empty dict would read as "Wikidata has nothing", and callers
        decide what the failure means. ``fetch`` lets it reach the pipeline
        as a Wikidata ``source_error``; ``_resolve_ctx`` catches it around
        ``find_qid_by_lei`` and reports it the same way (Phase 244 — until
        then it failed the whole lookup with an HTTP 500); ``_class_roots``
        and ``_filter_to_humans`` fail open.
        """
        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            return cached[0]

        settings = get_settings()
        async with build_client() as client:
            response = await client.get(
                settings.wikidata_sparql_endpoint,
                params={"query": query},
                headers={"Accept": "application/sparql-results+json"},
            )
            if not response.is_success:
                import logging
                logging.getLogger(__name__).warning(
                    "Wikidata SPARQL returned %s — skipping (url=%s)",
                    response.status_code,
                    response.url,
                )
                return {}
            payload = response.json()

        # WDQS returns HTTP 200 for timeouts and internal errors, with an
        # "error" key and no "results" key.  Caching these poisons the cache
        # permanently (the empty bindings get served forever).  Only cache
        # genuine SPARQL result sets.
        if "error" in payload or "results" not in payload:
            import logging
            logging.getLogger(__name__).warning(
                "Wikidata SPARQL returned error/unexpected JSON — not caching "
                "(url=%s): %s",
                response.url,
                str(payload)[:300],
            )
            return {}

        self._cache.put(cache_key, payload)
        return payload

    # ------------------------------------------------------------------
    # Hit factory
    # ------------------------------------------------------------------

    @staticmethod
    def _hit(item: dict[str, Any], kind: SearchKind) -> SourceHit | None:
        qid = item.get("id")
        if not qid:
            return None
        label = item.get("label") or qid
        description = item.get("description") or "Wikidata item"
        summary_bits = [description]
        if item.get("match", {}).get("type"):
            summary_bits.append(f"matched on {item['match']['type']}")

        return SourceHit(
            source_id="wikidata",
            hit_id=qid,
            kind=kind,
            name=label,
            summary=" · ".join(summary_bits),
            identifiers={"wikidata_qid": qid},
            raw=item,
            is_stub=False,
        )

    # ------------------------------------------------------------------
    # Stub path
    # ------------------------------------------------------------------

    def _stub_search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        return [
            SourceHit(
                source_id=self.id,
                hit_id="Q0",
                kind=kind,
                name=f"{query} (stub)",
                summary=(
                    "Stub Wikidata item — set OPENCHECK_ALLOW_LIVE=true to query live. "
                    "Q-IDs bridge this hit to Companies House, GLEIF, OpenSanctions "
                    "and EveryPolitician."
                ),
                identifiers={"wikidata_qid": "Q0"},
                raw={
                    "id": "Q0",
                    "label": f"{query} (stub)",
                    "sitelink": "https://www.wikidata.org/wiki/Q0",
                },
            )
        ]


# ---------------------------------------------------------------------
# Bindings → summary
# ---------------------------------------------------------------------


def _bv(row: dict[str, Any], key: str) -> str | None:
    """Return the ``value`` field of a SPARQL binding, if present."""
    cell = row.get(key)
    if not cell:
        return None
    value = cell.get("value")
    return value if value else None


def _qid_from_uri(uri: str | None) -> str | None:
    if not uri:
        return None
    # Wikidata entity URIs look like http://www.wikidata.org/entity/Q42
    return uri.rsplit("/", 1)[-1] if "/entity/" in uri else uri


def _summarise_bindings(qid: str, bindings: list[dict[str, Any]]) -> dict[str, Any]:
    """Collapse many-row SPARQL bindings into a single normalised record.

    The SPARQL query in ``_FETCH_QUERY`` produces a row per combination
    of OPTIONAL values, so one person-QID with two citizenships and
    three positions yields six rows. This flattens them back to one
    object with deduplicated lists.
    """
    if not bindings:
        return {
            "qid": qid,
            "label": None,
            "description": None,
            "is_person": False,
            "is_entity": False,
            "instance_of": [],
            "citizenships": [],
            "positions": [],
            "identifiers": {},
            "country": None,
            "dob": None,
            "dod": None,
            "inception": None,
            "parent_orgs": [],
        }

    label = None
    description = None
    dob = None
    dod = None
    inception = None
    country_qid = None
    country_label = None
    country_iso = None

    instance_of: dict[str, str] = {}
    citizenships: dict[str, str] = {}
    citizenship_iso: dict[str, str] = {}  # qid → ISO 3166-1 alpha-2 (P297)
    positions: dict[str, dict[str, Any]] = {}
    identifiers: dict[str, str] = {}
    parent_orgs: dict[str, str] = {}  # qid → label, merged from P749 + P127

    labels: dict[str, str] = {}  # BCP-47 lang → label (Phase E)
    for row in bindings:
        row_label = _bv(row, "label")
        row_lang = _bv(row, "labelLang")
        if row_label and row_lang and row_lang not in labels:
            labels[row_lang] = row_label
        label = label or _bv(row, "label")
        description = description or _bv(row, "description")
        dob = dob or _bv(row, "dob")
        dod = dod or _bv(row, "dod")
        inception = inception or _bv(row, "inception")

        c_uri = _bv(row, "country")
        c_lbl = _bv(row, "countryLabel")
        if c_uri and not country_qid:
            country_qid = _qid_from_uri(c_uri)
            country_label = c_lbl
        # P297 of the P17 value, read only for the country chosen above: a
        # row pairs each ?country with its own ?countryIso.
        if c_uri and country_qid == _qid_from_uri(c_uri) and not country_iso:
            country_iso = _bv(row, "countryIso")

        inst_uri = _bv(row, "instance")
        inst_lbl = _bv(row, "instanceLabel")
        if inst_uri:
            i_qid = _qid_from_uri(inst_uri)
            if i_qid:
                instance_of[i_qid] = inst_lbl or i_qid

        ctz_uri = _bv(row, "citizenship")
        ctz_lbl = _bv(row, "citizenshipLabel")
        if ctz_uri:
            ctz_qid = _qid_from_uri(ctz_uri)
            if ctz_qid:
                citizenships[ctz_qid] = ctz_lbl or ctz_qid
                ctz_iso = _bv(row, "citizenshipIso")
                if ctz_iso and ctz_qid not in citizenship_iso:
                    citizenship_iso[ctz_qid] = ctz_iso

        pos_uri = _bv(row, "position")
        pos_lbl = _bv(row, "positionLabel")
        if pos_uri:
            pos_qid = _qid_from_uri(pos_uri)
            if pos_qid:
                positions.setdefault(
                    pos_qid,
                    {
                        "qid": pos_qid,
                        "label": pos_lbl or pos_qid,
                        "start": _bv(row, "positionStart"),
                        "end": _bv(row, "positionEnd"),
                    },
                )

        for key, scheme in (
            ("lei", "lei"),
            ("openCorporates", "opencorporates"),
            ("isin", "isin"),
        ):
            value = _bv(row, key)
            if value and scheme not in identifiers:
                identifiers[scheme] = value

        # P749 (parent organization) and P127 (owned by) — merged into one
        # deduplicated collection keyed by QID so we emit one stub entity +
        # one relationship statement per distinct parent regardless of which
        # property contributed it.
        for parent_key, label_key in (
            ("parentOrg", "parentOrgLabel"),
            ("ownedBy", "ownedByLabel"),
        ):
            parent_uri = _bv(row, parent_key)
            if parent_uri:
                parent_qid = _qid_from_uri(parent_uri)
                if parent_qid in _HOLDER_KINDS:
                    continue  # "treasury stock" is not a parent organisation
                if parent_qid and parent_qid not in parent_orgs:
                    parent_label = _bv(row, label_key) or parent_qid
                    parent_orgs[parent_qid] = parent_label

    is_person = "Q5" in instance_of
    # "is_entity" is true for everything that's not a natural person —
    # companies, organisations, government bodies, geographic places,
    # etc. The mapper uses this to choose entityStatement vs personStatement.
    is_entity = bool(instance_of) and not is_person

    # Prefer the English label for display, then Wikidata's "mul" label
    # (the default for all languages, which Wikidata now uses in place of an
    # identical en/de/fr… label: Marschall Runge, Q105798427, a director of
    # Eli Lilly, has a "mul" label only and read as his Q-id until 8 Dec
    # 2026). Any other captured language is surfaced via ``labels`` and
    # mapped to alternateNames downstream.
    if labels:
        label = (
            labels.get("en") or labels.get("mul") or label
            or next(iter(labels.values()))
        )
    return {
        "qid": qid,
        "label": label,
        "labels": [
            {"language": lang, "label": lbl} for lang, lbl in sorted(labels.items())
        ],
        "description": description,
        "is_person": is_person,
        "is_entity": is_entity,
        "instance_of": [
            {"qid": i, "label": lbl} for i, lbl in instance_of.items()
        ],
        # ``iso`` is the country's own ISO 3166-1 alpha-2 code (P297), present
        # only where Wikidata states one (Phase 239). The BODS mapper reads it
        # in preference to parsing the label, and never uses the Q-ID as a code.
        "citizenships": [
            {"qid": c, "label": lbl, **({"iso": citizenship_iso[c]} if c in citizenship_iso else {})}
            for c, lbl in citizenships.items()
        ],
        "positions": list(positions.values()),
        "identifiers": identifiers,
        "country": (
            {
                "qid": country_qid,
                "label": country_label,
                **({"iso": country_iso} if country_iso else {}),
            }
            if country_qid else None
        ),
        "dob": dob,
        "dod": dod,
        "inception": inception,
        "parent_orgs": [
            {"qid": p, "label": lbl} for p, lbl in parent_orgs.items()
        ],
    }
