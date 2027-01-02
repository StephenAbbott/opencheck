"""Who owns and controls it? The answer at the top of a report, in fixed words.

The "Answer 'Who owns and controls it?'" ticket, option A (Stephen, 23 Dec
2026): one sentence, a bar, the people, how far the chain goes and what
another source says differently. **Template-built, never a model call**: the
same statements always give the same words.

Statements in, a JSON payload out (``for_report``). The facts are the ones a
run already holds: the subject's current relationships, the integrated
ownership payload, and each source's disclosure status. No source is asked
anything new.

Decisions taken with Stephen on 23 Dec 2026:

* **An official register writes the sentence.** Another source writes it only
  when no official register names an owner, and is then named in it. Sources
  are never mixed in one sentence and figures never added across them.
* **Never infer what a party is from its name.** "Two companies registered in
  Iran", not "two Iranian banks". A name that contains "nominee" is said to be
  a name (``NOMINEE_NAME_NOTE``); only a filed nominee nature is a nominee.
* **A person a register flags leads only when they own.** Estonia flags the
  minister for Eesti Energia, whose right is to appoint its board: the
  ministry that holds the shares is the owner, and the minister is the line
  below it.

And on 28 Dec 2026 (the MTN Nigeria ticket):

* **An entry in Nigeria's register is the register's claim.** "Nigeria's
  register lists A as holding 73.39% of it", never "A owns" (``register_claims``),
  with the parent another source names said beside it (``_parent_beside``).

And on 1 Jan 2027 (the U.S. Steel ticket):

* **"Names an owner" means 25% or more.** An official register with only
  smaller holders does not stop another source that names a larger one from
  writing the sentence; the sentence then says what the register has
  (``_register_beside``).

Context, never a signal: ``risk``, ``verdict`` and ``signalstats`` do not read
this module.
"""

from __future__ import annotations

import json
import logging
import math
import re
import unicodedata
from collections.abc import Iterable, Mapping
from typing import Any

from . import integrated_ownership as io
from .bods.bo_regimes import get_regime
from .bods.lifecycle import interest_ended, record_closed, today_iso
from .bods.nominees import is_nominee_nature
from .bods.refs import SHARE_NOT_STATED, is_own_shares, resolver
from .bods.source_ids import source_id_of
from .bods.statements import OFFICIAL_REGISTER_SOURCES
from .chain_entities import _link
from .entity_pages import country_name
from .knowability import with_article
from .latin_names import TRANSLITERATION, LatinNames
from .names import (
    display_name_key,
    has_dense_script,
    org_comparable_name,
    register_names_agree,
    transliterate_display,
)
from .owners import party_canon, state_groups, unnamed_holdings
from .ownership_math import figure_text
from .register_claims import claiming_register
from .secret_scrub import describe_exception
from .ui_dates import ui_date

_LOG = logging.getLogger(__name__)

#: Raised when the wording changes, as ``verdict.VERDICT_TEMPLATE`` is.
ANSWER_TEMPLATE = 3

#: Parties a sentence names; the rest are counted.
NAMED_MAX = 2
#: Rows the block lists under the bar.
ROWS_MAX = 5
#: A holding below this is a shareholding, not "the owner" (the AMLR's 25%).
LEAD_MIN = 25.0

#: GLEIF states accounting parents, MEIP a multinational's structure: neither
#: is a shareholding, so neither writes the owner sentence.
_NOT_HOLDINGS = frozenset({"gleif", "bods_gleif", "meip"})

NOMINEE_NAME_NOTE = "its name suggests a nominee, which holds for others"
NOMINEE_FILED_NOTE = "nominee, holds for others"

_NUMBERS = ("no", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten")
_STATE_TYPES = frozenset({"state", "stateBody"})


# ----------------------------------------------------------------------
# Words
# ----------------------------------------------------------------------
def _number(n: int) -> str:
    return _NUMBERS[n] if n < len(_NUMBERS) else str(n)


def _cap(text: str) -> str:
    return text[:1].upper() + text[1:]


def _join(items: list[str], more: int = 0, limit: int = NAMED_MAX) -> str:
    """"A", "A and B", "A, B and 4 more"."""
    shown, more = items[:limit], more + max(0, len(items) - limit)
    if more:
        shown = [*shown, f"{more} more"]
    if len(shown) < 2:
        return "".join(shown)
    return ", ".join(shown[:-1]) + " and " + shown[-1]


#: ISO 3166 writes some names inverted or in full ("Iran, Islamic Republic
#: of"); a sentence uses the everyday name.
_EVERYDAY = {
    "BN": "Brunei", "BO": "Bolivia", "CD": "the Democratic Republic of the Congo", "FM": "Micronesia",
    "GB": "United Kingdom", "IR": "Iran", "KP": "North Korea", "KR": "South Korea", "LA": "Laos",
    "MD": "Moldova", "NL": "Netherlands", "PS": "Palestine", "RU": "Russia", "SY": "Syria",
    "TR": "Turkey", "TW": "Taiwan", "TZ": "Tanzania", "VE": "Venezuela", "VG": "British Virgin Islands",
    "VI": "US Virgin Islands", "VN": "Vietnam",
}


def _country(code: str | None) -> str | None:
    cc = str(code or "").strip().upper().split("-")[0]
    name = _EVERYDAY.get(cc) or (country_name(cc) if len(cc) == 2 and cc.isalpha() else None)
    return with_article(cc, name) if name and name.upper() != cc else None


_SHORT_SOURCES = {
    "companies_house": "UK Companies House",
    "ariregister": "the Estonian e-Business Register",
    "climatetrace": "Global Energy Monitor",
    "sec_edgar": "SEC EDGAR",
}


def _source_words(source_id: str, label: str) -> str:
    """A source as it reads inside a sentence."""
    return _SHORT_SOURCES.get(source_id) or label.split(" (")[0].strip()


# ----------------------------------------------------------------------
# What one source says about the subject's owners
# ----------------------------------------------------------------------
def _entity_type(stmt: Mapping[str, Any]) -> str:
    kind = (stmt.get("recordDetails") or {}).get("entityType")
    return str((kind or {}).get("type") or "") if isinstance(kind, Mapping) else ""


def _noun(rows: list[dict[str, Any]], count: int) -> str:
    """"company" / "companies"; "organisation" where a party may not be one."""
    if all(r["kind"] == "person" for r in rows):
        return "person" if count == 1 else "people"
    if all(r["noun"] == "company" for r in rows):
        return "company" if count == 1 else "companies"
    if any(r["kind"] == "person" for r in rows):
        return "owner" if count == 1 else "owners"
    return "organisation" if count == 1 else "organisations"


def _larger(a: tuple[float, float | None] | None, b: tuple[float, float | None] | None):
    if a is None or b is None:
        return a or b
    return (max(a[0], b[0]), None if a[1] is None or b[1] is None else max(a[1], b[1]))


def _bounds(interests: list[dict[str, Any]], kind: str) -> tuple[float, float | None] | None:
    """The size one filing states for one kind of interest, in percent."""
    from .ownership_math import filed_share

    b = filed_share(io.share_readings(i for i in interests if i.get("type") == kind))
    return None if b is None else (
        round(b[0] * 100, 6), None if b[1] is None else round(b[1] * 100, 6)
    )


def _filed_bounds(
    filings: Iterable[list[dict[str, Any]]], kind: str
) -> tuple[float, float | None] | None:
    """The size a source states across its filings of one holding: the larger."""
    out: tuple[float, float | None] | None = None
    for interests in filings:
        out = _larger(out, _bounds(interests, kind))
    return out


def _text(bounds: tuple[float, float | None] | None) -> str | None:
    """"100%", "50–75%". A range multiplied out along a chain ("21.09–75%") is
    widened to whole numbers: it is not known to two decimal places."""
    if bounds is None:
        return None
    lo, hi = bounds
    if hi is not None and hi > lo:
        lo, hi = float(math.floor(lo)), float(math.ceil(hi))
    return figure_text({"minimum": lo, "maximum": hi})


#: New Zealand's register files a corporate shareholder as "4065498 - NAME".
_REGISTER_NUMBER = re.compile(r"^\d{5,} - ")


def _non_latin(text: str) -> bool:
    letters = [ch for ch in text if ch.isalpha()]
    return bool(letters) and sum("LATIN" in unicodedata.name(ch, "") for ch in letters) * 2 < len(letters)


class _Run:
    """The statements of one run, indexed once."""

    def __init__(self, bods: list[dict[str, Any]], subject_ids: Iterable[str], as_of: str):
        self.bods, self.as_of = bods, as_of
        self.canon = party_canon(bods, as_of)
        self.resolve = resolver(bods)
        self.names = io.canonical_names(bods, self.c)
        self.latin = LatinNames(bods, self.c, self.names)
        #: Every name read in Latin letters, as shown, and where that is from.
        self.read: dict[str, str] = {}
        self.states = {self.c(k): v for k, v in state_groups(bods).items()}
        self.subjects = {self.c(s) for s in subject_ids if s}
        self.parties: dict[str, list[dict[str, Any]]] = {}
        for s in bods:
            if s.get("recordType") in ("entity", "person") and isinstance(s.get("statementId"), str):
                self.parties.setdefault(self.c(s["statementId"]), []).append(s)
        #: (owned, owner, link, statement) for every current holding.
        self.links: list[tuple[str, str, dict[str, Any], dict[str, Any]]] = []
        for s in bods:
            if s.get("recordType") != "relationship":
                continue
            rd = s.get("recordDetails") or {}
            owned, owner = self.resolve(rd.get("subject")), self.resolve(rd.get("interestedParty"))
            if not owned or not owner or self.c(owner) not in self.parties:
                continue
            if self.c(owned) == self.c(owner):
                continue
            link = _link(s, as_of)
            if link is not None:
                self.links.append((self.c(owned), self.c(owner), link, s))

    def c(self, x: str) -> str:
        return self.canon.get(x, x)

    def name(self, party: str) -> str:
        """The party's name in Latin letters: for comparing and sorting, never
        for display (:meth:`shown`)."""
        name = _REGISTER_NUMBER.sub("", self.names.get(party) or "")
        if not has_dense_script(name) and not _non_latin(name):
            return name
        for s in self.parties.get(party) or []:
            for other in (s.get("recordDetails") or {}).get("alternateNames") or []:
                if isinstance(other, str) and other.strip() and not _non_latin(other):
                    return other.strip()
        return transliterate_display(name) or name

    def shown(self, party: str) -> str:
        """The party's name as filed, with its Latin form in brackets."""
        return self.readable(self.names.get(party) or "", party)

    def readable(self, filed: str, party: str | None = None) -> str:
        filed = _REGISTER_NUMBER.sub("", filed)
        shown, latin = self.latin.show(filed, party), self.latin.of(filed, party)
        if latin:
            self.read[shown] = latin.basis
        return shown

    def is_person(self, party: str) -> bool:
        return all(s.get("recordType") == "person" for s in self.parties.get(party) or [{}])

    def types(self, party: str) -> set[str]:
        return {_entity_type(s) for s in self.parties.get(party) or []}

    def country_code(self, party: str) -> str | None:
        for s in self.parties.get(party) or []:
            jur = (s.get("recordDetails") or {}).get("jurisdiction")
            code = str(jur.get("code") or "").upper().split("-")[0] if isinstance(jur, Mapping) else ""
            if len(code) == 2:
                return code
        return None


def _rows_by_source(run: _Run, payload: Mapping[str, Any] | None) -> dict[str, dict[str, Any]]:
    """source id → its label and one row per party it names as an owner of the
    subject: every direct holder, and every person it flags as a beneficial
    owner."""
    figures: dict[tuple[str, str], Mapping[str, Any]] = {}
    for h in io.with_figures(payload):
        for f in h.get("figures") or []:
            figures[(run.c(str(f.get("party") or h.get("party"))), str(f.get("source_id")))] = f

    out: dict[str, dict[str, Any]] = {}
    for owned, owner, link, stmt in run.links:
        if owned not in run.subjects or owner in run.subjects:
            continue
        key, label = io.source_key(stmt)
        sid = source_id_of(stmt) or key
        if sid in _NOT_HOLDINGS or io._excluded(stmt):
            continue
        closed = record_closed(stmt)
        interests = [
            i for i in (stmt.get("recordDetails") or {}).get("interests") or []
            if isinstance(i, dict) and not interest_ended(i, closed, run.as_of)
        ]
        types = {str(i.get("type")) for i in interests}
        if types <= {"unknownInterest", "None"}:
            continue  # a link of unstated nature is not ownership
        source = out.setdefault(sid, {"id": sid, "label": label, "rows": {}})
        person = run.is_person(owner)
        state = run.states.get(owner)
        row = source["rows"].setdefault(owner, {
            "party": owner,
            "name": run.name(owner),
            "shown": run.shown(owner),
            "bracketed": run.latin.of(run.names.get(owner), owner) is not None,
            "kind": "person" if person else "state" if state or run.types(owner) & _STATE_TYPES else "entity",
            "noun": "company" if run.types(owner) == {"registeredEntity"} else "organisation",
            "state": state[1].removesuffix(" (state)") if state else None,
            "state_code": state[0].removeprefix("state:") if state else None,
            "country": None if person else run.country_code(owner),
            "shares": None, "votes": None, "holds_shares": False,
            "control": False, "withheld": False, "declared": False, "nominee": None, "route": [], "dates": set(), "statements": [],
            "listed_by": claiming_register(stmt),
        })
        row["shares"] = _larger(row["shares"], _bounds(interests, io.SHAREHOLDING))
        row["votes"] = _larger(row["votes"], _bounds(interests, io.VOTING_RIGHTS))
        row["holds_shares"] |= io.SHAREHOLDING in types
        row["control"] |= bool(types - {io.SHAREHOLDING, io.VOTING_RIGHTS})
        row["withheld"] |= any(SHARE_NOT_STATED in str(i.get("details") or "") for i in interests)
        row["declared"] |= any(i.get("beneficialOwnershipOrControl") is True for i in interests)
        if any(is_nominee_nature(str(i.get("details") or "")) or
               "as nominee" in str(i.get("details") or "").lower() for i in interests):
            row["nominee"] = NOMINEE_FILED_NOTE
        elif not person and row["nominee"] is None and "nominee" in row["name"].lower():
            row["nominee"] = NOMINEE_NAME_NOTE
        row["dates"].add((link.get("since"), link.get("record_date")))
        row["statements"].append(stmt)

    for sid, source in out.items():
        for row in source["rows"].values():
            fig = figures.get((row["party"], sid))
            if fig is None or row["kind"] != "person" or fig.get("minimum") is None:
                continue
            if row["shares"] is None:
                row["shares"] = (fig["minimum"], fig.get("maximum"))
                row["holds_shares"] = True
            via = [n for n in fig.get("via_names") or [] if n]
            if via and not fig.get("direct"):
                row["route"] = [run.readable(n) for n in via]
    return out


# ----------------------------------------------------------------------
# Which source, which rows
# ----------------------------------------------------------------------
def _is_official(sid: str) -> bool:
    return sid in OFFICIAL_REGISTER_SOURCES


def _measure(source: Mapping[str, Any]) -> float:
    return sum((r["shares"] or r["votes"] or (0.0, None))[0] for r in source["rows"].values())


def _lead_rows(source: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The parties the sentence is about.

    People a register flags lead when their own share is known, or no company
    holds any, and the companies they hold through become the route. Otherwise
    the direct holders lead: Companies House flags the chair of John Lewis's
    trust company, with no size of his own, above the company that holds
    75-100%."""
    rows = list(source["rows"].values())
    holders = [r for r in rows if r["kind"] != "person" and (r["holds_shares"] or r["votes"])]
    people = [r for r in rows if r["declared"] and r["kind"] == "person"
              and (r["shares"] or r["votes"] or not holders)]
    if people:
        route = {n for r in people for n in r["route"]}
        rest = [r for r in rows if r not in people and r["shown"] not in route
                and (r["holds_shares"] or r["votes"])]
        # Without a stated route the companies and the people may be the same
        # holding seen twice, so they are not counted side by side.
        chosen = people + (rest if all(r["shares"] for r in people) else [])
    else:
        flagged = {r["party"] for r in rows if r["declared"]} if holders else set()
        chosen = [r for r in rows if (r["holds_shares"] or r["votes"]) and r["party"] not in flagged] or rows
    chosen.sort(key=lambda r: (-(r["shares"] or r["votes"] or (0.0, None))[0], r["name"].casefold()))
    return chosen


#: Who writes the sentence when no official register names an owner: a
#: researched dataset before a crowd-edited one. Never the larger total:
#: Wikidata gives one fund 98% of Saudi Aramco, Global Energy Monitor the
#: state 81%.
_THIRD_PARTY_ORDER = {"climatetrace": 0, "opensanctions": 1, "wikidata": 9}


#: Official, but filings about single stakes, each left standing until the
#: filer amends it: never a list of who holds the company. Old ones can add up
#: to most of it after it was sold.
_STAKE_FILINGS = frozenset({"sec_edgar"})


def _may_reach(row: Mapping[str, Any]) -> bool:
    """Whether the holding is, or may be, 25% or more: no size is unknown."""
    size = row["shares"] or row["votes"]
    return not size or size[1] is None or size[1] >= LEAD_MIN


def _large(source: Mapping[str, Any]) -> bool:
    return any((r["shares"] or (0.0, None))[0] >= LEAD_MIN for r in source["rows"].values())


def _only_small(source: Mapping[str, Any]) -> bool:
    """Every holder it names is under 25%, and together they are not the
    company: five partners with 20% each are its owners."""
    return not any(_may_reach(r) for r in source["rows"].values()) and (
        source["id"] in _STAKE_FILINGS or _measure(source) <= 50)


def _choose(sources: Mapping[str, dict[str, Any]]) -> dict[str, Any] | None:
    """The source that writes the sentence: an official register before any
    other, a beneficial ownership register before a filing, one that names a
    holder of 25% or more before one that does not, then the fixed order. An
    official one with small holders only gives way to any source that names a
    large one: U.S. Steel's last SEC filings are from before it was sold."""
    def rank(s: Mapping[str, Any]) -> tuple[Any, ...]:
        regime = get_regime(s["id"])
        register = bool(regime and regime.regime_kind == "bo_register")
        official, large = _is_official(s["id"]), _large(s)
        first = 0 if official and not _only_small(s) else 1 if large else 2
        return (first, not official, not register, not large,
                _THIRD_PARTY_ORDER.get(s["id"], 5), -_measure(s), s["id"])

    named = [s for s in sources.values() if s["rows"]]
    return min(named, key=rank) if named else None


def _register_beside(sources: Mapping[str, dict[str, Any]], lead: Mapping[str, Any]) -> str:
    """" SEC EDGAR names no holder of 25% or more; its latest record is dated
    7 May 2025." after a sentence another source writes. Which of the two is
    out of date is not worked out: the date is there to judge by."""
    if _is_official(lead["id"]) or not _large(lead):
        return ""
    small = [s for s in sources.values() if _is_official(s["id"]) and s["rows"] and _only_small(s)]
    said = []
    for s in sorted(small, key=lambda s: str(s["id"])):
        dates = sorted(d for r in s["rows"].values() for _, d in r["dates"] if d)
        dated = f"; its latest record is dated {ui_date(dates[-1])}" if dates else ""
        said.append(f" {_cap(_source_words(s['id'], s['label']))} names no holder of {LEAD_MIN:g}% or more{dated}.")
    return "".join(said)


# ----------------------------------------------------------------------
# The sentence
# ----------------------------------------------------------------------
_PUBLIC_BODY = re.compile(r"(Ministry|Government|Department|State|Kingdom|Republic)\b", re.I)
#: A register can file a government as a company (Taqa Bratani's "The Abu Dhabi
#: Government"). It is named as filed, without "registered in".
_PUBLIC_WORD = re.compile(r"\b(Government|Ministry|State of|Emirate of|Kingdom of|Republic of)\b", re.I)


def _is_state_itself(row: Mapping[str, Any]) -> bool:
    """"Government of Brazil" and "Brazil" both say no more than the state."""
    key = re.sub(r"\b(the|government|state|kingdom|republic|of)\b", " ", display_name_key(row["name"]))
    return " ".join(key.split()) in {
        display_name_key(row["state"]), display_name_key(_country(row["state_code"]) or "")
    }


def _label(row: Mapping[str, Any]) -> str:
    return f"the state of {_country(row['state_code']) or row['state']}" if row["state"] else str(row["shown"])


def _named(row: Mapping[str, Any]) -> str:
    size = _text(row["shares"]) or (f"{_text(row['votes'])} of the votes" if row["votes"] else None)
    label = _label(row)
    if size and row["bracketed"] and not row["state"]:
        return f"{label[:-1]}, {size})"  # one pair of brackets: "王崇旭 (Wang Chongxu, 12%)"
    return f"{label} ({size})" if size else label


def _abroad(rows: list[dict[str, Any]], home: str | None) -> str:
    """" registered in Iran" when every one is a company registered there, and
    the subject is not."""
    codes = {r["country"] for r in rows}
    if len(codes) != 1 or any(
        r["kind"] != "entity" or r["noun"] != "company" or _PUBLIC_WORD.search(r["name"]) for r in rows
    ):
        return ""
    code = codes.pop()
    country = _country(code)
    if not country or code == str(home or "").upper().split("-")[0]:
        return ""
    return f" registered in {country}"


def _loose(
    who: str, route: str, told: str, several: bool = False, withheld: bool = False
) -> str | None:
    """Wikidata's "owned by" and "parent organisation" with no size. Its entry
    does not say which, or that anyone controls the company, so neither does
    the sentence. ``withheld``: it gives a figure OpenCheck does not state."""
    if told != ", according to Wikidata":
        return None
    role = "its owners or parents" if several else "its owner or parent"
    if withheld:
        size = (
            "Its figures cannot be read as shares of the company"
            if several else "Its figure cannot be read as a share of the company"
        )
    else:
        size = f"It gives no {'shares' if several else 'share'}"
    return f"Wikidata names {who} as {role}{route}. {size}."


def _one(row: Mapping[str, Any], home: str | None, route: str, told: str) -> str:
    who = _cap(_label(row)) if row["state"] else str(row["shown"])
    if row["state"] and not _is_state_itself(row):
        article = "the " if _PUBLIC_BODY.match(row["name"]) else ""
        route = f", through {article}{row['shown']}{route}"
    abroad = _abroad([dict(row)], home)
    if abroad:
        who = f"{who},{abroad},"
    share, votes = _text(row["shares"]), _text(row["votes"])
    if row["listed_by"]:
        lists = f"{_cap(row['listed_by'])} lists {who} as"
        if share:
            return f"{lists} holding {share} of it{route}."
        if row["holds_shares"]:
            return f"{lists} holding shares in it{route}. It does not say how many."
        if votes:
            return f"{lists} holding {votes} of the votes in it{route}."
        return f"{lists} controlling it{route}. It gives no share."
    if share:
        return f"{who} owns {share} of it{route}{told}."
    if row["holds_shares"]:
        return f"{who} owns shares in it{route}{told}. The source does not say how many."
    if votes:
        return f"{who} holds {votes} of the votes in it{route}{told}."
    loose = _loose(_label(row) if row["state"] else who, route, told, withheld=row["withheld"])
    return loose or f"{who} controls it{route}{told}. The source gives no share."


def _sentence(rows: list[dict[str, Any]], home: str | None, told: str = "") -> tuple[str, str, int]:
    """(case, sentence, how many rows it is about) for the parties one source
    names, largest first. ``told``: ", according to Wikidata"."""
    sized = [r for r in rows if r["shares"]]
    main = [r for r in rows if _may_reach(r)]
    total = sum(r["shares"][0] for r in sized)
    if sized and not main and total <= 50:
        return "small_holders", (
            f"No one is recorded as holding {LEAD_MIN:g}% or more of it. "
            f"The largest named holder is {_named(sized[0])}{told}."
        ), 0
    # Holders under 25% beside a larger one are counted, not named; when
    # nobody reaches it and together they hold most of it, they are the answer.
    lead = main or rows
    smaller = len(rows) - len(lead)
    rest = ""
    if smaller:
        rest = f" {_cap(_number(smaller))} smaller {'holder is' if smaller == 1 else 'holders are'} also named."

    routes = list(dict.fromkeys(n for r in lead for n in r["route"]))
    route = ""
    if routes:
        route = f", through {routes[0]}" if len(routes) == 1 else f", through {_number(len(routes))} companies"
    case = "people" if all(r["kind"] == "person" for r in lead) else "holders"
    if len(lead) == 1:
        return case, _one(lead[0], home, route, told) + rest, 1

    who = f"{_cap(_number(len(lead)))} {_noun(lead, len(lead))}{_abroad(lead, home)}"
    names = _join([_named(r) for r in lead])
    register = lead[0]["listed_by"]
    if register:
        listed = f"{_cap(register)} lists {who[:1].lower()}{who[1:]} as"
    if any(r["holds_shares"] for r in lead):
        known = [r["shares"] for r in lead if r["shares"]]
        most = sum(s[1] if s[1] is not None else 100.0 for s in known)
        part = " part of" if len(known) == len(lead) and most <= 50 else ""
        # A holder of votes alone is not an owner of shares (Bosch: 93.2% of
        # the votes, held by a partnership with 0.01% of the capital).
        votes_only = any(r["votes"] and not r["holds_shares"] for r in lead)
        if register:
            return case, f"{listed} holding{part or (' shares or votes in' if votes_only else ' shares in')} it{route}: {names}.{rest}", len(lead)
        return case, f"{who} own{part} it{' or hold votes in it' if votes_only else ''}{route}{told}: {names}.{rest}", len(lead)
    if any(r["votes"] for r in lead):
        if register:
            return "votes", f"{listed} holding votes in it{route}: {names}.{rest}", len(lead)
        return "votes", f"{who} hold votes in it{route}{told}: {names}.{rest}", len(lead)
    if register:
        return "control", f"{listed} controlling it{route}: {names}. It gives no shares.", len(lead)
    loose = _loose(names, route, told, several=True, withheld=any(r["withheld"] for r in lead))
    return "control", loose or f"{who} control it{route}{told}: {names}. The source gives no shares.", len(lead)


# ----------------------------------------------------------------------
# When nobody is named
# ----------------------------------------------------------------------
_MARKET = {
    "psc-exempt-as-trading-on-uk-regulated-market",
    "psc-exempt-as-trading-on-eu-regulated-market",
    "psc-exempt-as-trading-on-regulated-market",
    "psc-exempt-as-shares-admitted-on-market",
}


def _entries(disclosure: Mapping[str, Any] | None, value: str, covers: tuple[str, ...]):
    for sid, src in ((disclosure or {}).get("sources") or {}).items():
        for e in src.get("entries") or []:
            if e.get("value") == value and e.get("covers") in covers:
                yield sid, e


_OWNERS = ("beneficial_owners", "shareholders")


def _exemption(disclosure: Mapping[str, Any] | None) -> tuple[str, str] | None:
    """(source id, sentence) when a register records an exemption."""
    for sid, e in _entries(disclosure, "exempt", ("beneficial_owners",)):
        if sid == "companies_house" and set(e.get("reasons") or []) & _MARKET:
            return sid, "Its shares are listed, so UK law exempts it from naming its controllers."
        return sid, "The register records it as exempt from naming its beneficial owners."
    return None


def _parent(run: _Run) -> dict[str, Any] | None:
    """The company GLEIF says consolidates the subject: the ultimate parent
    where it names one, else the direct one."""
    from .bods.consolidation import consolidation_levels

    best: tuple[int, str] | None = None
    for owned, owner, _, stmt in run.links:
        if owned not in run.subjects or owner in run.subjects:
            continue
        levels = {
            lv for i in (stmt.get("recordDetails") or {}).get("interests") or []
            if isinstance(i, dict) for lv in consolidation_levels(i)
        }
        if levels and run.name(owner):
            found = (1 if "ultimate" in levels else 0, owner)
            best = max(best, found) if best else found
    if best is None:
        return None
    return {"party": best[1], "name": run.name(best[1]), "shown": run.shown(best[1]), "level": "ultimate" if best[0] else "direct"}


def _nobody(run: _Run, disclosure: Mapping[str, Any] | None) -> tuple[str, str, str | None]:
    """(case, sentence, source id) when no source names an owner."""
    exempt = _exemption(disclosure)
    if exempt:
        return "exempt", f"No register names an owner. {exempt[1]}", exempt[0]
    parent = _parent(run)
    if parent:
        kind = "ultimate parent" if parent["level"] == "ultimate" else "parent"
        return "parent", (
            f"{parent['shown']} is its {kind}, according to GLEIF. No source read gives the size of its holding."
        ), "gleif"
    for sid, _ in _entries(disclosure, "none_exist", _OWNERS):
        if sid == "companies_house":
            return "none_exist", "The company has told UK Companies House that no one has significant control of it.", sid
    for value, words in (
        ("none_exist", "The register records that it has no beneficial owner."),
        ("not_provided", "It has not told the register who its beneficial owners are."),
    ):
        for sid, _ in _entries(disclosure, value, _OWNERS):
            return value, words, sid
    if any(True for _ in _entries(disclosure, "unreachable", _OWNERS)):
        return "unreachable", "No owner found, but a source that may name one did not answer.", None
    if any(True for _ in _entries(disclosure, "restricted", ("beneficial_owners",))):
        return "restricted", "No source read names an owner.", None
    return "none", "No source read names an owner.", None


# ----------------------------------------------------------------------
# The lines below
# ----------------------------------------------------------------------
def _people_line(
    source: Mapping[str, Any] | None,
    rows: list[dict[str, Any]],
    disclosure: Mapping[str, Any] | None,
    home: str | None,
    others: Iterable[Mapping[str, Any]] = (),
) -> str:
    declared = [r for r in (source or {}).get("rows", {}).values() if r["declared"] and r["kind"] == "person"]
    if not declared:
        country = _country(home)
        if any(True for _ in _entries(disclosure, "restricted", ("beneficial_owners",))):
            return f"Beneficial owners{f' in {country}' if country else ''} are not public."
        elsewhere = [r for s in others for r in s["rows"].values() if r["declared"] and r["kind"] == "person"]
        if elsewhere and not any(_may_reach(r) for r in elsewhere):
            return f"No source read names a beneficial owner with {LEAD_MIN:g}% or more."
        return "No source read names a beneficial owner."
    if declared and all(r in rows for r in declared):
        if len(declared) == 1:
            return "The register declares this person as its beneficial owner."
        both = "both" if len(declared) == 2 else f"all {_number(len(declared))}"
        return f"The register declares {both} as beneficial owners."
    names = _join([r["shown"] for r in declared])
    only_control = all(not r["holds_shares"] and not r["votes"] for r in declared)
    how = ", for control rather than shares" if only_control else ""
    noun = "its beneficial owner" if len(declared) == 1 else "beneficial owners"
    return f"The register declares {names} as {noun}{how}."


def _reach(run: _Run, source: Mapping[str, Any] | None, rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Where the chain above the named owners ends, over every source read."""
    if not rows:
        return {"complete": False, "text": None, "stops": [], "tops": []}
    above: dict[str, set[str]] = {}
    for owned, owner, _, stmt in run.links:
        if (source_id_of(stmt) or "") in ("gleif", "bods_gleif"):
            continue
        above.setdefault(owned, set()).add(owner)
    entities = [r["party"] for r in rows if r["kind"] != "person"]
    direct = {r["party"] for r in (source or {}).get("rows", {}).values()
              if r["kind"] != "person" and any(p["route"] for p in rows)}
    seen: set[str] = set()
    stops: list[str] = []
    tops: list[str] = []
    layers, frontier = 1, sorted(set(entities) | direct)
    while frontier:
        following: set[str] = set()
        for p in frontier:
            if p in seen or p in run.subjects:
                continue
            seen.add(p)
            if p in run.states or run.types(p) & _STATE_TYPES:
                tops.append(p)
                continue
            owners = {o for o in above.get(p, set()) if o not in run.subjects}
            if not owners:
                stops.append(p)
            for o in sorted(owners):
                if run.is_person(o):
                    if o not in tops:
                        tops.append(o)
                elif o not in seen:
                    following.add(o)
        if following:
            layers += 1
        frontier = sorted(following)
    first = {r["party"] for r in rows}
    if not stops:
        if all(r["kind"] == "person" for r in rows):
            text = "Every branch ends at a person."
        elif all(r["kind"] == "state" for r in rows):
            text = "The chain ends at a state."
        else:
            further = [run.shown(t) for t in tops if t not in first]
            text = f"The chain above goes on to {_join(further)}." if further else "Every branch ends at a person or a state."
    elif set(stops) <= first or layers == 1:
        named = _join([run.shown(s) for s in stops])
        text = f"Stops at {named}: no source read names {'its' if len(stops) == 1 else 'their'} owners."
    else:
        text = (
            f"Goes {_number(layers)} layers up and stops at {_join([run.shown(s) for s in stops])}: "
            "no source read names what is above."
        )
    return {"complete": not stops, "text": text, "layers": layers,
            "stops": [run.shown(s) for s in stops], "tops": [run.shown(t) for t in tops]}


def _same_party(a: str, b: str) -> bool:
    return (
        display_name_key(a) == display_name_key(b)
        or (bool(org_comparable_name(a)) and org_comparable_name(a) == org_comparable_name(b))
        or register_names_agree(a, b)
        or (len(a.split()) > 2 and a.casefold().split()[:2] == b.casefold().split()[:2])
    )


def _parent_beside(
    run: _Run, sources: Mapping[str, dict[str, Any]], lead: Mapping[str, Any], rows: list[dict[str, Any]]
) -> tuple[str, str] | None:
    """(source id, sentence) when Nigeria's register lists a person as a large
    holder and another source names a company, or a state, above the subject.

    MTN Nigeria's register names the group's chief executive for the 73.39%
    the accounts give its parent. Which of the two is right is not worked out:
    the parent is named, and how such an entry can come about is said. The
    register does hold companies too, so it is never said to refuse them."""
    if not any(r["listed_by"] and r["kind"] == "person" and r["shares"] and r["shares"][0] >= LEAD_MIN for r in rows):
        return None
    listed = [str(r["name"]) for r in lead["rows"].values()]

    def new(name: str) -> bool:
        return not any(_same_party(name, n) for n in listed)

    said: tuple[str, str] | None = None
    ranked = sorted(sources.values(), key=lambda s: (
        not _is_official(s["id"]), _THIRD_PARTY_ORDER.get(s["id"], 5), s["id"]))
    for source in ranked:
        found = [r for r in source["rows"].values()
                 if r["kind"] != "person" and not r["listed_by"] and new(str(r["name"]))]
        if source["id"] == lead["id"] or not found:
            continue
        top = min(found, key=lambda r: (-(r["shares"] or r["votes"] or (0.0, None))[0], r["name"].casefold()))
        who = _cap(_source_words(source["id"], source["label"]))
        role = "" if top["shares"] or top["votes"] else " as its owner or parent"
        said = source["id"], f"{who} names {_named(top)}{role}."
        break
    parent = _parent(run) if said is None else None
    if parent and new(parent["name"]):
        kind = "ultimate parent" if parent["level"] == "ultimate" else "parent"
        said = "gleif", f"GLEIF names {parent['shown']} as its {kind}."
    if said is None:
        return None
    return said[0], (
        f"{said[1]} {_cap(str(rows[0]['listed_by']))} asks for the people in control, so a company "
        "may file a person, such as an executive, for shares its parent holds."
    )


def _notes(
    run: _Run,
    sources: Mapping[str, dict[str, Any]],
    lead: Mapping[str, Any] | None,
    rows: list[dict[str, Any]],
    disclosure: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    """What another source says that the sentence does not."""
    if lead is None:
        return [
            {"source_id": "gleif", "text": "GLEIF's record says people control it, but names no one."}
            for _, e in _entries(disclosure, "exempt", ("parent",))
            if "NATURAL_PERSONS" in (e.get("reasons") or [])
        ][:1]
    out: list[dict[str, Any]] = []
    if sum(r["shares"][0] for r in rows if r["shares"]) > 100.5:
        out.append({"source_id": lead["id"],
                    "text": "These figures add up to more than 100%, so some of them overlap."})
    known = {r["party"] for r in rows} | set(lead["rows"])
    upstream = set(known)
    frontier = list(known)
    while frontier:
        p = frontier.pop()
        for owned, owner, _, stmt in run.links:
            if owned == p and owner not in upstream:
                upstream.add(owner)
                frontier.append(owner)
    names = {run.name(p) for p in upstream}
    states = {r["state"] for r in lead["rows"].values() if r["state"]}

    def said(row: Mapping[str, Any]) -> bool:
        return (
            row["party"] in upstream
            or (row["state"] is not None and row["state"] in states)
            or any(_same_party(str(row["name"]), n) for n in names)
        )

    beside = _parent_beside(run, sources, lead, rows)
    if beside:
        # The lead's own note: it explains the register's entry, so the page
        # shows it even when the other source has a column in the table.
        out.append({"source_id": lead["id"], "text": beside[1]})
    for sid, source in sorted(sources.items()):
        if sid == lead["id"] or beside and sid == beside[0]:
            continue
        for row in sorted(source["rows"].values(), key=lambda r: -(r["shares"] or (0.0, None))[0]):
            if row["shares"] is None or row["shares"][0] < LEAD_MIN or said(row):
                continue
            out.append({"source_id": sid, "text":
                        f"{_cap(_source_words(sid, source['label']))} names {_named(row)}."})
            break
    parent = _parent(run)
    if parent and not (beside and beside[0] == "gleif") and parent["party"] not in upstream and not any(_same_party(parent["name"], n) for n in names):
        kind = "ultimate parent" if parent["level"] == "ultimate" else "parent"
        out.append({"source_id": "gleif", "text": f"GLEIF names {parent['shown']} as its {kind}."})
    return out


def _dated(rows: list[dict[str, Any]], official: bool) -> str:
    """"since 20 Feb 2026" when every holding starts that day, "record dated
    16 May 2016" from the newest record otherwise, "no date given" for a
    source that dates nothing."""
    dates = {d for r in rows for d in r["dates"]}
    since = {s for s, _ in dates}
    if len(since) == 1 and None not in since:
        return f"since {ui_date(since.pop())}"
    records = sorted(d for _, d in dates if d)
    if records and official:
        return f"record dated {ui_date(records[-1])}"
    starts = sorted(s for s in since if s)
    return f"latest holding since {ui_date(starts[-1])}" if starts else "no date given"


# ----------------------------------------------------------------------
# The payload
# ----------------------------------------------------------------------
# ----------------------------------------------------------------------
# The bar and the diagram: the same rows, drawn
# ----------------------------------------------------------------------
RANGE_LABEL = "Not settled by the ranges filed"
REST_LABEL = "Not named by this source"
_UNNAMED_TAIL = re.compile(r",?\s+not individually .*$", re.I)
#: The diagram is the short version of FullCheck's network: past these it is
#: left out, not squeezed.
DIAGRAM_TOPS, DIAGRAM_NODES, DIAGRAM_LAYERS, DIAGRAM_ACROSS = 3, 8, 4, 3


def _unnamed_label(described: str) -> str:
    """"Small shareholders, not individually identified by …" → "Small
    shareholders, not named"."""
    if is_own_shares(described):
        return "The company's own shares"
    head = _UNNAMED_TAIL.sub("", described).replace("Natural person(s)", "People").strip(" ,")
    return f"{head}, not named" if head else REST_LABEL


def _bar(rows: list[dict[str, Any]], unnamed: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The whole company as one bar: what each holder has at least, what the
    ranges leave open, what the source counts without naming, and the rest.
    Empty when the source gives no sizes, or sizes that overlap."""
    sized = [r for r in rows if r["shares"]]
    low = sum(r["shares"][0] for r in sized) + sum(u["minimum"] or 0.0 for u in unnamed)
    if not sized or low <= 0 or low > 100.5:
        return []
    out = [
        {"kind": "holder", "label": r["shown"], "party": r["party"],
         "text": _text(r["shares"]), "width": round(r["shares"][0], 2)}
        for r in sized[:ROWS_MAX] if r["shares"][0] > 0
    ]
    others = sized[ROWS_MAX:]
    if others:
        total = round(sum(r["shares"][0] for r in others), 2)
        if total > 0:
            out.append({"kind": "others", "label": f"{_cap(_number(len(others)))} smaller "
                        f"{'holder' if len(others) == 1 else 'holders'}",
                        "party": None, "text": f"{total:g}%", "width": total})
    for u in unnamed:
        if u["minimum"]:
            described = str(u.get("described_as") or "").strip()
            out.append({"kind": "unnamed", "label": _unnamed_label(described),
                        "party": None, "text": u["text"], "width": round(u["minimum"], 2)})
    left = max(0.0, 100.0 - low)
    spread = sum((r["shares"][1] if r["shares"][1] is not None else 100.0) - r["shares"][0] for r in sized)
    ranged = min(left, spread)
    if ranged >= 0.5:
        out.append({"kind": "range", "label": RANGE_LABEL, "party": None,
                    "text": f"{ranged:.4g}%", "width": round(ranged, 2)})
    if left - ranged >= 0.5:
        out.append({"kind": "rest", "label": REST_LABEL, "party": None,
                    "text": f"{left - ranged:.4g}%", "width": round(left - ranged, 2)})
    return out


def _edge_text(filings: list[list[dict[str, Any]]]) -> str | None:
    share = _filed_bounds(filings, io.SHAREHOLDING)
    if share:
        return _text(share)
    votes = _filed_bounds(filings, io.VOTING_RIGHTS)
    return f"{_text(votes)} of votes" if votes else None


def _diagram(
    run: _Run, source: Mapping[str, Any] | None, rows: list[dict[str, Any]], home: str | None
) -> dict[str, Any] | None:
    """The owners the sentence names, and the companies between them and the
    subject, as nodes in layers (0 is the subject) and edges. From the
    sentence's own source only. None when there is nothing useful to draw."""
    if source is None or not rows or len(rows) > DIAGRAM_TOPS:
        return None
    if source["id"] == "wikidata" and not any(r["shares"] or r["votes"] for r in rows):
        return None  # "owner or parent": not enough to draw a holding from
    held_by: dict[str, dict[str, list[list[dict[str, Any]]]]] = {}
    for owned, owner, _, stmt in run.links:
        if (source_id_of(stmt) or io.source_key(stmt)[0]) != source["id"] or owner in run.subjects:
            continue
        closed = record_closed(stmt)
        interests = [i for i in (stmt.get("recordDetails") or {}).get("interests") or []
                     if isinstance(i, dict) and not interest_ended(i, closed, run.as_of)]
        below = "" if owned in run.subjects else owned
        held_by.setdefault(below, {}).setdefault(owner, []).append(interests)
    tops = {r["party"]: r for r in rows}

    # Every way up from the subject to a party the sentence names.
    routes: list[tuple[str, ...]] = []

    def climb(at: str, path: tuple[str, ...]) -> None:
        for owner in sorted(held_by.get(at) or {}):
            if owner in path or len(path) >= DIAGRAM_LAYERS:
                continue
            if owner in tops:
                routes.append((*path, owner))
            climb(owner, (*path, owner))

    climb("", ())
    # A person filed both as a beneficial owner of the subject and as an owner
    # of the company that holds it is drawn once, through that company.
    longer = {p[-1] for p in routes if len(p) > 1}
    routes = [p for p in routes if len(p) > 1 or p[-1] not in longer or not tops[p[-1]]["route"]]
    if {p[-1] for p in routes} != set(tops):
        return None
    layer: dict[str, int] = {"": 0}
    pairs: set[tuple[str, str]] = set()
    for p in routes:
        for depth, party in enumerate(p, start=1):
            layer[party] = max(layer.get(party, 0), depth)
        pairs |= set(zip(p, ("", *p), strict=False))
    # A party the sentence names sits above every company it holds through.
    for _ in range(DIAGRAM_LAYERS):
        for owner, owned in pairs:
            layer[owner] = max(layer[owner], layer[owned] + 1)
    across = [sum(1 for v in layer.values() if v == n) for n in range(max(layer.values()) + 1)]
    if any(layer[owner] - layer[owned] != 1 for owner, owned in pairs):
        return None  # a line past another company's box reads as a holding in it
    if len(layer) > DIAGRAM_NODES or max(layer.values()) > DIAGRAM_LAYERS or max(across) > DIAGRAM_ACROSS:
        return None

    def ids(party: str) -> list[str]:
        return sorted({str(s[k]) for s in run.parties.get(party) or [] for k in ("statementId", "recordId") if s.get(k)})

    subject = next(iter(sorted(run.subjects)), "")
    order = {r["party"]: n for n, r in enumerate(rows)}
    first = {party: min([order[p[-1]] for p in routes if party in p] or [0]) for party in layer}
    nodes = [{
        "id": "subject", "name": run.shown(subject), "kind": "subject", "layer": 0,
        "country": _country(home), "text": None, "ids": [],
    }]
    for party in sorted((x for x in layer if x), key=lambda x: (layer[x], first[x], run.name(x).casefold())):
        row = tops.get(party)
        state = run.states.get(party)
        person = run.is_person(party)
        nodes.append({
            "id": party, "name": run.shown(party), "layer": layer[party], "ids": ids(party),
            "kind": "person" if person else "state" if state or run.types(party) & _STATE_TYPES else "entity",
            "country": None if person else _country(run.country_code(party)),
            "text": f"{_text(row['shares'])} in all" if row and row["route"] and row["shares"] else None,
        })
    edges = [{
        "owner": owner, "owned": owned or "subject",
        "text": _edge_text(held_by[owned][owner]),
        "minimum": (_filed_bounds(held_by[owned][owner], io.SHAREHOLDING) or (None, None))[0],
    } for owner, owned in sorted(pairs, key=lambda e: (layer[e[1]], first[e[0]], e))]
    return {"nodes": nodes, "edges": edges}


def compute(
    bods: list[dict[str, Any]],
    subject_ids: Iterable[str],
    *,
    jurisdiction: str | None,
    integrated: Mapping[str, Any] | None,
    disclosure: Mapping[str, Any] | None,
    as_of: str | None = None,
) -> dict[str, Any]:
    from .owner_comparison import compare  # local: it reads this module's rows

    as_of = as_of or today_iso()
    subject_ids = [s for s in subject_ids if s]
    run = _Run(bods, subject_ids, as_of)
    sources = _rows_by_source(run, integrated)
    lead = _choose(sources)
    rows = _lead_rows(lead) if lead else []
    all_unnamed = unnamed_holdings(bods, subject_ids, as_of)
    unnamed = [u for u in all_unnamed if lead and u["source_id"] == lead["id"]]
    exempt = _exemption(disclosure)

    about = 0
    if lead is None:
        case, sentence, said_by = _nobody(run, disclosure)
    else:
        told = "" if _is_official(lead["id"]) else f", according to {_source_words(lead['id'], lead['label'])}"
        case, sentence, about = _sentence(rows, jurisdiction, told)
        sentence += _register_beside(sources, lead)
        said_by = lead["id"]
        if exempt and not _is_official(lead["id"]):
            case, sentence = "exempt", f"No register names an owner. {exempt[1]}"

    answer = {
        "template": ANSWER_TEMPLATE,
        "as_of": as_of,
        "case": case,
        "sentence": sentence,
        "said_by": said_by,
        "source": {
            "id": lead["id"], "label": lead["label"], "official": _is_official(lead["id"]),
            "dated": _dated(rows[:about] or rows, _is_official(lead["id"])),
        } if lead else None,
        "holders": [{
            "party": r["party"], "name": r["shown"], "kind": r["kind"],
            "country": r["country"],
            "text": _text(r["shares"]) or (f"{_text(r['votes'])} of votes" if r["votes"] else None),
            "minimum": r["shares"][0] if r["shares"] else None,
            "maximum": r["shares"][1] if r["shares"] else None,
            "route": f"through {_join(r['route'])}" if r["route"] else None,
            "nominee": r["nominee"], "declared": r["declared"], "listed_by": r["listed_by"],
            "ids": sorted({str(s[k]) for s in run.parties.get(r["party"]) or []
                           for k in ("statementId", "recordId") if s.get(k)}),
        } for r in rows[:ROWS_MAX]],
        "more_holders": max(0, len(rows) - ROWS_MAX),
        "bar": _bar(rows, unnamed) if lead else [],
        "diagram": _diagram(
            run, lead, rows[:about] if case not in ("small_holders", "exempt") else [], jurisdiction),
        "unnamed": [{"text": u["text"], "minimum": u["minimum"], "maximum": u["maximum"]} for u in unnamed],
        "people": _people_line(lead, rows, disclosure, jurisdiction, sources.values()),
        "reach": _reach(run, lead, [r for r in rows[:about] if case not in ("small_holders", "exempt")]),
        "notes": _notes(run, sources, lead, rows, disclosure),
        "paths": _paths(run, rows),
        "amlr": _amlr(bods, subject_ids, jurisdiction, integrated, as_of),
        "comparison": compare(run, sources, lead, rows, all_unnamed, disclosure) if lead else None,
    }
    return {**answer, "latin_note": _latin_note(run, answer)}


def _latin_note(run: _Run, answer: Mapping[str, Any]) -> str | None:
    """Says that a name in brackets is a transliteration, when one shown in
    the answer is. The paths and the diagram are left out: they are not on the
    page beside it."""
    said = json.dumps({k: v for k, v in answer.items() if k not in ("paths", "diagram", "amlr")}, ensure_ascii=False)
    bases = {basis for shown, basis in run.read.items() if json.dumps(shown, ensure_ascii=False)[1:-1] in said}
    if TRANSLITERATION not in bases:
        return None
    which = "Names" if bases == {TRANSLITERATION} else "Some names"
    return f"{which} in brackets are transliterations, not names a source gives."


def _amlr(
    bods: list[dict[str, Any]], subject_ids: list[str], jurisdiction: str | None,
    integrated: Mapping[str, Any] | None, as_of: str,
) -> dict[str, Any] | None:
    """What the EU AML Regulation's tests find, for a company in the EU. Left
    out rather than failing the sentence above it."""
    from . import amlr_answer

    try:
        return amlr_answer.compute(
            bods, subject_ids, jurisdiction=jurisdiction, integrated=integrated, as_of=as_of)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("amlr_answer: payload failed: %s", describe_exception(exc))
        return None


def _paths(run: _Run, rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The path to the top, for FullCheck and the reports. Left out rather
    than failing the sentence above it."""
    from . import ownership_paths

    try:
        return ownership_paths.from_run(run, rows)
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("ownership_paths: payload failed: %s", describe_exception(exc))
        return None


def for_lookup(
    bods: list[dict[str, Any]],
    *,
    jurisdiction: str | None,
    integrated: Mapping[str, Any] | None,
    disclosure: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """The ``ownership_answer`` event payload, or None if it could not be
    built: a sentence at the top must never fail a lookup."""
    try:
        integrated = integrated or {}
        return compute(
            bods, list(integrated.get("subject_ids") or []), jurisdiction=jurisdiction,
            integrated=integrated, disclosure=disclosure, as_of=integrated.get("as_of"),
        )
    except Exception as exc:  # noqa: BLE001
        _LOG.warning("ownership_answer: payload failed: %s", describe_exception(exc))
        return None


def for_report(report: Mapping[str, Any]) -> dict[str, Any]:
    """The answer for a recorded run (a ``/lookup`` response or a saved report)."""
    integrated = report.get("integrated_ownership") or {}
    return compute(
        list(report.get("bods") or []),
        list(integrated.get("subject_ids") or []),
        jurisdiction=report.get("jurisdiction"),
        integrated=integrated,
        disclosure=report.get("disclosure_status"),
        as_of=integrated.get("as_of"),
    )


# ── The PDF, HTML and Markdown reports ───────────────────────────────

REPORT_HEADING = "Who owns and controls it?"
REPORT_COLUMNS = ("Holder", "Country", "Share")


def report_section(answer: Any) -> dict[str, Any] | None:
    """The answer as the downloadable reports print it: the sentence, the bar's
    key as a table, the source line, the notes and how far the chain goes.

    Read from the run's own payload and never worked out again, so a report
    saved before the answer existed has no section rather than a new one."""
    if not isinstance(answer, Mapping) or not answer.get("sentence"):
        return None
    holders = {h["party"]: h for h in answer.get("holders") or []}
    parts = answer.get("bar") or [
        {"kind": "holder", "label": h["name"], "party": h["party"], "text": h.get("text")} for h in holders.values()
    ]
    rows = []
    for part in parts:
        holder = holders.get(part.get("party") or "") or {}
        detail = "; ".join(t for t in (holder.get("nominee"), holder.get("route")) if t)
        rows.append((
            f"{part['label']} ({detail})" if detail else str(part["label"]),
            (_country(holder.get("country")) or "").removeprefix("the "),
            str(part.get("text") or ""),
        ))
    source = answer.get("source") or {}
    line = ", ".join(str(source[k]) for k in ("label", "dated") if source.get(k))
    if line and answer.get("case") == "exempt" and rows:
        line = f"Shares: {line}"
    return {
        "sentence": answer["sentence"],
        "rows": rows,
        "source": line,
        "notes": [
            *(str(n["text"]) for n in answer.get("notes") or [] if n.get("text")),
            *([str(answer["latin_note"])] if answer.get("latin_note") else []),
        ],
        "reach": " ".join(t for t in (answer.get("people"), (answer.get("reach") or {}).get("text")) if t),
    }
