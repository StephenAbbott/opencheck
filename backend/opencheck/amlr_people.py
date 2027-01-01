"""The people the EU AML Regulation counts by their role, not by a share.

Two questions, both answered from roles a source records:

* **A foundation or a trust** (Articles 57 and 58, Regulation (EU)
  2024/1624). Its beneficial owners are the people in named positions: the
  founders, both boards and the beneficiaries of a foundation; the settlors,
  trustees, any protectors and the beneficiaries of a trust. Where such a body
  holds 25% or more of a company, or controls it, those people are the
  company's too (Article 55). :func:`role_holders` lists them by role and
  always says which roles no source gives.
* **A company no person is found to own** (Article 63(4)). It then reports its
  senior managing officials, "the executive members of the management body" and
  those who run it day to day. They are not its beneficial owners.
  :func:`senior_managers` lists the ones a register records.

Precision over coverage. A board seat counts only from an official register,
and only where its own wording names one: a procurator, liquidator, secretary,
auditor or deputy member is not one. A register that has one word for every
director ("Director", at Companies House) does not say who is executive, and
the row says so instead of guessing.

Lists what is recorded; decides nothing. Context, never a signal: ``risk``,
``verdict``, ``signalstats`` and ``narrative`` must not import this module
(the guard in ``tests/test_owners_phase340.py``).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

from .amlr_entity_rules import FOUNDATION, TRUST
from .bods.lifecycle import interest_ended, record_closed
from .bods.officer_roles import officer_position
from .bods.oor import official_role
from .bods.refs import resolver
from .bods.source_ids import source_id_of
from .bods.statements import OFFICIAL_REGISTER_SOURCES
from .integrated_ownership import party_name, source_key
from .ui_dates import ui_date

FOUNDER = "founder"
MANAGEMENT = "management_board"
SUPERVISORY = "supervisory_board"
#: A board member where the source does not say which board.
BOARD = "board"
BENEFICIARY = "beneficiary"
SETTLOR = "settlor"
TRUSTEE = "trustee"
PROTECTOR = "protector"
#: Declared to a register as a beneficial owner, with no role stated.
DECLARED = "declared"

#: The positions each article lists, in its order, and how each is said.
POSITIONS: dict[str, tuple[str, ...]] = {
    FOUNDATION: (FOUNDER, MANAGEMENT, SUPERVISORY, BENEFICIARY),
    TRUST: (SETTLOR, TRUSTEE, PROTECTOR, BENEFICIARY),
}
LABELS: dict[str, str] = {
    FOUNDER: "Founder",
    MANAGEMENT: "Management board",
    SUPERVISORY: "Supervisory board",
    BOARD: "Board, which one not stated",
    BENEFICIARY: "Beneficiary",
    SETTLOR: "Settlor",
    TRUSTEE: "Trustee",
    PROTECTOR: "Protector",
    DECLARED: "Declared beneficial owner",
}
_MISSING: dict[str, str] = {
    FOUNDER: "the founders",
    MANAGEMENT: "the management board",
    SUPERVISORY: "any supervisory board",
    BENEFICIARY: "the beneficiaries",
    SETTLOR: "the settlors",
    TRUSTEE: "the trustees",
    PROTECTOR: "any protectors",
}

#: BODS interest types that name the position themselves.
_TYPED: dict[str, str] = {
    "settlor": SETTLOR,
    "trustee": TRUSTEE,
    "protector": PROTECTOR,
    "beneficiaryOfLegalArrangement": BENEFICIARY,
}
_SEAT_TYPES = frozenset({"boardMember", "boardChair", "seniorManagingOfficial"})

#: Not a seat on a board, or not one its holder normally exercises.
_NOT_A_SEAT = re.compile(
    r"procur|prokur|liquidat|likvid|lichidat|εκκαθαρ|bankrupt|insolv|receiver|secret|auditor|audit comm|"
    r"commissaire|contrôl|contrôle|accountant|comptable|branch|attorney|authori[sz]ed|fiscal|avocat|"
    r"deputy member|varamedlem|alternate|αντικαταστάτης|suppl[eé]ant|suppleant|provisoire|ad hoc|"
    r"special-regime|limited partner|general partner|commandit|associ[eé]|llp |indivis|"
    r"entitled to represent|legal representative|trésorier|treasurer|engager|représent|exploit|\bformer\b",
    re.IGNORECASE,
)
_SUPERVISORY = re.compile(
    r"supervis|nõukog|aufsicht|surveillance|\bcontrol board|council|padome|dozor|nadzor|надзор|наглядов|"
    r"conseil syndical|εποπτικ",
    re.IGNORECASE,
)
_NOT_EXECUTIVE = re.compile(r"non-exec|nonexec|independent|employee|salarié", re.IGNORECASE)
#: The register's own wording says the person manages.
_EXECUTIVE = re.compile(
    r"juhatus|juhataja|management board|executive board|board of managers|directoire|vorstand|"
    r"chief executive|\bceo\b|managing director|general director|directeur|director general|"
    r"\bmanager\b|gérant|geschäftsführ|daglig leder|forretningsfører|administrerende|"
    r"\badministrator\b|představenstv|ředitel|διαχειριστ|διευθύνων|jednatel|президент|директор|керівник|"
    r"board member\(s\), no owner identified|président de sas",
    re.IGNORECASE,
)
_SEAT_WORD = re.compile(
    r"board|director|direktor|διευθυντ|διοικητικ|statutor|správní|předseda|\bčlen|jednatel|président|"
    r"trustee|chair|administrateur|membre|dirigeant|member of",
    re.IGNORECASE,
)
_FOUNDER = re.compile(r"^(co-?)?founder\b(?!['’`]s rights)|^asutaja\b", re.IGNORECASE)
_BENEFICIARY = re.compile(r"^beneficiar", re.IGNORECASE)


def _words(interest: Mapping[str, Any]) -> str:
    """The register's own wording for the position, or "". """
    oor = official_role(interest) or {}
    return str(officer_position(interest) or interest.get("details") or oor.get("name") or "").strip()


def said_as(interest: Mapping[str, Any]) -> str:
    """The wording as shown: without the date or the note some mappers add,
    both of which the row carries itself."""
    return re.split(r",? from \d{4}-|: (?:re-)?(?:appointed|elected) per |; term runs to ", _words(interest))[0].strip()


def seat(interest: Mapping[str, Any]) -> str | None:
    """Which board a register's wording puts the person on, or None when it is
    not a seat or not clear."""
    if interest.get("type") not in _SEAT_TYPES:
        return None
    words = _words(interest)
    if words and _NOT_A_SEAT.search(words):
        return None
    if "board or council" in words.lower():
        return BOARD
    if _SUPERVISORY.search(words):
        return SUPERVISORY
    if _EXECUTIVE.search(words):
        return MANAGEMENT
    if interest.get("type") in ("boardMember", "boardChair") or _SEAT_WORD.search(words):
        return BOARD
    return None


def _role(interest: Mapping[str, Any], kind: str, register: bool) -> str | None:
    """The Article 57 or 58 position an interest in a foundation or trust is."""
    typed = _TYPED.get(str(interest.get("type")))
    words = _words(interest)
    if typed is None and _FOUNDER.search(words):
        typed = FOUNDER
    if typed is None and _BENEFICIARY.search(words):
        typed = BENEFICIARY
    if typed is None and kind == TRUST and register and re.search(r"trustee", words, re.IGNORECASE):
        typed = None if _NOT_A_SEAT.search(words) else TRUSTEE
    if typed is not None:
        if kind == FOUNDATION:
            # A foundation's settlor founded it and its trustees are its board.
            return {SETTLOR: FOUNDER, TRUSTEE: BOARD}.get(typed, typed)
        return {FOUNDER: SETTLOR}.get(typed, typed)
    if not register or kind != FOUNDATION:
        return None
    on = seat(interest)
    # A Czech foundation's správní rada is its statutory body, as the register
    # files it. In a company the same board both manages and supervises.
    return MANAGEMENT if on == BOARD and re.search(r"správní rad", words, re.IGNORECASE) else on


class Links:
    """The relationships of one bundle, read once."""

    def __init__(self, bods: Iterable[dict[str, Any]], canon: Mapping[str, str], as_of: str):
        bods = list(bods)
        self.canon, self.as_of = canon, as_of
        resolve = resolver(bods)
        self.parties = {
            s["statementId"]: s for s in bods
            if s.get("recordType") in ("entity", "person") and isinstance(s.get("statementId"), str)
        }
        self.to: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        for s in bods:
            if s.get("recordType") != "relationship":
                continue
            rd = s.get("recordDetails") or {}
            subject, party = resolve(rd.get("subject")), resolve(rd.get("interestedParty"))
            if subject and party in self.parties:
                self.to.setdefault(self.c(str(subject)), []).append((str(party), s))

    def c(self, x: str) -> str:
        return self.canon.get(x, x)

    def interests(self, ids: Iterable[str]) -> Iterable[tuple[str, dict[str, Any], dict[str, Any], bool]]:
        """(party, statement, interest, ended) for every link to ``ids``."""
        for cid in dict.fromkeys(self.c(i) for i in ids):
            for party, stmt in self.to.get(cid, []):
                closed = record_closed(stmt)
                for i in (stmt.get("recordDetails") or {}).get("interests") or []:
                    if isinstance(i, dict):
                        yield party, stmt, i, interest_ended(i, closed, self.as_of)

    def row(self, party: str) -> dict[str, Any]:
        stmt = self.parties[party]
        return {
            "party": self.c(party),
            "name": party_name(stmt) or "Unnamed",
            "kind": "person" if stmt.get("recordType") == "person" else "entity",
        }


def _same_name(row: Mapping[str, Any]) -> tuple[str, frozenset[str]]:
    return str(row["kind"]), frozenset(re.findall(r"\w+", str(row["name"]).casefold()))


def _add(rows: list[dict[str, Any]], new: dict[str, Any], role: dict[str, Any]) -> None:
    """Add a role to the party's row. Two sources' records of one board share
    no identifier, so the same name from another source is the same row; the
    same name twice in one source stays two people. Current roles come first,
    so an ended one a source also records as current is not added."""
    for r in rows:
        if r["party"] == new["party"] or (
            _same_name(r) == _same_name(new)
            and role["source_id"] not in {x["source_id"] for x in r["roles"]}
        ):
            if not any(x["role"] == role["role"] and x["source_id"] == role["source_id"]
                       and (role.get("ended") or x["said_as"] == role["said_as"]) for x in r["roles"]):
                r["roles"].append(role)
            return
    rows.append({**new, "roles": [role]})


def role_words(role: Mapping[str, Any], name: str | None = None) -> str:
    """A role as said: "Founder since 1 Jan 2020", or "Founder, removed from
    the register on 7 Dec 2010"."""
    said = name or role["label"]
    if role.get("ended"):
        on = ui_date(role["ended"])
        return f"{said}, removed from the register on {on}" if _registered(role) else f"{said} until {on}"
    return f"{said} since {ui_date(role['since'])}" if role.get("since") else said


def _registered(role: Mapping[str, Any]) -> bool:
    return role["source_id"] in OFFICIAL_REGISTER_SOURCES


def is_removed(row: Mapping[str, Any]) -> bool:
    """Every role the sources record for this party has an end date."""
    return all(r.get("ended") for r in row["roles"])


def removed_sentence(rows: Iterable[Mapping[str, Any]], more: bool, where: str = "") -> str:
    """The founders or settlors counted apart from those in a position now.
    ``more``: others are counted in the sentence before. ``where``: " in the
    chain" when the body is not the one looked up."""
    from .ownership_answer import _cap, _number

    gone = list({r["party"]: r for r in rows if is_removed(r)}.values())
    if not gone:
        return ""
    n, one = len(gone), len(gone) == 1
    noun = gone[0]["roles"][0]["role"] if len({r["roles"][0]["role"] for r in gone}) == 1 else "founder or settlor"
    what = f"{_cap(_number(n))}{' more' if more else ''} {noun if one else noun.replace(' or ', 's or ') + 's'}{where}"
    if all(_registered(x) for r in gone for x in r["roles"]):
        return f"{what} {'has' if one else 'have'} been removed from the register."
    return f"{what} {'is' if one else 'are'} recorded with an end date."


def role_holders(links: Links, ids: Iterable[str], kind: str) -> dict[str, Any]:
    """Who holds each Article 57 or 58 position at one foundation or trust.

    ``people`` are current, except founders and settlors: founding is an act,
    not an office that ends. One whose entry has an end date carries it as
    ``ended`` and is listed last. A closed record with no end date has none:
    Estonia closes a founder's shareholding, not the founding. ``roles_not_given``
    are the positions no source names anyone for."""
    rows: list[dict[str, Any]] = []
    # Current first, then the latest end: the first entry of a role is kept.
    found = sorted(links.interests(ids), key=lambda x: str(x[2].get("endDate") or ""), reverse=True)
    for party, stmt, i, ended in sorted(found, key=lambda x: x[3]):
        sid = source_id_of(stmt) or ""
        role = _role(i, kind, sid in OFFICIAL_REGISTER_SOURCES)
        if role is None and i.get("beneficialOwnershipOrControl") is True and not ended:
            role = DECLARED
        if role is None or (ended and role not in (FOUNDER, SETTLOR)):
            continue
        _add(rows, links.row(party), {
            "role": role, "label": LABELS[role], "said_as": said_as(i) or None,
            "since": i.get("startDate") if not ended or i.get("endDate") else None,
            "ended": i.get("endDate") if ended else None,
            "source": source_key(stmt)[1], "source_id": sid,
        })
    order = {r: n for n, r in enumerate((*POSITIONS[kind], BOARD, DECLARED))}
    for r in rows:
        r["roles"].sort(key=lambda x: (bool(x["ended"]), order.get(x["role"], 9), x["source"]))
    rows.sort(key=lambda r: (is_removed(r), order.get(r["roles"][0]["role"], 9), r["name"].casefold()))
    held = {x["role"] for r in rows for x in r["roles"]}
    if BOARD in held:
        held |= {MANAGEMENT, SUPERVISORY}
    return {"people": rows, "roles_not_given": [_MISSING[p] for p in POSITIONS[kind] if p not in held]}


def _listed(words: list[str], last: str = "and") -> str:
    return words[0] if len(words) == 1 else f"{', '.join(words[:-1])} {last} {words[-1]}"


def missing_sentence(roles_not_given: list[str]) -> str:
    """What the reader still has to find out."""
    if not roles_not_given:
        return ""
    return f"No source read gives {_listed(roles_not_given, 'or')}."


def people_sentence(holders: Mapping[str, Any], cap: int = 8) -> str:
    """The recorded people by role, then the roles nobody is recorded in."""
    by_role: dict[str, list[str]] = {}
    for r in holders["people"]:
        role = r["roles"][0]
        gone = ", removed from the register" if _registered(role) else ", with an end date"
        by_role.setdefault(role["label"] + (gone if is_removed(r) else ""), []).append(r["name"])
    bits = [
        f"{label}: {', '.join(names[:cap])}" + (f" and {len(names) - cap} more" if len(names) > cap else "")
        for label, names in by_role.items()
    ]
    said = f"The sources record: {'; '.join(bits)}." if bits else "No source read names anyone in these roles."
    return " ".join(x for x in (said, missing_sentence(holders["roles_not_given"]) if bits else "") if x)


THROUGH_NOTE = (
    "Article 55 of the EU AML Regulation: where a trust or foundation holds 25% or more of a company, or "
    "controls it, the trust's or foundation's own beneficial owners are the company's. These are the people "
    "the sources record in its positions, with the positions no source gives. OpenCheck lists them; it does "
    "not decide that anyone is a beneficial owner."
)
THROUGH_NOT_APPLIED = (
    "Listed only under the EU AML Regulation's own 25% rule. Pass rule='amlr' with no threshold."
)

#: The two lines a reader must see beside the list.
MANAGERS_HEADING = "Senior managers, not beneficial owners"
MANAGERS_NOTE = (
    "The EU AML Regulation (Articles 22(2) and 63(4)) has senior managers recorded only when every "
    "means of finding a beneficial owner has been tried. OpenCheck finding none in the sources it "
    "read is not that. Supervisory board members are left out: the article covers executives only."
)
MANAGERS_NOT_STATED = "The register does not say which of them are executive."


def senior_managers(links: Links, ids: Iterable[str]) -> dict[str, Any]:
    """The people a register records as running a company now.

    Those its wording calls executive; where it has one word for every
    director, all of them, marked ``executive: null``."""
    rows: list[dict[str, Any]] = []
    boards: dict[str, set[str]] = {}
    for party, stmt, i, ended in links.interests(ids):
        sid = source_id_of(stmt) or ""
        if ended or sid not in OFFICIAL_REGISTER_SOURCES:
            continue
        where = seat(i)
        if where is None:
            continue
        row = links.row(party)
        if row["kind"] != "person":
            continue
        if where == BOARD and _NOT_EXECUTIVE.search(_words(i)):
            where = SUPERVISORY
        _add(rows, row, {
            "role": where, "label": LABELS[where], "said_as": said_as(i) or None,
            "since": i.get("startDate"), "source": source_key(stmt)[1], "source_id": sid,
        })
    for r in rows:
        boards[r["party"]] = {x["role"] for x in r["roles"]}
    stated = [r for r in rows if MANAGEMENT in boards[r["party"]]]
    unclear = [r for r in rows if boards[r["party"]] == {BOARD}]
    chosen = stated or unclear
    people = [
        {**r, "roles": [x for x in r["roles"] if x["role"] != SUPERVISORY], "executive": True if stated else None}
        for r in sorted(chosen, key=lambda r: r["name"].casefold())
    ]
    left = len(unclear) if stated else 0
    return {
        "heading": MANAGERS_HEADING,
        "people": people,
        "executive_not_stated": bool(people) and not stated,
        "supervisory_left_out": sum(1 for r in rows if boards[r["party"]] == {SUPERVISORY}),
        "unclear_left_out": left,
        "note": " ".join(x for x in (
            MANAGERS_NOT_STATED if people and not stated else "",
            (f"{left} other board member{'s are' if left != 1 else ' is'} left out: the register does not "
             "say they are executive.") if left else "",
            MANAGERS_NOTE,
        ) if x),
    }


def managers_sentence(block: Mapping[str, Any], cap: int = 8) -> str:
    """The summary's clause, or "" with nobody to offer."""
    names = [p["name"] for p in block["people"]]
    if not names:
        return ""
    more = f" and {len(names) - cap} more" if len(names) > cap else ""
    note = f" {MANAGERS_NOT_STATED}" if block["executive_not_stated"] else ""
    return (f" No source names a person as an owner. {MANAGERS_HEADING}: "
            f"{', '.join(names[:cap])}{more}.{note}")

