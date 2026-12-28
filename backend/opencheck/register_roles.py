"""A role a register has ended is not a current role, whoever else lists it.

Wikidata often carries no end date for a board seat, and OpenCheck reads a
role with no end date as current. NatWest's lookup of 22 Dec 2026 showed Sir
Howard Davies and Alison Rose as current, and led its headline with them,
while the Companies House answer in the same check gave the day each resigned
(15 April 2024 and 25 July 2023).

So where a register's own officer list is in hand, a role about the same
company from a source that is not the register is read against it:

1. **The register ended it.** The person is on the register's list and every
   appointment there has ended: the role is closed on the latest resignation
   date, and an annotation says which source gave the date. A role that
   *started* after that resignation is left alone: it is a later one.
2. **The register does not name the person as current.** A Wikidata *board*
   role (chairperson, board member) whose holder is nowhere on the register's
   whole list is kept and marked "not confirmed as current by the register"
   (:data:`UNCONFIRMED_PREFIX`). Board seats only: a chief executive who is
   not a director is not on a register's list of directors, and its silence
   then says nothing.

Anything ambiguous is left as the source gave it: a shared family name with
no birth date to settle it, a person who also holds a current appointment, a
list that stopped at the page cap. A register's own statements are never
touched, and a register that did not answer changes nothing.

:func:`label_departed_signals` then reads the result for the related-party
screens: a ``RELATED_PEP`` about someone whose only link is such a role
becomes :data:`~opencheck.cross_check.RELATED_PEP_NOT_CURRENT`, context, so
it never writes the headline. Sanctions, export-control and debarment
findings keep their code (Stephen, 17 Sept 2026: a former party still
matters) and say what the register shows.

Those two rules need a register that publishes leaving dates or its whole list.
:func:`mark_no_end_date` covers the rest: a Wikidata role that has no end date,
held by someone not found among the current officers on a company register
read in the same check, is marked :data:`NO_END_DATE_PREFIX`. That says what is known and no
more: many such people do still serve (Glencore's chief executive), and some
left years ago (Telstra's, in 2022). It is not a statement by a register, so
it changes no signal.

Companies House is the first register read this way. Another joins by adding
a reader to :data:`_READERS`; it must publish the date an officer left, or
its whole current list.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from .bods.annotations import annotate, commenting, pointer
from .bods.lifecycle import interest_ended, record_closed, statement_lifecycle, today_iso
from .bods.refs import party_ref, resolver
from .bods.source_ids import source_id_of
from .bods.statements import OFFICIAL_REGISTER_SOURCES, refresh_statement_id
from .cross_check import RELATED_PEP, RELATED_PEP_NOT_CURRENT
from .names import normalise_name
from .sources import source_display_name
from .ui_dates import ui_date

#: Sources whose roles are read against a register. Both are resolved to the
#: company by an identifier, never by name.
CHECKED_SOURCES: frozenset[str] = frozenset({"wikidata", "opencorporates"})

#: The Wikidata role labels (``sources.wikidata._ROLEHOLDER_QUERY``) every
#: company register's list of directors would hold.
BOARD_ROLES: frozenset[str] = frozenset({"chairperson", "board member"})

#: How the note on an unconfirmed role opens. ``lib/backgroundCheck.ts``
#: reads it back; ``tests/test_register_roles.py`` pins the two equal.
UNCONFIRMED_PREFIX = "Not confirmed as current by the register"

#: The short form beside an edge or a role.
UNCONFIRMED_LABEL = "not confirmed as current"

#: How the note opens on a role only Wikidata gives, with no end date. Also
#: read back by ``lib/unconfirmedRole.ts`` and pinned equal.
NO_END_DATE_PREFIX = "Wikidata records no end date"

#: The short form beside an edge or a role.
NO_END_DATE_LABEL = "Wikidata records no end date"

#: Sources that can confirm a role is current: the official registers, and
#: OpenCorporates, which republishes them.
CONFIRMING_SOURCES: frozenset[str] = OFFICIAL_REGISTER_SOURCES | {"opencorporates"}

#: Interests that are a stake, not a role. Holding shares does not confirm
#: that someone still chairs the board.
STAKE_INTERESTS: frozenset[str] = frozenset(
    {
        "shareholding",
        "votingRights",
        "rightsToSurplusAssetsOnDissolution",
        "rightsToProfitOrIncome",
        "rightToProfitOrIncomeFromAssets",
        "unknownInterest",
        "unpublishedInterest",
    }
)

ENDED = "ended"
UNCONFIRMED = "not_confirmed"

_TITLES = frozenset(
    {
        "mr", "mrs", "ms", "miss", "mx", "dr", "prof", "professor", "sir", "dame",
        "lord", "lady", "baron", "baroness", "rev", "hon", "the", "of",
    }
)


@dataclass(frozen=True)
class Officer:
    """One appointment on a register."""

    given: frozenset[str]
    family: frozenset[str]
    #: ``YYYY-MM`` or ``YYYY``.
    born: str | None
    resigned_on: str | None

    @property
    def tokens(self) -> frozenset[str]:
        return self.given | self.family


@dataclass(frozen=True)
class OfficerList:
    source_id: str
    officers: tuple[Officer, ...]
    #: The register's whole list, not a page of it.
    whole: bool


def _tokens(text: str) -> frozenset[str]:
    words = re.split(r"[^\w]+", normalise_name(text))
    return frozenset(w for w in words if w and w not in _TITLES)


def _companies_house(raw: Mapping[str, Any]) -> OfficerList | None:
    from .sources.companies_house import _LIST_CAPPED, _list_is_whole

    payload = raw.get("officers")
    if not isinstance(payload, dict) or not payload.get("items"):
        return None
    officers = []
    for item in payload["items"]:
        name = str(item.get("name") or "")
        family, _, rest = name.partition(",")
        if not rest:
            # "GIVEN FAMILY" with no comma: the family name is the last word.
            rest, _, family = name.rpartition(" ")
        dob = item.get("date_of_birth") or {}
        born = None
        if dob.get("year"):
            born = f"{int(dob['year']):04d}"
            if dob.get("month"):
                born += f"-{int(dob['month']):02d}"
        officers.append(
            Officer(
                # "ZALM, Gerrit, Member Of The Board Of Directors": what
                # follows a second comma is a title, not a name.
                given=_tokens(rest.split(",")[0]),
                family=_tokens(family),
                born=born,
                resigned_on=item.get("resigned_on") or None,
            )
        )
    # A list cut at the page cap counts as whole for the cache, not here.
    whole = _list_is_whole(payload) and not payload.get(_LIST_CAPPED)
    return OfficerList("companies_house", tuple(officers), whole)


#: register source id -> its raw bundle read as an officer list.
_READERS: dict[str, Callable[[Mapping[str, Any]], OfficerList | None]] = {
    "companies_house": _companies_house,
}


def officer_list(source_id: str, raw: Any) -> OfficerList | None:
    """The officers ``raw`` (a register's fetched bundle) holds, or ``None``
    when the source is not read this way or gave no list."""
    reader = _READERS.get(source_id)
    if reader is None or not isinstance(raw, Mapping) or raw.get("is_stub"):
        return None
    return reader(raw)


def _births_agree(a: str | None, b: str | None) -> bool | None:
    """Agreement at the precision both carry; ``None`` when either has none."""
    if not a or not b:
        return None
    n = min(len(a), len(b), 7)
    return a[:n] == b[:n]


#: How a register's officer compares with a named person.
_SAME, _MAYBE, _OTHER = "same", "maybe", "other"


def _compare(name: frozenset[str], born: str | None, officer: Officer) -> str:
    births = _births_agree(born, officer.born)
    if births is False or not name & officer.family:
        return _OTHER
    # "Alison Rose" / "ROSE-SLADE, Alison Marie": every word of the shorter
    # name is in the longer one, a given name among them.
    small, large = sorted((name, officer.tokens), key=len)
    if len(small) >= 2 and small <= large and name & officer.given:
        return _SAME
    # "Bob Dudley" / "DUDLEY, Robert Warren", born in the same month.
    if births and born and officer.born and len(born) >= 7 and len(officer.born) >= 7:
        return _SAME
    return _MAYBE


def _verdict(
    name: str, born: str | None, register: OfficerList
) -> tuple[str, str | None] | None:
    """``(ENDED, date)``, ``(UNCONFIRMED, None)``, or ``None`` for a person
    the register has as current or cannot settle."""
    tokens = _tokens(name)
    if len(tokens) < 2:
        return None
    compared = [(o, _compare(tokens, born, o)) for o in register.officers]
    same = [o for o, c in compared if c == _SAME]
    current_maybe = any(c == _MAYBE and not o.resigned_on for o, c in compared)
    if same:
        if current_maybe or any(not o.resigned_on for o in same):
            return None
        # Without a birth date on the source's side, two officers of that
        # name cannot be told apart.
        if not born and len({(o.tokens, o.born) for o in same}) > 1:
            return None
        ended_on = max(str(o.resigned_on)[:10] for o in same)
        return (ENDED, ended_on) if ended_on <= today_iso() else None
    if any(c == _MAYBE for _, c in compared):
        return None
    return (UNCONFIRMED, None) if register.whole else None


def _person_name(stmt: Mapping[str, Any]) -> str:
    for name in (stmt.get("recordDetails") or {}).get("names") or []:
        if name.get("fullName"):
            return str(name["fullName"])
    return ""


def reconcile_roles(
    bods: list[dict[str, Any]], *, source_id: str, register: OfficerList | None
) -> list[dict[str, Any]]:
    """``bods`` (one source's mapped bundle, its ``declarationSubject``
    stamped) with each role about the subject read against ``register``.
    Returns a new list where something changed; statements are copied, never
    edited in place."""
    if register is None or source_id not in CHECKED_SOURCES:
        return bods
    resolve = resolver(bods)
    people = {
        str(s.get("statementId")): s for s in bods if s.get("recordType") == "person"
    }
    changed = False
    out: list[dict[str, Any]] = []
    for stmt in bods:
        new = _reconciled(stmt, people, resolve, source_id, register)
        changed = changed or new is not stmt
        out.append(new)
    return out if changed else bods


def _reconciled(
    stmt: dict[str, Any],
    people: Mapping[str, dict[str, Any]],
    resolve: Callable[[Any], str],
    source_id: str,
    register: OfficerList,
) -> dict[str, Any]:
    if stmt.get("recordType") != "relationship" or statement_lifecycle(stmt).ended:
        return stmt
    details = stmt.get("recordDetails") or {}
    subject = party_ref(details.get("subject"))
    if not subject or resolve(subject) != resolve(stmt.get("declarationSubject")):
        return stmt
    person = people.get(resolve(details.get("interestedParty")))
    if person is None:
        return stmt
    found = _verdict(
        _person_name(person),
        (person.get("recordDetails") or {}).get("birthDate"),
        register,
    )
    if found is None:
        return stmt
    status, ended_on = found
    source, register_name = source_display_name(source_id), source_display_name(register.source_id)
    new = copy.deepcopy(stmt)
    interests = new["recordDetails"].get("interests") or []
    touched = False
    for i, interest in enumerate(interests):
        if interest.get("type") != "seniorManagingOfficial" or interest.get("endDate"):
            continue
        start = str(interest.get("startDate") or "")[:10]
        if status == ENDED and ended_on is not None:
            if start > ended_on:
                continue
            interest["endDate"] = ended_on
            annotate(new, commenting(
                pointer("recordDetails", "interests", i, "endDate"),
                f"{source} gives no end date for this role. The date is from "
                f"{register_name}, which records that this person resigned on "
                f"{ended_on}.",
            ))
            touched = True
        elif (
            status == UNCONFIRMED
            and source_id == "wikidata"
            and interest.get("details") in BOARD_ROLES
        ):
            annotate(new, commenting(
                pointer("recordDetails", "interests", i),
                f"{UNCONFIRMED_PREFIX}: {source} gives no end date for this role, "
                f"and the list of officers at {register_name} does not name this "
                "person.",
            ))
            touched = True
    if not touched:
        return stmt
    if statement_lifecycle(new).ended:
        # The one lifecycle rule (Phase 317): every interest ended, record closed.
        new["recordStatus"] = "closed"
    return refresh_statement_id(new)


def _person_names(stmt: Mapping[str, Any]) -> list[frozenset[str]]:
    names = (stmt.get("recordDetails") or {}).get("names") or []
    return [t for t in (_tokens(str(n.get("fullName") or "")) for n in names) if t]


def _current_officers(
    bundles: Iterable[tuple[str, list[dict[str, Any]]]],
) -> list[tuple[list[frozenset[str]], str | None]]:
    """``(names, birth date)`` of each person a confirming source gives a
    role, not a stake, that has not ended at the subject."""
    found = []
    for source_id, bods in bundles:
        if source_id not in CONFIRMING_SOURCES:
            continue
        resolve = resolver(bods)
        people = {str(s.get("statementId")): s for s in bods if s.get("recordType") == "person"}
        for stmt in bods:
            if stmt.get("recordType") != "relationship":
                continue
            details = stmt.get("recordDetails") or {}
            subject = party_ref(details.get("subject"))
            if not subject or resolve(subject) != resolve(stmt.get("declarationSubject")):
                continue
            person = people.get(resolve(details.get("interestedParty")))
            closed = record_closed(stmt)
            if person is not None and any(
                i.get("type") not in STAKE_INTERESTS and not interest_ended(i, closed)
                for i in details.get("interests") or []
            ):
                born = (person.get("recordDetails") or {}).get("birthDate")
                found.append((_person_names(person), born))
    return found


def _named_the_same(
    ours: list[str], born: str | None, theirs: frozenset[str], other_born: str | None
) -> bool:
    """Is a current officer named ``theirs`` the person named ``ours`` (words
    in order, family name last)? A shared family name alone is not enough:
    Maersk's Ane Mærsk Mc-Kinney Uggla left the chair in 2022 and Robert
    Mærsk Uggla serves."""
    births = _births_agree(born, other_born)
    if births is False:
        return False
    mine = frozenset(ours)
    small, large = sorted((mine, theirs), key=len)
    if len(small) >= 2 and small <= large:
        return True
    if ours[-1] not in theirs:
        return False
    if births and born and other_born and len(born) >= 7 and len(other_born) >= 7:
        return True
    # "C. C. Wei" / "Che-Chia Wei": an initial stands for a given name.
    given, other_given = ours[:-1], theirs - {ours[-1]}
    return any(
        (len(a) == 1 or len(b) == 1) and a[0] == b[0] for a in given for b in other_given
    )


def mark_no_end_date(
    bods: list[dict[str, Any]],
    *,
    source_id: str,
    others: Iterable[tuple[str, list[dict[str, Any]]]],
) -> list[dict[str, Any]]:
    """``bods`` with each open Wikidata role about the subject marked
    :data:`NO_END_DATE_PREFIX`, unless one of ``others`` (``(source id,
    bundle)`` of the same check) has the person as a current officer. Run
    after :func:`reconcile_roles`, whose verdicts it leaves alone."""
    if source_id != "wikidata":
        return bods
    officers = _current_officers(others)
    resolve = resolver(bods)
    people = {str(s.get("statementId")): s for s in bods if s.get("recordType") == "person"}
    out: list[dict[str, Any]] = []
    changed = False
    for stmt in bods:
        details = stmt.get("recordDetails") or {}
        person = (
            people.get(resolve(details.get("interestedParty")))
            if stmt.get("recordType") == "relationship"
            else None
        )
        subject = party_ref(details.get("subject"))
        if (
            person is None
            or not subject
            or resolve(subject) != resolve(stmt.get("declarationSubject"))
        ):
            out.append(stmt)
            continue
        closed, settled = record_closed(stmt), unconfirmed_interests(stmt)
        open_roles = [
            i
            for i, interest in enumerate(details.get("interests") or [])
            if interest.get("type") == "seniorManagingOfficial"
            and not interest.get("endDate")
            and not closed
            and i not in settled
        ]
        kept = _tokens(_person_name(person))
        words = [w for w in normalise_name(_person_name(person)).split() if w in kept]
        born = (person.get("recordDetails") or {}).get("birthDate")
        if not open_roles or not words or any(
            _named_the_same(words, born, theirs, other_born)
            for names, other_born in officers
            for theirs in names
        ):
            out.append(stmt)
            continue
        new = copy.deepcopy(stmt)
        for i in open_roles:
            annotate(new, commenting(
                pointer("recordDetails", "interests", i),
                f"{NO_END_DATE_PREFIX} for this role, and OpenCheck did not find "
                "this person among the current officers on a company register read "
                "in this check. They may have left.",
            ))
        out.append(refresh_statement_id(new))
        changed = True
    return out if changed else bods


def unconfirmed_interests(stmt: Mapping[str, Any]) -> set[int]:
    """Indexes of the interests marked not confirmed as current by a register."""
    return _marked(stmt, UNCONFIRMED_PREFIX)


def no_end_date_interests(stmt: Mapping[str, Any]) -> set[int]:
    """Indexes of the interests only Wikidata gives, with no end date."""
    return _marked(stmt, NO_END_DATE_PREFIX)


def _marked(stmt: Mapping[str, Any], prefix: str) -> set[int]:
    found = set()
    for note in stmt.get("annotations") or []:
        target = re.fullmatch(
            r"/recordDetails/interests/(\d+)", str(note.get("statementPointerTarget") or "")
        )
        if target and str(note.get("description") or "").startswith(prefix):
            found.add(int(target.group(1)))
    return found


def is_unconfirmed(stmt: Mapping[str, Any]) -> bool:
    """True when every interest that has not ended is an unconfirmed role."""
    return _all_open_marked(stmt, unconfirmed_interests(stmt))


def has_no_end_date(stmt: Mapping[str, Any]) -> bool:
    """True when every interest that has not ended is a role only Wikidata
    gives, with no end date."""
    return _all_open_marked(stmt, no_end_date_interests(stmt))


def _all_open_marked(stmt: Mapping[str, Any], marked: set[int]) -> bool:
    if not marked:
        return False
    interests = (stmt.get("recordDetails") or {}).get("interests") or []
    today = today_iso()
    return all(
        i in marked or (interest.get("endDate") and str(interest["endDate"])[:10] <= today)
        for i, interest in enumerate(interests)
    )


def _register_ended(stmt: Mapping[str, Any]) -> bool:
    """Did :func:`reconcile_roles` close this relationship?"""
    return any(
        "gives no end date for this role. The date is from" in str(n.get("description") or "")
        for n in stmt.get("annotations") or []
    )


def departed_people(bods: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """person statementId -> ``{"status", "ended_on"}`` for each person whose
    every link in ``bods`` has ended or is unconfirmed, at least one of them
    on a register's word."""
    statements = list(bods)
    resolve = resolver(statements)
    people = {str(s.get("statementId")) for s in statements if s.get("recordType") == "person"}
    links: dict[str, list[dict[str, Any]]] = {}
    for stmt in statements:
        if stmt.get("recordType") != "relationship":
            continue
        party = resolve((stmt.get("recordDetails") or {}).get("interestedParty"))
        if party in people:
            links.setdefault(party, []).append(stmt)
    out: dict[str, dict[str, Any]] = {}
    for party, stmts in links.items():
        unconfirmed = [s for s in stmts if is_unconfirmed(s)]
        lives = [statement_lifecycle(s) for s in stmts if s not in unconfirmed]
        if not all(life.ended for life in lives):
            continue
        if unconfirmed:
            out[party] = {"status": UNCONFIRMED, "ended_on": None}
        elif any(_register_ended(s) for s in stmts):
            out[party] = {
                "status": ENDED,
                "ended_on": max((life.ended_on or "" for life in lives), default="") or None,
            }
    return out


def label_departed_signals(
    signals: list[dict[str, Any]],
    bods: list[dict[str, Any]],
    register_source_id: str = "companies_house",
) -> list[dict[str, Any]]:
    """Say on each related-person signal that the register does not have the
    person as a current officer, and make a PEP match on one context."""
    departed = departed_people(bods)
    if not departed:
        return signals
    resolve = resolver(bods)
    register = source_display_name(register_source_id)
    out = []
    for signal in signals:
        evidence = signal.get("evidence") or {}
        ids = evidence.get("subject_statement_ids") or [evidence.get("subject_statement_id")]
        found = [departed.get(resolve(i)) for i in ids if i]
        roles = [f for f in found if f]
        if not found or len(roles) != len(found):
            out.append(signal)
            continue
        ended = [str(r["ended_on"]) for r in roles if r["status"] == ENDED and r["ended_on"]]
        if len(ended) == len(roles):
            role: dict[str, str | None] = {
                "status": ENDED, "ended_on": max(ended), "source_id": register_source_id,
            }
            note = f"{register} records that they resigned on {ui_date(max(ended))}."
        else:
            role = {"status": UNCONFIRMED, "ended_on": None, "source_id": register_source_id}
            note = (
                f"{register} does not name them as an officer, so the role is not "
                "confirmed as current."
            )
        new = {
            **signal,
            "summary": f"{str(signal.get('summary') or '').rstrip()} {note}".strip(),
            "evidence": {**evidence, "register_role": role},
        }
        if signal.get("code") == RELATED_PEP:
            new["code"] = RELATED_PEP_NOT_CURRENT
            new["kind"] = "context"
        out.append(new)
    return out
