"""``IDENTITY_VERIFICATION_OVERDUE`` — a context observation on a UK company
(the early-filing ticket, 16 Dec 2026).

Since 18 November 2025 a director's identity verification statement is due
with the company's next confirmation statement, and an individual PSC's on a
date the register sets. The Companies House mapper annotates each role whose
due date has passed with no statement in place
(``bods/identity_verification.py``, ``status: "overdue"``). This module reads
those annotations for the **subject company's own** officers and PSCs into the
facts of one signal; ``risk.assess_bundle`` wraps them in a ``RiskSignal``.

Decisions (Stephen, 16 Dec 2026, on the ticket "Consider an early filing risk
signal"), and what was measured to reach them:

* **Context only, never a risk finding.** On the 16 Dec 2026 register 15% of
  active private limited companies had an individual PSC unverified past the
  due date, and ordinary companies whose confirmation date fell in
  August to November were at 17.5% for directors. It is a fact about the
  register's state, common enough that it cannot be read as adverse alone.
* **No standalone early-filing signal.** Filing the 2025 confirmation
  statement early, before the regime began, moved the directors' deadline by
  up to a year (Bomare, Collin and Nappert, International Tax Observatory
  Research Note 12, Sept 2026). In a 710-company sample, confirmed early
  filers were unverified past due at 19.5% against 7 to 8% for controls, but
  no higher than companies with the same due window. So the early filing is
  carried **as a dated fact inside this signal** when the subject's filing
  history shows it, and is not reported when nothing is overdue.
* **No risk escalation for the combination** until the March 2027 re-run.

The early-filing rule is the one the test used: a confirmation statement made
up between 1 August and 17 November 2025, two or more days before the date it
was expected, where the expected date was on or after 18 November 2025. The
expected date is the previous statement's made-up date plus a year (for a
first statement, the day before the first anniversary of incorporation).
It needs the filing history read whole: an incomplete history claims nothing.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

from .bods import ch_filings as _ch_filings
from .bods import identity_verification as _idv

#: The day identity verification became mandatory for new filings.
REGIME_START = date(2025, 11, 18)
#: The start of the window the test used for an early 2025 statement.
EARLY_WINDOW_START = date(2025, 8, 1)
#: A statement made up to its anniversary or the day before is on time.
MIN_DAYS_EARLY = 2

ROLE_OFFICER = "officer"
ROLE_PSC = "psc"

_MONTHS = (
    "January", "February", "March", "April", "May", "June", "July",
    "August", "September", "October", "November", "December",
)


def _date(value: Any) -> date | None:
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value.strip()[:10])
    except ValueError:
        return None


def _human(d: date) -> str:
    return f"{d.day} {_MONTHS[d.month - 1]} {d.year}"


def _a_year_after(d: date) -> date:
    try:
        return d.replace(year=d.year + 1)
    except ValueError:  # 29 February
        return d.replace(year=d.year + 1, day=28)


def early_filing(raw: dict[str, Any]) -> dict[str, Any] | None:
    """The early 2025 confirmation statement the filing history shows, if any.

    ``{"made_up_to", "filed_on", "expected_made_up_to", "days_early"}``, or
    ``None`` when there is none, or the history was not read whole.
    """
    history = _ch_filings.history_of(raw.get("filing_history"))
    if history is None or not history.complete:
        return None
    statements: set[tuple[date, str]] = set()
    for filing in history.items:
        if filing.get("type") not in _ch_filings.CONFIRMATION_STATEMENT_FORMS:
            continue
        values = filing.get("description_values") or {}
        made = _date(values.get("made_up_date") or filing.get("action_date"))
        if made:
            statements.add((made, str(filing.get("date") or "")[:10]))
    if not statements:
        return None

    incorporated = _date((raw.get("profile") or {}).get("date_of_creation"))
    previous: date | None = None
    found: dict[str, Any] | None = None
    for made, filed in sorted(statements):
        expected: date | None
        if previous is None:
            expected = None
            # Confirmation statements began on 30 June 2016; an older
            # company's first one follows an annual return this history does
            # not date.
            if incorporated and incorporated >= date(2016, 6, 30):
                expected = _a_year_after(incorporated) - timedelta(days=1)
                if made > expected:
                    expected = None  # not the first statement the company made
        else:
            expected = _a_year_after(previous)
        previous = made
        if expected is None or not (EARLY_WINDOW_START <= made < REGIME_START):
            continue
        days_early = (expected - made).days
        filed_on = _date(filed)
        if (
            days_early >= MIN_DAYS_EARLY
            and expected >= REGIME_START
            and filed_on is not None
            and filed_on < REGIME_START
        ):
            found = {
                "made_up_to": made.isoformat(),
                "filed_on": filed_on.isoformat(),
                "expected_made_up_to": expected.isoformat(),
                "days_early": days_early,
            }
    return found


def _company_number(raw: dict[str, Any]) -> str:
    profile = raw.get("profile") or {}
    return str(raw.get("company_number") or profile.get("company_number") or "").strip()


def _subject_record_id(number: str, bods: list[dict[str, Any]]) -> str | None:
    for stmt in bods:
        if not isinstance(stmt, dict) or stmt.get("recordType") != "entity":
            continue
        for identifier in (stmt.get("recordDetails") or {}).get("identifiers") or []:
            if (
                isinstance(identifier, dict)
                and identifier.get("scheme") == "GB-COH"
                and str(identifier.get("id") or "").strip().upper() == number.upper()
            ):
                return stmt.get("recordId")
    return None


def overdue_roles(raw: dict[str, Any], bods: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Each role on the subject company whose verification statement is overdue.

    Read from the role annotations on the relationship statements, so the
    signal, the export and BackgroundCheck cannot disagree.
    """
    number = _company_number(raw)
    subject = _subject_record_id(number, bods) if number else None
    if not subject:
        return []
    people = {
        s.get("recordId"): s
        for s in bods
        if isinstance(s, dict) and s.get("recordType") == "person"
    }
    roles: list[dict[str, Any]] = []
    for stmt in bods:
        if not isinstance(stmt, dict) or stmt.get("recordType") != "relationship":
            continue
        details = stmt.get("recordDetails") or {}
        if details.get("subject") != subject:
            continue
        # A role that has ended is never overdue, whatever it carries. The
        # mapper already writes nothing for a resigned officer or a ceased
        # PSC; this is the same rule held a second time, here, so a closed
        # relationship can never reach the signal (Stephen, 16 Dec 2026).
        if _ended(stmt):
            continue
        due_on = next(
            (
                due
                for due in (
                    _idv.role_overdue_from_annotation(a)
                    for a in stmt.get("annotations") or []
                    if isinstance(a, dict)
                )
                if due
            ),
            None,
        )
        if not due_on:
            continue
        person = people.get(details.get("interestedParty")) or {}
        names = (person.get("recordDetails") or {}).get("names") or []
        interests = details.get("interests") or []
        is_officer = any(
            isinstance(i, dict) and i.get("type") == "seniorManagingOfficial"
            for i in interests
        )
        role: dict[str, Any] = {
            "name": (names[0].get("fullName") if names and isinstance(names[0], dict) else None)
            or "Unnamed person",
            "role": ROLE_OFFICER if is_officer else ROLE_PSC,
            "due_on": due_on,
        }
        if person.get("statementId"):
            role["statement_id"] = person["statementId"]
        roles.append(role)
    roles.sort(key=lambda r: (r["due_on"], r["name"], r["role"]))
    return roles


def _ended(relationship: dict[str, Any]) -> bool:
    """A closed relationship, or one whose every interest carries an end date."""
    if relationship.get("recordStatus") == "closed":
        return True
    interests = [
        i
        for i in (relationship.get("recordDetails") or {}).get("interests") or []
        if isinstance(i, dict)
    ]
    return bool(interests) and all(i.get("endDate") for i in interests)


#: How many people a summary names before it says "and N more".
_NAMED = 3


def _names(roles: list[dict[str, Any]]) -> str:
    names = [r["name"] for r in roles]
    shown = names[:_NAMED]
    if len(names) > _NAMED:
        shown.append(f"{len(names) - _NAMED} more")
    return ", ".join(shown)


def _count(n: int, one: str, many: str, roles: list[dict[str, Any]]) -> str:
    return f"{n} {one if n == 1 else many} ({_names(roles)})"


def summary(roles: list[dict[str, Any]], early: dict[str, Any] | None) -> str:
    officers = [r for r in roles if r["role"] == ROLE_OFFICER]
    pscs = [r for r in roles if r["role"] == ROLE_PSC]
    parts = []
    if officers:
        parts.append(_count(len(officers), "current officer", "current officers", officers))
    if pscs:
        parts.append(
            _count(
                len(pscs),
                "current person with significant control",
                "current people with significant control",
                pscs,
            )
        )
    earliest = _date(roles[0]["due_on"])
    assert earliest is not None
    due = (
        f"The register's due date, {_human(earliest)}, has passed."
        if len({r["due_on"] for r in roles}) == 1
        else f"The register's due dates have passed; the earliest was {_human(earliest)}."
    )
    text = (
        "Companies House records no identity verification statement for "
        f"{' and '.join(parts)} of this company. {due}"
    )
    if early:
        made = _date(early["made_up_to"])
        expected = _date(early["expected_made_up_to"])
        assert made is not None and expected is not None
        text += (
            f" The company's 2025 confirmation statement was made up to {_human(made)}, "
            f"{early['days_early']} days before the expected {_human(expected)} and before "
            f"identity verification became mandatory on {_human(REGIME_START)}, which moved "
            "its directors' deadline to the following statement. Filing early is lawful."
        )
    return text


def facts(raw: dict[str, Any], bods: list[dict[str, Any]]) -> tuple[str, dict[str, Any]] | None:
    """``(summary, evidence)`` for the signal, or ``None`` when nothing is overdue."""
    roles = overdue_roles(raw, bods)
    if not roles:
        return None
    early = early_filing(raw)
    evidence: dict[str, Any] = {
        "company_number": _company_number(raw),
        "matches": roles,
        "overdue_roles": len(roles),
        "earliest_due_on": roles[0]["due_on"],
    }
    if early:
        evidence["early_filing"] = early
    return summary(roles, early), evidence
