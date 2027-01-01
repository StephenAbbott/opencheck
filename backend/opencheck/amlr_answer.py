"""What the EU AML Regulation's own tests find, for the page and the reports.

``ownership_answer`` leads every report with who holds the shares today. For a
company in an EU member state that is half the question: from 10 July 2027 the
EU AML Regulation (2024/1624, Chapter IV) also counts people who control the
company, hold a quarter of the votes or profits, stand behind a foundation or
trust in the chain, or, for a foundation, hold a position in it. This module
turns ``owners.owners_answer`` under that rule into groups of people with one
fixed heading each, for the ``amlr`` key of the ``ownership_answer`` event
(Stephen, 29 Dec 2026: show it on the website and in the reports, to test how
it looks).

EU member states only. Fixed words filled from the records, never a model.
Every figure and name is the MCP tool's, so the two cannot disagree. Context,
never a signal, and never a decision about who a beneficial owner is: the
isolation guard in ``tests/test_owners_phase340.py`` covers this module.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from . import amlr_control, amlr_people
from . import integrated_ownership as io
from .bods.national_thresholds import AMLR_APPLIES_FROM, EU_MEMBERS
from .latin_names import shown_name

HEADING = "Under the EU AML Regulation"
#: Most people one group carries; the rest are counted. The page shows the
#: first three and keeps the others behind "Show more".
GROUP_MAX = 50
#: Most people one group prints in the reports, where nothing can be folded.
REPORT_MAX = 8

NOTE = (
    "Worked out from the records read. OpenCheck does not decide who a beneficial owner is, and "
    "cannot see agreements, family ties or people acting together."
)

def _is_eu(jurisdiction: str | None) -> bool:
    return str(jurisdiction or "").strip().upper().split("-")[0] in EU_MEMBERS


def _figures(row: Mapping[str, Any], of: str = "") -> str:
    figs = [f for f in row["figures"] if f["position"] != "below"]
    return "; ".join(f"{f['text']}{f' of {of}' if of else ''}, {f['source']}" for f in figs)


def _group(key: str, title: str, article: str, people: list[dict[str, Any]], note: str | None = None) -> dict[str, Any]:
    return {
        "key": key, "title": title, "article": article, "people": people,
        "more": 0, "note": note or None,
    }


def _capped(group: dict[str, Any]) -> dict[str, Any]:
    """The group as shown. Cut last, so the sentence counts everyone."""
    people = group["people"]
    return {**group, "people": people[:GROUP_MAX], "more": max(0, len(people) - GROUP_MAX)}


def _person(row: Mapping[str, Any], detail: str, uncertain: bool = False) -> dict[str, Any]:
    return {"party": row.get("party"), "name": shown_name(row), "kind": row.get("kind"),
            "detail": detail, "uncertain": uncertain}


def _roles(row: Mapping[str, Any]) -> str:
    """"Supervisory board since 20 June 2022"; the source once at the end."""
    said = []
    for r in row["roles"]:
        text = amlr_people.role_words(r, (r["said_as"] or "Board member") if r["role"] == amlr_people.BOARD else None)
        if text not in said:
            said.append(text)
    sources = list(dict.fromkeys(r["source"] for r in row["roles"]))
    return f"{'; '.join(said)}, {' and '.join(sources)}"


def _holder(row: Mapping[str, Any]) -> dict[str, Any]:
    """A person in a position. ``removed``: only ever a founder or settlor,
    shown but not counted with those in a position now."""
    return {**_person(row, _roles(row)), "removed": amlr_people.is_removed(row)}


def _through(bodies: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """One group for each trust or foundation with people recorded, and one
    for all those with none."""
    groups, empty = [], []
    for b in bodies:
        if not b["people"]:
            empty.append(b)
            continue
        held = next(iter(b["holding"]), "")
        groups.append(_group(
            "through", f"Through {shown_name(b)}", "55", [_holder(p) for p in b["people"]],
            " ".join(x for x in (f"A {b['entity']} in the chain ({held})." if held else "",
                                 amlr_people.missing_sentence(b["roles_not_given"])) if x),
        ))
    if empty:
        groups.append(_group(
            "through_unnamed", "A foundation or trust in the chain", "55",
            [_person({**b, "kind": "entity"}, "; ".join(b["holding"]), b["holding_position"] != "above") for b in empty],
            "Its founders or settlors, board members or trustees, and beneficiaries would count. "
            "No source read names them.",
        ))
    return groups


_RIGHT_WORDS = {
    "voting rights": "votes", "rights to profit or income": "profit or income",
    "rights to surplus assets on dissolution": "surplus assets on dissolution",
}


def _count(n: int) -> str:
    from .ownership_answer import _cap, _number

    return f"{_cap(_number(n))} {'person' if n == 1 else 'people'}"


def section(answer: Mapping[str, Any], jurisdiction: str | None, as_of: str) -> dict[str, Any] | None:
    """The section from ``owners_answer`` under the AMLR rule; None outside
    the EU."""
    if not _is_eu(jurisdiction):
        return None
    groups: list[dict[str, Any]] = []
    rule = answer["entity_rule"]
    if rule and rule["people"] is not None:
        noun = rule["entity"]
        groups.append(_group(
            "positions", f"People in the {noun}'s positions", rule["article"],
            [_holder(p) for p in rule["people"]],
            amlr_people.missing_sentence(rule["roles_not_given"]),
        ))
    owners = [o for o in answer["calculated_owners"] if o["kind"] == "person"]
    if owners:
        groups.append(_group(
            "shares", "Holds 25% or more of the shares", "52",
            [_person(o, _figures(o), o["position"] != "above") for o in owners],
        ))
    control = answer["owners_through_control"]["people"]
    if control:
        groups.append(_group(
            "control", "Reached through control", "53 and 54",
            [_person(p, f"{p['routes'][0]['text']}, {p['routes'][0]['source']}",
                     p["result"] != amlr_control.MEETS) for p in control],
        ))
    rights = [o for o in answer["owners_through_rights"]["parties"] if o["kind"] == "person"]
    if rights:
        groups.append(_group(
            "rights", "Holds 25% or more of the votes or other rights", "52",
            [_person(o, _figures(o, _RIGHT_WORDS.get(o["right"], o["right"])), o["position"] != "above") for o in rights],
        ))
    groups += _through(answer["owners_through_arrangements"]["bodies"])
    listed = {p["party"] for g in groups for p in g["people"]}
    declared: dict[str, dict[str, Any]] = {}
    for d in answer["declared_beneficial_owners"]:
        if d["current"] and d["kind"] == "person" and d["party"] not in listed:
            declared.setdefault(str(d["party"]), d)
    names = {_words_of(p["name"]) for g in groups for p in g["people"]}
    also = [d for d in declared.values() if _words_of(shown_name(d)) not in names]
    if also:
        groups.append(_group(
            "declared", "Also declared to a register as beneficial owners", "",
            [_person(d, d["source"]) for d in also],
            "The records read do not show them reaching the Regulation's tests.",
        ))
    managers = answer["senior_managers"]
    if managers and managers["people"]:
        groups.append(_group(
            "managers", managers["heading"], "63(4)",
            [_person(p, _roles(p)) for p in managers["people"]], managers["note"],
        ))

    tested = [p for g in groups if g["key"] in ("positions", "shares", "control", "rights", "through")
              for p in g["people"] if not p.get("removed")]
    people = {p["party"]: p["uncertain"] for p in sorted(tested, key=lambda p: not p["uncertain"]) if p["kind"] == "person"}
    sure = sum(1 for uncertain in people.values() if not uncertain)
    maybe = len(people) - sure
    bodies = len({p["party"] for g in groups if g["key"] == "positions" for p in g["people"]
                  if p["kind"] != "person" and not p.get("removed")})
    gone = [p for b in ([rule] if rule and rule["people"] else answer["owners_through_arrangements"]["bodies"])
            for p in b["people"] if p["party"] not in people]
    return {
        "heading": HEADING,
        "applies_from": AMLR_APPLIES_FROM,
        "in_force": as_of >= AMLR_APPLIES_FROM,
        "sentence": " ".join(x for x in (
            _sentence(rule, sure, maybe, bool(also), as_of, bodies),
            amlr_people.removed_sentence(gone, bool(sure or maybe or bodies), "" if rule else " in the chain"),
            _stops(answer["chain_stops"], sure)) if x),
        "groups": [_capped(g) for g in groups],
        "note": NOTE,
    }


def _stops(stops: list[Mapping[str, Any]], sure: int) -> str:
    """Why nobody is reached, when a company in the chain is where it ends."""
    from .ownership_answer import _join

    names = list(dict.fromkeys(shown_name(s) for s in stops if s.get("entity") not in ("foundation", "trust")))
    if sure or not names:
        return ""
    return f"The chain stops at {_join(names)}, whose owners are not in the records read."


def _words_of(name: str) -> frozenset[str]:
    return frozenset(name.casefold().replace(",", " ").split())


def _sentence(rule: Mapping[str, Any] | None, sure: int, maybe: int, declared: bool, as_of: str, bodies: int = 0) -> str:
    from .ownership_answer import _number

    when = "The Regulation's tests" if as_of >= AMLR_APPLIES_FROM else "The Regulation's tests, which apply from 10 July 2027,"
    if rule:
        noun = rule["entity"]
        lead = f"This is {'an' if noun[0] in 'aeiou' else 'a'} {noun}, so Article {rule['article']} counts {rule['counts']}."
        if rule["people"] is None:
            return f"{lead} OpenCheck does not find these people for you."
        held = [_count(sure).lower()] if sure else []
        if bodies:
            held.append(f"{_number(bodies)} organisation{'' if bodies == 1 else 's'}")
        return f"{lead} The sources record {' and '.join(held) or 'nobody'} in these positions."
    if sure:
        text = f"{when} reach {_count(sure).lower()} in the records read"
        return f"{text}, and may reach {maybe} more." if maybe else f"{text}."
    if maybe:
        return f"{when} may reach {_count(maybe).lower()} in the records read. Their exact holding is not stated."
    if declared:
        return f"{when} reach nobody by calculation in the records read."
    return f"{when} reach nobody in the records read."


def compute(
    bods: list[dict[str, Any]],
    subject_ids: list[str],
    *,
    jurisdiction: str | None,
    integrated: Mapping[str, Any] | None,
    as_of: str,
) -> dict[str, Any] | None:
    """The section for one run, from its own statements: no extra lookup."""
    if not _is_eu(jurisdiction) or not subject_ids:
        return None
    from . import owners

    rule = owners.resolve_rule(jurisdiction, None, "amlr")
    payload = dict(integrated or io.compute(bods, subject_ids, as_of, owners.party_canon(bods, as_of)))
    net = owners.Network(bods, subject_ids, payload, set(), {}, 0, False, 1)
    answer = owners.owners_answer(
        lei=None, legal_name=None, jurisdiction=jurisdiction, net=net, rule=rule, depth=1, as_of=as_of,
    )
    return section(answer, jurisdiction, as_of)


def report_section(answer: Any) -> dict[str, Any] | None:
    """The section as the downloadable reports print it, from the run's own
    payload. None for a run recorded before it existed or outside the EU."""
    raw = answer.get("amlr") if isinstance(answer, Mapping) else None
    if not isinstance(raw, Mapping) or not raw.get("sentence"):
        return None
    groups = []
    for g in raw.get("groups") or []:
        title = f"{g['title']} (Article{'s' if ' and ' in g['article'] else ''} {g['article']})" if g.get("article") else g["title"]
        people = g.get("people") or []
        rows = [
            f"{p['name']}: {p['detail']}" + (" (possible)" if p.get("uncertain") else "") for p in people[:REPORT_MAX]
        ]
        more = (g.get("more") or 0) + max(0, len(people) - REPORT_MAX)
        if more:
            rows.append(f"and {more} more")
        groups.append({"title": title, "rows": rows, "note": g.get("note") or ""})
    return {"heading": raw["heading"], "sentence": raw["sentence"], "groups": groups, "note": raw.get("note") or ""}


CONTRACT_HEADING = "EU public contracts"


def contract_note(report: Mapping[str, Any]) -> str:
    """The Article 67 note of a run (``sector_exposure.eu_contract_note``), or ""."""
    note = (report.get("subject_profile") or {}).get("eu_contract_note")
    return str(note["text"]) if isinstance(note, Mapping) and note.get("text") else ""
