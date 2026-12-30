"""Which related parties a screen did not read, named in the reports.

Recommendation 6 of the Article 77 ticket (Stephen, 29 Dec 2026). A screen
reads a limited number of related parties, and a search can fail. The reports
said how many were left out ("12 of 37 related parties; 12 were not
screened"), so a firm keeping the report as a record could not say whom to
check by hand.

``DegradedSource`` still carries counts only: it reaches logs, counters, the
AI summary's packet and the page. This is a separate list, of BODS statement
ids and never names. Only the PDF, HTML and Markdown reports turn an id into a
name, and they read it from the statements of the same run, which already name
the party. A party whose statements a copy leaves out is counted instead.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

from .risk import DEGRADED_CHECK_LABELS, OPENCHECK_SOURCE_ID, degraded_source_name

if TYPE_CHECKING:  # pragma: no cover
    from .cross_check import NameScreen

HEADING = "Related parties not screened"


def for_event(screens: Mapping[str, NameScreen]) -> list[dict[str, Any]]:
    """The ``parties_not_screened`` list of the ``risk_signals`` event."""
    return [
        {"check": check, "source_id": source_id, "parties": parties}
        for check, screen in screens.items()
        for source_id, parties in sorted(screen.unread.items())
        if parties
    ]


def without(rows: Iterable[Mapping[str, Any]] | None, dropped: set[str]) -> list[dict[str, Any]]:
    """The list with a proprietary source's statements left out. A party only
    that source described keeps its place, with no statement to name it."""
    return [
        {**row, "parties": [
            {**p, "statement_ids": [i for i in p.get("statement_ids") or [] if i not in dropped]}
            for p in row.get("parties") or []
        ]}
        for row in rows or []
    ]


def report_section(report: Mapping[str, Any]) -> list[dict[str, str]]:
    """``{label, text}`` per group of parties the same screens did not read, so
    a party two screens missed is printed once. Those most screens missed come
    first, its parties in the order the screens ranked them. Empty for a report
    saved before the run kept the list: the limitation above it still gives
    the number."""
    rows = report.get("parties_not_screened") or []
    if not rows:
        return []
    from .latin_names import LatinNames, _filed

    bods = report.get("bods") or []
    show = LatinNames.for_run(bods).show
    names = {str(s.get("statementId")): show(_filed(s) or "") for s in bods if s.get("statementId")}

    #: Statement ids -> the party, and the screens that did not read it.
    missed: dict[tuple[str, ...], tuple[Mapping[str, Any], list[str]]] = {}
    unnamed: dict[str, int] = {}
    for row in rows:
        screen = _screen_label(row)
        for party in row.get("parties") or []:
            ids = tuple(sorted(party.get("statement_ids") or []))
            if not any(names.get(i) for i in ids):
                unnamed[screen] = unnamed.get(screen, 0) + 1
                continue
            missed.setdefault(ids, (party, []))[1].append(screen)

    groups: dict[tuple[str, ...], list[str]] = {}
    for ids, (party, screens) in missed.items():
        name = next(names[i] for i in party["statement_ids"] if names.get(i))
        groups.setdefault(tuple(screens), []).append(f"{name} (former)" if party.get("former") else name)
    shared = {s for screens in groups if len(screens) > 1 for s in screens}
    out = [
        {
            # "only", where the same screen also missed the parties above.
            "label": f"{', and '.join(screens)}{' only' if len(screens) == 1 and screens[0] in shared else ''} ({len(said)})",
            "text": "; ".join(said),
        }
        for screens, said in sorted(groups.items(), key=lambda g: -len(g[0]))
    ]
    out += [
        {"label": f"{screen} ({n})", "text": "not named, because their records are not in this copy"}
        for screen, n in unnamed.items()
    ]
    return out


def _screen_label(row: Mapping[str, Any]) -> str:
    check, source_id = str(row.get("check") or ""), str(row.get("source_id") or "")
    label = DEGRADED_CHECK_LABELS.get(check) or "Screening"
    # The other two screens read one source, which their label already names.
    if check == "cross_source_names" and source_id != OPENCHECK_SOURCE_ID:
        return f"{label} against {degraded_source_name({'source_id': source_id})}"
    return label
