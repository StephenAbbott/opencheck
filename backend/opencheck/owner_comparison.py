"""What each source says about a company's owners, side by side.

The "Show side by side what each source says about a company's owners" ticket,
option A, a column per source (Stephen, 23 Dec 2026). It is the ``comparison``
part of the ``ownership_answer`` payload: one row per owner, one cell per
source, each cell resting on that source's own BODS statement.

Rules, from the ticket and its designs:

* **Figures are never averaged, added or chosen between.** Two that differ are
  marked, and both records can be read. Shares and votes are never compared
  with each other: they are different measures.
* **A cell says why it has no figure.** "not named" is said only of a source
  that names other owners of the company; a source that names nobody is not a
  column but a line saying what it did say (``others``).
* **A copy is not agreement.** A source that republishes one already in the
  table (``sources.lineage``) and names no one else is a line, not a column.
* **A match on a name is said to be one** (``matched_by``). It needs the same
  comparable name: the looser tests ``ownership_answer`` uses to keep a note
  quiet would put two different funds on one row.

Context, never a signal, like the rest of ``ownership_answer``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from . import integrated_ownership as io
from . import ownership_answer as oa
from .bods.source_ids import source_id_of
from .names import display_name_key
from .same_owner import same_name
from .sources.lineage import ancestors
from .ui_dates import ui_date

#: Rows shown before "N more owners".
ROWS_MAX = oa.ROWS_MAX
#: Rows behind that control; the rest are counted.
MORE_MAX = 10
#: Two exact figures this close, in percentage points, are one figure rounded.
ROUNDING = 0.5

NOT_NAMED = "not named"
NOT_STATED = "not stated"
NO_FIGURE = "named, no figure"
HIGHER_UP = "named higher up the chain"
WHY_THEY_DIFFER = (
    "Figures can differ because of their dates, or because one source counts shares "
    "and the other votes. OpenCheck does not choose between them."
)

_URL = re.compile(r"https?://[^\s;]+")

#: What a source that names no owner said, by disclosure value.
_SAID = {
    "exempt": "exempt from naming owners",
    "none_exist": "records that there is none",
    "not_provided": "owners not provided",
    "none_filed": "names no owner",
    "restricted": "owners not public",
    "unreachable": "did not answer",
}


def _short(sid: str, label: str) -> str:
    words = oa._source_words(sid, label).removeprefix("the ")
    return words.split(" — ")[0].strip()


_PART_OF_A_STATE = re.compile(
    r"(?:free state|state|land|province|region|city|municipality|canton|emirate) of (.+)", re.I)


def _same_state(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Two bodies of one state (``owners.state_groups``). A region's name says
    it is not the country: the State of Niedersachsen is not Germany."""
    if not a["state_code"] or a["state_code"] != b["state_code"]:
        return False
    for row in (a, b):
        m = _PART_OF_A_STATE.match(str(row["name"]).strip())
        if m and display_name_key(m.group(1)) not in {
            display_name_key(str(row["state"])),
            display_name_key((oa._country(row["state_code"]) or "").removeprefix("the ")),
        }:
            return False
    return True


def _birth(run: oa._Run, party: str) -> str | None:
    """The birth year, where a statement of a person gives one."""
    for s in run.parties.get(party) or []:
        born = str((s.get("recordDetails") or {}).get("birthDate") or "")
        if born:
            return born[:4]
    return None


def _above(run: oa._Run, sid: str) -> set[str]:
    """The parties one source places above the subject, past its direct owners."""
    held: dict[str, set[str]] = {}
    for owned, owner, _, stmt in run.links:
        if (source_id_of(stmt) or io.source_key(stmt)[0]) == sid:
            held.setdefault(owned, set()).add(owner)
    seen: set[str] = set()
    frontier = [o for s in run.subjects for o in held.get(s, ())]
    while frontier:
        for owner in held.get(frontier.pop(), ()):
            if owner not in seen and owner not in run.subjects:
                seen.add(owner)
                frontier.append(owner)
    return seen


def _cites(stmt: Mapping[str, Any], sid: str) -> list[str]:
    """The documents a source says its figure comes from."""
    out: list[str] = []
    for note in stmt.get("annotations") or []:
        text = str(note.get("description") or "") if isinstance(note, Mapping) else ""
        if " cites: " in text:
            out += _URL.findall(text)
    url = str((stmt.get("source") or {}).get("url") or "")
    if sid == "wikidata" and url.startswith("http") and "wikidata.org" not in url:
        out.append(url)
    return list(dict.fromkeys(out))


def _said(sid: str, label: str, row: Mapping[str, Any]) -> str:
    """One source's claim in the answer's own words, read on its own."""
    told = "" if oa._is_official(sid) or row["shares"] else f", according to {oa._source_words(sid, label)}"
    route = f", through {oa._join(row['route'])}" if row["route"] else ""
    # Under the name the source gives: Niedersachsen's 11.8% is not Germany's.
    return oa._one({**row, "state": None}, row["country"], route, told)


def _cell(sid: str, label: str, row: Mapping[str, Any]) -> dict[str, Any]:
    bounds = row["shares"] or row["votes"]
    text = oa._text(bounds)
    since = sorted(s for s, _ in row["dates"] if s)
    records = sorted(d for _, d in row["dates"] if d)
    return {
        "source_id": sid,
        "named": True,
        "name": row["shown"],
        "sentence": _said(sid, label, row),
        "text": NO_FIGURE if text is None else text if row["shares"] else f"{text} of votes",
        "measure": "shares" if row["shares"] else "votes" if row["votes"] else None,
        "minimum": bounds[0] if bounds else None,
        "maximum": bounds[1] if bounds else None,
        "since": since[-1] if since else None,
        "record_date": records[-1] if records else None,
        "statement_ids": [str(s["statementId"]) for s in row["statements"] if s.get("statementId")],
        "cites": list(dict.fromkeys(u for s in row["statements"] for u in _cites(s, sid))),
    }


def _apart(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Two figures of one measure that cannot both be right."""
    if a["measure"] is None or a["measure"] != b["measure"]:
        return False
    a_hi = 100.0 if a["maximum"] is None else a["maximum"]
    b_hi = 100.0 if b["maximum"] is None else b["maximum"]
    return a["minimum"] - b_hi > ROUNDING or b["minimum"] - a_hi > ROUNDING


def _others(
    disclosure: Mapping[str, Any] | None, shown: set[str], copies: list[dict[str, str]]
) -> list[dict[str, str]]:
    """A line for each ownership source that is not a column."""
    out = list(copies)
    done = shown | {c["source_id"] for c in copies}
    for sid, src in sorted(((disclosure or {}).get("sources") or {}).items()):
        if sid in done or sid in oa._NOT_HOLDINGS:
            continue
        entries = [e for e in src.get("entries") or [] if e.get("covers") in oa._OWNERS]
        if any(e.get("value") == "declared" for e in entries):
            continue
        for e in entries:
            if e.get("value") in _SAID:
                out.append({"source_id": sid, "label": _short(sid, _name_of(sid)), "text": _SAID[e["value"]]})
                break
    return out


def _name_of(sid: str) -> str:
    from .bods.statements import SOURCE_NAMES

    return SOURCE_NAMES.get(sid) or sid


def _count(n: int, one: str, many: str) -> str:
    return one if n == 1 else f"{oa._number(n)} {many}"


def _summary(columns: list[dict[str, Any]], rows: list[dict[str, Any]]) -> str | None:
    """The one line a phone shows in place of the table."""
    if len(columns) < 2:
        return None
    lead = columns[0]["id"]
    differ = sum(r["differs"] for r in rows)
    if len(columns) > 2:
        head = f"{oa._cap(oa._number(len(columns) - 1))} other sources name owners."
        return head + (f" {oa._cap(_count(differ, 'one figure differs', 'figures differ'))}." if differ else "")
    other = columns[1]["id"]
    who = columns[1]["short"]
    named = [({c["source_id"] for c in r["cells"] if c["named"]}, r) for r in rows]
    only = sum(1 for by, _ in named if by == {other})
    if differ:
        return f"{who} differs on {_count(differ, 'one figure', 'figures')}"
    if not any(by == {lead, other} for by, _ in named):
        return f"{who} names {'a different owner' if only == 1 else 'different owners'}"
    if only:
        return f"{who} names {_count(only, 'one more owner', 'more owners')}"
    if any(by == {lead} for by, _ in named):
        return f"{who} names fewer owners"
    return f"{who} names the same {'owner' if len(rows) == 1 else 'owners'}"


def _difference(columns: list[dict[str, Any]], rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The sentence under the table, and the cells it sets side by side."""
    differ = [r for r in rows if r["differs"]]
    if differ:
        names = oa._join([r["label"] for r in differ])
        return {"text": f"The figures for {names} differ.",
                "cells": [[r["key"], c["source_id"]] for r in differ[:1] for c in r["cells"] if c["named"]]}
    if len(columns) == 2 and rows and all(sum(c["named"] for c in r["cells"]) == 1 for r in rows):
        first = [next(([r["key"], c["id"]] for r in rows for x in r["cells"]
                       if x["source_id"] == c["id"] and x["named"]), None) for c in columns]
        return {"text": "The two sources name different owners.", "cells": [c for c in first if c]}
    return None


def compare(
    run: oa._Run,
    sources: Mapping[str, dict[str, Any]],
    lead: Mapping[str, Any],
    lead_rows: list[dict[str, Any]],
    unnamed: list[dict[str, Any]],
    disclosure: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """The table. ``lead`` is the source that wrote the sentence: its column
    comes first and its rows keep the order of the bar."""
    everyone = [r for s in sources.values() for r in s["rows"].values()]
    birth = {r["party"]: _birth(run, r["party"]) for r in everyone if r["kind"] == "person"}
    for r in everyone:
        r["birth"] = birth.get(r["party"])

    def order(s: Mapping[str, Any]) -> tuple[Any, ...]:
        return (s["id"] != lead["id"], not oa._is_official(s["id"]),
                oa._THIRD_PARTY_ORDER.get(s["id"], 5), s["id"])

    ranked = sorted((s for s in sources.values() if s["rows"]), key=order)
    #: One group per owner: source id -> that source's row, and how it joined.
    groups: list[dict[str, Any]] = []

    def join(sid: str, row: dict[str, Any], make: bool) -> bool:
        for how in ("identifier", "state", "name"):
            for g in groups:
                if sid in g["by"]:
                    continue
                for other in g["by"].values():
                    if (
                        how == "identifier" and other["party"] == row["party"]
                        or how == "state" and _same_state(other, row)
                        or how == "name" and same_name(other, row)
                    ):
                        g["by"][sid] = row
                        if how != "identifier":
                            g["matched_by"] = how
                        return True
        if make:
            groups.append({"by": {sid: row}, "matched_by": None})
        return make

    copies: list[dict[str, str]] = []
    columns: list[dict[str, Any]] = []
    for s in ranked:
        sid = s["id"]
        chosen = lead_rows if sid == lead["id"] else oa._lead_rows(s)
        upstream = [c for c in columns if c["id"] in ancestors(sid)]
        if upstream:
            known = [r for c in upstream for r in sources[c["id"]]["rows"].values()]
            if all(any(r["party"] == k["party"] or same_name(r, k) for k in known) for r in chosen):
                copies.append({
                    "source_id": sid, "label": _short(sid, s["label"]),
                    "text": f"names {'the same owner' if len(chosen) == 1 else 'the same owners'}, and "
                            f"republishes {upstream[0]['short']} data"})
                continue
        for row in chosen:
            join(sid, row, True)
        columns.append({
            "id": sid, "label": s["label"], "short": _short(sid, s["label"]),
            "official": oa._is_official(sid), "dated": oa._dated(chosen, oa._is_official(sid)),
        })
    # A holder one source leaves out of its answer (a company its people hold
    # through) is still named by it.
    shown = [c["id"] for c in columns]
    for sid in shown:
        taken = {id(g["by"][sid]) for g in groups if sid in g["by"]}
        for row in sources[sid]["rows"].values():
            if id(row) not in taken:
                join(sid, row, False)

    above = {sid: _above(run, sid) for sid in shown}
    above_names = {sid: {display_name_key(run.name(p)) for p in ps} for sid, ps in above.items()}
    statements: dict[str, dict[str, Any]] = {}
    rows: list[dict[str, Any]] = []
    for g in groups:
        first = next(g["by"][sid] for sid in shown if sid in g["by"])
        cells: list[dict[str, Any]] = []
        for sid in shown:
            if sid in g["by"]:
                cells.append(_cell(sid, sources[sid]["label"], g["by"][sid]))
                continue
            higher = any(r["party"] in above[sid] or display_name_key(r["name"]) in above_names[sid]
                         for r in g["by"].values())
            cells.append({"source_id": sid, "named": False, "text": HIGHER_UP if higher else NOT_NAMED})
        named = [c for c in cells if c["named"]]
        rows.append({
            "key": first["party"], "party": first["party"], "kind": first["kind"],
            "label": first["shown"], "country": first["country"], "nominee": first["nominee"],
            "matched_by": g["matched_by"],
            # Kept in view whichever source names it, never behind "N more
            # owners" (U.S. Steel: Wikidata's 100% owner).
            "large": any((c["minimum"] or 0.0) >= oa.LEAD_MIN for c in named),
            "differs": any(_apart(a, b) for i, a in enumerate(named) for b in named[i + 1:]),
            "ids": sorted({str(s[k]) for r in g["by"].values() for s in run.parties.get(r["party"]) or []
                           for k in ("statementId", "recordId") if s.get(k)}),
            "cells": cells,
        })
    in_bar = {r["party"] for r in lead_rows[:ROWS_MAX]}
    top = [r for r in rows if r["key"] in in_bar]
    more = [r for r in rows if r["key"] not in in_bar]
    # A large owner, then a row whose figures differ, is never the one left out.
    more.sort(key=lambda r: (not r["large"], not r["differs"]))
    kept = top + more[:MORE_MAX]
    wanted = {i for r in kept for c in r["cells"] for i in c.get("statement_ids") or []}
    for r in everyone:
        for s in r["statements"]:
            if s.get("statementId") in wanted:
                statements[str(s["statementId"])] = s

    for u in unnamed:
        if u["source_id"] not in shown or not u["minimum"]:
            continue
        label = oa._unnamed_label(str(u.get("described_as") or "").strip())
        same = [r for r in kept if r["kind"] == "unnamed" and r["label"] == label]
        if same:
            row = same[0]
        else:
            row = {"key": f"unnamed:{label}", "party": None, "kind": "unnamed", "label": label,
                   "country": None, "nominee": None, "matched_by": None, "large": False, "differs": False, "ids": [],
                   "cells": [{"source_id": sid, "named": False, "text": NOT_STATED} for sid in shown]}
            kept.append(row)
        for c in row["cells"]:
            if c["source_id"] == u["source_id"]:
                c.update(text=u["text"], minimum=u["minimum"], maximum=u["maximum"])

    return {
        "columns": columns,
        "rows": kept,
        "more_rows": max(0, len(more) - MORE_MAX),
        "others": _others(disclosure, set(shown), copies),
        "summary": _summary(columns, rows),
        "difference": _difference(columns, rows),
        "why": WHY_THEY_DIFFER if any(r["differs"] for r in rows) else None,
        "statements": statements,
    }


def without_statements(comparison: Any) -> dict[str, Any] | None:
    """The table for an MCP answer: each cell keeps its ``statement_ids``,
    and ``opencheck_export_bods`` holds the statements themselves."""
    if not isinstance(comparison, Mapping):
        return None
    return {k: v for k, v in comparison.items() if k != "statements"}


REPORT_HEADING = "The owners each source names, side by side"
#: The records behind the figures, one row per source that names the owner.
REPORT_RECORD_COLUMNS = ("Source", "What it says", "Held since", "Statement dated")
REPORT_TABLE_CAPTION = "One row per owner, one column per source that names one."
REPORT_RECORDS_CAPTION = "The record behind each figure, as the source gives it."
#: Beside a figure that disagrees with another source's. Not an asterisk,
#: which Markdown reads as a list or as emphasis.
DIFFERS = " †"
_NO_DATE = "Not given"


def report_section(comparison: Any) -> dict[str, Any] | None:
    """The table as the downloadable reports print it, with the record behind
    each figure: on the page a press opens one, on paper nothing opens.

    Read from the run's own payload. None where fewer than two sources name
    owners, as on the page, and for a report saved before the table existed."""
    if not isinstance(comparison, Mapping) or len(comparison.get("columns") or []) < 2:
        return None
    columns = comparison["columns"]
    short = {c["id"]: c["short"] for c in columns}
    statements = comparison.get("statements") or {}
    rows: list[tuple[str, ...]] = []
    records: list[dict[str, Any]] = []
    for row in comparison.get("rows") or []:
        about = [t for t in ((oa._country(row.get("country")) or "").removeprefix("the "), row.get("nominee")) if t]
        by_source = {c["source_id"]: c for c in row["cells"]}
        cells = []
        for c in columns:
            cell = by_source.get(c["id"]) or {}
            differs = row.get("differs") and cell.get("named") and cell.get("measure")
            cells.append(f"{cell.get('text') or NOT_NAMED}{DIFFERS if differs else ''}")
            if cell.get("named"):
                urls = (((statements.get(i) or {}).get("source") or {}).get("url") for i in cell.get("statement_ids") or [])
                records.append({
                    "source": short[c["id"]],
                    "url": next((u for u in urls if str(u or "").startswith("https://")), None),
                    "says": str(cell.get("sentence") or ""),
                    "since": ui_date(cell.get("since")) or _NO_DATE,
                    "dated": ui_date(cell.get("record_date")) or _NO_DATE,
                })
        rows.append((f"{row['label']} ({'; '.join(about)})" if about else str(row["label"]), *cells))
    notes: list[str] = []
    more = int(comparison.get("more_rows") or 0)
    if more:
        notes.append(f"{more} smaller {'owner is' if more == 1 else 'owners are'} not listed here.")
    difference = comparison.get("difference") or {}
    if difference.get("text"):
        marked = any(r.get("differs") for r in comparison["rows"])
        notes.append(" ".join(t for t in (
            f"{DIFFERS.strip()} {difference['text']}" if marked else difference["text"], comparison.get("why"),
        ) if t))
    for how, words in (
        ("name", "Matched by name, because the records share no identifier"),
        ("state", "Matched as bodies of one state"),
    ):
        matched = [r["label"] for r in comparison["rows"] if r.get("matched_by") == how]
        if matched:
            notes.append(f"{words}: {'; '.join(matched)}.")
    if comparison.get("others"):
        notes.append("Other sources: " + "; ".join(f"{o['label']}: {o['text']}" for o in comparison["others"]) + ".")
    return {
        "columns": ("Owner", *(f"{c['short']} ({c['dated']})" if c.get("dated") else c["short"] for c in columns)),
        "rows": rows,
        "notes": notes,
        "records": records,
    }
