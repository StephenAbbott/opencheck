"""Integrated ownership along the ownership path (Phase 339).

For every party above the subject — person or entity — how much of the
subject it holds, directly and through the companies it holds: T-Rank's
*integrated ownership* (docs.trank.no/white_papers, "Integrated ownership"),
multiply along a path, add across paths, give a company's own shares back to
its other holders. The arithmetic is ``ownership_math.integrated_ownership``,
the one Phase 338's state figure uses; this module decides which BODS
relationships feed it.

**A context figure, never a signal.** Nothing here is read by the risk engine,
the verdict or ``/signalstats`` (``tests/test_integrated_ownership_phase339.py``
pins that no such module imports it), and there is no threshold: a 26% holder
and a 2% holder are stated the same way. Stephen's decisions on the ticket
(15 Oct 2026):

* **Shareholding interests only.** A ``votingRights`` path is not a share of
  the company; a party reached only that way is listed as "voting rights, not
  shares, on this path" with no figure. Roles (directors, officers, senior
  managing officials) and ``otherInfluenceOrControl`` are not ownership and
  are not read at all.
* **Per source, never across sources.** Each source's relationships are
  computed on their own; when two sources reach one party, both figures are
  listed with their source. A figure is never the sum of two publishers.
* **GLEIF and MEIP are not ownership.** GLEIF Level 2 is accounting
  consolidation, MEIP group membership: neither publishes a share, and their
  edges are left out (``EXCLUDED_SOURCES``).
* **An ended holding has no figure.** A party whose every path has ended is
  listed as "formerly", with no figure.
* **One holding filed twice counts once.** A person a source names twice for
  one company, as beneficial owner and as founder or shareholder, is one
  holder (``same_holder_canon``), and an *indirect* stake beside the chain it
  is held through is not added to that chain (``resolve_indirect``). A
  relationship that only sums up the filings it lists is not read beside
  them (``bods.components``).
* **A direct and an indirect share in one filing are a range**, from the
  larger to the two added: the filing does not say whether they overlap
  (``ownership_math.filed_edges``).
* **No stand-ins.** An unstated share adds nothing to the lower bound and
  leaves the upper bound open ("at least X%"), as in Phase 338.

``frontend/src/lib/integratedOwnership.ts`` is the mirror. Both run the case
table ``frontend/src/lib/integratedOwnershipCases.json``, and
``tests/test_frontend_parity.py`` compares the excluded-source lists.

Pure: statements in, a JSON payload out. ``as_of`` decides which holdings have
ended; the lookup freezes it into the ``integrated_ownership`` event so a saved
report replays the figures that were true on the day it ran.
"""

from __future__ import annotations

from . import instance as _instance

import unicodedata
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from .latin_names import LatinNames
from .bods.components import without_summaries
from .bods.lifecycle import interest_ended, record_closed
from .ui_dates import ui_date
from .bods.refs import resolver
from .bods.undated import is_undated
from .ownership_math import REASON_WORDS, Edge, figure_text, share_bounds
from .ownership_math import integrated_ownership as _integrated
from .ownership_math import Reading, filed_edges, filed_share, resolve_indirect

METHOD = "integrated_ownership"

#: What the reader is told the figure is, on the page, in the PDF / Markdown
#: report, in the MCP block and in the BODS annotation. Plain words; the
#: method is credited to T-Rank where it is described.
METHOD_DESCRIPTION = (
    "How much of the company each party holds, directly and through the "
    "companies it holds: shares are multiplied along each path and added "
    "across paths, and a company's own shares are given back to its other "
    "holders. Where one filing states a direct and an indirect share without "
    "saying whether they overlap, the figure is a range, from the larger to "
    "the two added. Each source is computed on its own; figures from two sources "
    "are listed side by side, never added. Shareholdings only — voting "
    "rights, roles and control are not shares. For a person it is arithmetic "
    "on what was filed, not a determination of beneficial ownership. Context, "
    "not a finding."
)
METHOD_CREDIT = (
    "Method: integrated ownership as published by T-Rank "
    "(https://docs.trank.no/white_papers)."
)
METHOD_URL = "https://docs.trank.no/white_papers"

#: Sources whose relationships are not ownership. ``gleif`` / ``bods_gleif``:
#: GLEIF Level 2 is accounting consolidation; ``meip``: OECD-UNSD group
#: membership. Matched on ``source.opencheckSourceId`` and, for statements
#: stamped before Phase 267, on the description.
EXCLUDED_SOURCES: frozenset[str] = frozenset({"gleif", "bods_gleif", "meip"})
EXCLUDED_DESCRIPTIONS: frozenset[str] = frozenset({
    "GLEIF",
    "GLEIF — Global LEI Foundation (BODS bulk dataset)",
    "OECD-UNSD Multinational Enterprise Information Platform (MEIP)",
    "OECD-UNSD Multinational Enterprise Information Platform (MEIP), 'Group Register' sheet.",
})

SHAREHOLDING = "shareholding"
VOTING_RIGHTS = "votingRights"

#: Under the table, the report and the annotation when any figure rests on a
#: holding no source dates (the undated-relationships ticket, 11 Nov 2026).
UNDATED_NOTE = (
    "Includes holdings the sources do not date: they are read as current, and "
    "may have ended."
)

#: After an undated figure in a table, pointing the reader to the note
#: beneath it, which then opens with the same mark (``undated_note_line``).
UNDATED_MARK = "*"

STATUS_CURRENT = "current"
STATUS_VOTING = "voting_rights_only"
STATUS_FORMERLY = "formerly"

STATUS_WORDS = {
    STATUS_VOTING: "Voting rights, not shares, on this path",
    STATUS_FORMERLY: "Formerly — every path to the company has ended",
}

_SUBJECT = "\x00subject"


def _rd(stmt: Mapping[str, Any]) -> Mapping[str, Any]:
    rd = stmt.get("recordDetails")
    return rd if isinstance(rd, Mapping) else {}


def source_key(stmt: Mapping[str, Any]) -> tuple[str, str]:
    """(key, label) of a statement's source: ``opencheckSourceId`` when
    stamped, else the description; the label is the description."""
    src = stmt.get("source")
    src = src if isinstance(src, Mapping) else {}
    desc = str(src.get("description") or "").strip()
    sid = str(src.get("opencheckSourceId") or "").strip()
    return (sid or desc), (desc or sid)


def _excluded(stmt: Mapping[str, Any]) -> bool:
    src = stmt.get("source")
    src = src if isinstance(src, Mapping) else {}
    sid = str(src.get("opencheckSourceId") or "").strip()
    desc = str(src.get("description") or "").strip()
    return sid in EXCLUDED_SOURCES or desc in EXCLUDED_DESCRIPTIONS


def party_name(stmt: Mapping[str, Any] | None) -> str:
    """The display name of an entity or person statement."""
    if not stmt:
        return ""
    rd = _rd(stmt)
    name = rd.get("name")
    if isinstance(name, str) and name.strip():
        return name.strip()
    for n in rd.get("names") or []:
        if isinstance(n, Mapping):
            full = str(n.get("fullName") or "").strip()
            if full:
                return full
    return ""


def canonical_names(
    statements: Iterable[Mapping[str, Any]], canon: Callable[[str], str]
) -> dict[str, str]:
    """Canonical node id → the one name it is shown under.

    A party several sources describe takes an official register's name, else
    the first name met. Bank Mellat's 50–75% is credited to Companies House,
    so the row reads as Companies House filed it, whatever order the sources
    answered in."""
    first: dict[str, str] = {}
    official: dict[str, str] = {}
    for s in statements:
        sid = s.get("statementId")
        if s.get("recordType") not in ("entity", "person") or not isinstance(sid, str):
            continue
        name = party_name(s)
        if not name:
            continue
        node = canon(sid)
        first.setdefault(node, name)
        src = s.get("source")
        if isinstance(src, Mapping) and "officialRegister" in (src.get("type") or ()):
            official.setdefault(node, name)
    return {**first, **official}


def _is_indirect(interest: Mapping[str, Any]) -> bool:
    return interest.get("directOrIndirect") == "indirect"


def share_readings(interests: Iterable[Mapping[str, Any]]) -> list[Reading]:
    """Each interest's share and side, for ``ownership_math.filed_share``."""
    return [
        (share_bounds(i.get("share") if isinstance(i.get("share"), dict) else None),
         _is_indirect(i))
        for i in interests
    ]


def share_edges(
    stmt: Mapping[str, Any], owner: str, owned: str, as_of: str
) -> list[Edge]:
    """A relationship's current shareholding: what the source calls indirect,
    and everything else."""
    closed = record_closed(dict(stmt))
    return filed_edges(owner, owned, share_readings(
        i for i in _rd(stmt).get("interests") or []
        if isinstance(i, Mapping) and i.get("type") == SHAREHOLDING
        and not interest_ended(dict(i), closed, as_of)
    ))


def _name_key(stmt: Mapping[str, Any]) -> str:
    name = unicodedata.normalize("NFKC", party_name(stmt)).lower()
    return " ".join(name.replace("\u2019", "'").replace("\u02bc", "'").split())


def records_conflict(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Do two party statements say they are different parties: birth dates
    that disagree, or two identifiers under one scheme?"""
    x, y = (str(_rd(s).get("birthDate") or "").strip() for s in (a, b))
    if x and y and not (x.startswith(y) or y.startswith(x)):
        return True

    def ids(s: Mapping[str, Any]) -> dict[str, set[str]]:
        found: dict[str, set[str]] = {}
        for i in _rd(s).get("identifiers") or []:
            if isinstance(i, Mapping) and i.get("scheme") and i.get("id"):
                found.setdefault(str(i["scheme"]), set()).add(str(i["id"]))
        return found

    p, q = ids(a), ids(b)
    return any(not (p[k] & q[k]) for k in p.keys() & q.keys())


def same_holder_canon(
    statements: list[dict[str, Any]],
    as_of: str,
    canon: Mapping[str, str] | Callable[[str], str] | None = None,
) -> dict[str, str]:
    """statementId → canonical id for a person one source files twice as a
    holder of one company: once as a beneficial owner, once as the founder,
    partner or shareholder. Only those entries are returned.

    Ukraine's ЄДР files nearly every small company this way, with no birth
    date and no identifier on either record, so they never merge on those.
    The name must be the same, nothing on the two records may disagree
    (``records_conflict``), and they must be *different roles*: two founders of one
    name may be a father and a son, so one record in one role is paired with
    at most one in the other, the closest share first. Never across sources
    and never across companies."""
    table = canon if callable(canon) else dict(canon or {})

    def c(x: str) -> str:
        return table(x) if callable(table) else table.get(x, x)

    resolve = resolver(statements)
    people: dict[str, dict[str, Any]] = {}
    for s in statements:
        if s.get("recordType") == "person" and isinstance(s.get("statementId"), str):
            if _rd(s).get("personType") not in ("anonymousPerson", "unknownPerson"):
                people.setdefault(c(s["statementId"]), s)

    # (source, company, name) → role → person → (stated low end, direct?)
    groups: dict[tuple[str, str, str], tuple[dict[str, Any], dict[str, Any]]] = {}
    for s in statements:
        if s.get("recordType") != "relationship" or _excluded(s):
            continue
        rd = _rd(s)
        owned, owner = resolve(rd.get("subject")), resolve(rd.get("interestedParty"))
        if not owned or not owner or c(owner) not in people:
            continue
        closed = record_closed(dict(s))
        current = [
            i for i in rd.get("interests") or []
            if isinstance(i, Mapping) and i.get("type") in (SHAREHOLDING, VOTING_RIGHTS)
            and not interest_ended(dict(i), closed, as_of)
        ]
        name = _name_key(people[c(owner)])
        if not current or not name:
            continue
        declared = any(i.get("beneficialOwnershipOrControl") is True for i in current)
        bounds = [
            share_bounds(i.get("share") if isinstance(i.get("share"), dict) else None)
            for i in current
        ]
        low = max((b[0] for b in bounds if b), default=-1.0)
        direct = not all(_is_indirect(i) for i in current)
        roles = groups.setdefault((source_key(s)[0], c(owned), name), ({}, {}))
        side = roles[0 if declared else 1]
        was = side.get(c(owner), (-1.0, False))
        side[c(owner)] = (max(was[0], low), was[1] or direct)

    root: dict[str, str] = {}

    def find(x: str) -> str:
        while root.get(x, x) != x:
            x = root[x]
        return x

    for group in sorted(groups):
        declared_by, held_by = groups[group]
        # Someone on both sides already is one holder, and is not paired again.
        both = declared_by.keys() & held_by.keys()
        candidates = sorted(
            (round(abs(declared_by[b][0] - held_by[h][0]), 2), not declared_by[b][1], b, h)
            for b in declared_by.keys() - both for h in held_by.keys() - both
            if not records_conflict(people[b], people[h])
        )
        used: set[str] = set()
        for _, _, b, h in candidates:
            if b in used or h in used:
                continue
            used |= {b, h}
            x, y = find(b), find(h)
            if x != y:
                root[max(x, y)] = min(x, y)
    if not root:
        return {}
    merged = {}
    for s in statements:
        sid = s.get("statementId")
        if s.get("recordType") == "person" and isinstance(sid, str) and find(c(sid)) != c(sid):
            merged[sid] = find(c(sid))
    merged.update({node: find(node) for node in root})
    return merged


def holder_canon(
    statements: list[dict[str, Any]], canon: Mapping[str, str], as_of: str
) -> dict[str, str]:
    """``canon`` with a holder one source files twice for one company folded
    into one (``same_holder_canon``)."""
    same = same_holder_canon(statements, as_of, canon)
    out = {k: same.get(v, v) for k, v in canon.items()}
    return {**same, **out}


def _edge_kind(
    stmt: Mapping[str, Any], as_of: str
) -> tuple[str, tuple[float, float | None] | None] | None:
    """What one relationship contributes: ("share", bounds) for a current
    shareholding (bounds None when no share is stated), ("voting", None) for
    current voting rights with no current shareholding, ("ended", None) when
    it held shares or votes that have all ended, else None (roles, control).

    An interest that states no share beside one that does is the same
    holding read twice (a register's beneficial-owner entry repeating its
    shareholding): the stated reading is used, never left open-ended."""
    closed = record_closed(dict(stmt))
    kinds = []
    for i in _rd(stmt).get("interests") or []:
        if isinstance(i, Mapping) and i.get("type") in (SHAREHOLDING, VOTING_RIGHTS):
            kinds.append(i)
    if not kinds:
        return None
    current_share = [
        i for i in kinds
        if i.get("type") == SHAREHOLDING and not interest_ended(dict(i), closed, as_of)
    ]
    if current_share:
        return "share", filed_share(share_readings(current_share))
    if any(
        i.get("type") == VOTING_RIGHTS and not interest_ended(dict(i), closed, as_of)
        for i in kinds
    ):
        return "voting", None
    return "ended", None


def current_share(stmt: Mapping[str, Any], as_of: str) -> dict[str, Any] | None:
    """A relationship's current shareholding as ``{minimum, maximum, text}``
    in percent ("77.6%", "25–50%"), every value None when it states no size;
    None when it is not a current shareholding."""
    kind = _edge_kind(stmt, as_of)
    if kind is None or kind[0] != "share":
        return None
    if kind[1] is None:
        return {"minimum": None, "maximum": None, "text": None}
    lo, hi = (None if v is None else round(v * 100, 6) for v in kind[1])
    return {"minimum": lo, "maximum": hi, "text": figure_text({"minimum": lo, "maximum": hi})}


def _upstream(edges: Iterable[tuple[str, str]], target: str) -> set[str]:
    owners: dict[str, set[str]] = {}
    for a, b in edges:
        owners.setdefault(b, set()).add(a)
    seen: set[str] = set()
    stack = [target]
    while stack:
        n = stack.pop()
        for a in owners.get(n, ()):
            if a not in seen:
                seen.add(a)
                stack.append(a)
    seen.discard(target)
    return seen


def _downstream(edges: Iterable[tuple[str, str]], source: str) -> set[str]:
    """Every node ``source`` holds, directly or through others (excl. itself)."""
    owned: dict[str, set[str]] = {}
    for a, b in edges:
        owned.setdefault(a, set()).add(b)
    seen: set[str] = set()
    stack = [source]
    while stack:
        n = stack.pop()
        for b in owned.get(n, ()):
            if b not in seen:
                seen.add(b)
                stack.append(b)
    seen.discard(source)
    return seen


def figure_words(fig: Mapping[str, Any]) -> str:
    """A figure in words: "67%", "at least 24%", or why there is none."""
    text = figure_text(dict(fig))
    if text:
        return text
    reason = fig.get("reason")
    if reason and reason in REASON_WORDS:
        return f"No figure — {REASON_WORDS[reason]}"
    return "No figure"


_RANK = {STATUS_CURRENT: 0, STATUS_VOTING: 1, STATUS_FORMERLY: 2}


def figure_order(f: Mapping[str, Any]) -> tuple[Any, ...]:
    return (-(f.get("minimum") or 0.0), f["source"], f["source_id"])


def holder_order(h: Mapping[str, Any]) -> tuple[Any, ...]:
    return (
        _RANK[h["status"]],
        -max((f.get("minimum") or 0.0) for f in h["figures"]) if h["figures"] else 0.0,
        h["name"].casefold(),
        h["party"],
    )


def party_ids(holder: Mapping[str, Any]) -> list[str]:
    """Every record behind a row: its party, then ``other_records``."""
    return [str(holder.get("party")), *(holder.get("other_records") or [])]


def compute(
    statements: list[dict[str, Any]],
    subject_ids: Iterable[str],
    as_of: str,
    canon: Mapping[str, str] | Callable[[str], str] | None = None,
) -> dict[str, Any]:
    """The ``integrated_ownership`` payload.

    ``subject_ids``: the statementIds of the subject's entity statements (one
    per source before reconciliation); they are treated as one company.
    ``canon``: statementId → canonical node id (FullCheck's reconcile remap),
    so one party named by two sources is one row; ids absent from it are
    their own node.
    """
    if callable(canon):
        canon_fn = canon
    else:
        table = dict(canon or {})

        def canon_fn(x: str) -> str:
            return table.get(x, x)

    # One holder a source files in two roles is one row (never in ``canon``
    # already: it is read off the holdings themselves).
    same = same_holder_canon(statements, as_of, canon_fn)

    def party(x: str) -> str:
        return same.get(canon_fn(x), canon_fn(x))

    resolve = resolver(statements)
    subjects = {party(s) for s in subject_ids if s}
    by_canon: dict[str, dict[str, Any]] = {}
    for s in statements:
        if s.get("recordType") in ("entity", "person") and isinstance(s.get("statementId"), str):
            cid = party(s["statementId"])
            prev = by_canon.get(cid)
            if prev is None or (not party_name(prev) and party_name(s)):
                by_canon[cid] = s

    def node(raw: Any) -> str:
        sid = resolve(raw)
        if not sid:
            return ""
        c = party(sid)
        return _SUBJECT if c in subjects else c

    # source key → its edges
    share: dict[str, list[Edge]] = {}
    voting: dict[str, list[tuple[str, str]]] = {}
    ended: dict[str, list[tuple[str, str]]] = {}
    labels: dict[str, str] = {}
    undated: dict[str, set[tuple[str, str]]] = {}
    for s in without_summaries(statements):
        if s.get("recordType") != "relationship" or _excluded(s):
            continue
        rd = _rd(s)
        owned, owner = node(rd.get("subject")), node(rd.get("interestedParty"))
        if not owned or not owner:
            continue
        kind = _edge_kind(s, as_of)
        if kind is None:
            continue
        key, label = source_key(s)
        labels.setdefault(key, label)
        if kind[0] == "share":
            share.setdefault(key, []).extend(share_edges(s, owner, owned, as_of))
            if is_undated(s):
                undated.setdefault(key, set()).add((owner, owned))
        elif kind[0] == "voting":
            voting.setdefault(key, []).append((owner, owned))
        else:
            ended.setdefault(key, []).append((owner, owned))

    names = canonical_names(statements, party)
    holders: dict[str, dict[str, Any]] = {}

    def holder(pid: str) -> dict[str, Any]:
        h = holders.get(pid)
        if h is None:
            stmt = by_canon.get(pid)
            h = {
                "party": pid,
                "name": names.get(pid) or pid,
                "kind": "person" if (stmt or {}).get("recordType") == "person" else "entity",
                "figures": [],
                "_voting": [],
                "_ended": [],
            }
            holders[pid] = h
        return h

    for key in sorted(set(share) | set(voting) | set(ended)):
        sedges, _ = resolve_indirect(share.get(key, []))
        spairs = [(e.owner, e.owned) for e in sedges]
        with_shares = _upstream(spairs, _SUBJECT)
        with_votes = _upstream(spairs + voting.get(key, []), _SUBJECT)
        with_ended = _upstream(spairs + voting.get(key, []) + ended.get(key, []), _SUBJECT)
        # A company a holder can reach only *through the subject* is the
        # subject's own subsidiary: the holder is credited its share of the
        # company's own shares that subsidiary holds (the give-back), not
        # holding through it. Reachability without leaving the subject tells
        # the two apart even in a cycle (T-Rank 3.4: B holds C directly).
        around_subject = [(a, b) for a, b in spairs if a != _SUBJECT]
        reaches_subject = with_shares | {_SUBJECT}
        for pid in sorted(with_shares):
            r = _integrated(sedges, {pid}, _SUBJECT)
            fig = {"source_id": key, "source": labels[key], **r.as_dict()}
            fig.pop("method", None)
            if "via" in fig:
                fig["via"] = [v for v in fig["via"] if v != _SUBJECT]
            fig["direct"] = any(e.owner == pid and e.owned == _SUBJECT for e in sedges)
            fig["via_names"] = [
                names.get(v) or v for v in fig.get("via", [])
            ]
            own_reach = _downstream(around_subject, pid)
            treasury = [v for v in fig.get("via", []) if v not in own_reach]
            if treasury:
                fig["treasury_names"] = [names.get(v) or v for v in treasury]
            on_path = _downstream(spairs, pid) | {pid}
            if any(
                a in on_path and b in reaches_subject for a, b in undated.get(key, ())
            ):
                fig["undated"] = True
            fig["text"] = figure_words(fig)
            holder(pid)["figures"].append(fig)
        for pid in sorted(with_votes - with_shares):
            holder(pid)["_voting"].append(key)
        for pid in sorted(with_ended - with_votes):
            holder(pid)["_ended"].append(key)

    # The other records of a holder filed twice, for a reader that looks a
    # party up by its own id (the FullCheck tree rows).
    others: dict[str, set[str]] = {}
    for dropped, kept in same.items():
        others.setdefault(kept, set()).add(dropped)
    out: list[dict[str, Any]] = []
    for h in holders.values():
        if h["party"] in others:
            h["other_records"] = sorted(others[h["party"]])
        if h["figures"]:
            h["status"] = STATUS_CURRENT
            h["figures"].sort(key=figure_order)
            h["sources"] = [f["source"] for f in h["figures"]]
        elif h["_voting"]:
            h["status"] = STATUS_VOTING
            h["sources"] = sorted({labels[k] for k in h["_voting"]})
        else:
            h["status"] = STATUS_FORMERLY
            h["sources"] = sorted({labels[k] for k in h["_ended"]})
        if h["status"] != STATUS_CURRENT:
            h["note"] = STATUS_WORDS[h["status"]]
        del h["_voting"], h["_ended"]
        out.append(h)

    out.sort(key=holder_order)
    payload: dict[str, Any] = {
        "method": METHOD,
        "as_of": as_of,
        "description": METHOD_DESCRIPTION,
        "credit": METHOD_CREDIT,
        "holders": out,
    }
    if any(f.get("undated") for h in out for f in h["figures"]):
        payload["undated_note"] = UNDATED_NOTE
    return payload


# ----------------------------------------------------------------------
# The lookup event and the frozen copy (exports, MCP)
# ----------------------------------------------------------------------
def lookup_canon(bods: list[dict[str, Any]]) -> dict[str, str]:
    """statementId → canonical id for a lookup's bundle: entity statements
    that share a strong identifier are one node (``consistency.referent_groups``
    — the rule FullCheck's reconcile merges on). People are not merged here:
    FullCheck merges them on name and date of birth together, and a person
    one source files twice for one company is ``same_holder_canon``'s."""
    from .consistency import referent_groups

    out: dict[str, str] = {}
    for group in referent_groups(bods):
        ids = sorted(s["statementId"] for s in group if isinstance(s.get("statementId"), str))
        for i in ids:
            out[i] = ids[0]
    return out


def listed(
    bods: list[dict[str, Any]], subject_ids: list[str], as_of: str
) -> dict[str, Any]:
    """The payload a reader is shown: ``compute``, with two sources' rows for
    one owner on one row (``same_owner``)."""
    from .same_owner import group_same_owner

    canon = lookup_canon(bods)
    payload = group_same_owner(compute(bods, subject_ids, as_of, canon), bods, canon)
    payload["subject_ids"] = subject_ids
    return payload


def for_lookup(subject_ref: str, bods: list[dict[str, Any]], as_of: str) -> dict[str, Any]:
    """The ``integrated_ownership`` event payload for a lookup run."""
    from .subject_profile import subject_statements

    ids = [s["statementId"] for s in subject_statements(subject_ref, bods)
           if isinstance(s.get("statementId"), str)]
    return listed(bods, ids, as_of)


def with_figures(payload: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    """The holders that carry at least one figure or a status note."""
    if not payload:
        return []
    return [h for h in payload.get("holders") or [] if isinstance(h, dict)]


def _as_filed(name: str) -> str:
    return name


def route_words(fig: Mapping[str, Any], read: Callable[[str], str] = _as_filed) -> str:
    """The route in words: directly, through A and B, or both — then the
    company's own shares given back to the holder. (A figure resting on an
    undated holding carries ``undated``; the payload's ``undated_note`` says
    so once, under the table.)

    A company the subject itself holds is not a route to the subject: a
    holder "reached" through one is being credited its share of the
    company's own shares that subsidiary holds (the give-back, T-Rank 3.4).
    Rosneft's FullCheck read "at least 21.9% through RN-NeftKapitalInvest
    LLC" for BP until the undated-relationships ticket said so plainly.
    """
    treasury = [n for n in fig.get("treasury_names") or [] if n]
    names = [n for n in fig.get("via_names") or [] if n and n not in treasury]
    if names:
        through = f"through {', '.join(map(read, names))}"
        route = f"directly and {through}" if fig.get("direct") else through
    else:
        route = "directly" if fig.get("direct") else ""
    if treasury:
        given = f"with its share of the company's own shares held by {', '.join(map(read, treasury))}"
        route = f"{route}, {given}" if route else given
    return route


def holder_line(h: Mapping[str, Any], read: Callable[[str], str] = _as_filed) -> str:
    """One holder in words, for the annotation and the MCP summary:
    "Ministry of Finance — 67% (OpenSanctions); 50.1% (Wikidata)"."""
    if h.get("status") != STATUS_CURRENT:
        return f"{read(str(h.get('name')))} — {h.get('note')} ({'; '.join(h.get('sources') or [])})"
    parts = []
    for f in h.get("figures") or []:
        route = route_words(f, read)
        route = f", {route}" if route else ""
        parts.append(f"{f.get('text')} ({f.get('source')}{route})")
    return f"{read(str(h.get('name')))} — {'; '.join(parts)}"


def _published_by_opencheck(statement: Mapping[str, Any]) -> bool:
    # This instance's own statements, whatever it is called (instance.py).
    return _instance.published_here(statement)


def annotation_target(
    bods: list[dict[str, Any]], subject_ids: Iterable[str]
) -> int | None:
    """Index of the statement the integrated-ownership note goes on, or None.

    OpenCheck's own GLEIF entity statement for the subject (stamped
    ``opencheckSourceId: "gleif"`` and published by OpenCheck). Without one —
    a register-anchored run has no GLEIF anchor — the first subject entity
    statement OpenCheck published. Never another publisher's statement: the
    stored Open Ownership bundles are carried verbatim (Phase 317), and their
    GLEIF statements are described "GLEIF", so the stamped id is read, not the
    description.
    """
    ids = set(subject_ids)
    own = [
        i for i, s in enumerate(bods)
        if s.get("statementId") in ids
        and s.get("recordType") == "entity"
        and _published_by_opencheck(s)
    ]
    if not own:
        return None
    return next(
        (i for i in own if (bods[i].get("source") or {}).get("opencheckSourceId") == "gleif"),
        own[0],
    )


def apply_to_bods(
    bods: list[dict[str, Any]], payload: Mapping[str, Any] | None
) -> list[dict[str, Any]]:
    """*bods* with one ``commenting`` annotation on the subject's statement
    (``annotation_target``: OpenCheck's own GLEIF statement) stating each holder's figure, the method and its credit. Copied,
    never mutated (the statements are also a saved report's event payloads).
    Nothing is added when no holder is listed."""
    import copy

    holders = with_figures(payload)
    ids = set((payload or {}).get("subject_ids") or [])
    if not holders or not ids:
        return bods
    idx = annotation_target(bods, ids)
    if idx is None:
        return bods
    stmt = copy.deepcopy(bods[idx])
    read = LatinNames.for_run(bods).show
    lines = "; ".join(holder_line(h, read) for h in holders)
    undated_note = (payload or {}).get("undated_note")
    ann: dict[str, Any] = {
        "statementPointerTarget": "/recordDetails",
        "motivation": "commenting",
        "description": (
            f"Integrated ownership, added by OpenCheck: {lines}. "
            + (f"{undated_note} " if undated_note else "")
            + f"{METHOD_DESCRIPTION} {METHOD_CREDIT}"
        ),
        "url": METHOD_URL,
        "createdBy": _instance.party(),
    }
    if (payload or {}).get("as_of"):
        ann["creationDate"] = payload["as_of"]  # type: ignore[index]
    stmt["annotations"] = [*(stmt.get("annotations") or []), ann]
    out = list(bods)
    out[idx] = stmt
    return out


# ----------------------------------------------------------------------
# The report table (PDF / HTML / Markdown) — read from the frozen payload
# ----------------------------------------------------------------------
REPORT_HEADING = "Integrated ownership"
REPORT_COLUMNS = ("Holder", "Integrated ownership", "Source", "Route")
#: Rows printed in a report; the rest are counted beneath the table.
REPORT_LIMIT = 40


def report_rows(
    payload: Mapping[str, Any] | None, read: Callable[[str], str] = _as_filed
) -> list[tuple[str, str, str, str]]:
    """One row per figure (a holder reached by two sources has two rows), and
    one row for a holder listed with a note. Never re-computed: a saved
    report prints what was frozen with the run."""
    rows: list[tuple[str, str, str, str]] = []
    for h in with_figures(payload)[:REPORT_LIMIT]:
        name = read(str(h.get("name") or ""))
        if h.get("kind") == "person":
            name = f"{name} (person)"
        if h.get("status") != STATUS_CURRENT:
            rows.append((name, str(h.get("note") or ""), "; ".join(h.get("sources") or []), ""))
            continue
        for f in h.get("figures") or []:
            text = str(f.get("text") or "")
            if f.get("undated"):
                text += UNDATED_MARK
            rows.append((name, text, str(f.get("source") or ""), route_words(f, read)))
    return rows


def undated_note_line(note: str) -> str:
    """The undated note under a table whose undated figures carry the mark:
    "* Includes holdings the sources do not date: …"."""
    return f"{UNDATED_MARK} {note}"


def report_footer(payload: Mapping[str, Any] | None) -> list[str]:
    """The notes under the table: what the figure is, the credit, the date,
    and how many holders were left out."""
    if not payload:
        return []
    out = [str(payload.get("description") or METHOD_DESCRIPTION),
           str(payload.get("credit") or METHOD_CREDIT)]
    if payload.get("undated_note"):
        out.append(undated_note_line(str(payload["undated_note"])))
    if payload.get("as_of"):
        out.append(f"Computed from the sources as they stood on {ui_date(payload['as_of'])}.")
    extra = len(with_figures(payload)) - REPORT_LIMIT
    if extra > 0:
        plural = "s" if extra != 1 else ""
        out.append(
            f"{extra} further holder{plural} not shown; the full list is in the JSON export."
        )
    return out
