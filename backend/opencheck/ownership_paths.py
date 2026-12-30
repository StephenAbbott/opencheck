"""The path to the top: one route from the company up to each last known owner.

The "path to the top" ticket, the option beside the graph (Stephen, 23 Dec
2026). FullCheck's network holds every party a run found, and the question is
who is at the top. This lists one path per final owner, the owner first and the
company last, as plain text that FullCheck, the reports and the MCP map all
print.

Statements in, a JSON payload out (``compute``). Fixed templates, never a model
call, and nothing is asked of a source.

Rules, agreed with the designs:

* **The first path is the one the answer at the top of the report is about**
  (``ownership_answer``): the official register first, then the largest share.
* **Owners who share a path are drawn together.** ASDA's three people are one
  path, not three.
* **Never merged without an identifier.** Parties are ``owners.party_canon``'s.
* **GLEIF's parents are accounting.** They are a link of their own kind, and
  never stand in for a holding.
* **A path that stops says why**, and the reason is about the sources or the
  register, never a judgement of the company.

Context, never a signal: ``risk``, ``verdict`` and ``signalstats`` do not read
this module.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from . import integrated_ownership as io
from . import register_hops
from .bods.consolidation import consolidation_levels
from .bods.lifecycle import interest_ended, record_closed, statement_lifecycle, today_iso
from .bods.source_ids import source_id_of
from .chain_entities import _legal_form
from .knowability import get_jurisdiction, opencheck_reads
from .owners import lei_of
from .register_claims import claiming_register
from .ui_dates import ui_date

PATHS_TEMPLATE = 1

#: Paths sent; the rest are counted. The graph holds them all.
PATHS_MAX = 12
#: Parties one step lists; the rest are counted.
STEP_MAX = 50

HEADING = "Path to the top"
SEPARATE_NOTE = (
    "Names are kept as each source gives them. Two of them may be the same party: "
    "OpenCheck joins them only when they share an identifier."
)
ACCOUNTS_NOTE = "This is accounting, not ownership."
OTHER_ROUTES_NOTE = "Other routes link these parties too. The network shows them all."
NOBODY_ABOVE = "No source read names anyone above it."
CIRCULAR = "The companies at the top hold each other, so no one is above them."

#: Access values under which nobody can simply look the owners up.
_CLOSED_ACCESS = frozenset({
    "legitimate_interest", "restricted_no_lia_route_yet", "authorities_and_obliged_entities_only",
    "authorities_only",
})
_KIND_ORDER = {"own": 0, "votes": 1, "control": 2, "named": 3, "accounts": 4}

Edge = dict[str, Any]


# ----------------------------------------------------------------------
# One link: what an owner holds in the party below it
# ----------------------------------------------------------------------
def _edges(run: Any) -> dict[tuple[str, str], Edge]:
    """(owned, owner) → the link, in the words of the source that leads:
    an official register before another, a holding before an accounting link."""
    from .ownership_answer import _THIRD_PARTY_ORDER, _filed_bounds, _is_official, _source_words, _text

    said: dict[tuple[str, str], dict[str, Edge]] = {}
    for owned, owner, link, stmt in run.links:
        if owner in run.subjects or owned in run.states:
            continue
        key, label = io.source_key(stmt)
        sid = source_id_of(stmt) or key
        closed = record_closed(stmt)
        interests = [
            i for i in (stmt.get("recordDetails") or {}).get("interests") or []
            if isinstance(i, dict) and not interest_ended(i, closed, run.as_of)
            and i.get("type") not in (None, "unknownInterest")
            or isinstance(i, dict) and consolidation_levels(i)
        ]
        if not interests:
            continue  # a link of unstated nature is not ownership
        pair = ("" if owned in run.subjects else owned, owner)
        e = said.setdefault(pair, {}).setdefault(sid, {
            "source_id": sid, "source": _source_words(sid, label).split(" — ")[0], "interests": [], "filings": [],
            "since": set(), "records": set(), "listed": claiming_register(stmt) is not None,
        })
        e["interests"] += interests
        e["filings"].append([i for i in interests if not consolidation_levels(i)])
        e["since"].add(link.get("since"))
        e["records"].add(link.get("record_date"))

    out: dict[tuple[str, str], Edge] = {}
    for pair, by_source in said.items():
        for e in by_source.values():
            accounts = [i for i in e["interests"] if consolidation_levels(i)]
            held = [i for i in e["interests"] if not consolidation_levels(i)]
            shares = _filed_bounds(e["filings"], io.SHAREHOLDING)
            votes = _filed_bounds(e["filings"], io.VOTING_RIGHTS)
            types = {i.get("type") for i in held}
            e["size"] = (shares or votes or (0.0, None))[0]
            if shares:
                e["kind"], e["figure"] = "own", _text(shares)
            elif io.SHAREHOLDING in types:
                e["kind"], e["figure"] = "own", None
            elif votes:
                e["kind"], e["figure"] = "votes", _text(votes)
            elif held and e["source_id"] == "wikidata":
                e["kind"], e["figure"] = "named", None
            elif held:
                e["kind"], e["figure"] = "control", None
            else:
                e["kind"], e["figure"] = "accounts", None
            # Filed at one remove: a person a register flags as the beneficial
            # owner, a holding a source calls indirect, a consolidating parent.
            e["ultimate"] = any("ultimate" in consolidation_levels(i) for i in accounts)
            e["remote"] = bool(accounts and not held) or bool(held) and all(
                i.get("directOrIndirect") == "indirect"
                or (run.is_person(pair[1]) and i.get("beneficialOwnershipOrControl") is True)
                for i in held
            )
            e["indirect"] = bool(held) and all(i.get("directOrIndirect") == "indirect" for i in held)
        ranked = sorted(by_source.values(), key=lambda e: (
            e["kind"] == "accounts", not _is_official(e["source_id"]),
            _THIRD_PARTY_ORDER.get(e["source_id"], 5), _KIND_ORDER[e["kind"]], e["source_id"],
        ))
        best = ranked[0]
        best["also"] = sorted({e["source"] for e in ranked[1:]
                               if e["kind"] != "accounts" and e["source"] != best["source"]})
        best["official"] = _is_official(best["source_id"]) and best["kind"] != "accounts"
        out[pair] = best
    return out


def _verb(e: Edge, many: bool = False) -> str:
    """"owns 75–100% of": reads into the name of the company below it."""
    figure = e["figure"]
    how = " indirectly" if e["indirect"] and e["kind"] in ("own", "votes") else ""
    if e["listed"] and e["kind"] != "accounts":
        # A register whose entries are claims: listed, never "owns".
        listed = f"{'are' if many else 'is'} listed as"
        if e["kind"] == "own":
            return f"{listed} holding{how} {figure} of" if figure else f"{listed} holding{how} shares in"
        return f"{listed} holding{how} {figure} of the votes in" if e["kind"] == "votes" else f"{listed} controlling"
    if e["kind"] == "own":
        verb = "own" if many else "owns"
        return f"{verb}{how} {figure} of" if figure else f"{verb}{how} shares in"
    if e["kind"] == "votes":
        return f"{'hold' if many else 'holds'}{how} {figure} of the votes in"
    if e["kind"] == "control":
        return "control" if many else "controls"
    if e["kind"] == "named":
        return "are named as owners or parents of" if many else "is named as owner or parent of"
    return "include in their accounts" if many else "includes in its accounts"


def _short(e: Edge) -> str:
    if e["listed"] and e["kind"] == "own":
        return f"listed as holding {e['figure']}" if e["figure"] else "listed as holding shares, size not given"
    if e["listed"] and e["kind"] == "votes":
        return f"listed as holding {e['figure']} of the votes"
    if e["listed"] and e["kind"] == "control":
        return "listed as controlling, no share given"
    if e["kind"] == "own":
        return f"owns {e['figure']}" if e["figure"] else "owns shares, size not given"
    if e["kind"] == "votes":
        return f"holds {e['figure']} of the votes"
    return {"control": "controls, no share given", "named": "named as owner or parent",
            "accounts": "includes it in its accounts"}[e["kind"]]


def _dates(edges: list[Edge]) -> str:
    """"since 6 Apr 2016", "records dated 6 Apr 2016 and 26 Jan 2023"."""
    def said(days: list[str]) -> str:
        shown = [ui_date(x) or x for x in days]
        return " and ".join(shown) if len(shown) < 3 else f"{shown[0]} to {shown[-1]}"

    since = {d for e in edges for d in e["since"]}
    if since and None not in since:
        if len(since) > 2:
            return f"since dates from {said(sorted(since))}"
        return f"since {said(sorted(since))}"
    records = sorted({d for e in edges for d in e["records"] if d})
    if records and all(e["official"] for e in edges):
        return f"record{'s' if len(records) > 1 else ''} dated {said(records)}"
    return "no date given"


def _shortcut_note(owner: str, owned: str, e: Edge) -> str:
    """The link the path does not draw, because it runs through the companies
    in between."""
    how = "indirectly linked to" if e["indirect"] else "declared as a beneficial owner of"
    size = f": {_short(e)}" if e["figure"] else ""
    return f"{owner} is also {how} {owned} by {e['source']}{size}."


_ORDINALS = ("first", "second", "third", "fourth", "fifth")


def _positions(at: list[int], total: int) -> str:
    """Which of the companies below, by place: "the first two", "the third"."""
    from .ownership_answer import _number

    n = len(at)
    if n == total:
        return "both" if n == 2 else f"all {_number(n)}"
    if n == 1:
        return f"the {_ORDINALS[at[0]]}"
    return f"the first {_number(n)}" if at[0] == 0 else f"the last {_number(n)}"


def _link_between(owners: list[str], owned: list[str], edges: Mapping[tuple[str, str], Edge]) -> dict[str, Any] | None:
    """The words between two steps, and the order the lower step is drawn in.
    None when one sentence cannot say it: a pair with no link, or several
    owners holding several companies differently."""
    from .ownership_answer import _cap

    pairs = {(d, o): edges.get((d, o)) for o in owners for d in owned}
    if any(e is None for e in pairs.values()):
        return None
    all_edges: list[Edge] = [e for e in pairs.values() if e is not None]
    verbs = {_verb(e) for e in all_edges}
    kinds = {e["kind"] for e in all_edges}
    figures: dict[str, str] = {}
    order = owned
    if len(verbs) == 1:
        e = all_edges[0]
        verb = _verb(e)
        if len(owners) > 1:
            if e["kind"] == "accounts":
                figures = {o: "ultimate parent" if edges[(owned[0], o)]["ultimate"] else "direct parent"
                           for o in owners}
            total = sum(edges[(owned[0], o)]["size"] for o in owners)
            if e["kind"] == "own" and total > 100.5 and not e["listed"]:
                verb = "is filed as owning" + verb.removeprefix("owns")
            verb = f"each {verb}"
        if len(owned) > 1:
            verb = f"{verb} {_positions(list(range(len(owned))), len(owned))}"
        text = verb
        if e["kind"] == "control":
            text += ", no share given"
    elif len(owned) == 1:
        figures = {o: _short(edges[(owned[0], o)]) for o in owners}
        text = {"own": "own shares in", "votes": "hold votes in"}.get(
            next(iter(kinds)) if len(kinds) == 1 else "", "hold shares in or control")
    elif len(owners) == 1 and len(owned) <= len(_ORDINALS):
        ranked = sorted(owned, key=lambda d: (_KIND_ORDER[edges[(d, owners[0])]["kind"]],
                                              -edges[(d, owners[0])]["size"], _verb(edges[(d, owners[0])])))
        groups: dict[str, list[int]] = {}
        for n, d in enumerate(ranked):
            groups.setdefault(_verb(edges[(d, owners[0])]), []).append(n)
        if len(groups) > 3 or any(
            at != list(range(at[0], at[0] + len(at))) or (0 < at[0] and at[-1] != len(ranked) - 1 and len(at) > 1)
            for at in groups.values()
        ):
            return None
        order = ranked
        text = ", ".join(f"{verb} {_positions(at, len(ranked))}" for verb, at in groups.items())
    else:
        return None
    lead = min(all_edges, key=lambda e: _KIND_ORDER[e["kind"]])
    sources = list(dict.fromkeys(e["source"] for e in sorted(all_edges, key=lambda e: not e["official"])))
    detail = _cap(f"{' and '.join(sources[:2])}, {_dates(all_edges)}")
    also = sorted({s for e in all_edges for s in e["also"]} - set(sources))
    return {
        "kind": lead["kind"], "text": text, "source": detail,
        "also": f"Also named by {', '.join(also)}." if also else None,
        "note": ACCOUNTS_NOTE if kinds == {"accounts"} else None,
        "_order": order, "_figures": figures,
    }


# ----------------------------------------------------------------------
# Why a path ends
# ----------------------------------------------------------------------
def _register_answers(run: Any) -> dict[str, dict[str, Any]]:
    """party → a register's own current statement that it has no one to name."""
    out: dict[str, dict[str, Any]] = {}
    for s in run.bods:
        if s.get("recordType") != "relationship" or statement_lifecycle(s, run.as_of).ended:
            continue
        rd = s.get("recordDetails") or {}
        party = rd.get("interestedParty")
        owned = run.resolve(rd.get("subject"))
        if owned and isinstance(party, Mapping) and party.get("reason"):
            out[run.c(owned)] = {
                "reason": str(party["reason"]), "source_id": source_id_of(s),
                "date": str(s.get("statementDate") or "")[:10] or None,
            }
    return out


def _gleif_reasons(run: Any) -> dict[str, dict[str, Any]]:
    from .bods.mapper import gleif_reporting_exception

    out: dict[str, dict[str, Any]] = {}
    for s in run.bods:
        exc = gleif_reporting_exception(s)
        if not exc or statement_lifecycle(s, run.as_of).ended:
            continue
        owned = run.resolve((s.get("recordDetails") or {}).get("subject"))
        if owned and (exc["undisclosed"] or run.c(owned) not in out):
            out[run.c(owned)] = exc
    return out


def _can_look_up(stmts: Iterable[Mapping[str, Any]]) -> bool:
    """FullCheck could look this company up: it has an LEI, or a number a
    register OpenCheck reads one at a time answers for."""
    for s in stmts:
        if lei_of(s):
            return True
        for i in (s.get("recordDetails") or {}).get("identifiers") or []:
            if isinstance(i, Mapping) and i.get("id") and register_hops.hop_for(i.get("scheme")):
                return True
    return False


def _country_limit(code: str | None) -> str | None:
    """What the country's own beneficial ownership register allows."""
    from .ownership_answer import _cap, _country

    place = _country(code)
    row = get_jurisdiction(code) if code else None
    register = row.bo_register if row else None
    if not place or register is None or register.access is None:
        return None
    if register.access in _CLOSED_ACCESS:
        return f"The beneficial ownership register in {place} is not open to the public."
    if register.access == "no_register":
        return f"{_cap(place)} has no beneficial ownership register."
    if register.access.startswith("public") and not any(
        s.reads_beneficial_owners for s in opencheck_reads(str(code))
    ):
        return f"OpenCheck does not read the beneficial ownership register in {place}."
    return None


class _Ends:
    """Why nothing is above a party, one label and one sentence."""

    def __init__(self, run: Any, looked_up: Iterable[str]):
        self.run = run
        self.looked_up = {run.c(x) for x in looked_up}
        self.told = _register_answers(run)
        self.gleif = _gleif_reasons(run)

    def __call__(self, party: str) -> dict[str, Any]:
        from .ownership_answer import _PUBLIC_WORD, _STATE_TYPES

        run = self.run
        if run.is_person(party):
            return {"kind": "person", "label": "Ends at a person", "text": None}
        if party in run.states or run.types(party) & _STATE_TYPES:
            return {"kind": "state", "label": "Ends at a state", "text": None}
        told = self.told.get(party)
        if told:
            on = f" ({ui_date(told['date'])})" if told["date"] else ""
            if told["reason"] == "noBeneficialOwners" and told["source_id"] == "companies_house":
                text = f"The company told UK Companies House it knows of no person or company it has to name{on}."
            elif told["reason"] == "noBeneficialOwners":
                text = f"The register records that it has no beneficial owner{on}."
            elif told["reason"] == "subjectExemptFromDisclosure":
                text = f"The register records it as exempt from naming its beneficial owners{on}."
            else:
                text = f"The register holds no name for its beneficial owner{on}."
            return {"kind": "register", "label": "Stops here", "text": text}
        exc = self.gleif.get(party)
        if exc and exc["undisclosed"]:
            return {"kind": "withheld", "label": "Withheld",
                    "text": "GLEIF records that it has a parent and that the name is withheld."}
        stmts = run.parties.get(party) or []
        if party not in self.looked_up and party not in run.subjects and _can_look_up(stmts):
            return {"kind": "not_looked_up", "label": "Not looked up yet",
                    "text": "This check has not looked above this company."}
        more = None
        if exc and exc["reason"] == "NATURAL_PERSONS":
            more = "GLEIF's record says people control it, but names no one."
        elif not _PUBLIC_WORD.search(run.name(party)):
            more = _country_limit(run.country_code(party))
        return {"kind": "stops", "label": "Stops here", "text": f"{NOBODY_ABOVE} {more}" if more else NOBODY_ABOVE}

    def shared(self, parties: list[str]) -> dict[str, Any]:
        """One reason for owners drawn together: what is true of all of them."""
        ends = [self(p) for p in parties]
        if len({e["text"] for e in ends}) > 1:
            return {**ends[0], "text": NOBODY_ABOVE.replace("above it", "above them")}
        text = ends[0]["text"]
        if len(ends) > 1 and ends[0]["kind"] == "stops":
            text = text.replace("above it.", "above them.", 1)
        elif len(ends) > 1 and ends[0]["kind"] == "not_looked_up":
            text = "This check has not looked above these companies."
        return {**ends[0], "text": text}


# ----------------------------------------------------------------------
# The routes
# ----------------------------------------------------------------------
Above = dict[str, set[str]]


def _reach(start: str, above: Mapping[str, set[str]], without: tuple[str, str] | None = None) -> set[str]:
    """Every party above ``start``."""
    seen: set[str] = set()
    stack = [start]
    while stack:
        at = stack.pop()
        for o in above.get(at) or ():
            if o not in seen and (at, o) != without:
                seen.add(o)
                stack.append(o)
    return seen


def _without_shortcuts(edges: Mapping[tuple[str, str], Edge]) -> tuple[Above, list[tuple[str, str]]]:
    """The links to climb. One filed at a remove (a flagged person, an
    indirect holding, an ultimate parent) goes when the companies in between
    are known, so the path runs through them."""
    above: Above = {}
    for owned, owner in edges:
        above.setdefault(owned, set()).add(owner)
    dropped: list[tuple[str, str]] = []
    remote = sorted((p for p, e in edges.items() if e["remote"]),
                    key=lambda p: (-_KIND_ORDER[edges[p]["kind"]], p))
    for pair in remote:
        if pair[1] in _reach(pair[0], above, without=pair):
            above[pair[0]].discard(pair[1])
            dropped.append(pair)
    return above, dropped


def _ranks(above: Above) -> dict[str, int]:
    """party → the fewest steps from the company checked (``""`` is 0)."""
    rank = {"": 0}
    frontier = [""]
    while frontier:
        following = []
        for at in frontier:
            for o in sorted(above.get(at) or ()):
                if o not in rank:
                    rank[o] = rank[at] + 1
                    following.append(o)
        frontier = following
    return rank


def _steps_to(tops: list[str], up: Above, rank: Mapping[str, int],
              edges: Mapping[tuple[str, str], Edge], better: Callable[[str], Any]) -> tuple[list[list[str]], list[dict[str, Any]]]:
    """The steps from ``tops`` down to the company, and the link under each.
    Parties side by side on a step stay together when one sentence can say how
    they are held; otherwise the path follows the strongest of them."""
    down: Above = {}
    for owned, held_by in up.items():
        for o in held_by:
            down.setdefault(o, set()).add(owned)
    steps = [tops]
    links: list[dict[str, Any]] = []
    while steps[-1] != [""]:
        owners = steps[-1]
        below = sorted(set.union(*(down[o] for o in owners)), key=better)
        link = _link_between(owners, below, edges)
        if link is None:
            common = [d for d in below if all((d, o) in edges and o in up.get(d, ()) for o in owners)]
            if not common:
                owners = steps[-1] = owners[:1]
                common = sorted(down[owners[0]], key=better)
                if links:  # the link above spoke of every party on this step
                    again = _link_between(steps[-2], owners, edges)
                    assert again is not None
                    del again["_order"]
                    links[-1] = again
            below = common[:1]
            link = _link_between(owners, below, edges)
        assert link is not None
        steps.append(list(link.pop("_order")))
        links.append(link)
    return steps, links


def _party(run: Any, party: str, figure: str | None = None) -> dict[str, Any]:
    from .ownership_answer import _STATE_TYPES, NOMINEE_NAME_NOTE, _country

    person = run.is_person(party)
    state = not person and (party in run.states or bool(run.types(party) & _STATE_TYPES))
    stmts = run.parties.get(party) or []
    name = run.name(party)
    country = None if person else (_country(run.country_code(party)) or "").removeprefix("the ") or None
    form = None
    if not person and not state:
        form = next((f for f in (_legal_form(s) for s in stmts) if f), None)
    return {
        "id": party,
        "name": run.shown(party) or ("A person whose name is not given" if person else "A company whose name is not given"),
        "kind": "person" if person else "state" if state else "entity",
        "detail": ", ".join(x for x in (
            ("A public body" if run.types(party) == {"stateBody"} else "A state") if state else form, country,
        ) if x) or None,
        "figure": figure,
        "nominee": NOMINEE_NAME_NOTE if not person and "nominee" in name.lower() else None,
        "ids": sorted({str(s[k]) for s in stmts for k in ("statementId", "recordId") if s.get(k)}),
    }


def _heading(paths: list[dict[str, Any]], total: int) -> str:
    from .ownership_answer import _cap, _number

    steps = [p["steps"] for p in paths]

    def said(n: int) -> str:
        return f"{_number(n)} step{'' if n == 1 else 's'}"

    if total == 1:
        end, tops = paths[0]["end"]["kind"], len(paths[0]["levels"][0]["parties"]) + paths[0]["levels"][0]["more"]
        close = {"person": f"ending at {'a person' if tops == 1 else f'{_number(tops)} people'}",
                 "state": "ending at a state"}.get(end, "then it stops")
        return f"One path, {said(steps[0])}, {close}"
    if len(set(steps)) == 1:
        return f"{_cap(_number(total))} paths, {said(steps[0])} each"
    return f"{_cap(_number(total))} paths, up to {said(max(steps))}"


def from_run(run: Any, rows: list[dict[str, Any]], looked_up: Iterable[str] = ()) -> dict[str, Any]:
    """The payload. ``rows``: the parties the report's answer is about, in its
    order. ``looked_up``: the statements FullCheck has already expanded."""
    from .ownership_answer import _cap, _join, _number

    edges = _edges(run)
    ends = _Ends(run, looked_up)
    above, dropped = _without_shortcuts(edges)
    rank = _ranks(above)
    # A path takes the fewest steps, so a loop of cross-holdings cannot run on.
    up: Above = {d: {o for o in owners if rank[o] == rank[d] + 1}
                 for d, owners in above.items() if d in rank}
    order = {str(r["party"]): n for n, r in enumerate(rows)}

    def better(party: str) -> Any:
        held = [e for (d, o), e in edges.items() if o == party and party in up.get(d, ())]
        e = min(held, key=lambda e: (_KIND_ORDER[e["kind"]], -e["size"])) if held else None
        return (_KIND_ORDER[e["kind"]] if e else 9, -(e["size"] if e else 0.0), run.name(party).casefold(), party)

    reached = [p for p in rank if p]
    finals = {p for p in reached if not above.get(p)}
    circular = {p for p in reached if p not in finals and not _reach(p, above) & finals}
    # One party of each loop stands for it: the furthest up, best first.
    loops: list[str] = []
    for p in sorted(circular, key=lambda p: (-rank[p], better(p))):
        if not any(q in _reach(p, above) or p in _reach(q, above) for q in loops):
            loops.append(p)

    # Owners on the same step of the same path, held the same way.
    groups: dict[Any, list[str]] = {}
    for p in sorted(finals, key=better):
        end = ends(p)
        held = tuple(sorted((d, edges[(d, p)]["kind"], edges[(d, p)]["source_id"]) for d in up if p in up[d]))
        # A register's own statement is about one company, so it is not shared.
        own = end["text"] if end["kind"] not in ("stops", "not_looked_up") else None
        groups.setdefault((run.is_person(p), end["kind"], own, held), []).append(p)
    tops = [(g, ends.shared(g)) for g in groups.values()]
    tops += [([p], {"kind": "circular", "label": "Stops here", "text": CIRCULAR}) for p in loops]

    paths = []
    for parties, end in tops:
        queue = [parties]
        while queue:
            group = queue.pop(0)
            steps, links = _steps_to(group, up, rank, edges, better)
            if len(steps[0]) < len(group):
                queue += [[p] for p in group if p not in steps[0]]
                end = ends.shared(steps[0])
            on = {p for s in steps for p in s}
            drawn = {(d, o) for upper, lower in zip(steps, steps[1:], strict=False) for o in upper for d in lower}
            levels: list[dict[str, Any]] = []
            for n, step in enumerate(steps):
                link = dict(links[n]) if n < len(links) else None
                figures = link.pop("_figures") if link else {}
                shown = [
                    {**_party(run, sorted(run.subjects)[0]), "id": "subject", "kind": "subject"}
                    if p == "" else _party(run, p, figures.get(p)) for p in step[:STEP_MAX]
                ]
                levels.append({"parties": shown, "more": max(0, len(step) - STEP_MAX), "link": link})
            notes = [
                _shortcut_note(run.shown(o), run.shown(d) if d else "this company", edges[(d, o)])
                for d, o in dropped if o in on and d in on and edges[(d, o)]["kind"] != "accounts"
            ]
            near = on | {q for p in on for q in _reach(p, above)} if len(steps) > 2 else set()
            others = any(
                (d, o) not in drawn and d in on and o in on
                or (d, o) not in drawn and d in on and o in near and o not in on and set(steps[0]) & _reach(o, above)
                for d, owners in above.items() for o in owners
            )
            first = edges[(steps[1][0], steps[0][0])]
            bottom = [edges[("", o)] for o in steps[-2]]
            n = len(steps) - 1
            through = [run.shown(p) for p in steps[-2]]
            label = dict(end)
            if end["kind"] == "person" and len(steps[0]) > 1:
                label["label"] = "Ends at people"
            paths.append({
                "levels": levels, "end": label, "steps": n,
                "top": _join([run.shown(p) or "A name not given" for p in steps[0]], limit=3),
                "short": _short(first) if n == 1 and len(steps[0]) == 1
                else f"{_cap(_number(len(steps[0])))} {'people' if end['kind'] == 'person' else 'parties'}, one step up" if n == 1
                else f"{_cap(_number(n))} steps up, through {_join(through, limit=1)}",
                "kind": first["kind"] if n == 1 else levels[-2]["link"]["kind"],
                "source": _cap(bottom[0]["source"]),
                "notes": notes + ([OTHER_ROUTES_NOTE] if others else []),
                "_rank": (
                    min((order[p] for p in on if p in order), default=len(order)),
                    all(e["kind"] == "accounts" for e in bottom), not any(e["official"] for e in bottom),
                    -max(e["size"] for e in bottom), n, run.name(steps[0][0]).casefold(), steps[0][0],
                ),
            })
    paths.sort(key=lambda p: p["_rank"])
    for path in paths:
        del path["_rank"]
    shown = paths[:PATHS_MAX]
    single = {p["source"] for p in shown}
    return {
        "template": PATHS_TEMPLATE,
        "as_of": run.as_of,
        "heading": _heading(shown, len(paths)) if paths else "No owner found",
        "paths": shown,
        "more_paths": len(paths) - len(shown),
        "note": SEPARATE_NOTE if len(shown) > 1 and len(single) > 1 else None,
        # Nobody above it at all: why, for the company itself.
        "end": None if paths else ends(next(iter(sorted(run.subjects)), "")),
    }


def compute(
    bods: list[dict[str, Any]],
    subject_ids: Iterable[str],
    *,
    looked_up: Iterable[str] = (),
    as_of: str | None = None,
) -> dict[str, Any]:
    """The paths of a network that has grown since the lookup: FullCheck posts
    what it holds. The answer's own source still puts its owner first."""
    from .ownership_answer import _choose, _lead_rows, _rows_by_source, _Run

    as_of = as_of or today_iso()
    subject_ids = [s for s in subject_ids if s]
    run = _Run(bods, subject_ids, as_of)
    integrated = io.compute(bods, subject_ids, as_of, run.canon) if run.subjects else {}
    lead = _choose(_rows_by_source(run, integrated))
    return from_run(run, _lead_rows(lead) if lead else [], looked_up)


# ----------------------------------------------------------------------
# As lines of text: the reports and the MCP map
# ----------------------------------------------------------------------
def path_lines(path: Mapping[str, Any]) -> list[str]:
    """One path as lines, the owner first."""
    end = path.get("end") or {}
    out = [": ".join(t for t in (end.get("label"), end.get("text")) if t)]
    for level in path.get("levels") or []:
        names = [
            p["name"] + (f" ({'; '.join(x for x in (p.get('detail'), p.get('figure'), p.get('nominee')) if x)})"
                         if p.get("detail") or p.get("figure") or p.get("nominee") else "")
            for p in level["parties"]
        ]
        if level.get("more"):
            names.append(f"{level['more']} more")
        out.append("; ".join(names))
        link = level.get("link")
        if link:
            out.append(" ".join(t for t in (
                f"↓ {link['text']} ({link['source']})", link.get("also"), link.get("note")) if t))
    return out


def report_section(paths: Any) -> dict[str, Any] | None:
    """The paths as the PDF, HTML and Markdown reports print them. None for a
    report saved before they existed, or when nobody is above the company."""
    if not isinstance(paths, Mapping) or not paths.get("paths"):
        return None
    more = int(paths.get("more_paths") or 0)
    return {
        "heading": paths["heading"],
        "paths": [{"top": p["top"], "lines": path_lines(p), "notes": list(p.get("notes") or [])}
                  for p in paths["paths"]],
        "notes": [t for t in (
            paths.get("note"),
            f"{more} more path{'s are' if more != 1 else ' is'} in the network." if more else None,
        ) if t],
    }
