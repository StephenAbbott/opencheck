"""The AMLR's control test: owners a multiplied share leaves out.

The EU AML Regulation (2024/1624) has two ways to a beneficial owner. Article
52 multiplies shares along a chain, "unless Article 54 applies". Article 54 is
for a chain that mixes ownership and control. A person who controls an owner,
or who owns part of a controller, is a beneficial owner whatever the
multiplied share comes to:

* **54(a)** the person *controls* entities that hold 25% or more of the
  company directly, individually or together. 60% of a holding company that
  holds 30%: 18% multiplied, a beneficial owner all the same.
* **54(b)** the person holds 25% or more of an entity that *controls* the
  company. 30% of a holding company that holds 60%: 18% again.
* **53** control identified at every level down to the company itself.

Until 22 Dec 2026 ``opencheck_owners`` only multiplied, so under
``rule="amlr"`` it named neither person (found by checking T-Rank's post on
the ownership chain against the Regulation's text).

Control is more than 50% of the shares or of the voting rights (Article
53(2)(c), 53(3)), each summed over the person and the companies it already
controls. A power to appoint the board is only ever "may meet": a BODS
statement does not say whether it covers a majority. The propagation is the
sanctions 50% rule's (``sanctions_ownership._caught``), so bands, unstated
shares, ended interests and per-source separation are read one way in both.

Arithmetic on what was filed, never a determination, and context, never a
signal: ``risk``, ``verdict``, ``signalstats`` and ``narrative`` must not
import this module (the guard in ``tests/test_owners_phase340.py``).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from . import integrated_ownership as io
from . import sanctions_ownership as so
from .bods.refs import resolver
from .bods.undated import is_undated

#: The Regulation's own ownership threshold (Article 52(1)), in percent.
THRESHOLD = 25.0

MEETS = "meets"
MAY_MEET = "may_meet"

ART_CONTROL = "53"
ART_CONTROLS_OWNER = "54(a)"
ART_OWNS_CONTROLLER = "54(b)"
_ARTICLE_RANK = {ART_CONTROL: 0, ART_CONTROLS_OWNER: 1, ART_OWNS_CONTROLLER: 2}

_CONTROL = so.Regime(
    "amlr_control", "AMLR control", "more than 50% of the shares or voting rights",
    0.5, False, False, frozenset(), votes=True, board=True,
)
_INTEREST = so.Regime(
    "amlr_interest", "AMLR ownership interest", "25% or more of the shares or voting rights",
    THRESHOLD / 100, True, False, frozenset(), votes=True,
)

DESCRIPTION = (
    "People the EU AML Regulation (2024/1624) reaches through control, whose "
    "multiplied share is below 25% or uncertain: control at every level "
    "(Article 53), control of entities that directly hold 25% or more (Article "
    "54(a)), or 25% or more of an entity that controls the company (Article "
    "54(b)). Control is read as more than 50% of the shares or voting rights. "
    "Each source is computed on its own. Arithmetic on what was filed, not a "
    "determination of beneficial ownership."
)
NOT_COMPUTED = (
    "Not computed: control by agreement, family ties, nominees, veto or profit "
    "rights; people acting together; and chains that mix ownership and control "
    "more than once. A power to appoint the board is 'may_meet' only. For a "
    "trust or foundation, OpenCheck lists the people recorded in the positions "
    "Articles 57 and 58 name, not everyone who controls it in another way, and "
    "not a class of beneficiaries (Articles 59 and 60). For an association or a "
    "fund it names the rule only (Articles 52(4) and 61)."
)
NOT_APPLIED = (
    "Computed only under the EU AML Regulation's own 25% rule. Pass rule='amlr' "
    "with no threshold to compute it."
)


def applies(rule: Any) -> bool:
    """Only the Regulation's own rule: a national definition has its own
    control test, and a caller's threshold is not the law's."""
    return bool(rule.basis == "amlr" and abs(rule.threshold - THRESHOLD) < 1e-9)


def _without_subject_as_owner(graph: Any) -> Any:
    """Holdings the company itself has are not a route to it."""
    return so._Graph(
        shares={k: v for k, v in graph.shares.items() if k[0] != so._SUBJECT},
        votes={k: v for k, v in graph.votes.items() if k[0] != so._SUBJECT},
        board={k for k in graph.board if k[0] != so._SUBJECT},
        indirect=graph.indirect,
    )


def _without_office_holders(
    graphs: Mapping[str, Any], states: set[str], kinds: Mapping[str, str]
) -> dict[str, Any]:
    """Leave out a person's board power over a company a state controls: a
    minister appoints that board for the state (Estonia's register names one
    for Eesti Energia), so it is no route to a natural person."""
    state_held = {
        x for g in graphs.values() for o, x in g.pairs(_CONTROL)
        if o in states and so._limb_for(g, x, {o}, _CONTROL, False) is not None
    }
    return {
        key: so._Graph(shares=g.shares, votes=g.votes, board={
            (o, x) for o, x in g.board if not (kinds.get(o) == "person" and x in state_held)
        }, indirect=g.indirect)
        for key, g in graphs.items()
    }


def _undated_pairs(
    statements: list[dict[str, Any]], subjects: set[str], canon: Mapping[str, str]
) -> dict[str, set[tuple[str, str]]]:
    """source key → the (owner, owned) pairs it states without a date."""
    resolve = resolver(statements)

    def node(raw: Any) -> str:
        sid = resolve(raw) or ""
        c = canon.get(sid, sid)
        return so._SUBJECT if c in subjects else c

    out: dict[str, set[tuple[str, str]]] = {}
    for s in statements:
        if s.get("recordType") == "relationship" and is_undated(s):
            rd = s.get("recordDetails") or {}
            out.setdefault(io.source_key(s)[0], set()).add(
                (node(rd.get("interestedParty")), node(rd.get("subject")))
            )
    return out


def _names(nodes: Iterable[str], names: Mapping[str, str]) -> list[str]:
    return sorted((names.get(n) or n for n in nodes), key=str.casefold)


def _listed(names: list[str]) -> str:
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]


class _Source:
    """One source's holdings, and the routes they give one party."""

    def __init__(self, graph: Any, undated: set[tuple[str, str]], names: Mapping[str, str]):
        self.graph = _without_subject_as_owner(graph)
        self.undated = undated
        self.names = names
        self.upstream = so._upstream(self.graph, _CONTROL, so._SUBJECT)
        self._groups: dict[tuple[str, bool], set[str]] = {}

    def group(self, node: str, high: bool) -> set[str]:
        """``node`` and every company it controls (``high``: may control)."""
        key = (node, high)
        if key not in self._groups:
            self._groups[key] = so._caught(self.graph, {node}, _CONTROL, high)
        return self._groups[key]

    def _rests_on_undated(self, group: set[str]) -> bool:
        path = (group & self.upstream) | {so._SUBJECT}
        return any(a in path and b in path for a, b in self.undated)

    def by_control(self, node: str, high: bool) -> dict[str, Any] | None:
        """Articles 53 and 54(a): what the party controls, down to here."""
        group = self.group(node, high)
        may = "May control" if high else "Controls"
        between = (group & self.upstream) - {node}
        if so._SUBJECT in group:
            limb = so._limb_for(self.graph, so._SUBJECT, {node}, _CONTROL, high)
            if limb is not None:
                between, group = set(), {node}
                figure = so._figure(self.graph, group, limb)["text"]
                held = figure if limb == so.LIMB_BOARD else f"holds {figure} directly"
                text = f"{may} the company: {held}"
            else:
                text = f"{may} the company at every level, through {_listed(_names(between, self.names))}"
            return {"article": ART_CONTROL, "through": _names(between, self.names),
                    "text": text, "undated": self._rests_on_undated(group)}
        limb = so._limb_for(self.graph, so._SUBJECT, between, _INTEREST, high)
        if limb is None:
            return None
        edges = so._limb_edges(self.graph, limb)
        holders = {o for (o, x) in edges if x == so._SUBJECT and o in between}
        named = _names(holders, self.names)
        verb = "which holds" if len(named) == 1 else "which together hold"
        figure = so._figure(self.graph, between, limb)["text"]
        return {"article": ART_CONTROLS_OWNER, "through": named,
                "text": f"{may} {_listed(named)}, {verb} {figure}",
                "undated": self._rests_on_undated(group)}


def _interest_in(
    src: _Source, node: str, controller: str, figure: Mapping[str, Any] | None, high: bool
) -> tuple[str, bool] | None:
    """The party's 25% or more of a controller (words, undated): its
    multiplied shares, or the voting rights it holds directly."""
    if figure is not None:
        lo, hi = figure.get("minimum"), figure.get("maximum")
        if high:
            met = lo is None or hi is None or hi >= THRESHOLD - 1e-9
        else:
            met = lo is not None and lo >= THRESHOLD - 1e-9
        if met:
            stated = lo is not None and str(figure.get("text") or "")
            return stated or "a stake of unstated size", bool(figure.get("undated"))
    votes = src.graph.votes.get((node, controller))
    if votes is not None and so._crosses([votes], _INTEREST, high):
        return votes.text() + so.VOTES_SUFFIX, (node, controller) in src.undated
    return None


def routes(
    statements: list[dict[str, Any]],
    subject_ids: Iterable[str],
    as_of: str,
    canon: Mapping[str, str],
) -> list[dict[str, Any]]:
    """Every person **and** entity with a route, one route per source: the
    entities are the chains worth following further up."""
    subject_ids = [s for s in subject_ids if s]
    canon = io.holder_canon(statements, canon, as_of)
    subjects = {canon.get(s, s) for s in subject_ids}
    names = io.canonical_names(statements, lambda sid: canon.get(sid, sid))
    kinds: dict[str, str] = {}
    states: set[str] = set()
    for s in statements:
        sid = s.get("statementId")
        if s.get("recordType") in ("entity", "person") and isinstance(sid, str):
            c = canon.get(sid, sid)
            kinds.setdefault(c, str(s["recordType"]))
            etype = (s.get("recordDetails") or {}).get("entityType") or {}
            if etype.get("type") in ("state", "stateBody"):
                states.add(c)

    graphs, labels = so._source_graphs(statements, subject_ids, canon, as_of)
    graphs = _without_office_holders(graphs, states, kinds)
    undated = _undated_pairs(statements, subjects, canon)
    #: controller → (source, party) → that source's multiplied figure in it.
    held: dict[str, dict[tuple[str, str], Mapping[str, Any]]] = {}

    def figures_in(controller: str) -> dict[tuple[str, str], Mapping[str, Any]]:
        if controller not in held:
            payload = io.compute(statements, [controller], as_of, canon)
            held[controller] = {
                (f["source_id"], h["party"]): f
                for h in payload["holders"] for f in h["figures"]
            }
        return held[controller]

    rows: dict[str, dict[str, Any]] = {}
    for key in sorted(graphs):
        src = _Source(graphs[key], undated.get(key, set()), names)
        for node in sorted(src.upstream):
            found: list[dict[str, Any]] = []
            for high in (False, True):
                result = MAY_MEET if high else MEETS
                route = src.by_control(node, high)
                if route is not None:
                    found.append({"result": result, **route})
                for k in sorted(src.upstream - {node}):
                    if kinds.get(k) != "entity" or so._SUBJECT not in src.group(k, high):
                        continue
                    stake = _interest_in(src, node, k, figures_in(k).get((key, node)), high)
                    if stake is None:
                        continue
                    controls = "may control" if high else "controls"
                    found.append({
                        "result": result, "article": ART_OWNS_CONTROLLER,
                        "through": _names([k], names),
                        "text": f"Holds {stake[0]} of {names.get(k) or k}, which {controls} the company",
                        "undated": stake[1] or src._rests_on_undated(src.group(k, high)),
                    })
                if found:
                    break  # a certain route is never restated as a possible one
            if not found:
                continue
            best = min(found, key=lambda r: _ARTICLE_RANK[r["article"]])
            row = rows.setdefault(node, {
                "party": node, "name": names.get(node) or node,
                "kind": "person" if kinds.get(node) == "person" else "entity", "routes": [],
            })
            row["routes"].append({"source": labels.get(key, key), "source_id": key, **best})
    for row in rows.values():
        row["routes"].sort(key=lambda r: (r["result"] != MEETS, r["source"]))
        row["result"] = row["routes"][0]["result"]
    return sorted(rows.values(), key=lambda r: (r["result"] != MEETS, r["name"].casefold(), r["party"]))


def block(
    rule: Any,
    rows: list[dict[str, Any]],
    calculated: list[dict[str, Any]],
    declared: list[dict[str, Any]],
    payload: Mapping[str, Any],
    canon: Mapping[str, str],
) -> dict[str, Any]:
    """The answer's ``owners_through_control``: the people ``calculated``
    leaves out, or lists only as possible while the control test is certain."""
    if not applies(rule):
        return {"applied": False, "people": [], "note": NOT_APPLIED}

    def c(x: Any) -> str:
        return canon.get(str(x), str(x))

    position = {c(i): o["position"] for o in calculated for i in io.party_ids(o)}
    shares = {
        (c(f.get("party") or h.get("party")), f.get("source_id")): f.get("text")
        for h in io.with_figures(payload) for f in h.get("figures") or []
    }
    people = []
    for r in rows:
        listed = position.get(r["party"])
        if r["kind"] != "person" or listed == "above" or (listed and r["result"] == MAY_MEET):
            continue
        people.append({
            "party": r["party"],
            "name": r["name"],
            "kind": r["kind"],
            "result": r["result"],
            "routes": [
                {**route, "multiplied_share": shares.get((r["party"], route["source_id"]))}
                for route in r["routes"]
            ],
            "declared_by": sorted({
                d["source"] for d in declared if d["current"] and c(d.get("party")) == r["party"]
            }),
        })
    return {"applied": True, "people": people, "note": f"{DESCRIPTION} {NOT_COMPUTED}"}


def sentence(control: Mapping[str, Any]) -> str:
    """The summary's clause, or "" when nobody is reached this way."""
    out: list[str] = []
    for result, lead in (
        (MEETS, "Reached through control under the EU AML Regulation (Articles 53 and 54), "
                "whatever the multiplied share"),
        (MAY_MEET, "May be reached through control under the same articles (a band, an "
                   "unstated share or a board power)"),
    ):
        people = [p for p in control["people"] if p["result"] == result]
        if not people:
            continue
        if result == MAY_MEET and not out:
            lead = lead.replace("the same articles", "the EU AML Regulation (Articles 53 and 54)")
        said = []
        for p in people[:8]:
            route = p["routes"][0]
            text = route["text"][0].lower() + route["text"][1:]
            said.append(f"{p['name']} {text} ({route['source']})")
        out.append(f" {lead}: " + "; ".join(said) + ("; …" if len(people) > 8 else "") + ".")
    return "".join(out)
