"""Integrated ownership of a group of owners in one company (Phase 338).

The arithmetic is T-Rank's, as its white papers publish it (the GROW and
integrated-ownership papers, docs.trank.no/white_papers): multiply along a
path, add across paths, and give a company's own shares (held by itself
directly or round a cycle) back to its other holders pro rata. GROW measures
what a *group* owns without counting a share twice: the group is collapsed
into one node before the sum is taken, so a ministry's holding in a state
holding company is internal to the state, not a second stake.

Pure: edges in, an interval out. It never reads a statement — the caller
decides which relationships count (current only, one source's bundle) — so
the FullCheck path figure can reuse it later.

Rules that keep the figure honest, each one a decision (Stephen, 15 Oct 2026):

* **An interval, never a point it does not have.** A banded share (UK PSC's
  ``exclusiveMinimum: 75, maximum: 100``) carries both ends through the sum;
  integrated ownership rises with every edge weight, so the low ends give a
  lower bound and the high ends an upper bound.
* **A missing share is not a stand-in.** An edge with no stated share adds
  nothing to the lower bound and leaves the upper bound unknown, so the
  figure reads "at least X%" (``incomplete``). T-Rank's own table of
  category stand-ins ("wholly owned" = 98%) is deliberately not copied.
* **No figure rather than an approximation.** A cycle the iteration cannot
  settle, or a group whose direct holdings in one company add up to more than
  100% (the same stake named twice by one source), gives no figure and says
  why in ``reason``.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from typing import Any

#: Iterations for the fixed point. Ownership graphs above one company are
#: small; a cycle whose weights keep it from settling in this many steps is
#: reported, not approximated.
MAX_ITERATIONS = 500
TOLERANCE = 1e-12
#: Floating-point slack when testing "more than 100%".
_OVER_100 = 1.0 + 1e-6

REASON_NO_PATH = "no_path"
REASON_NO_SHARES = "no_shares"
REASON_OVER_100 = "shares_exceed_100"
REASON_NOT_CONVERGED = "cycle_not_settled"
REASON_SELF_OWNED = "self_owned"

#: Words for each reason, for an evidence sentence.
REASON_WORDS = {
    REASON_NO_PATH: "no current ownership path reaches the company",
    REASON_NO_SHARES: "no share is stated on any path",
    REASON_OVER_100: "the stated holdings add up to more than 100%",
    REASON_NOT_CONVERGED: "a circular holding could not be resolved",
    REASON_SELF_OWNED: "a company on the path holds all of its own shares",
}


@dataclass(frozen=True)
class Edge:
    """``owner`` holds ``low``–``high`` (fractions, 0–1) of ``owned``.

    ``high is None`` means the share is not stated (or stated with no upper
    end); ``low`` is then 0 or the stated lower end. ``indirect``: the source
    says the stake is held through other companies (``resolve_indirect``).
    ``beside``: on an indirect stake, the high end of the direct one the same
    filing states (``filed_edges``); None when it states no direct share."""

    owner: str
    owned: str
    low: float
    high: float | None
    indirect: bool = False
    beside: float | None = None


@dataclass
class Integrated:
    """The group's integrated ownership of the target, as percentages."""

    minimum: float | None = None
    maximum: float | None = None
    incomplete: bool = False
    reason: str | None = None
    #: Statement-free description of the route: every node a counted path
    #: passes through, in no particular order (the caller maps ids to names).
    via: list[str] = field(default_factory=list)

    @property
    def has_figure(self) -> bool:
        return self.minimum is not None and (self.minimum > 0 or self.maximum is not None)

    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"method": "grow"}
        if self.minimum is not None:
            out["minimum"] = self.minimum
        if self.maximum is not None:
            out["maximum"] = self.maximum
        if (
            self.minimum is not None
            and self.maximum is not None
            and abs(self.minimum - self.maximum) < 1e-9
        ):
            out["exact"] = self.minimum
        if self.incomplete:
            out["incomplete"] = True
        if self.reason:
            out["reason"] = self.reason
        if self.via:
            out["via"] = list(self.via)
        return out


def share_bounds(share: dict[str, Any] | None) -> tuple[float, float | None] | None:
    """A BODS ``share`` object as (low, high) fractions, or None when it
    states nothing. ``exact`` is both ends; ``minimum`` / ``exclusiveMinimum``
    the low end; ``maximum`` / ``exclusiveMaximum`` the high end. An
    exclusive bound is used as its value — the figure is a reading of a band,
    never sharper than the band."""
    if not isinstance(share, dict):
        return None

    def num(*keys: str) -> float | None:
        for k in keys:
            v = share.get(k)
            if v is None or isinstance(v, bool):
                continue
            try:
                f = float(v)
            except (TypeError, ValueError):
                continue
            return max(0.0, min(f, 100.0)) / 100.0
        return None

    exact = num("exact")
    if exact is not None:
        return exact, exact
    lo = num("minimum", "exclusiveMinimum")
    hi = num("maximum", "exclusiveMaximum")
    if lo is None and hi is None:
        return None
    return (lo or 0.0), hi


def _solve(
    group: frozenset[str],
    target: str,
    weights: dict[tuple[str, str], float],
) -> tuple[float | None, set[str], str | None]:
    """Integrated ownership of the collapsed group in ``target`` for one set
    of edge weights. Returns (fraction, nodes on counted paths, reason)."""
    group_node = "\x00group"

    # Collapse: an edge out of any member is an edge out of the group; edges
    # into members (their own owners) and between members are internal.
    w: dict[tuple[str, str], float] = {}
    # One owner only (integrated ownership, Phase 339): a holding *into* the
    # owner from a company it holds is the owner's own share coming back
    # (T-Rank example 3.4 seen from C: T → B → C → T). It is kept aside and
    # given back below, so every row of one table is normalised alike.
    back: dict[str, float] = {}
    for (a, b), v in weights.items():
        if b in group:
            if len(group) == 1 and a not in group:
                back[a] = back.get(a, 0.0) + v
            continue
        src = group_node if a in group else a
        if src == b and src == group_node:
            continue
        w[(src, b)] = w.get((src, b), 0.0) + v

    # The group's direct holdings in one company cannot pass 100%: when they
    # do, one source has named the same stake twice.
    direct: dict[str, float] = {}
    for (a, b), v in w.items():
        if a == group_node:
            direct[b] = direct.get(b, 0.0) + v
    if any(v > _OVER_100 for v in direct.values()):
        return None, set(), REASON_OVER_100

    # Self-ownership: a company's holding in itself is given back to its
    # other holders pro rata (T-Rank, integrated-ownership paper §3).
    self_share = {b: v for (a, b), v in w.items() if a == b}
    for s in self_share.values():
        if s >= 1.0 - 1e-12:
            return None, set(), REASON_SELF_OWNED
    adj: dict[tuple[str, str], float] = {}
    for (a, b), v in w.items():
        if a == b:
            continue
        s = self_share.get(b, 0.0)
        adj[(a, b)] = v / (1.0 - s) if s else v

    # Only nodes on a path from the group to the target matter.
    out_edges: dict[str, list[tuple[str, float]]] = {}
    in_edges: dict[str, list[tuple[str, float]]] = {}
    for (a, b), v in adj.items():
        out_edges.setdefault(a, []).append((b, v))
        in_edges.setdefault(b, []).append((a, v))
    down: set[str] = set()
    stack = [group_node]
    while stack:
        n = stack.pop()
        for b, _ in out_edges.get(n, ()):
            if b not in down:
                down.add(b)
                stack.append(b)
    up: set[str] = set()
    stack = [target]
    while stack:
        n = stack.pop()
        for a, _ in in_edges.get(n, ()):
            if a not in up:
                up.add(a)
                stack.append(a)
    if target not in down:
        return None, set(), REASON_NO_PATH
    # Nodes that lead back into the owner count too, for the share returned.
    up_back: set[str] = set()
    stack = [a for a in back if a in down]
    up_back.update(stack)
    while stack:
        n = stack.pop()
        for a, _ in in_edges.get(n, ()):
            if a not in up_back:
                up_back.add(a)
                stack.append(a)
    nodes = (down & (up | up_back)) | {target}

    # Fixed point: I(x) = Σ_y I(y)·w(y,x), with I(group) = 1. It converges
    # whenever every company on a cycle has some holder outside the cycle.
    value = {n: 0.0 for n in nodes}
    for _ in range(MAX_ITERATIONS):
        delta = 0.0
        for n in nodes:
            total = 0.0
            for a, v in in_edges.get(n, ()):
                if a == group_node:
                    total += v
                elif a in value:
                    total += value[a] * v
            delta = max(delta, abs(total - value[n]))
            value[n] = total
        if delta < TOLERANCE:
            break
    else:
        return None, set(), REASON_NOT_CONVERGED
    result = value[target]
    returned = sum(value.get(a, 0.0) * v for a, v in back.items())
    if returned >= 1.0 - 1e-12:
        return None, set(), REASON_NOT_CONVERGED
    if returned > 0:
        result /= 1.0 - returned
    if result > _OVER_100:
        return None, set(), REASON_OVER_100
    return min(result, 1.0), (nodes & up) - {target}, None


def _unstated(e: Edge) -> bool:
    """An edge that states no share: no low end and no high end."""
    return e.low <= 0.0 and e.high is None


def _widest(prev: Edge | None, e: Edge) -> Edge:
    """Two readings of one holding as one: the higher of each end, never the
    sum. A reading that states no share gives way to one that does."""
    if prev is None or (_unstated(prev) and not _unstated(e)):
        return e
    if _unstated(e):
        return prev
    high = None if prev.high is None or e.high is None else max(prev.high, e.high)
    beside = max((x.beside for x in (prev, e) if x.beside is not None), default=None)
    return Edge(
        e.owner, e.owned, max(prev.low, e.low), high, prev.indirect and e.indirect, beside
    )


def _together(own: Edge | None, e: Edge) -> Edge:
    """A holder's direct stake and its indirect one as one holding.

    Where one filing states both ("30% directly, 40% indirectly") it does not
    say whether they overlap, so they are a range: at least the larger, at
    most the two added. Stated in separate filings, they may be one holding
    reported twice, and the larger is used."""
    if own is None or e.beside is None or _unstated(own):
        return _widest(own, e)
    high = None
    if own.high is not None and e.high is not None:
        high = min(1.0, max(own.high, e.beside + e.high))
    return Edge(e.owner, e.owned, max(own.low, e.low), high)


#: One interest's share as (low, high) fractions, None when it states none,
#: and whether the source calls it indirect.
Reading = tuple[tuple[float, float | None] | None, bool]


def filed_edges(owner: str, owned: str, readings: Iterable[Reading]) -> list[Edge]:
    """The interests of one filing as edges, each indirect one marked with
    the direct share it is stated beside."""
    edges = [Edge(owner, owned, *(b or (0.0, None)), indirect) for b, indirect in readings]
    direct = [
        1.0 if e.high is None else e.high
        for e in edges if not e.indirect and not _unstated(e)
    ]
    if not direct:
        return edges
    return [
        replace(e, beside=max(direct)) if e.indirect and not _unstated(e) else e for e in edges
    ]


def filed_share(readings: Iterable[Reading]) -> tuple[float, float | None] | None:
    """What one filing says its holder has in all, as (low, high) fractions:
    the largest reading, or a range where it states a direct and an indirect
    share. None when it states no share."""
    direct: Edge | None = None
    indirect: Edge | None = None
    for e in filed_edges("", "", readings):
        if e.indirect:
            indirect = _widest(indirect, e)
        else:
            direct = _widest(direct, e)
    both = direct if indirect is None else _together(direct, indirect)
    return None if both is None or _unstated(both) else (both.low, both.high)


#: What is left of an indirect stake once its chain is taken off, below which
#: the chain explains all of it: half a hundredth of a percentage point, the
#: rounding of a filed percentage.
_EXPLAINED = 5e-5


def _chain_share(
    pairs: dict[tuple[str, str], Edge], owner: str, owned: str, high: bool
) -> float:
    """What ``owner`` holds of ``owned`` through the companies between them,
    leaving out any stake it is stated to hold in ``owned`` itself. 0 when no
    chain reaches it, or none that states its shares at this end."""
    weights = {
        k: ((e.high or 0.0) if high else e.low)
        for k, e in pairs.items() if k != (owner, owned)
    }
    value, _, reason = _solve(frozenset({owner}), owned, weights)
    if reason == REASON_OVER_100:
        return 1.0
    return value or 0.0


def resolve_indirect(
    edges: Iterable[Edge],
) -> tuple[list[Edge], dict[tuple[str, str], tuple[float, float]]]:
    """One edge per (owner, owned) pair, each indirect stake counted once.

    A source may state a stake as *indirect* and also state the chain it is
    held through: Pat holds 30% of T indirectly, Pat owns A, A holds 30% of
    T. That is one holding of 30%, not 60%. The stake is reduced by what the
    chain already gives, so the total is the larger of the two readings, and
    it is dropped when the chain explains all of it. A stake larger than its
    chain keeps the rest: the source may know a route it does not state.
    What is left beside a direct stake of the same filing makes a range
    (``_together``).

    Also returns, for each indirect stake with a chain, the chain's own share
    (low, high), for a caller that counts a chain by another rule (the
    sanctions 50% rule counts a caught company in full)."""
    direct: dict[tuple[str, str], Edge] = {}
    indirect: dict[tuple[str, str], Edge] = {}
    for e in edges:
        side = indirect if e.indirect else direct
        side[(e.owner, e.owned)] = _widest(side.get((e.owner, e.owned)), e)
    pairs = dict(direct)
    for key, e in indirect.items():
        pairs[key] = _together(direct.get(key), e)

    # Nearest the top first: a chain is read after the stakes on it are.
    owners: dict[str, set[str]] = {}
    for a, b in pairs:
        owners.setdefault(b, set()).add(a)

    def above(node: str) -> set[str]:
        seen: set[str] = set()
        stack = [node]
        while stack:
            for a in owners.get(stack.pop(), ()):
                if a not in seen:
                    seen.add(a)
                    stack.append(a)
        return seen

    depth = {owned: len(above(owned)) for _, owned in indirect}
    chains: dict[tuple[str, str], tuple[float, float]] = {}
    for key in sorted(indirect, key=lambda k: (depth[k[1]], k)):
        owner, owned = key
        if owner == owned:
            continue
        low = _chain_share(pairs, owner, owned, high=False)
        high = _chain_share(pairs, owner, owned, high=True)
        if low <= 0.0 and high <= 0.0:
            continue
        chains[key] = (low, high)
        rest = _less(indirect[key], low, high)
        own = direct.get(key)
        if rest is not None:
            pairs[key] = _together(own, rest)
        elif own is not None and not _unstated(own):
            pairs[key] = own
        else:
            del pairs[key]
    return list(pairs.values()), chains


def _less(e: Edge, low: float, high: float) -> Edge | None:
    """``e`` less what is counted elsewhere at each end; None when nothing is
    left. An indirect stake with no share adds nothing to a chain that has one."""
    if _unstated(e):
        return None if low > 0.0 else e
    lo = max(0.0, e.low - low)
    hi = None if e.high is None else max(0.0, e.high - high)
    lo = lo if lo > _EXPLAINED else 0.0
    if hi is not None and hi <= _EXPLAINED:
        hi = 0.0
    if lo == 0.0 and hi == 0.0:
        return None
    return Edge(e.owner, e.owned, lo, hi, True, e.beside)


def integrated_ownership(
    edges: Iterable[Edge], group: Iterable[str], target: str
) -> Integrated:
    """How much of ``target`` the ``group`` holds, directly and through
    companies it holds, as a percentage interval.

    One edge per (owner, owned) pair is used: when a source repeats a pair,
    the widest reading is kept (the higher of each end), never the sum —
    two statements of one pair are one holding reported twice. A reading
    that states no share at all gives way to one that does: MARMINT OÜ's
    beneficial-owner entry (no share) beside its 100% shareholding is one
    holding of 100%, not "at least 100%". Pass the edges through
    ``resolve_indirect`` first when the source marks indirect stakes."""
    members = frozenset(group)
    pairs: dict[tuple[str, str], Edge] = {}
    for e in edges:
        pairs[(e.owner, e.owned)] = _widest(pairs.get((e.owner, e.owned)), e)
    if not members or target in members:
        return Integrated(reason=REASON_NO_PATH)

    low_w = {k: e.low for k, e in pairs.items()}
    lo, lo_nodes, lo_reason = _solve(members, target, low_w)
    if lo_reason == REASON_NO_PATH:
        return Integrated(reason=REASON_NO_PATH)
    if lo is None:
        return Integrated(reason=lo_reason)

    # The high end needs every edge on a counted path to state one. Paths
    # are read from the topology (any edge, stated or not), so an unstated
    # edge on a path makes the figure "at least".
    topo_w = {k: 1.0 for k in pairs}
    _, path_nodes, topo_reason = _solve_topology(members, target, topo_w)
    on_path = path_nodes | members | {target}
    unstated = any(
        e.high is None
        for (a, b), e in pairs.items()
        if a in on_path and b in on_path and b not in members
    )
    hi: float | None = None
    if not unstated:
        high_w = {k: (e.high if e.high is not None else 0.0) for k, e in pairs.items()}
        hi_val, _, hi_reason = _solve(members, target, high_w)
        if hi_val is not None:
            hi = hi_val
        elif hi_reason == REASON_OVER_100:
            hi = 1.0  # a band's high ends can pass 100% together; cap it
        else:
            unstated = True

    if lo <= 0.0 and hi is None:
        return Integrated(reason=REASON_NO_SHARES, incomplete=True, via=sorted(path_nodes))
    return Integrated(
        minimum=round(lo * 100.0, 6),
        maximum=None if hi is None else round(max(hi, lo) * 100.0, 6),
        incomplete=hi is None,
        via=sorted(path_nodes),
    )


def _solve_topology(
    group: frozenset[str], target: str, weights: dict[tuple[str, str], float]
) -> tuple[None, set[str], str | None]:
    """Nodes on any path from the group to the target, whatever the shares."""
    group_node = "\x00group"
    out_edges: dict[str, set[str]] = {}
    in_edges: dict[str, set[str]] = {}
    for (a, b) in weights:
        if b in group or a == b:
            continue
        src = group_node if a in group else a
        out_edges.setdefault(src, set()).add(b)
        in_edges.setdefault(b, set()).add(src)
    down: set[str] = set()
    stack = [group_node]
    while stack:
        n = stack.pop()
        for b in out_edges.get(n, ()):
            if b not in down:
                down.add(b)
                stack.append(b)
    up: set[str] = set()
    stack = [target]
    while stack:
        n = stack.pop()
        for a in in_edges.get(n, ()):
            if a not in up:
                up.add(a)
                stack.append(a)
    if target not in down:
        return None, set(), REASON_NO_PATH
    return None, (down & up) - {target, group_node}, None


def percent_text(value: float) -> str:
    """67 → "67%", 16.666… → "16.67%"."""
    return f"{round(value, 2):g}%"


def figure_text(figure: dict[str, Any] | None) -> str | None:
    """An accumulated figure in words: "67%", "50–75%", "at least 24%",
    "up to 10%"; None when it states nothing."""
    if not figure:
        return None
    lo, hi = figure.get("minimum"), figure.get("maximum")
    if lo is None and hi is None:
        return None
    if lo is not None and hi is not None:
        if round(lo, 2) == round(hi, 2):
            return percent_text(lo)
        if lo <= 0:
            return f"up to {percent_text(hi)}"
        return f"{percent_text(lo)[:-1]}–{percent_text(hi)}"
    if lo is not None and lo > 0:
        return f"at least {percent_text(lo)}"
    return None
