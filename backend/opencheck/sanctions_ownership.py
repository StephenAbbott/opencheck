"""The sanctions 50% rule, computed per regime (Phase 342).

Whether the parties a lookup found designated hold enough of the company,
between them or alone, to meet a sanctions regime's *ownership* test — OFAC's
50 Percent Rule, the EU's and the UK's "owned" limb — computed from the
shareholdings the sources state. The method is T-Rank's (the 50% rule
paper, docs.trank.no/white_papers, equations 1–5): sum what the designated
parties hold, mark every company that crosses the threshold as caught, let a
caught company's own holdings count, and repeat until nothing changes.

Stephen's decisions on the ticket (15 Oct 2026), each one a rule here:

* **A risk signal only when the low end meets the test.**
  ``SANCTIONS_OWNERSHIP_TEST`` fires when the *lowest* reading of every stake
  meets a regime's threshold, every party in the sum is designated under
  that regime, and each of them was matched on an identifier or with
  corroboration. "May meet" — the high ends meet it, or a name-only match
  would tip it — is ``SANCTIONS_OWNERSHIP_TEST_POSSIBLE``, context only.
* **Four regimes, computed separately, reported side by side.**

  - OFAC: 50% or more, blocked persons' holdings added together. A company
    caught by the rule is itself blocked, and its holdings count *in full*
    — never multiplied down the chain (OFAC's 2014 guidance).
  - EU: 50% or more of the proprietary rights, designated persons' holdings
    added together (Council Best Practices, 2024).
  - UK: more than 50%, held by *one* designated person, directly or through
    companies it owns more than 50% of. No aggregation across designated
    persons (OFSI's guidance; a joint arrangement is not read from records).
  - Canada (the Canadian sanctions 50% rule ticket, 12 Nov 2026): SEMA
    s.2.1 / JVCFOA s.2.01 — a listed person controls an entity it holds 50%
    or more of the shares **or** 50% or more of the voting rights in, and
    Global Affairs Canada's 2026 guidance adds listed persons' positions
    together. A controlled entity's property is deemed the listed person's,
    so a caught company's holdings count in full, as for OFAC. Shares and
    votes are two limbs, each summed on its own and never added to each
    other. The statute's board limb (s.2.1(2)(b), able to change the board)
    is read from ``appointmentOfBoard`` and is **context only** — it can
    make the result "may meet", never "meets". The direction limb (c) is not
    computed. Only the SEMA/JVCFOA lists count (``ca_dfatd_sema_sanctions``,
    ``ca_sema_sanctions_news``); FACFOA, the Criminal Code terrorist list and
    UN listings are other instruments.
* **EU and UK control is context, never a finding** (Stephen, 23 Dec 2026,
  reversing the shares-only choice of 12 Nov 2026). Both regimes also catch a
  company a designated person *controls*: more than half the voting rights, or
  the right to appoint or remove most of the board (UK: regulation 7(2) of the
  Russia Regulations and its equivalents; EU: Council Best Practices, ST
  11623/24). Where the records state either, directly or through companies,
  the result is "may meet" and the row says ``test: control``. It is read one
  holder at a time and never makes a result "meets": the EU's presumption can
  be rebutted. OFAC's rule is ownership only (FAQ 398), so votes and board
  power are never read for it.
* **Identifier matches count; name-only matches do not.** A designated party
  is counted when its OpenSanctions match rests on a shared identifier or on
  corroboration (a person's birth year or nationality; a company's country is
  not enough, see ``match_basis``). A name-only match is
  listed as "would meet the test if the match is confirmed", never summed.
* **The regime comes from the record's datasets.** A party on ``eu_fsf`` only
  is designated for the EU test only (``REGIME_DATASETS``).
* **What records cannot show is not computed.** Control by agreement, by
  influence or in practice (EU, UK) and Canada's direction limb are left out,
  and every surface says so.
* **Per source, never across sources.** Each source's shareholdings are
  computed on their own, as in Phase 339; two sources' stakes are never
  added. GLEIF and MEIP edges are not ownership and are left out.
* **One stake per holder per company per source.** When a source states the
  same holding twice, the larger reading is used; the two are never added.
  Where one filing states a direct and an indirect share, it does not say
  whether they overlap: the stake runs from the larger to the two added, so
  the added figure can make "may meet" and never "meets" (``_together``).
* **A person's percentage in Nigeria's register is a claim** (the MTN Nigeria
  ticket, Stephen, 28 Dec 2026). That register names executives for shares
  their company's parent holds, so the percentage is the most the person can
  hold and never the least: it can make "may meet" and never "meets"
  (``register_claims``). Companies filed there are read as anywhere else.

``SANCTIONS_CONTROLLED`` (OpenSanctions' ``sanction.control`` topic) is
unchanged: that is the publisher's own judgement, this is OpenCheck's
arithmetic, and the two are shown side by side.

Pure: signals and statements in, at most one signal out. Deliberately
separate from ``integrated_ownership``, whose multiplied figure stays context
and is never read here (``tests/test_sanctions_ownership_phase342.py``).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from . import signal_fold
from .bods.components import without_summaries
from .bods.lifecycle import interest_ended, record_closed
from .ui_dates import ui_date
from .bods.refs import resolver
from .integrated_ownership import (
    EXCLUDED_DESCRIPTIONS,
    EXCLUDED_SOURCES,
    canonical_names,
    holder_canon,
    source_key,
)
from .ownership_math import Edge, percent_text, resolve_indirect
from .register_claims import CAC_REGISTER, claiming_register
from .risk import (
    SANCTIONS_OWNERSHIP_TEST,
    SANCTIONS_OWNERSHIP_TEST_POSSIBLE,
    RiskSignal,
)

METHOD = "sanctions_ownership_test"
METHOD_URL = "https://docs.trank.no/white_papers"
METHOD_CREDIT = (
    "Method: the 50% rule as published by T-Rank (https://docs.trank.no/white_papers)."
)

#: How the test is carried out, in plain words — printed under every table.
METHOD_DESCRIPTION = (
    "Computed by OpenCheck from the shareholdings the sources state, one source "
    "at a time: the holdings of parties designated under each regime are added "
    "(OFAC, EU, Canada) or taken one designated party at a time (UK); a company "
    "they hold enough of counts as caught, and its own holdings then count in "
    "full. For Canada the voting rights the sources state are a second limb, "
    "summed on their own and never added to the shares, and a designated "
    "party's power to appoint the board can make the result 'may meet', never "
    "'meets'. The lowest reading of every stake decides whether the test is met; "
    "the highest decides whether it may be. Only parties matched on an "
    "identifier or with corroboration are counted. For the EU and the UK, a "
    "designated party with more than half the voting rights, or the power to "
    "appoint the board, can also make the result 'may meet', never 'meets': that "
    "is a sign of control, read as context only. OFAC's rule is ownership only. "
    "A percentage Nigeria's register gives for a person can make the result 'may "
    "meet', never 'meets': companies there have filed an executive for shares "
    "their parent holds. "
    "Arithmetic on the records, not a determination that the company is sanctioned, blocked or "
    "frozen."
)
#: What the test leaves out, said wherever the result is shown. Phase 346
#: added the three OFAC points from FAQs 398–402 (checked 15 Oct 2026):
#: property blocked while the test was met stays blocked after a divestment
#: by the blocked persons themselves (FAQ 402) — OpenCheck reads current
#: holdings only; some programmes block on ownership *or control* by a
#: government with no 50% test (FAQ 398); and the Sectoral Sanctions
#: Identifications list, to which OFAC also applies the rule, is not read.
NOT_COMPUTED = (
    "Not computed: control that records do not show — the EU and UK also treat a "
    "company as caught when a designated person controls it by agreement, by "
    "directing it or in practice; OFAC licences and general licences; holdings that have ended — "
    "OFAC treats property blocked while the test was met as still blocked after "
    "the blocked persons themselves reduce their stake (FAQ 402), and OpenCheck "
    "reads current holdings only; programmes that block on ownership or control "
    "by a government without a 50% test (Cuba, Iran, North Korea, Syria, "
    "Venezuela and Crimea, FAQ 398); OFAC's Sectoral Sanctions "
    "Identifications list, which is outside this test; for Canada, the "
    "direction limb (a listed person able to direct the company's activities "
    "by any means), holdings passed to family members or associates after "
    "listing, which Global Affairs Canada presumes are still the listed "
    "person's, permits issued by Global Affairs Canada, and listings under "
    "other Canadian instruments (FACFOA, the Criminal Code, the United "
    "Nations Act); and deemed ownership does not reach a company that is "
    "itself a foreign state."
)
#: Where the OFAC reading comes from (FAQs 398–402 and the 2014 guidance).
OFAC_SOURCES = (
    "https://ofac.treasury.gov/faqs/topic/1521",
    "https://ofac.treasury.gov/faqs/401",
    "https://ofac.treasury.gov/media/6186/download?inline",
)

#: Where the Canadian reading comes from (read 12 Nov 2026).
CA_SOURCES = (
    "https://www.international.gc.ca/world-monde/international_relations-relations_internationales/sanctions/deemed-ownership-propriete-presumee.aspx?lang=eng",
    "https://laws-lois.justice.gc.ca/eng/acts/s-14.5/page-1.html",
    "https://laws-lois.justice.gc.ca/eng/acts/J-2.3/page-1.html",
)

#: The limb of a regime's test a result rests on. Canada's statute puts voting
#: rights in the same 50% limb as shares, and its board limb is read as context
#: only. For the EU and the UK votes and board power are the control test.
LIMB_SHARES = "shares"
LIMB_VOTES = "votes"
LIMB_BOARD = "board"
LIMB_WORDS = {
    LIMB_SHARES: "shares",
    LIMB_VOTES: "voting rights",
    LIMB_BOARD: "power to appoint the board",
}
VOTES_SUFFIX = " of the voting rights"
BOARD_TEXT = "can appoint or remove the board"

#: A row's ``test`` when it rests on the EU's or the UK's control test; absent
#: when it rests on the ownership test.
TEST_CONTROL = "control"
CONTROL_WORDS = "May meet the control test"

RESULT_MEETS = "meets"
RESULT_MAY_MEET = "may_meet"
RESULT_NOT_MET = "not_met"
RESULT_NONE = "no_designated_holder"

RESULT_WORDS = {
    RESULT_MEETS: "Meets the ownership test",
    RESULT_MAY_MEET: "May meet the ownership test",
    RESULT_NOT_MET: "Does not meet the ownership test",
    RESULT_NONE: "No party designated under this regime holds shares",
}

BASIS_IDENTIFIER = "identifier"
BASIS_CORROBORATED = "corroborated"
BASIS_NAME_ONLY = "name_only"
BASIS_WORDS = {
    BASIS_IDENTIFIER: "matched on an identifier",
    BASIS_CORROBORATED: "matched with corroboration",
    BASIS_NAME_ONLY: "name match only",
}
_BASIS_RANK = {BASIS_IDENTIFIER: 0, BASIS_CORROBORATED: 1, BASIS_NAME_ONLY: 2}

#: Signals whose evidence names a designated party: the related-party name
#: screen against OpenSanctions (``cross_check``). The listing's datasets ride
#: on the evidence since Phase 342.
_DESIGNATION_CODES = frozenset({"RELATED_SANCTIONED"})
_DESIGNATION_SOURCES = frozenset({"opensanctions"})

_EPS = 1e-9
#: Rounding of a filed percentage, as ``ownership_math`` allows it.
_EXPLAINED = 5e-5


@dataclass(frozen=True)
class Regime:
    key: str
    label: str
    rule: str
    threshold: float
    #: True: "or more" (≥); False: "more than" (>).
    inclusive: bool
    #: True: designated parties' holdings are added together.
    aggregate: bool
    datasets: frozenset[str]
    #: Canada: voting rights are a second numeric limb (never added to shares).
    votes: bool = False
    #: Canada: board power (``appointmentOfBoard``) can make it "may meet".
    board: bool = False
    #: EU and UK: votes and board power are read as control, context only.
    control: bool = False
    #: True: votes must be *more than* the threshold, whatever shares need.
    votes_majority: bool = False


def _control_of(regime: Regime) -> Regime:
    """The EU's or the UK's control test: a majority of the votes, or the
    board, one holder at a time."""
    return replace(regime, votes=True, board=True, aggregate=False, votes_majority=True)


#: OpenSanctions dataset names → regime. OFAC: the SDN list only — the 50
#: Percent Rule is about blocked persons; the non-SDN lists (``us_ofac_cons``)
#: carry their own, narrower directives and are not read as blocking. EU: the
#: Financial Sanctions Files and the Official Journal. UK: OFSI's
#: consolidated list and the FCDO's UK Sanctions List. Canada: the
#: Consolidated Canadian Autonomous Sanctions List (SEMA and JVCFOA) and
#: Global Affairs Canada's SEMA announcements, which can run ahead of it —
#: never ``ca_facfoa`` or ``ca_listed_terrorists`` (other Acts).
REGIMES: tuple[Regime, ...] = (
    Regime(
        "OFAC", "OFAC (US)",
        "50% or more, held by blocked persons together (OFAC's 50 Percent Rule)",
        0.5, True, True, frozenset({"us_ofac_sdn"}),
    ),
    Regime(
        "EU", "EU",
        "50% or more of the proprietary rights, held by designated persons together; "
        "control by voting rights or board power read as 'may meet' only",
        0.5, True, True, frozenset({"eu_fsf", "eu_journal_sanctions", "eu_sanctions_map"}),
        control=True,
    ),
    Regime(
        "UK", "UK",
        "more than 50%, held by one designated person directly or through "
        "companies it owns (no aggregation across designated persons); control "
        "by voting rights or board power read as 'may meet' only",
        0.5, False, False, frozenset({"gb_hmt_sanctions", "gb_fcdo_sanctions"}),
        control=True,
    ),
    Regime(
        "CA", "Canada",
        "50% or more of the shares, or 50% or more of the voting rights, held by "
        "listed persons together (SEMA s.2.1, JVCFOA s.2.01); board power read "
        "as 'may meet' only",
        0.5, True, True, frozenset({"ca_dfatd_sema_sanctions", "ca_sema_sanctions_news"}),
        votes=True, board=True,
    ),
)
REGIME_DATASETS: dict[str, frozenset[str]] = {r.key: r.datasets for r in REGIMES}
_ALL_REGIME_DATASETS: frozenset[str] = frozenset().union(*REGIME_DATASETS.values())


def regimes_for(datasets: Iterable[str]) -> list[str]:
    """The regimes a listing's OpenSanctions datasets designate it under."""
    ds = {str(d) for d in datasets or ()}
    return [r.key for r in REGIMES if r.datasets & ds]


# ----------------------------------------------------------------------
# Stakes
# ----------------------------------------------------------------------


@dataclass(frozen=True)
class Stake:
    """One holder's stake in one company, as an interval with exclusivity.

    ``lo_strict``: the stake is *more than* ``lo`` (an ``exclusiveMinimum``).
    ``hi`` None: no upper end is stated. ``hi_strict``: *less than* ``hi``.
    """

    lo: float
    lo_strict: bool
    hi: float | None
    hi_strict: bool

    def text(self) -> str:
        return stake_text(self.lo, self.lo_strict, self.hi, self.hi_strict)


def _num(share: Mapping[str, Any], key: str) -> float | None:
    v = share.get(key)
    if v is None or isinstance(v, bool):
        return None
    try:
        return max(0.0, min(float(v), 100.0)) / 100.0
    except (TypeError, ValueError):
        return None


def _share_stake(share: Any) -> Stake | None:
    """A BODS ``share`` object as a Stake; None when it states nothing."""
    if not isinstance(share, Mapping):
        return None
    exact = _num(share, "exact")
    if exact is not None:
        return Stake(exact, False, exact, False)
    lo, lo_strict = _num(share, "minimum"), False
    if lo is None:
        lo = _num(share, "exclusiveMinimum")
        lo_strict = lo is not None
    hi, hi_strict = _num(share, "maximum"), False
    if hi is None:
        hi = _num(share, "exclusiveMaximum")
        hi_strict = hi is not None
    if lo is None and hi is None:
        return None
    return Stake(lo or 0.0, lo_strict, hi, hi_strict)


_UNSTATED = Stake(0.0, False, None, False)


def _current_interests(stmt: Mapping[str, Any], as_of: str, itype: str) -> list[Mapping[str, Any]]:
    closed = record_closed(dict(stmt))
    rd = stmt.get("recordDetails")
    rd = rd if isinstance(rd, Mapping) else {}
    return [
        i for i in rd.get("interests") or []
        if isinstance(i, Mapping) and i.get("type") == itype
        and not interest_ended(dict(i), closed, as_of)
    ]


def _relationship_stake(
    stmt: Mapping[str, Any], as_of: str, itype: str = "shareholding",
    indirect: bool | None = None,
) -> Stake | None:
    """The current stake of one interest type (``shareholding`` by default,
    ``votingRights`` for Canada's votes limb) one relationship states, or
    None when it states none (roles, other interests, ended). ``indirect``:
    only the interests the source calls indirect (True), or the rest (False)."""
    current = [
        i for i in _current_interests(stmt, as_of, itype)
        if indirect is None or (i.get("directOrIndirect") == "indirect") == indirect
    ]
    if not current:
        return None
    best: Stake | None = None
    unstated = False
    for i in current:
        s = _share_stake(i.get("share"))
        if s is None:
            unstated = True
            continue
        best = s if best is None else _larger(best, s)
    if best is None:
        return _UNSTATED
    if unstated:
        return Stake(best.lo, best.lo_strict, None, False)
    return best


def _larger(a: Stake, b: Stake) -> Stake:
    lo, lo_s = max((a.lo, a.lo_strict), (b.lo, b.lo_strict))
    if a.hi is None or b.hi is None:
        return Stake(lo, lo_s, None, False)
    hi, hi_neg = max((a.hi, not a.hi_strict), (b.hi, not b.hi_strict))
    return Stake(lo, lo_s, hi, not hi_neg)


def _together(direct: Stake, indirect: Stake, beside: Stake) -> Stake:
    """A direct stake and an indirect one that a single filing states, as one:
    at least the larger, at most ``beside`` (that filing's direct share) and
    the indirect one added (``ownership_math._together``)."""
    most = _larger(direct, indirect)
    if most.hi is None or beside.hi is None or indirect.hi is None:
        return replace(most, hi=None, hi_strict=False)
    added = beside.hi + indirect.hi
    if added <= most.hi:
        return most
    strict = added <= 1.0 and (beside.hi_strict or indirect.hi_strict)
    return replace(most, hi=min(1.0, added), hi_strict=strict)


def stake_text(lo: float, lo_strict: bool, hi: float | None, hi_strict: bool) -> str:
    """A stake or a sum in words: "60%", "more than 25% up to 50%",
    "at least 10%", "share not stated"."""
    p_lo = percent_text(lo * 100)
    if hi is not None and abs(hi - lo) < _EPS and not lo_strict and not hi_strict:
        return p_lo
    low = ""
    if lo > _EPS or lo_strict:
        low = f"more than {p_lo}" if lo_strict else f"at least {p_lo}"
    if hi is None:
        return low or "share not stated"
    p_hi = percent_text(hi * 100)
    high = f"less than {p_hi}" if hi_strict else f"up to {p_hi}"
    return f"{low} {high}" if low else high


# ----------------------------------------------------------------------
# Designated parties
# ----------------------------------------------------------------------


@dataclass
class Designated:
    node: str
    name: str
    regimes: set[str] = field(default_factory=set)
    datasets: set[str] = field(default_factory=set)
    basis: str = BASIS_NAME_ONLY
    statement_ids: set[str] = field(default_factory=set)


def match_basis(evidence: Mapping[str, Any]) -> str:
    """How a related-party match was made: on an identifier, with
    corroboration, or on the name alone.

    A company matched on its name and a country is still read as a name match
    here. The related-party screens call the country corroboration (the
    company-name ticket, 24 Dec 2026), but counting it would let this test say
    "meets" where it said "may meet": Rosneft for Canada, on Rosneftegaz and
    the 10.7% a securities depository holds. That is Stephen's to decide."""
    if evidence.get("identifier_match"):
        return BASIS_IDENTIFIER
    if evidence.get("kind") == "entity" and evidence.get("corroboration") == ["country"]:
        return BASIS_NAME_ONLY
    if evidence.get("corroboration"):
        return BASIS_CORROBORATED
    return BASIS_NAME_ONLY


def designated_parties(
    signals: Iterable[Mapping[str, Any]],
    canon: Mapping[str, str],
    names: Mapping[str, str],
) -> dict[str, Designated]:
    """Canonical node → the designation the lookup's signals carry for it."""
    out: dict[str, Designated] = {}
    # Each match is weighed on its own: a folded signal's best match must not
    # confirm a party that reached the record by name alone.
    for sig in (m for s in signals for m in signal_fold.members(dict(s))):
        if (
            sig.get("code") not in _DESIGNATION_CODES
            or sig.get("source_id") not in _DESIGNATION_SOURCES
        ):
            continue
        ev = sig.get("evidence") or {}
        regimes = regimes_for(ev.get("datasets") or ())
        if not regimes:
            continue
        sids = [str(s) for s in ev.get("subject_statement_ids") or [] if s]
        if ev.get("subject_statement_id"):
            sids.append(str(ev["subject_statement_id"]))
        basis = match_basis(ev)
        for sid in dict.fromkeys(sids):
            node = canon.get(sid, sid)
            d = out.get(node)
            if d is None:
                name = names.get(node) or str(ev.get("search_name") or node)
                d = out[node] = Designated(node, name)
            d.regimes.update(regimes)
            # Only the lists that decide a regime — a record is on dozens.
            d.datasets.update(
                str(x) for x in ev.get("datasets") or () if str(x) in _ALL_REGIME_DATASETS
            )
            d.statement_ids.add(sid)
            if _BASIS_RANK[basis] < _BASIS_RANK[d.basis]:
                d.basis = basis
    return out


# ----------------------------------------------------------------------
# The propagation (T-Rank, equations 1–5)
# ----------------------------------------------------------------------


Edges = dict[tuple[str, str], Stake]  # (owner, owned) → stake, one source


@dataclass(frozen=True)
class _Indirect:
    """A stake a source calls indirect, whose chain it also states: one
    holding, never the stake and the chain added (``_stakes_in``)."""

    stake: Stake
    #: What the source states the same holder holds directly, if anything.
    direct: Stake | None
    #: The chain's own multiplied share, at each end.
    chain: tuple[float, float]
    #: The company's holders the chain passes through.
    through: frozenset[str]
    #: The direct share the same filing states, when one does.
    beside: Stake | None = None


@dataclass
class _Graph:
    """One source's current holdings: shares, voting rights and board power.
    OFAC reads the shares only."""

    shares: Edges = field(default_factory=dict)
    votes: Edges = field(default_factory=dict)
    board: set[tuple[str, str]] = field(default_factory=set)
    #: The holdings a register claims for a person (``register_claims``).
    claimed: set[tuple[str, str]] = field(default_factory=set)
    #: limb → the indirect stakes of that limb with a stated chain.
    indirect: dict[str, dict[tuple[str, str], _Indirect]] = field(default_factory=dict)

    def limbs(self, regime: Regime) -> list[tuple[str, Edges]]:
        out = [(LIMB_SHARES, self.shares)]
        if regime.votes:
            out.append((LIMB_VOTES, self.votes))
        return out

    def pairs(self, regime: Regime) -> set[tuple[str, str]]:
        pairs = set(self.shares)
        if regime.votes:
            pairs |= set(self.votes)
        if regime.board:
            pairs |= self.board
        return pairs


def _passes(total: float, strict: bool, regime: Regime) -> bool:
    """Does a low-end sum (strictly above ``total`` when ``strict``) meet it?"""
    t = regime.threshold
    if total > t + _EPS:
        return True
    if abs(total - t) <= _EPS:
        return regime.inclusive or strict
    return False


def _may_pass(total: float | None, strict: bool, regime: Regime) -> bool:
    """Can a high-end sum (strictly below ``total`` when ``strict``; None for
    no stated upper end) meet it?"""
    if total is None:
        return True
    t = regime.threshold
    if total > t + _EPS:
        return True
    if abs(total - t) <= _EPS:
        return regime.inclusive and not strict
    return False


def _rest(stake: Stake, low: float, high: float | None) -> Stake | None:
    """``stake`` less what is already counted at each end (``high`` None: no
    upper end), or None when nothing is left."""
    if stake.lo <= _EPS and stake.hi is None and not stake.lo_strict:
        return None if low > _EPS else stake  # no share stated: adds nothing
    lo = max(0.0, stake.lo - low)
    lo = lo if lo > _EXPLAINED else 0.0
    hi = stake.hi
    if hi is not None:
        hi = 0.0 if high is None else max(0.0, hi - high)
        hi = hi if hi > _EXPLAINED else 0.0
    if lo == 0.0 and hi == 0.0:
        return None
    return Stake(lo, stake.lo_strict and lo > 0.0, hi, stake.hi_strict and bool(hi))


def _stakes_in(graph: _Graph, limb: str, x: str, group: set[str]) -> Edges:
    """What each member of ``group`` holds of ``x``, one holding counted once.

    An indirect stake is the same holding as the chain it is held through, so
    it counts only for what the chain does not already give: the larger of
    the chain's multiplied share and the stakes of the companies on it that
    are in the group (a caught company's stake counts in full)."""
    edges = _limb_edges(graph, limb)
    found = graph.indirect.get(limb, {})
    out: Edges = {}
    for (owner, owned), stake in edges.items():
        if owned != x or owner not in group:
            continue
        i = found.get((owner, owned))
        if i is None:
            out[(owner, owned)] = stake
            continue
        counted = [
            edges[(m, x)] if (m, x) not in found else found[(m, x)].direct
            for m in sorted(i.through & group)
        ]
        lo, _ = _sum([s for s in counted if s is not None], high=False)
        hi, _ = _sum([s for s in counted if s is not None], high=True)
        rest = _rest(
            i.stake, max(i.chain[0], lo or 0.0), None if hi is None else max(i.chain[1], hi)
        )
        parts = [s for s in (i.direct, rest) if s is not None]
        if parts:
            if len(parts) == 1:
                out[(owner, owned)] = parts[0]
            elif i.beside is not None:
                out[(owner, owned)] = _together(parts[0], parts[1], i.beside)
            else:
                out[(owner, owned)] = _larger(*parts)
    return out


def _sum(stakes: list[Stake], high: bool) -> tuple[float | None, bool]:
    if high:
        if any(s.hi is None for s in stakes):
            return None, False
        return min(1.0, sum(s.hi or 0.0 for s in stakes)), any(s.hi_strict for s in stakes)
    return min(1.0, sum(s.lo for s in stakes)), any(s.lo_strict for s in stakes)


def _crosses(stakes: list[Stake], regime: Regime, high: bool) -> bool:
    if not stakes:
        return False
    total, strict = _sum(stakes, high)
    if high:
        return _may_pass(total, strict, regime)
    assert total is not None
    return _passes(total, strict, regime)


def _limb_for(
    graph: _Graph, x: str, caught: set[str], regime: Regime, high: bool,
) -> str | None:
    """The limb on which the caught set holds enough of ``x``, or None.
    Shares first, then votes (each summed alone — never added to each
    other); board power only on the high reading, so it can make a result
    "may meet" and never "meets"."""
    for limb, _ in graph.limbs(regime):
        stakes = list(_stakes_in(graph, limb, x, caught).values())
        majority = limb == LIMB_VOTES and regime.votes_majority
        if _crosses(stakes, replace(regime, inclusive=False) if majority else regime, high):
            return limb
    if regime.board and high and any(o in caught for (o, y) in graph.board if y == x):
        return LIMB_BOARD
    return None


def _caught(graph: _Graph, roots: set[str], regime: Regime, high: bool) -> set[str]:
    """Every node the roots hold enough of, repeated to a fixed point. The
    roots count as blocked; a caught company's holdings count in full."""
    caught = set(roots)
    targets = {owned for _, owned in graph.pairs(regime)}
    for _ in range(len(targets) + 1):
        added = {
            x for x in targets
            if x not in caught and _limb_for(graph, x, caught, regime, high) is not None
        }
        if not added:
            break
        caught |= added
    return caught


def _caught_for(graph: _Graph, parties: set[str], regime: Regime, high: bool) -> list[set[str]]:
    """The caught sets: one for all parties together (OFAC, EU, Canada), one
    per designated party (UK — no aggregation across designated persons)."""
    if regime.aggregate:
        return [_caught(graph, parties, regime, high)] if parties else []
    return [_caught(graph, {p}, regime, high) for p in sorted(parties)]


@dataclass
class _Outcome:
    met: bool
    group: set[str]
    limb: str = LIMB_SHARES


def _outcome(graph: _Graph, parties: set[str], subject: str, regime: Regime, high: bool) -> _Outcome:
    groups = _caught_for(graph, parties, regime, high)
    hits = [g for g in groups if subject in g]
    if hits:
        g = hits[0]
        limb = _limb_for(graph, subject, g - {subject}, regime, high) or LIMB_SHARES
        return _Outcome(True, g, limb)
    # Not met: report the group and limb holding most of the subject at the
    # low end.
    best: tuple[float, str, set[str]] = (-1.0, LIMB_SHARES, set())
    for g in groups:
        for limb, _ in graph.limbs(regime):
            held = sum(s.lo for s in _stakes_in(graph, limb, subject, g).values())
            if held > best[0] + _EPS:
                best = (held, limb, g)
    return _Outcome(False, best[2], best[1])


def _control(graph: _Graph, parties: set[str], subject: str, regime: Regime) -> _Outcome | None:
    """Who may control the subject by votes or board power, or None.

    One holder at a time: two holders' votes are not control unless they act
    together, which records do not say. A company the parties already own
    enough of is a holder too."""
    owned = {n for g in _caught_for(graph, parties, regime, high=True) for n in g}
    test = _control_of(regime)
    for root in [*sorted(parties), *sorted(owned - parties)]:
        found = _outcome(graph, {root}, subject, test, high=True)
        if found.met:
            return found
    return None


def _upstream(graph: _Graph, regime: Regime, target: str) -> set[str]:
    owners: dict[str, set[str]] = {}
    for owner, owned in graph.pairs(regime):
        owners.setdefault(owned, set()).add(owner)
    seen: set[str] = set()
    stack = [target]
    while stack:
        n = stack.pop()
        for o in owners.get(n, ()):
            if o not in seen:
                seen.add(o)
                stack.append(o)
    seen.discard(target)
    return seen


_SUBJECT = "\x00subject"


def _source_graphs(
    statements: list[dict[str, Any]],
    subject_ids: Iterable[str],
    canon: Mapping[str, str],
    as_of: str,
) -> tuple[dict[str, _Graph], dict[str, str]]:
    """source key → its current shares, votes and board power, and source
    key → label. A chain's summary relationship is left out: the filings it is
    assembled from are read."""
    statements = without_summaries(statements)
    canon = holder_canon(statements, canon, as_of)
    resolve = resolver(statements)
    subjects = {canon.get(s, s) for s in subject_ids if s}

    def node(raw: Any) -> str:
        sid = resolve(raw)
        if not sid:
            return ""
        c = canon.get(sid, sid)
        return _SUBJECT if c in subjects else c

    people = {node(s.get("statementId")) for s in statements if s.get("recordType") == "person"}
    by_source: dict[str, _Graph] = {}
    # source key → limb → its readings, direct (False) and indirect (True)
    read: dict[str, dict[str, dict[bool, Edges]]] = {}
    # source key → limb → the direct share filed with an indirect one
    beside: dict[str, dict[str, Edges]] = {}
    labels: dict[str, str] = {}
    for s in statements:
        if s.get("recordType") != "relationship":
            continue
        src_raw = s.get("source")
        src: Mapping[str, Any] = src_raw if isinstance(src_raw, Mapping) else {}
        if str(src.get("opencheckSourceId") or "") in EXCLUDED_SOURCES or (
            str(src.get("description") or "").strip() in EXCLUDED_DESCRIPTIONS
        ):
            continue
        rd_raw = s.get("recordDetails")
        rd: Mapping[str, Any] = rd_raw if isinstance(rd_raw, Mapping) else {}
        owned, owner = node(rd.get("subject")), node(rd.get("interestedParty"))
        if not owned or not owner or owned == owner:
            continue
        stakes = {
            (limb, side): _relationship_stake(s, as_of, itype, side)
            for limb, itype in ((LIMB_SHARES, "shareholding"), (LIMB_VOTES, "votingRights"))
            for side in (False, True)
        }
        claimed = claiming_register(s) is not None and owner in people
        if claimed:
            stakes = {k: v and replace(v, lo=0.0, lo_strict=False) for k, v in stakes.items()}
        board = bool(_current_interests(s, as_of, "appointmentOfBoard"))
        if not board and all(v is None for v in stakes.values()):
            continue
        key, label = source_key(s)
        labels.setdefault(key, label)
        graph = by_source.setdefault(key, _Graph())
        if claimed:
            graph.claimed.add((owner, owned))
        for (limb, side), value in stakes.items():
            if value is None:
                continue
            edges = read.setdefault(key, {}).setdefault(limb, {}).setdefault(side, {})
            prev = edges.get((owner, owned))
            edges[(owner, owned)] = value if prev is None else _one_reading(prev, value)
        for limb in (LIMB_SHARES, LIMB_VOTES):
            own, rest = stakes[(limb, False)], stakes[(limb, True)]
            if own in (None, _UNSTATED) or rest in (None, _UNSTATED):
                continue
            assert own is not None
            filed = beside.setdefault(key, {}).setdefault(limb, {})
            was = filed.get((owner, owned))
            filed[(owner, owned)] = own if was is None else _larger(was, own)
        if board:
            graph.board.add((owner, owned))
    for key, limbs in read.items():
        for limb, sides in limbs.items():
            _fill(
                by_source[key], limb, sides.get(False, {}), sides.get(True, {}),
                beside.get(key, {}).get(limb, {}),
            )
    return by_source, labels


def _one_reading(a: Stake, b: Stake) -> Stake:
    """Two readings of one holding: the larger, a reading with no share giving
    way to one that states it."""
    if a == _UNSTATED:
        return b
    return a if b == _UNSTATED else _larger(a, b)


def _fill(
    graph: _Graph, limb: str, direct: Edges, indirect: Edges, beside: Edges
) -> None:
    """One limb of one source: every stake, and which of the indirect ones
    the source also states a chain for."""
    edges = _limb_edges(graph, limb)
    edges.update(direct)
    for pair, stake in indirect.items():
        if pair in beside:
            edges[pair] = _together(direct[pair], stake, beside[pair])
        else:
            edges[pair] = _one_reading(direct[pair], stake) if pair in direct else stake
    if not indirect:
        return
    _, chains = resolve_indirect([
        Edge(o, x, s.lo, s.hi, side, _high_of(beside.get((o, x))) if side else None)
        for side, stakes in ((False, direct), (True, indirect))
        for (o, x), s in stakes.items()
    ])
    holds: dict[str, set[str]] = {}
    for o, x in edges:
        holds.setdefault(o, set()).add(x)
    found = graph.indirect.setdefault(limb, {})
    for (owner, owned), stake in indirect.items():
        reached: set[str] = set()
        stack = [owner]
        while stack:
            for y in holds.get(stack.pop(), ()):
                if y != owned and y != owner and y not in reached:
                    reached.add(y)
                    stack.append(y)
        through = frozenset(y for y in reached if (y, owned) in edges)
        if through:
            found[(owner, owned)] = _Indirect(
                stake, direct.get((owner, owned)), chains.get((owner, owned), (0.0, 0.0)), through,
                beside.get((owner, owned)),
            )


def _high_of(stake: Stake | None) -> float | None:
    """The most a stake can be; None when there is no stake."""
    return None if stake is None else 1.0 if stake.hi is None else stake.hi


# ----------------------------------------------------------------------
# The test, per regime and per source
# ----------------------------------------------------------------------


def _rests_on_claim(graph: _Graph, group: set[str]) -> bool:
    """Is a holding inside ``group`` one a register only claims?"""
    return any(o in group and (x in group or x == _SUBJECT) for o, x in graph.claimed)


def _claimed_text(stake: Stake, limb: str) -> str:
    """The percentage as the register files it: "73.39% as filed"."""
    if stake.hi is None:
        return _limb_text(stake, limb)
    text = percent_text(stake.hi * 100)
    return f"{_votes_text(text) if limb == LIMB_VOTES else text} as filed"


_BOARD_STAKE = Stake(0.0, False, None, False)


def _limb_edges(graph: _Graph, limb: str) -> dict[tuple[str, str], Stake]:
    if limb == LIMB_VOTES:
        return graph.votes
    if limb == LIMB_BOARD:
        return {pair: _BOARD_STAKE for pair in graph.board}
    return graph.shares


def _limb_text(stake: Stake, limb: str) -> str:
    if limb == LIMB_BOARD:
        return BOARD_TEXT
    text = stake.text()
    return _votes_text(text) if limb == LIMB_VOTES else text


def _votes_text(text: str) -> str:
    return "voting rights, " + text if text == _UNSTATED.text() else text + VOTES_SUFFIX


def _holders(
    graph: _Graph, group: set[str], designated: Mapping[str, Designated],
    names: Mapping[str, str], regime: Regime, limb: str = LIMB_SHARES,
) -> list[dict[str, Any]]:
    """The subject's direct holders inside ``group`` on the limb the result
    rests on, with why each counts."""
    edges = _limb_edges(graph, limb)
    rows: list[dict[str, Any]] = []
    if limb != LIMB_BOARD:
        edges = _stakes_in(graph, limb, _SUBJECT, group)
    for (owner, owned), stake in sorted(edges.items()):
        if owned != _SUBJECT or owner not in group:
            continue
        d = designated.get(owner)
        row: dict[str, Any] = {
            "party": owner,
            "name": names.get(owner) or (d.name if d else owner),
            "stake": (_claimed_text if (owner, owned) in graph.claimed and limb != LIMB_BOARD
                      else _limb_text)(stake, limb),
            "minimum": round(stake.lo * 100, 4),
            "maximum": None if stake.hi is None else round(stake.hi * 100, 4),
        }
        if limb != LIMB_SHARES:
            row["limb"] = limb
        if d is not None:
            row["designated"] = True
            row["basis"] = d.basis
        else:
            row["designated"] = False
            # A caught company: who holds enough of it, at this end, on each
            # limb the regime reads.
            held_by: list[dict[str, Any]] = []
            for lb, _ in graph.limbs(regime):
                for (o, _x), s in sorted(_stakes_in(graph, lb, owner, group).items()):
                    if o != owner:
                        words = _claimed_text if (o, _x) in graph.claimed else _limb_text
                        held_by.append({"name": names.get(o) or o, "stake": words(s, lb)})
            if regime.board:
                for o, x in sorted(graph.board):
                    if x == owner and o in group:
                        held_by.append({"name": names.get(o) or o, "stake": BOARD_TEXT})
            row["held_by"] = held_by
        rows.append(row)
    rows.sort(key=lambda r: (-r["minimum"], r["name"].casefold(), r["party"]))
    return rows


def _figure(graph: _Graph, group: set[str], limb: str = LIMB_SHARES) -> dict[str, Any]:
    if limb == LIMB_BOARD:
        return {"minimum": 0.0, "maximum": None, "text": BOARD_TEXT, "limb": limb}
    stakes = list(_stakes_in(graph, limb, _SUBJECT, group).values())
    lo, lo_strict = _sum(stakes, high=False)
    hi, hi_strict = _sum(stakes, high=True)
    assert lo is not None
    text = stake_text(lo, lo_strict, hi, hi_strict) if stakes else ""
    out: dict[str, Any] = {
        "minimum": round(lo * 100, 4),
        "maximum": None if hi is None else round(hi * 100, 4),
        "text": _votes_text(text) if text and limb == LIMB_VOTES else text,
    }
    if limb != LIMB_SHARES:
        out["limb"] = limb
    return out


def assess(
    statements: list[dict[str, Any]],
    subject_ids: Iterable[str],
    signals: Iterable[Mapping[str, Any]],
    as_of: str,
    canon: Mapping[str, str] | None = None,
) -> dict[str, Any] | None:
    """Every regime's result on every source, or None when no designated
    party (under any of the regimes) holds shares in the company — or, for
    Canada, the EU and the UK, voting rights or board power."""
    subject_ids = [s for s in subject_ids if s]
    canon = holder_canon(statements, dict(canon or {}), as_of)
    names = canonical_names(statements, lambda sid: canon.get(sid, sid))
    subject_nodes = {canon.get(s, s) for s in subject_ids}
    designated = {
        n: d for n, d in designated_parties(signals, canon, names).items()
        if n not in subject_nodes
    }
    if not designated:
        return None
    by_source, labels = _source_graphs(statements, subject_ids, canon, as_of)

    regimes_out: list[dict[str, Any]] = []
    any_row = False
    for regime in REGIMES:
        under = {n: d for n, d in designated.items() if regime.key in d.regimes}
        counted = {n for n, d in under.items() if d.basis != BASIS_NAME_ONLY}
        name_only = set(under) - counted
        rows: list[dict[str, Any]] = []
        for key in sorted(by_source):
            graph = by_source[key]
            reads = _control_of(regime) if regime.control else regime
            up = _upstream(graph, reads, _SUBJECT)
            if not (set(under) & up):
                continue
            low = _outcome(graph, counted & up, _SUBJECT, regime, high=False)
            high = _outcome(graph, counted & up, _SUBJECT, regime, high=True)
            with_names = _outcome(graph, (counted | name_only) & up, _SUBJECT, regime, high=False)
            if low.met:
                result, decided = RESULT_MEETS, low
            elif high.met:
                result, decided = RESULT_MAY_MEET, high
            else:
                result, decided = RESULT_NOT_MET, low
            control = (
                _control(graph, counted & up, _SUBJECT, regime)
                if regime.control and result == RESULT_NOT_MET else None
            )
            if control is not None:
                result, decided = RESULT_MAY_MEET, control
            else:
                reads = regime
            group, limb = decided.group, decided.limb
            row: dict[str, Any] = {
                "source_id": key,
                "source": labels.get(key, key),
                "result": result,
                "figure": _figure(graph, group, limb),
                "holders": _holders(graph, group, under, names, reads, limb),
                "if_confirmed": bool(not low.met and with_names.met),
            }
            if limb != LIMB_SHARES:
                row["limb"] = limb
            if control is not None:
                row["test"] = TEST_CONTROL
            elif result == RESULT_MAY_MEET and limb != LIMB_BOARD and _rests_on_claim(graph, group):
                row["claimed_by"] = CAC_REGISTER
            if row["if_confirmed"]:
                row["name_only"] = sorted(
                    ({"party": n, "name": under[n].name} for n in with_names.group & name_only),
                    key=lambda p: (p["name"].casefold(), p["party"]),
                )
            rows.append(row)
        rank = {RESULT_MEETS: 0, RESULT_MAY_MEET: 1, RESULT_NOT_MET: 2}
        rows.sort(key=lambda r: (rank[r["result"]], -r["figure"]["minimum"], r["source"]))
        any_row = any_row or bool(rows)
        regimes_out.append({
            "regime": regime.key,
            "label": regime.label,
            "rule": regime.rule,
            "result": rows[0]["result"] if rows else RESULT_NONE,
            "if_confirmed": any(r["if_confirmed"] for r in rows),
            "sources": rows,
        })
    if not any_row:
        return None
    return {
        "method": METHOD,
        "as_of": as_of,
        "description": METHOD_DESCRIPTION,
        "not_computed": NOT_COMPUTED,
        "credit": METHOD_CREDIT,
        "regimes": regimes_out,
        "designated": [
            {
                "party": d.node,
                "name": d.name,
                "regimes": [r.key for r in REGIMES if r.key in d.regimes],
                "datasets": sorted(d.datasets),
                "basis": d.basis,
            }
            for d in sorted(designated.values(), key=lambda d: (d.name.casefold(), d.node))
        ],
    }


# ----------------------------------------------------------------------
# The signal
# ----------------------------------------------------------------------


def _join(items: list[str]) -> str:
    if len(items) <= 1:
        return "".join(items)
    return ", ".join(items[:-1]) + " and " + items[-1]


def regime_sentence(r: Mapping[str, Any]) -> str:
    """One regime's result in a sentence fragment: "OFAC (US): meets —
    designated parties hold 55% (OpenSanctions)"."""
    label, result = r["label"], r["result"]
    if result == RESULT_NONE:
        return f"{label}: no party designated under it holds shares"
    rows = r.get("sources") or []
    lead = rows[0] if rows else {}
    fig = (lead.get("figure") or {}).get("text") or ""
    where = f" ({lead['source']})" if lead.get("source") else ""
    if lead.get("test") == TEST_CONTROL:
        what = BOARD_TEXT if lead.get("limb") == LIMB_BOARD else (
            f"holds {fig}" if lead.get("limb") == LIMB_VOTES else f"holds shares ({fig})"
        )
        who = (
            "a designated party"
            if any(h.get("designated") for h in lead.get("holders") or [])
            else "a company that a designated party owns or controls"
        )
        text = (
            f"{label}: may meet through control — {who} {what}{where}; "
            "control is read as context only"
        )
        if r.get("if_confirmed"):
            text += "; the ownership test would be met if a name-only match were confirmed"
        return text
    if lead.get("limb") == LIMB_BOARD:
        text = (
            f"{label}: may meet — a designated party, or a company it controls, "
            f"{BOARD_TEXT}{where}; board power is read as context only"
        )
        if r.get("if_confirmed") and result != RESULT_MEETS:
            text += "; it would be met if a name-only match were confirmed"
        return text
    through = any(not h.get("designated") for h in lead.get("holders") or [])
    held = f"{fig} held by designated parties" + (
        " directly or through companies they own" if through else ""
    ) + where
    if result == RESULT_MEETS:
        text = f"{label}: meets — {held}"
    elif result == RESULT_MAY_MEET and (lead.get("figure") or {}).get("maximum") is None and not (
        (lead.get("figure") or {}).get("minimum")
    ):
        text = f"{label}: may meet — designated parties hold shares, but no share is stated{where}"
    elif result == RESULT_MAY_MEET and lead.get("claimed_by"):
        text = (
            f"{label}: may meet — {held}; {lead['claimed_by']} gives the percentage for a person, "
            "which does not show that the person owns the shares"
        )
    elif result == RESULT_MAY_MEET:
        text = f"{label}: may meet — {held}, a range that reaches the threshold"
    else:
        text = f"{label}: not met" + (f" — {held}" if fig else "")
    if r.get("if_confirmed") and result != RESULT_MEETS:
        text += "; it would be met if a name-only match were confirmed"
    return text


def regimes_sentence(regimes: list[Mapping[str, Any]]) -> str:
    """Every regime's result, side by side. Regimes with the same result on
    the same figure share one fragment ("OFAC (US), EU and UK: meets — …");
    those with no designated holder are named together at the end."""
    groups: dict[str, list[str]] = {}
    for r in regimes:
        if r["result"] == RESULT_NONE:
            continue
        tail = regime_sentence(r)[len(r["label"]):]
        groups.setdefault(tail, []).append(r["label"])
    parts = [f"{_join(labels)}{tail}" for tail, labels in groups.items()]
    none = [r["label"] for r in regimes if r["result"] == RESULT_NONE]
    if none:
        parts.append(
            f"{_join(none)}: no party designated under "
            + ("it" if len(none) == 1 else "them") + " holds shares"
        )
    return "; ".join(parts) + "."


def _is_control(r: Mapping[str, Any]) -> bool:
    """Does this regime's result rest on its control test?"""
    rows = r.get("sources") or []
    return bool(rows) and rows[0].get("test") == TEST_CONTROL


def build_signal(
    signals: Iterable[Mapping[str, Any]],
    statements: list[dict[str, Any]],
    subject_ids: Iterable[str],
    *,
    subject: str,
    as_of: str,
    canon: Mapping[str, str] | None = None,
) -> dict[str, Any] | None:
    """The lookup's ``SANCTIONS_OWNERSHIP_TEST`` (risk) or
    ``SANCTIONS_OWNERSHIP_TEST_POSSIBLE`` (context) signal, as a dict, or
    None when no regime meets or may meet the test."""
    subject_ids = list(subject_ids)
    payload = assess(statements, subject_ids, list(signals), as_of, canon)
    if payload is None:
        return None
    regimes = payload["regimes"]
    met = [r for r in regimes if r["result"] == RESULT_MEETS]
    possible = [r for r in regimes if r["result"] == RESULT_MAY_MEET or r["if_confirmed"]]
    if not met and not possible:
        return None
    lines = regimes_sentence(regimes)
    caveat = (
        " Computed by OpenCheck from stated holdings, one source at a time; "
        "ownership only for OFAC; for the EU and the UK, voting rights and board "
        "power as signs of control, as context only; for Canada, voting rights "
        "too, with board power as context only — and not a determination that the company is sanctioned or blocked."
    )
    anchor = sorted(subject_ids)[0] if subject_ids else ""
    evidence = {**payload, "statement_id": anchor}
    if met:
        bases = {
            h.get("basis")
            for r in met for row in r["sources"] if row["result"] == RESULT_MEETS
            for h in row["holders"] if h.get("designated")
        }
        names = _join([r["label"] for r in met])
        return RiskSignal(
            code=SANCTIONS_OWNERSHIP_TEST,
            confidence="high" if bases <= {BASIS_IDENTIFIER} else "medium",
            summary=(
                f"Designated parties' stated holdings meet the sanctions "
                f"ownership test for {names}. {lines[0].upper()}{lines[1:]}{caveat}"
            ),
            source_id="opencheck",
            hit_id=subject,
            evidence=evidence,
            kind="risk",
        ).to_dict()
    control = [r for r in possible if _is_control(r)]
    names = _join([r["label"] for r in possible if r not in control])
    leads = []
    if names:
        leads.append(
            f"Designated parties' stated holdings may meet the sanctions "
            f"ownership test for {names}; it is not met on the lowest reading of "
            f"the stakes, counting confirmed matches only."
        )
    if control:
        leads.append(
            f"A designated party's voting rights or board power may meet the "
            f"sanctions control test for {_join([r['label'] for r in control])}; "
            f"this is context, not a finding."
        )
    return RiskSignal(
        code=SANCTIONS_OWNERSHIP_TEST_POSSIBLE,
        confidence="medium",
        summary=(
            f"{' '.join(leads)} "
            f"{lines[0].upper()}{lines[1:]}{caveat}"
        ),
        source_id="opencheck",
        hit_id=subject,
        evidence=evidence,
        kind="context",
    ).to_dict()


def for_lookup(
    signals: Iterable[Mapping[str, Any]],
    statements: list[dict[str, Any]],
    subject_ids: Iterable[str],
    *,
    subject: str,
    as_of: str,
) -> dict[str, Any] | None:
    """``build_signal`` with the lookup's own canonicalisation (entity
    statements sharing a strong identifier are one node, as in Phase 339)."""
    from .integrated_ownership import lookup_canon

    return build_signal(
        signals, statements, subject_ids, subject=subject, as_of=as_of,
        canon=lookup_canon(statements),
    )


# ----------------------------------------------------------------------
# Report rows (PDF / Markdown / MCP)
# ----------------------------------------------------------------------


REPORT_HEADING = "Sanctions ownership test"
REPORT_COLUMNS = ("Regime", "Rule", "Result", "Holding", "Source")

SIGNAL_CODES = frozenset({SANCTIONS_OWNERSHIP_TEST, SANCTIONS_OWNERSHIP_TEST_POSSIBLE})


def signal_of(signals: Iterable[Mapping[str, Any]] | None) -> Mapping[str, Any] | None:
    """The run's sanctions-ownership signal, if it has one."""
    for s in signals or ():
        if isinstance(s, Mapping) and s.get("code") in SIGNAL_CODES:
            return s
    return None


def report_rows(signal: Mapping[str, Any] | None) -> list[tuple[str, str, str, str, str]]:
    """One row per regime and source: regime, rule, result, holding, source."""
    if not signal:
        return []
    out: list[tuple[str, str, str, str, str]] = []
    for r in (signal.get("evidence") or {}).get("regimes") or []:
        rows = r.get("sources") or []
        if not rows:
            out.append((r["label"], r["rule"], RESULT_WORDS[RESULT_NONE], "", ""))
            continue
        for row in rows:
            words = (
                CONTROL_WORDS if row.get("test") == TEST_CONTROL
                else RESULT_WORDS.get(row["result"], row["result"])
            )
            if row.get("if_confirmed"):
                words += " (would meet if a name-only match were confirmed)"
            holding = (row.get("figure") or {}).get("text") or ""
            held = "; ".join(
                f"{h['name']} {h['stake']}" + ("" if h.get("designated") else " (caught company)")
                for h in row.get("holders") or []
            )
            if held:
                holding = f"{holding} — {held}" if holding else held
            out.append((r["label"], r["rule"], words, holding, row.get("source") or ""))
    return out


def report_footer(signal: Mapping[str, Any] | None) -> list[str]:
    if not signal:
        return []
    ev = signal.get("evidence") or {}
    lines = [
        str(ev.get("description") or METHOD_DESCRIPTION),
        str(ev.get("not_computed") or NOT_COMPUTED),
    ]
    designated = ev.get("designated") or []
    if designated:
        # One line per distinct party as read: a bank's branches are separate
        # records with the same name and listing.
        said = dict.fromkeys(
            f"{d['name']} ({', '.join(d.get('regimes') or [])}; "
            f"{BASIS_WORDS.get(d.get('basis', ''), '')})"
            for d in designated
        )
        lines.append("Designated parties read: " + "; ".join(said) + ".")
    if ev.get("as_of"):
        lines.append(f"Computed from the sources as they stood on {ui_date(ev['as_of'])}.")
    lines.append(str(ev.get("credit") or METHOD_CREDIT))
    return lines


# ----------------------------------------------------------------------
# The outcome when there is no signal (MCP testing, 7 Nov 2026, issue 7)
# ----------------------------------------------------------------------

STATUS_MEETS = "meets"
STATUS_MAY_MEET = "may_meet"
STATUS_NOT_MET = "not_met"
STATUS_NO_HOLDER = "no_designated_holder"


def subject_regimes(signals: Iterable[Mapping[str, Any]]) -> list[str]:
    """The regimes under which the company itself is designated, read from
    its own ``SANCTIONED`` signal's datasets (OpenSanctions)."""
    found: set[str] = set()
    for sig in signals:
        if sig.get("code") == "SANCTIONED" and sig.get("source_id") in _DESIGNATION_SOURCES:
            found.update(regimes_for((sig.get("evidence") or {}).get("datasets") or ()))
    return [r.key for r in REGIMES if r.key in found]


def _labels(keys: Iterable[str]) -> str:
    by_key = {r.key: r.label for r in REGIMES}
    return _join([by_key.get(k, k) for k in keys])


def outcome(
    statements: list[dict[str, Any]],
    subject_ids: Iterable[str],
    signals: Iterable[Mapping[str, Any]],
    as_of: str,
    canon: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """What the test found when it raised no signal — never a bare null.

    Rosneft's MCP answer said ``sanctions_ownership_test: null``: the test had
    run and was not met (the one designated shareholder in any source,
    National Settlement Depository, holds 10.7% in GEM's data and is a
    name-only match, so it is not counted), and the company is itself
    designated — neither was said. ``status`` is ``not_met`` (a designated
    party holds shares, below every regime's test on the counted parties) or
    ``no_designated_holder``; the parties left out because their match is on
    the name only are listed with their direct stake per source. The test's
    rules are unchanged and nothing here is a signal."""
    signals = list(signals)
    subject_ids = [s for s in subject_ids if s]
    canon = holder_canon(statements, dict(canon or {}), as_of)
    payload = assess(statements, subject_ids, signals, as_of, canon)
    own = subject_regimes(signals)
    not_counted: list[dict[str, Any]] = []
    if payload is None:
        status = STATUS_NO_HOLDER
        text = (
            "No party designated under OFAC (US), the EU, the UK or Canada holds shares "
            "in the company in any source read, so the ownership test does not apply. For "
            "the EU, the UK and Canada, none holds voting rights in it or can appoint its "
            "board in those sources either."
        )
    else:
        status = STATUS_NOT_MET
        name_only = {d["party"]: d for d in payload["designated"] if d["basis"] == BASIS_NAME_ONLY}
        by_source, labels = _source_graphs(statements, subject_ids, canon, as_of)
        for key in sorted(by_source):
            listed: set[str] = set()
            for limb in (LIMB_SHARES, LIMB_VOTES, LIMB_BOARD):
                for (owner, owned), stake in sorted(_limb_edges(by_source[key], limb).items()):
                    if owned != _SUBJECT or owner not in name_only or owner in listed:
                        continue
                    # OFAC reads shares only.
                    under = [k for k in name_only[owner]["regimes"] if limb == LIMB_SHARES or k != "OFAC"]
                    if not under:
                        continue
                    listed.add(owner)
                    not_counted.append({
                        "name": name_only[owner]["name"],
                        "stake": _limb_text(stake, limb),
                        "source": labels.get(key, key),
                        "regimes": under,
                        "basis": BASIS_NAME_ONLY,
                    })
        text = regimes_sentence(payload["regimes"]).rstrip(".") + "."
        holds = any(
            h.get("designated")
            for r in payload["regimes"] for row in r["sources"] for h in row.get("holders") or []
        )
        if not holds:
            text += (
                " No designated party matched on an identifier or with corroboration "
                "holds shares in the company in the sources read."
            )
        if not_counted:
            text += " Not counted, because the match is on the name only: " + "; ".join(
                f"{n['name']}, {n['stake']} ({n['source']})" for n in not_counted
            ) + "."
    if own:
        text += (
            f" The company is itself designated under {_labels(own)} (OpenSanctions); the "
            "ownership test asks whether designated owners extend sanctions to a company "
            "that is not listed itself."
        )
    return {
        "finding": None,
        "status": status,
        "summary": text,
        "subject_designated": own,
        "not_counted": not_counted,
        "regimes": [
            {"regime": r["regime"], "rule": r["rule"], "result": r["result"]}
            for r in (payload or {}).get("regimes") or []
        ],
        "method": METHOD_DESCRIPTION,
        "not_computed": NOT_COMPUTED,
        "as_of": as_of,
    }
