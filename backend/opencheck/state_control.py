"""When a state's stake in a company is control of it.

Until the state-shareholder ticket (24 Dec 2026) any state above a company
raised ``STATE_CONTROLLED``, so Volkswagen read "a controlling owner is a
state" over the 11.8% that Lower Saxony holds. Stephen's decision: "state
controlled" needs half of the shares or a stated control right; anything less
is a state *shareholder*, and an unstated share is said to be unstated.

The line follows the definitions of a state-owned enterprise that Open
Ownership and the EITI compare in "Defining and capturing data on the ownership
and control of state-owned enterprises": the OECD's is control, by a majority
of the voting shares or "an equivalent degree of control"; the EITI's is a
wholly or majority government-owned company. Three things meet it here, read
inside one source's bundle, on current records and on the **low end** of a
stated band:

* 50% or more of the shares or of the voting rights, held by the state's
  bodies and by the companies they control. A controlled company's stake counts
  in full, so 60% of a company that holds 60% is control, though it is 36%
  multiplied. The propagation is the sanctions 50% rule's.
* A control right the source states (``CONTROL_RIGHTS``).
* An integrated share of 50% or more, which the caller has computed.

What does **not** meet it: ``otherInfluenceOrControl``, which is how Wikidata's
"owned by" with no share is mapped and says influence *or* control; and GLEIF
or MEIP consolidation, which is accounting. A minority holder can still have
real influence (double voting rights, a special law such as the Volkswagen
Act). OpenCheck says so rather than guess at it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from . import sanctions_ownership as so
from .bods.components import without_summaries
from .bods.lifecycle import interest_ended, record_closed
from .bods.refs import resolver

#: Percent of the shares or of the voting rights at which a state controls.
THRESHOLD = 50.0

#: Interests that state control. A right to appoint the board is one: the
#: registers that file it (UK, Estonia, Nigeria) mean a majority of the board.
CONTROL_RIGHTS = frozenset({
    "appointmentOfBoard",
    "controlByLegalFramework",
    "controlViaCompanyRulesOrArticles",
})

#: Sources whose ``controlByLegalFramework`` does not say control. Ukraine's
#: ЄДР uses EXECUTIVE_POWER both for the authority a state enterprise belongs
#: to and for a state holding of at least 25%, and does not tell them apart.
_AMBIGUOUS_FRAMEWORK_SOURCES = frozenset({"edr_ukraine"})

BASIS_SHARES = "majority_of_shares"
BASIS_VOTES = "majority_of_votes"
BASIS_RIGHT = "stated_control_right"
BASIS_CHAIN = "control_at_every_level"

_HALF = so.Regime(
    "state_control", "State control", "50% or more of the shares or voting rights",
    THRESHOLD / 100, True, True, frozenset(), votes=True,
)


def _states_control(interest: Mapping[str, Any], source_id: str) -> bool:
    kind = interest.get("type")
    if kind == "controlByLegalFramework" and source_id in _AMBIGUOUS_FRAMEWORK_SOURCES:
        return False
    return kind in CONTROL_RIGHTS


def _reopened(stmt: dict[str, Any]) -> dict[str, Any]:
    """The relationship as it stood before it ended."""
    rd = dict(stmt.get("recordDetails") or {})
    rd["interests"] = [
        {k: v for k, v in i.items() if k != "endDate"}
        for i in rd.get("interests") or [] if isinstance(i, dict)
    ]
    return {**stmt, "recordStatus": "new", "recordDetails": rd}


class Holdings:
    """One source bundle's stakes and control rights around ``subject``.

    ``ended``: read the relationships that have ended as if they had not, for a
    state with no current holding (a former holding still counts, and the
    sentence says it is former).
    """

    def __init__(
        self, bods: list[dict[str, Any]], subject: str, as_of: str, *, ended: bool = False
    ):
        statements = without_summaries(bods)
        if ended:
            statements = [
                _reopened(s) if s.get("recordType") == "relationship" else s for s in statements
            ]
        graphs, _ = so._source_graphs(statements, [subject], {}, as_of)
        self._graphs = list(graphs.values()) or [so._Graph()]
        self._rights: set[tuple[str, str]] = set()
        resolve = resolver(statements)
        for s in statements:
            if s.get("recordType") != "relationship":
                continue
            rd = s.get("recordDetails") or {}
            owner, owned = resolve(rd.get("interestedParty")), resolve(rd.get("subject"))
            source_id = str((s.get("source") or {}).get("opencheckSourceId") or "")
            closed = record_closed(s)
            if owner and owned and any(
                _states_control(i, source_id) and not interest_ended(i, closed, as_of)
                for i in rd.get("interests") or [] if isinstance(i, dict)
            ):
                self._rights.add((owner, so._SUBJECT if owned == subject else owned))

    def control(self, parties: Iterable[str]) -> str | None:
        """How ``parties``, counted together, control the subject, or None."""
        roots = set(parties)
        found = [b for g in self._graphs if (b := self._control_in(g, roots))]
        order = (BASIS_SHARES, BASIS_VOTES, BASIS_RIGHT, BASIS_CHAIN)
        return min(found, key=order.index) if found else None

    def _control_in(self, graph: Any, roots: set[str]) -> str | None:
        direct = self._link(graph, so._SUBJECT, roots)
        if direct is not None:
            return direct
        group = set(roots)
        targets = {x for _, x in graph.pairs(_HALF) | self._rights}
        while True:
            added = {
                x for x in targets - group if self._link(graph, x, group) is not None
            }
            if not added:
                return None
            group |= added
            if so._SUBJECT in group:
                return BASIS_CHAIN

    def _link(self, graph: Any, company: str, group: set[str]) -> str | None:
        limb = so._limb_for(graph, company, group, _HALF, False)
        if limb is not None:
            return BASIS_VOTES if limb == so.LIMB_VOTES else BASIS_SHARES
        if any(x == company and o in group for o, x in self._rights):
            return BASIS_RIGHT
        return None
