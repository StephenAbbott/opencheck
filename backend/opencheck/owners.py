"""Who owns this company above X%? — the ``opencheck_owners`` and
``opencheck_ownership_map`` MCP tools (Phase 340).

Item D of the T-Rank research ticket: T-Rank's MCP server answers one question
per tool; OpenCheck's ``opencheck_lookup`` answered everything at once and left
an agent to dig the owners out. These two tools answer the ownership question
directly, from what OpenCheck already computes:

* **Calculated owners** — every party whose integrated ownership of the subject
  (Phase 339, ``integrated_ownership``) meets the threshold, one figure per
  source, never added across sources. A figure whose band straddles the
  threshold, or whose upper end is unknown, is ``may_be_above`` — never
  ``above``.
* **Declared beneficial owners** — the people the registers themselves flag
  (``beneficialOwnershipOrControl: true``) on a relationship with the subject.
* **In both** — the same person in both lists, matched on the same statement,
  a reconciled entity, or a shared register identifier; never on a name alone. (Two
  *sources'* calculated rows for one name are one row, ``same_owner``.)

Under the AMLR's own rule a fourth list, ``owners_through_control``, holds the
people Articles 53 and 54 reach whatever their multiplied share comes to
(``amlr_control``), and a fifth, ``owners_through_rights``, those Article 52
reaches by voting rights or by rights to profits or assets (``amlr_rights``).
``entity_rule`` says when the subject is a foundation, trust, association or
fund, which the company test does not fit (``amlr_entity_rules``).

Stephen's decisions on the Phase 340 ticket (15 Oct 2026):

1. Three lists: calculated, declared, and the people in both.
2. The threshold is the subject's jurisdiction rule from
   ``bods/bo_regimes.py`` (a ``bo_register`` regime: Estonia "more than 25%",
   Ukraine "25% or more"), else the country's own law from
   ``bods/national_thresholds.py`` (Germany "more than 25%", Hungary "25% or
   more"); where neither records one, **25% or more** (the AMLR's
   definition). From 10 July 2027 the AMLR replaces every EU state's rule. The caller may override with ``threshold`` and
   ``rule``; the answer always says which rule it applied.
3. ``depth`` defaults to the lookup's own reach. Up to ``depth=3`` re-runs a
   lookup on each corporate owner at or above the threshold (FullCheck's
   ``/expand-layer`` hop), at most ``MAX_HOPS`` per call; where a chain stops,
   the answer says why.
4. The map is an SVG image plus a text table and the FullCheck link.
5. One map, every source's edges, each labelled with its source.
6. Names are included — they are already in ``opencheck_export_bods``. A
   calculated figure is arithmetic on what was filed, never a determination
   that someone is a beneficial owner; nothing is stored.

Context, never a signal: nothing here is read by the risk engine, the verdict
or ``/signalstats`` (the Phase 339 isolation test covers this module too).
"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from . import amlr_control, amlr_entity_rules, amlr_people, amlr_rights, chain_entities
from . import integrated_ownership as io
from .bods.lifecycle import record_closed, statement_lifecycle, today_iso
from .bods.national_thresholds import AMLR_APPLIES_FROM, amlr_in_force, national_threshold
from .bods.refs import is_own_shares, resolver, unspecified_party
from .bods.undated import UNDATED_LABEL, is_undated
from .latin_names import LatinNames, shown_name
from .risk import DEGRADED_TRUNCATED, degraded_caution

#: Most extra lookups one call may start when ``depth`` > 1.
MAX_HOPS = 10
MAX_DEPTH = 3
#: Edges the map draws; every edge is in the text table regardless.
MAP_MAX_EDGES = 16
#: Holders below the threshold an answer names.
BELOW_MAX = 5

FULLCHECK_URL = "https://opencheck.world/?lei={lei}&mode=full"

_EPS = 1e-9
_LEI = re.compile(r"^[0-9A-Z]{18}[0-9]{2}$")

DETERMINATION_NOTE = (
    "Calculated figures are arithmetic on what the sources filed — shares "
    "multiplied along each path and added across paths, one figure per source, "
    "never added across sources — not a determination that anyone is a "
    "beneficial owner. Declared beneficial owners are as each register "
    "publishes them."
)
HINT = (
    "Context, not a risk finding. 'may_be_above' means the figure could meet the "
    "threshold (a band that straddles it, or a path whose share is not stated); "
    "read it as unknown, never as above. Two figures for one party are two "
    "sources' readings: never add them. Call opencheck_ownership_map to see the "
    "structure, or opencheck_lookup for risk signals."
)


# ----------------------------------------------------------------------
# The rule
# ----------------------------------------------------------------------
@dataclass(frozen=True)
class Rule:
    operator: str  # ">" or ">="
    threshold: float
    basis: str  # "national" | "amlr" | "caller"
    text: str

    def passes(self, value: float | None) -> bool:
        if value is None:
            return False
        if self.operator == ">":
            return value > self.threshold + _EPS
        return value >= self.threshold - _EPS

    def as_dict(self) -> dict[str, Any]:
        return {
            "operator": self.operator,
            "threshold": self.threshold,
            "basis": self.basis,
            "text": self.text,
        }


def _pct(v: float) -> str:
    return f"{round(v, 2):g}%"


def national_regime(jurisdiction: str | None) -> Any | None:
    """The ``bo_register`` regime for a jurisdiction code, or None. An exact
    subdivision match (``US-DC``) wins over the country."""
    from .bods.bo_regimes import REGIMES

    code = (jurisdiction or "").strip().upper()
    if not code:
        return None
    candidates = [
        r for r in REGIMES.values()
        if r.regime_kind == "bo_register" and r.threshold_value is not None
        and r.threshold_operator in (">", ">=")
    ]
    for r in candidates:
        if (r.jurisdiction_code or "").upper() == code:
            return r
    country = code.split("-", 1)[0]
    for r in candidates:
        if (r.jurisdiction_code or "").upper() == country:
            return r
    return None


def _national(jurisdiction: str | None) -> tuple[str, float, str, str] | None:
    """(operator, threshold, country, provision) of the country's own rule: the
    register's regime first, then the statute alone."""
    regime = national_regime(jurisdiction)
    if regime is not None:
        return (regime.threshold_operator, float(regime.threshold_value),
                regime.jurisdiction, regime.legal_basis[0])
    row = national_threshold(jurisdiction)
    return (row.operator, row.value, row.country, row.provision) if row else None


def _rule_words(op: str, value: float) -> str:
    return f"more than {_pct(value)}" if op == ">" else f"{_pct(value)} or more"


def _caller_rule(op: str, threshold: float, own: str) -> Rule:
    """A threshold the caller chose. No law is its basis: the law's own rule is
    named beside it, with its own number, so "more than 1%" never reads as the
    Companies Act (22 Dec 2026)."""
    value = float(threshold)
    return Rule(op, value, "caller", f"{_rule_words(op, value)}, a threshold you set; {own}")


def resolve_rule(
    jurisdiction: str | None,
    threshold: float | None = None,
    rule: str | None = None,
    on: str | None = None,
) -> Rule:
    """The rule an answer applies (decision 2): the subject's national rule
    where ``bo_regimes`` or ``national_thresholds`` records one, else 25% or
    more (the AMLR reading). ``rule="amlr"`` forces "or more"; ``threshold``
    replaces the number, and makes the basis ``caller``. ``on`` is the day the
    rule is read for (default today): from 10 July 2027 the AMLR is the law in
    every EU member state, so it is the rule there, asked for or not."""
    rule = (rule or "").strip().lower() or None
    if rule not in (None, "national", "amlr"):
        raise ValueError("rule must be 'national' or 'amlr'")
    if threshold is not None and not (0 <= float(threshold) <= 100):
        raise ValueError("threshold must be between 0 and 100")
    if rule == "amlr" or amlr_in_force(jurisdiction, on or today_iso()):
        if threshold is not None:
            return _caller_rule(">=", threshold, "the EU AML Regulation's own rule is "
                                f"{_rule_words('>=', 25.0)} (2024/1624)")
        return Rule(">=", 25.0, "amlr",
                    f"{_rule_words('>=', 25.0)} — EU AML Regulation (2024/1624) reading")
    national = _national(jurisdiction)
    if national is not None:
        op, own, country, law = national
        if threshold is not None:
            return _caller_rule(op, threshold, f"{country}'s own rule is "
                                f"{_rule_words(op, own)} ({law})")
        return Rule(op, own, "national", f"{_rule_words(op, own)} — {country} ({law})")
    if rule == "national":
        raise ValueError(
            f"no national rule is recorded for jurisdiction {jurisdiction!r}; "
            "use rule='amlr' or leave rule unset"
        )
    if threshold is not None:
        return _caller_rule(">=", threshold, "no national rule recorded for this jurisdiction, "
                            f"and the EU AML Regulation's is {_rule_words('>=', 25.0)}")
    return Rule(">=", 25.0, "amlr",
                f"{_rule_words('>=', 25.0)} — no national rule recorded for this "
                "jurisdiction, so the EU AML Regulation's reading")


# ----------------------------------------------------------------------
# Identity: which rows are the same party
# ----------------------------------------------------------------------
def party_canon(bods: list[dict[str, Any]], as_of: str | None = None) -> dict[str, str]:
    """statementId → canonical id. Entities as ``io.lookup_canon`` (a shared
    strong identifier); people when they carry the same register identifier
    (scheme and id), or when one source files one holder of one company in
    two roles (``io.same_holder_canon``). Never a name alone."""
    out = dict(io.lookup_canon(bods))
    parent: dict[str, str] = {}

    def find(x: str) -> str:
        while parent.get(x, x) != x:
            parent[x] = parent.get(parent[x], parent[x])
            x = parent[x]
        return x

    owner: dict[tuple[str, str], str] = {}
    for s in bods:
        if s.get("recordType") != "person" or not isinstance(s.get("statementId"), str):
            continue
        sid = s["statementId"]
        parent.setdefault(sid, sid)
        for i in (s.get("recordDetails") or {}).get("identifiers") or []:
            if not isinstance(i, dict):
                continue
            scheme = str(i.get("scheme") or i.get("schemeName") or "").strip().upper()
            ident = str(i.get("id") or "").strip()
            if not scheme or not ident:
                continue
            key = (scheme, ident)
            if key in owner:
                a, b = find(owner[key]), find(sid)
                if a != b:
                    parent[max(a, b)] = min(a, b)
            else:
                owner[key] = sid
    for sid in parent:
        root = find(sid)
        if root != sid:
            out[sid] = root
    return io.holder_canon(bods, out, as_of or default_as_of())


STATE_TYPES = frozenset({"state", "stateBody"})
STATE_KEY_PREFIX = "state:"


def state_groups(bods: list[dict[str, Any]]) -> dict[str, tuple[str, str]]:
    """statementId → (``state:<ISO>``, "<Country> (state)") for every entity
    statement typed ``state`` / ``stateBody`` with a country.

    The MCP testing of 7 Nov 2026 (issue 4): Equinor's answer listed
    FINANSDEPARTEMENTET (OpenSanctions), Government of Norway (GEM) and the
    Ministry of Trade, Industry and Fisheries (Wikidata) as three 67% owners —
    three publishers' names for one state. ``STATE_CONTROLLED`` has grouped
    them by country since Phase 240; the owners answer and the map now group
    them the same way (Stephen: states only, never companies by name). No
    identity between the bodies is claimed: they are one *state*, each body
    and its source kept beside its figure. A body whose source gives no
    country stays a party of its own.
    """
    from .risk import _state_name

    out: dict[str, tuple[str, str]] = {}
    for st in bods:
        if st.get("recordType") != "entity" or not isinstance(st.get("statementId"), str):
            continue
        rd = st.get("recordDetails") or {}
        if (rd.get("entityType") or {}).get("type") not in STATE_TYPES:
            continue
        jur = rd.get("jurisdiction") if isinstance(rd.get("jurisdiction"), dict) else {}
        code = str((jur or {}).get("code") or "").strip().upper().split("-")[0]
        if len(code) != 2 or not code.isalpha():
            continue
        out[st["statementId"]] = (STATE_KEY_PREFIX + code, f"{_state_name(code)} (state)")
    return out


def filed_bodies(
    bods: list[dict[str, Any]], states: Mapping[str, tuple[str, str]], as_of: str
) -> dict[tuple[str, str], str]:
    """(canonical party, source id) → the state body that source filed the
    holding under, for every state body that holds the subject or a company
    on the way. A current filing wins over an ended one.

    The post-deploy re-test, 7 Nov 2026: two sources' records of one body can
    be one party (Eesti Energia's e-Äriregister "Rahandusministeerium" and
    OpenSanctions' "Government of Estonia" share an identifier), and the
    party's single display name was given as every figure's ``as`` — while the
    map's edge, read from the filing, said Rahandusministeerium."""
    from .integrated_ownership import party_name, source_key

    canon = io.lookup_canon(bods)
    resolve = resolver(bods)
    by_sid = {s.get("statementId"): s for s in bods if s.get("recordType") == "entity"}
    out: dict[tuple[str, str], str] = {}
    ended: dict[tuple[str, str], str] = {}
    for s in bods:
        if s.get("recordType") != "relationship":
            continue
        party = resolve((s.get("recordDetails") or {}).get("interestedParty"))
        if not party or party not in states:
            continue
        name = party_name(by_sid.get(party))
        if not name:
            continue
        key = (canon.get(party, party), source_key(s)[0])
        target = ended if statement_lifecycle(s, as_of).ended else out
        target.setdefault(key, name)
    for key, name in ended.items():
        out.setdefault(key, name)
    return out


def fold_states(
    owners: list[dict[str, Any]],
    states: Mapping[str, tuple[str, str]],
    filed: Mapping[tuple[str, str], str] | None = None,
) -> list[dict[str, Any]]:
    """One row per state: the bodies' figures listed side by side, each with
    the body name it was filed under (``as``) — never added. ``filed`` (from
    ``filed_bodies``) gives that name per source; without it, or where it has
    none, the party's own name stands."""
    out: list[dict[str, Any]] = []
    rows: dict[str, dict[str, Any]] = {}
    for o in owners:
        group = states.get(str(o.get("party")))
        if group is None:
            out.append(o)
            continue
        key, name = group
        row = rows.get(key)
        if row is None:
            row = rows[key] = {"party": key, "name": name, "kind": "state",
                               "position": o["position"], "bodies": [], "figures": []}
            out.append(row)
        for f in o["figures"]:
            body = (filed or {}).get((str(f.get("party") or o.get("party")), str(f.get("source_id") or ""))) or o["name"]
            if body not in row["bodies"]:
                row["bodies"].append(body)
            row["figures"].append({**f, "as": body})
        if o["position"] == "above":
            row["position"] = "above"
    out.sort(key=lambda o: (o["position"] != "above",
                            -max((f.get("minimum") or 0.0) for f in o["figures"]),
                            str(o["name"]).casefold()))
    return out


def lei_of(stmt: Mapping[str, Any] | None) -> str | None:
    for i in ((stmt or {}).get("recordDetails") or {}).get("identifiers") or []:
        if not isinstance(i, dict):
            continue
        val = str(i.get("id") or "").strip().upper()
        scheme = f"{i.get('scheme') or ''} {i.get('schemeName') or ''}".upper()
        if "LEI" in scheme and _LEI.match(val):
            return val
    return None


# ----------------------------------------------------------------------
# The three lists
# ----------------------------------------------------------------------
def _position(fig: Mapping[str, Any], rule: Rule) -> str | None:
    lo, hi = fig.get("minimum"), fig.get("maximum")
    if lo is None:
        # Shares held, size unknown (or a cycle that would not settle).
        return "may_be_above"
    if rule.passes(lo):
        return "above"
    if hi is None or rule.passes(hi):
        return "may_be_above"
    return None


def _figure_row(
    f: Mapping[str, Any], position: str, read: Callable[[str], str]
) -> dict[str, Any]:
    return {
        "source": f.get("source"),
        "source_id": f.get("source_id"),
        "text": f.get("text"),
        "minimum": f.get("minimum"),
        "maximum": f.get("maximum"),
        "position": position,
        "route": io.route_words(f, read) or None,
        # The figure rests on a holding no source dates (the
        # undated-relationships ticket): kept, and said, as on
        # opencheck_lookup's integrated_ownership.
        "undated": bool(f.get("undated")),
        **({"party": f["party"]} if f.get("party") else {}),
    }


def _owner_row(
    h: Mapping[str, Any], position: str, figures: list[dict[str, Any]]
) -> dict[str, Any]:
    return {
        "party": h.get("party"),
        "name": h.get("name"),
        "kind": h.get("kind"),
        "position": position,
        "figures": figures,
        **{k: h[k] for k in ("matched_by", "other_records") if h.get(k)},
    }


def calculated_owners(
    payload: Mapping[str, Any] | None, rule: Rule, read: Callable[[str], str] = io._as_filed
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(owners at or possibly above the threshold, holders listed without a
    figure — voting rights only, or formerly)."""
    owners: list[dict[str, Any]] = []
    unmeasured: list[dict[str, Any]] = []
    for h in io.with_figures(payload):
        if h.get("status") != io.STATUS_CURRENT:
            unmeasured.append({
                "party": h.get("party"),
                "name": h.get("name"),
                "kind": h.get("kind"),
                "status": h.get("status"),
                "note": h.get("note"),
                "sources": list(h.get("sources") or []),
            })
            continue
        placed = [(f, _position(f, rule)) for f in h.get("figures") or []]
        reached = {pos for _, pos in placed if pos}
        if not reached:
            continue
        # A source whose own figure is below the threshold is still quoted on
        # a row matched by name: no other list has it, and the reader sees the
        # two sources disagree.
        figs = [
            _figure_row(f, pos or "below", read) for f, pos in placed if pos or h.get("matched_by")
        ]
        owners.append(_owner_row(h, "above" if "above" in reached else "may_be_above", figs))
    owners.sort(key=lambda o: (o["position"] != "above",
                               -max((f.get("minimum") or 0.0) for f in o["figures"]),
                               str(o["name"]).casefold()))
    return owners, unmeasured


def below_threshold(
    payload: Mapping[str, Any] | None, rule: Rule, read: Callable[[str], str] = io._as_filed
) -> list[dict[str, Any]]:
    """Every current holder whose figures are all below the threshold, largest
    first, in the row shape of ``calculated_owners``."""
    rows: list[dict[str, Any]] = []
    for h in io.with_figures(payload):
        figs = h.get("figures") or []
        if h.get("status") != io.STATUS_CURRENT or not figs:
            continue
        if any(_position(f, rule) is not None for f in figs):
            continue
        rows.append(_owner_row(h, "below", [_figure_row(f, "below", read) for f in figs]))
    rows.sort(key=lambda o: (-max((f["minimum"] or 0.0) for f in o["figures"]),
                             str(o["name"]).casefold()))
    return rows


def unnamed_holdings(
    bods: list[dict[str, Any]], subject_ids: Iterable[str], as_of: str
) -> list[dict[str, Any]]:
    """Current shareholdings in the subject whose holder the source does not
    name: a share of the company, never a shareholder. GEM's 77.6% of Rio
    Tinto is "small shareholders" — it shows the company is widely held, and
    no other list can carry it, having no party to list."""
    resolve = resolver(bods)
    subjects = {s for s in subject_ids if s}
    out = []
    for s in bods:
        if s.get("recordType") != "relationship" or io._excluded(s):
            continue
        rd = s.get("recordDetails") or {}
        unspec = unspecified_party(rd.get("interestedParty"))
        if unspec is None or resolve(rd.get("subject")) not in subjects:
            continue
        if unspec.get("reason") != "informationUnknownToPublisher":
            continue  # an exemption or a withheld owner is a disclosure status
        share = io.current_share(s, as_of)
        if share is None:
            continue
        sid, label = io.source_key(s)
        out.append({
            **share,
            "described_as": unspec.get("description"),
            "source": label,
            "source_id": sid,
            "undated": is_undated(s),
        })
    out.sort(key=lambda u: (-(u["minimum"] or 0.0), u["source"]))
    return out


def _interest_words(interest: Mapping[str, Any]) -> str:
    from .reporting.diagram import interest_label

    try:
        return interest_label(dict(interest))
    except Exception:  # noqa: BLE001 — a label is never worth failing the answer
        return str(interest.get("type") or "interest")


def declared_owners(
    bods: list[dict[str, Any]], subject_ids: Iterable[str], as_of: str
) -> list[dict[str, Any]]:
    """Every party a register flags as a beneficial owner of the subject."""
    from .integrated_ownership import party_name, source_key

    resolve = resolver(bods)
    subjects = {s for s in subject_ids if s}
    by_id = {s.get("statementId"): s for s in bods if s.get("recordType") in ("entity", "person")}
    out: list[dict[str, Any]] = []
    for s in bods:
        if s.get("recordType") != "relationship":
            continue
        rd = s.get("recordDetails") or {}
        if resolve(rd.get("subject")) not in subjects:
            continue
        flagged = [
            i for i in rd.get("interests") or []
            if isinstance(i, dict) and i.get("beneficialOwnershipOrControl") is True
        ]
        if not flagged:
            continue
        party = resolve(rd.get("interestedParty"))
        stmt = by_id.get(party)
        _, label = source_key(s)
        life = statement_lifecycle(s, as_of)
        out.append({
            "party": party or None,
            "name": party_name(stmt) or party or "Unspecified party",
            "kind": "person" if (stmt or {}).get("recordType") == "person" else "entity",
            "source": label,
            "interests": [_interest_words(i) for i in flagged],
            "current": not life.ended,
            **({"ended_on": life.ended_on} if life.ended and life.ended_on else {}),
            "closed_record": record_closed(s),
        })
    out.sort(key=lambda d: (not d["current"], str(d["name"]).casefold(), d["source"]))
    return out


def _bo_register_regime(stmt: Mapping[str, Any]) -> Any | None:
    """The ``bo_register`` regime of the source that published ``stmt``."""
    from .bods.bo_regimes import get_regime
    from .bods.source_ids import source_id_of
    from .integrated_ownership import source_key

    for sid in (source_key(stmt)[0], source_id_of(stmt) or ""):
        regime = get_regime(sid) if sid else None
        if regime is not None:
            return regime if regime.regime_kind == "bo_register" else None
    return None


def registered_controllers(
    bods: list[dict[str, Any]], subject_ids: Iterable[str], as_of: str
) -> list[dict[str, Any]]:
    """Legal entities a beneficial ownership register names as controlling
    the subject — never as its beneficial owner.

    A register records a legal entity where the chain stops at a company or
    public body: a UK relevant legal entity (RLE) on the PSC register, a
    Nigerian corporate PSC, a DC beneficial-owner entity. Its mapper writes
    the interest with ``beneficialOwnershipOrControl: false`` (``bo_regimes``:
    ``psc_corporate_rle``, ``psc_corporate``, ``bo_entity``), so the
    beneficial-owner list rightly leaves it out — and until the MCP testing
    of 7 Nov 2026 nothing else listed it: Taqa Bratani's answer said "0
    current declared beneficial owner(s)" while Companies House names The
    Abu Dhabi Government as its PSC. Read from three facts, never a name:
    the relationship comes from a ``bo_register`` source, the interested
    party is an entity statement, and an interest says
    ``beneficialOwnershipOrControl: false`` and is not an officer role.
    """
    from .integrated_ownership import party_name, source_key
    from .reporting.diagram import categorise

    resolve = resolver(bods)
    subjects = {s for s in subject_ids if s}
    by_id = {s.get("statementId"): s for s in bods if s.get("recordType") in ("entity", "person")}
    out: list[dict[str, Any]] = []
    for s in bods:
        if s.get("recordType") != "relationship" or _bo_register_regime(s) is None:
            continue
        rd = s.get("recordDetails") or {}
        if resolve(rd.get("subject")) not in subjects:
            continue
        party = resolve(rd.get("interestedParty"))
        stmt = by_id.get(party)
        if not stmt or stmt.get("recordType") != "entity":
            continue
        named = [
            i for i in rd.get("interests") or []
            if isinstance(i, dict)
            and i.get("beneficialOwnershipOrControl") is False
            and categorise([i]) != "role"
        ]
        if not named:
            continue
        _, label = source_key(s)
        life = statement_lifecycle(s, as_of)
        erd = stmt.get("recordDetails") or {}
        jur = erd.get("jurisdiction") if isinstance(erd.get("jurisdiction"), dict) else {}
        out.append({
            "party": party or None,
            "name": party_name(stmt) or party or "Unnamed entity",
            "kind": "entity",
            "lei": lei_of(stmt),
            "jurisdiction": (jur or {}).get("code") or (jur or {}).get("name"),
            "source": label,
            "interests": [_interest_words(i) for i in named],
            "current": not life.ended,
            **({"ended_on": life.ended_on} if life.ended and life.ended_on else {}),
            "closed_record": record_closed(s),
        })
    out.sort(key=lambda d: (not d["current"], str(d["name"]).casefold(), d["source"]))
    return out


def in_both(
    calculated: list[dict[str, Any]],
    declared: list[dict[str, Any]],
    canon: Mapping[str, str],
) -> list[dict[str, Any]]:
    """People (and entities) in both lists — same canonical node only."""
    def c(x: str) -> str:
        return canon.get(x, x)

    declared_by: dict[str, list[dict[str, Any]]] = {}
    for d in declared:
        if d.get("party"):
            declared_by.setdefault(c(d["party"]), []).append(d)
    out = []
    for o in calculated:
        hits = [d for i in dict.fromkeys(map(c, io.party_ids(o))) for d in declared_by.get(i) or []]
        if not hits:
            continue
        out.append({
            "name": o["name"],
            "kind": o["kind"],
            "position": o["position"],
            "calculated": [f"{f['text']} ({f['source']})" for f in o["figures"]],
            "declared_by": sorted({d["source"] for d in hits}),
        })
    return out


def chain_stops(
    calculated: list[dict[str, Any]],
    bods: list[dict[str, Any]],
    canon: Mapping[str, str],
    expanded: set[str],
    refused: Mapping[str, str],
    capped: bool,
    amlr: bool = False,
    as_of: str | None = None,
) -> list[dict[str, Any]]:
    """Companies at or possibly above the threshold whose own owners the
    answer does not reach, and why. ``amlr``: the EU AML Regulation's own rule
    is applied, so a trust or foundation is always a stop, whoever the sources
    link to it (Article 55, which the answer does not compute)."""
    def c(x: str) -> str:
        return canon.get(x, x)

    resolve = resolver(bods)
    people = {s.get("statementId") for s in bods if s.get("recordType") == "person"}
    day = as_of or default_as_of()
    owned = set()
    linked: dict[str, set[str]] = {}  # company → the people currently linked to it
    all_records: dict[str, list[dict[str, Any]]] = {}
    for s in bods:
        if s.get("recordType") == "relationship":
            rd = s.get("recordDetails") or {}
            sid = resolve(rd.get("subject"))
            if sid:
                owned.add(c(sid))
                who = resolve(rd.get("interestedParty"))
                if who in people and not statement_lifecycle(s, day).ended:
                    linked.setdefault(c(sid), set()).add(c(str(who)))
        elif s.get("recordType") == "entity" and isinstance(s.get("statementId"), str):
            all_records.setdefault(c(s["statementId"]), []).append(s)
    by_canon: dict[str, dict[str, Any]] = {}
    for s in bods:
        if s.get("recordType") == "entity" and isinstance(s.get("statementId"), str):
            cid = c(s["statementId"])
            if lei_of(s) or cid not in by_canon:
                by_canon.setdefault(cid, s)
                if lei_of(s) and not lei_of(by_canon[cid]):
                    by_canon[cid] = s
    out = []
    for o in calculated:
        if o["kind"] != "entity":
            continue
        cids = [c(i) for i in io.party_ids(o)]
        found = amlr_entity_rules.classify(
            (s for i in cids for s in all_records.get(i, [])), by_name=True
        )
        always = amlr and found is not None and found.kind in (
            amlr_entity_rules.FOUNDATION, amlr_entity_rules.TRUST
        )
        if not owned.isdisjoint(cids) and not always:
            continue
        records = [by_canon[i] for i in cids if i in by_canon]
        if any(
            ((s.get("recordDetails") or {}).get("entityType") or {}).get("type") in STATE_TYPES
            for s in records
        ):
            continue  # a state or state body is the top of its chain
        lei = next(filter(None, map(lei_of, records)), None)
        if found is not None:
            reason = amlr_entity_rules.stop_reason(
                found, amlr, len(set().union(*(linked.get(i, set()) for i in cids)))
            )
        elif not lei:
            reason = "no LEI to follow; its owners are not in the sources OpenCheck reached"
        elif lei in refused:
            reason = f"its own lookup did not complete ({refused[lei]})"
        elif lei in expanded:
            reason = "its own lookup found no owners in any source"
        elif capped:
            reason = f"not followed: the {MAX_HOPS}-lookup limit for one call was reached"
        else:
            reason = "not followed: raise depth (up to 3) to look up its owners"
        out.append({"name": o["name"], "lei": lei, "figures": [f["text"] for f in o["figures"]],
                    "reason": reason,
                    **({"entity": found.kind} if found is not None else {}),
                    **({"parties": cids, "position": o["position"], "held": o.get("held") or [
                        f"{f['text']}, {f['source']}" for f in o["figures"] if f["position"] != "below"
                    ]} if always else {}),
                    **({"note": amlr_entity_rules.ARTICLE_55} if always else {})})
    return out


def through_arrangements(
    stops: list[dict[str, Any]], links: amlr_people.Links, amlr: bool
) -> dict[str, Any]:
    """The answer's ``owners_through_arrangements`` (Article 55): the people in
    the Article 57 or 58 positions of each foundation or trust that holds 25%
    or more of the company, or controls it. Takes ``parties``, ``position`` and
    ``held`` off the stops it reads; they are not part of the answer."""
    bodies: list[dict[str, Any]] = []
    people: dict[str, dict[str, Any]] = {}
    for stop in stops:
        ids, position, held = (stop.pop(k, None) for k in ("parties", "position", "held"))
        if not amlr or not ids:
            continue
        found = amlr_people.role_holders(links, ids, stop["entity"])
        bodies.append({
            "party": ids[0], "name": stop["name"], "entity": stop["entity"],
            "article": amlr_entity_rules.RULES[stop["entity"]].article,
            "holding": held, "holding_position": position, **found,
        })
        for p in found["people"]:
            row = people.setdefault(p["party"], {**{k: p[k] for k in ("party", "name", "kind")}, "through": []})
            row["through"].append({"party": ids[0], "name": stop["name"], "roles": [
                amlr_people.role_words(r) if r["ended"] else r["label"] for r in p["roles"]]})
    note = amlr_people.THROUGH_NOTE if amlr else amlr_people.THROUGH_NOT_APPLIED
    return {"applied": amlr, "bodies": bodies, "people": list(people.values()), "note": note}


def _control_routes(
    bods: list[dict[str, Any]], subject_ids: list[str], rule: Rule, as_of: str
) -> list[dict[str, Any]]:
    if not amlr_control.applies(rule):
        return []
    return amlr_control.routes(bods, subject_ids, as_of, party_canon(bods, as_of))


def rights_owners(
    bods: list[dict[str, Any]], subject_ids: list[str], rule: Rule, as_of: str,
    read: Callable[[str], str] = io._as_filed,
) -> list[dict[str, Any]]:
    """Every party whose votes, or whose rights to profits or assets, meet or
    may meet the AMLR's 25%, in the row shape of ``calculated_owners`` with the
    ``right`` it rests on. Nobody is left out for being listed elsewhere:
    ``rights_beside`` does that."""
    if not amlr_control.applies(rule):
        return []
    measured = amlr_rights.payloads(bods, subject_ids, as_of, party_canon(bods, as_of))
    return [
        {**row, "right": amlr_rights.RIGHTS[right]}
        for right, payload in measured.items()
        for row in calculated_owners(payload, rule, read)[0]
    ]


def rights_beside(
    rows: list[dict[str, Any]],
    calculated: list[dict[str, Any]],
    control: Mapping[str, Any],
    canon: Mapping[str, str],
) -> list[dict[str, Any]]:
    """The rights rows that add something: not a party already above on its
    shares or certain through control, and not a possible one listed as
    possible."""
    def ids(row: Mapping[str, Any]) -> set[str]:
        return {canon.get(i, i) for i in io.party_ids(row)}

    certain: set[str] = set()
    possible: set[str] = set()
    for o in calculated:
        (certain if o["position"] == "above" else possible).update(ids(o))
    for p in control["people"]:
        (certain if p["result"] == amlr_control.MEETS else possible).update(ids(p))
    return [
        r for r in rows
        if certain.isdisjoint(ids(r))
        and (r["position"] == "above" or possible.isdisjoint(ids(r)))
    ]


def _with_control_chains(
    owners: list[dict[str, Any]],
    routes: list[dict[str, Any]],
    payload: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    """``owners`` plus the entities a control route reaches below the
    threshold: whoever stands above one may be an owner under Article 54, so
    its chain is followed, and its stop said, like any other. ``routes`` are
    control routes and then ``rights_owners`` rows: a row is given the position
    a calculated one has, and a right's figure says which right it is."""
    have = {i for o in owners for i in io.party_ids(o)}
    figures = {
        i: h.get("figures") or [] for h in io.with_figures(payload) for i in io.party_ids(h)
    }
    rights: dict[str, list[dict[str, Any]]] = {}
    for r in routes:
        if r.get("right"):
            rights.setdefault(r["party"], []).append(r)
    out = list(owners)
    for r in routes:
        if r["kind"] != "entity" or r["party"] in have:
            continue
        have.add(r["party"])
        by_right = [
            {**f, "text": f"{f['text']} of the {row['right']}"}
            for row in rights.get(r["party"], []) for f in row["figures"]
        ]
        out.append({
            **r,
            "position": r.get("position") or (
                "above" if r.get("result") == amlr_control.MEETS else "may_be_above"),
            "figures": [
                {"position": "below", **f} for f in figures.get(r["party"]) or []
            ] + by_right,
            "held": [] if by_right else [
                f"{x['text']}, {x['source']}" for x in r.get("routes") or []],
        })
    return out


# ----------------------------------------------------------------------
# Depth: follow corporate owners above the threshold
# ----------------------------------------------------------------------
HopFn = Callable[[str, str], Awaitable[list[dict[str, Any]]]]


@dataclass
class Network:
    bods: list[dict[str, Any]]
    subject_ids: list[str]
    payload: dict[str, Any]
    expanded: set[str]
    refused: dict[str, str]
    hops: int
    capped: bool
    depth_reached: int
    #: The lookup's ``degraded_sources``, then each extra lookup's own
    #: screening gaps, marked with the ``lei`` it was for.
    degraded: list[dict[str, Any]] = field(default_factory=list)
    #: The statementIds the lookup's sanctions screen read
    #: (``cross_check.screened_statement_ids``); None when no screen ran or
    #: the caller did not say.
    screened: set[str] | None = None


async def grow(
    bods: list[dict[str, Any]],
    subject_ids: list[str],
    payload: dict[str, Any] | None,
    rule: Rule,
    depth: int,
    hop: HopFn,
    as_of: str,
    subject_lei: str | None = None,
) -> Network:
    """Follow corporate owners at or above the threshold up to ``depth`` - 1
    extra layers, at most ``MAX_HOPS`` lookups. ``hop(lei, anchor)`` returns
    that company's lookup BODS with its ids remapped onto ``anchor``."""
    from .bods import unique_statements

    bods = list(bods)
    payload = dict(payload) if payload else io.listed(bods, subject_ids, as_of)
    expanded: set[str] = {subject_lei} if subject_lei else set()
    refused: dict[str, str] = {}
    hops, capped, reached = 0, False, 1
    for _layer in range(max(0, min(depth, MAX_DEPTH) - 1)):
        owners, _ = calculated_owners(payload, rule)
        owners = _with_control_chains(
            owners,
            _control_routes(bods, subject_ids, rule, as_of)
            + rights_owners(bods, subject_ids, rule, as_of),
            payload,
        )
        canon = io.lookup_canon(bods)
        by_canon: dict[str, dict[str, Any]] = {}
        for s in bods:
            sid = s.get("statementId")
            if s.get("recordType") == "entity" and isinstance(sid, str) and lei_of(s):
                by_canon.setdefault(canon.get(sid, sid), s)
        todo: list[tuple[str, str]] = []
        for o in owners:
            if o["kind"] != "entity":
                continue
            anchor = next((i for i in io.party_ids(o) if i in by_canon), "")
            lei = lei_of(by_canon.get(anchor))
            if lei and lei not in expanded and lei not in refused:
                todo.append((lei, anchor))
        if not todo:
            break
        added = False
        for lei, anchor in todo:
            if hops >= MAX_HOPS:
                capped = True
                break
            hops += 1
            try:
                layer = await hop(lei, anchor)
            except Exception as exc:  # noqa: BLE001 — one owner's lookup never fails the answer
                detail = getattr(exc, "detail", None) or exc.__class__.__name__
                refused[lei] = str(detail)[:120]
                continue
            expanded.add(lei)
            if layer:
                bods = unique_statements(bods + layer)
                added = True
        if added:
            reached += 1
            payload = io.listed(bods, subject_ids, as_of)
        if capped:
            break
    return Network(bods, subject_ids, payload, expanded - ({subject_lei} if subject_lei else set()),
                   refused, hops, capped, reached)


# ----------------------------------------------------------------------
# The answers
# ----------------------------------------------------------------------
def owners_answer(
    *,
    lei: str | None,
    legal_name: str | None,
    jurisdiction: str | None,
    net: Network,
    rule: Rule,
    depth: int,
    as_of: str,
    license_notices: list[Any] | None = None,
    risk_signals: list[Any] | None = None,
    disclosure: Mapping[str, Any] | None = None,
    comparison: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    from .owner_comparison import without_statements  # local: it reads this module

    canon = party_canon(net.bods, as_of)
    latin = LatinNames.for_run(net.bods, canon)

    def said(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        """The rows as the summary reads them, a Latin form in brackets."""
        return [{**r, "name": latin.show(str(r["name"]), r.get("party"))} for r in rows]

    calculated, unmeasured = calculated_owners(net.payload, rule, latin.show)
    declared = declared_owners(net.bods, net.subject_ids, as_of)
    controllers = registered_controllers(net.bods, net.subject_ids, as_of)
    both = in_both(calculated, declared + controllers, canon)
    routes = _control_routes(net.bods, net.subject_ids, rule, as_of)
    control = amlr_control.block(rule, routes, calculated, declared, net.payload, canon)
    amlr = amlr_control.applies(rule)
    by_right = rights_owners(net.bods, net.subject_ids, rule, as_of, latin.show)
    followed = _with_control_chains(calculated, routes + by_right, net.payload)
    stops = chain_stops(followed, net.bods, canon, net.expanded, net.refused, net.capped, amlr, as_of)
    links = amlr_people.Links(net.bods, canon, as_of)
    arrangements = through_arrangements(stops, links, amlr)
    states = state_groups(net.bods)
    filed = filed_bodies(net.bods, states, as_of)
    shown = fold_states(calculated, states, filed)
    below = below_threshold(net.payload, rule, latin.show)
    # A state already listed above is not listed again for a smaller figure.
    listed = {o["party"] for o in shown}
    below = [o for o in fold_states(below, states, filed) if o["party"] not in listed]
    # One right at a time, so a state's votes are never folded with its other
    # rights.
    beside = rights_beside(by_right, calculated, control, canon)
    rights = [
        o for right in amlr_rights.RIGHTS.values()
        for o in fold_states([r for r in beside if r["right"] == right], states, filed)
        if not (o["party"] in listed and o.get("kind") == "state")
    ]
    measured = {canon.get(i, i) for r in beside for i in io.party_ids(r)}
    unmeasured = [
        u for u in unmeasured
        if u["status"] != io.STATUS_VOTING or canon.get(str(u["party"]), str(u["party"])) not in measured
    ]
    subject_ids = set(net.subject_ids)
    entity = amlr_entity_rules.classify(s for s in net.bods if s.get("statementId") in subject_ids)
    # Said beside a national rule only where the Regulation will replace it.
    if entity and not amlr and not (
        rule.basis == "national" and amlr_in_force(jurisdiction, AMLR_APPLIES_FROM)
    ):
        entity = None
    holders = (
        amlr_people.role_holders(links, subject_ids, entity.kind)
        if entity and entity.kind in amlr_people.POSITIONS else None
    )
    # Offered only for a company, and only when nothing above names a person.
    named = [*shown, *control["people"], *rights, *(d for d in declared if d["current"]), *arrangements["people"]]
    managers = None
    if entity is None and not any(r["kind"] == "person" for r in named):
        managers = amlr_people.senior_managers(links, subject_ids)
    unnamed = unnamed_holdings(net.bods, net.subject_ids, as_of)
    test = sanctions_ownership_block(risk_signals, net, as_of)
    screening = holders_screened(net, canon, unnamed, latin.show)
    if test is not None:
        test = {**test, "holders_screened": screening,
                "summary": f"{test['summary']} {screening['summary']}"}
    caution = degraded_caution(net.degraded)
    if caution or screening["all"] is False:
        caution = " " + " ".join(x for x in (caution, screening["summary"]) if x)
    answer = {
        "lei": lei,
        **latin.fields(legal_name, "legal_name"),
        "jurisdiction": jurisdiction,
        "rule": rule.as_dict(),
        "calculated_owners": shown,
        "owners_through_control": control,
        "owners_through_rights": amlr_rights.block(amlr, rights),
        "owners_through_arrangements": arrangements,
        "entity_rule": amlr_entity_rules.subject_block(entity, amlr, holders),
        "senior_managers": managers,
        "declared_beneficial_owners": declared,
        "registered_controllers": controllers,
        "in_both": both,
        "listed_without_a_figure": unmeasured,
        "largest_below_threshold": below[:BELOW_MAX],
        "unnamed_holdings": unnamed,
        "by_source": None,
        "chain_stops": stops,
        "depth": {
            "requested": depth,
            "layers_reached": net.depth_reached,
            "extra_lookups": net.hops,
            "hop_limit_reached": net.capped,
            "max_extra_lookups": MAX_HOPS,
        },
        "as_of": as_of,
        "method": {
            "name": "Integrated ownership",
            "description": io.METHOD_DESCRIPTION,
            "credit": io.METHOD_CREDIT,
        },
        "note": DETERMINATION_NOTE,
        "undated_note": (
            io.UNDATED_NOTE
            if any(f.get("undated") for o in shown + below[:BELOW_MAX] for f in o["figures"])
            or any(u["undated"] for u in unnamed)
            else None
        ),
        "fullcheck_url": FULLCHECK_URL.format(lei=lei) if lei else None,
        "license_notices": license_notices or [],
        "hint": HINT,
        "summary": _summary(latin.show(legal_name or ""), rule, said(shown), said(declared), both, stops,
                            said(controllers), disclosure, said(below), unnamed,
                            entity=entity, amlr=amlr, rights=rights, holders=holders, arrangements=arrangements)
        + amlr_control.sentence({**control, "people": said(control["people"])}) + amlr_rights.sentence(said(rights))
        + (amlr_people.managers_sentence({**managers, "people": said(managers["people"])}) if managers else "")
        + _sanctions_sentence(risk_signals) + caution,
        "degraded_sources": net.degraded,
        "sanctions_ownership_test": test,
    }
    answer.update(latin.annotate(answer))
    # The table's names already carry their Latin forms, as the page prints them.
    answer["by_source"] = without_statements(comparison)
    return answer


def holders_screened(
    net: Network, canon: Mapping[str, str], unnamed: list[dict[str, Any]],
    say: Callable[[str], str] = io._as_filed,
) -> dict[str, Any]:
    """Whether the sanctions screen behind the ownership test read every named
    current holder: ``all`` is True, False, or None when it cannot be said.

    The screen reads a limited number of related parties per lookup, and only
    the first lookup's: a holder found by an extra lookup was never screened
    for this test. A holder missed either way reads like a screened, clean one
    unless it is said."""
    def c(x: str) -> str:
        return canon.get(x, x)

    holders = [h for h in io.with_figures(net.payload) if h.get("status") != io.STATUS_FORMERLY]
    failed = any(
        d.get("check") == "cross_source_names"
        and d.get("source_id") in ("opensanctions", "opencheck")
        and d.get("reason") != DEGRADED_TRUNCATED
        and not d.get("lei")
        for d in net.degraded
    )
    missed: list[str] = []
    everyone: bool | None
    if net.screened is None:
        everyone = None
        text = "No sanctions screen of the holders is recorded for this answer, so an owner's designation could be missed."
    else:
        read = {c(s) for s in net.screened}
        missed = [
            str(h["name"]) for h in holders if not read.issuperset(map(c, io.party_ids(h)))
        ]
        if missed:
            everyone = False
            text = (
                f"{len(missed)} of {len(holders)} named holder(s) not screened for sanctions: "
                + "; ".join(map(say, missed[:8])) + ("; …" if len(missed) > 8 else "")
                + ". A designation of theirs would not show here."
            )
        elif failed:
            everyone = None
            text = "The sanctions screen failed for some related parties, so not every holder may have been screened."
        elif holders:
            everyone = True
            text = f"Every named holder ({len(holders)}) was screened for sanctions."
        else:
            everyone = True
            text = "The sources name no current holder to screen."
    if unnamed:
        text += " Holdings whose holder the source does not name cannot be screened."
    return {"all": everyone, "named_holders": len(holders), "not_screened": missed,
            "unnamed_holdings": bool(unnamed), "summary": text}


def _sanctions_sentence(signals: list[Any] | None) -> str:
    from . import sanctions_ownership as so

    sig = so.signal_of(signals)
    if sig is None:
        return ""
    regimes = (sig.get("evidence") or {}).get("regimes") or []
    return " Sanctions ownership test (computed): " + so.regimes_sentence(regimes)


_HOLDER_KEYS = ("name", "stake", "designated", "basis", "held_by")


def sanctions_ownership_block(
    signals: list[Any] | None, net: Network | None = None, as_of: str | None = None
) -> dict[str, Any] | None:
    """Phase 342: the lookup's sanctions 50% rule, per regime — the one
    *finding* in this answer, carried over from the lookup's own
    ``SANCTIONS_OWNERSHIP_TEST`` / ``_POSSIBLE`` signal (never recomputed
    from the integrated figure above, which multiplies; the rule counts a
    caught company's holding in full).

    Without a signal the answer is never a bare null (the MCP testing of 7
    Nov 2026, issue 7): ``status`` says whether the test was not met or no
    designated party holds shares, the parties left out as name-only matches
    are listed, and ``subject_designated`` says when the company is itself
    designated. None only when no network is passed (a caller predating it)."""
    from . import sanctions_ownership as so

    sig = so.signal_of(signals)
    if sig is None:
        if net is None:
            return None
        return so.outcome(
            net.bods, net.subject_ids, list(signals or []), as_of or default_as_of(),
            io.lookup_canon(net.bods),
        )
    ev = sig.get("evidence") or {}
    return {
        "finding": sig.get("code"),
        "status": so.STATUS_MEETS if sig.get("code") == so.SANCTIONS_OWNERSHIP_TEST else so.STATUS_MAY_MEET,
        "subject_designated": so.subject_regimes(signals or []),
        "kind": sig.get("kind"),
        "confidence": sig.get("confidence"),
        "summary": sig.get("summary"),
        "regimes": [
            {
                "regime": r.get("regime"),
                "rule": r.get("rule"),
                "result": r.get("result"),
                "if_confirmed": r.get("if_confirmed", False),
                "sources": [
                    {
                        "source": row.get("source"),
                        "result": row.get("result"),
                        "holding": (row.get("figure") or {}).get("text"),
                        **({"limb": row["limb"]} if row.get("limb") else {}),
                        **({"test": row["test"]} if row.get("test") else {}),
                        "holders": [
                            {k: h.get(k) for k in _HOLDER_KEYS if h.get(k) is not None}
                            for h in row.get("holders") or []
                        ],
                        **({"name_only": row["name_only"]} if row.get("name_only") else {}),
                    }
                    for row in r.get("sources") or []
                ],
            }
            for r in ev.get("regimes") or []
        ],
        "designated": ev.get("designated") or [],
        "method": ev.get("description"),
        "not_computed": ev.get("not_computed"),
        "as_of": ev.get("as_of"),
        "credit": ev.get("credit"),
    }


def _summary(name, rule, calculated, declared, both, stops, controllers=(), disclosure=None,
             below=(), unnamed=(), *, entity=None, amlr=False, rights=(), holders=None,
             arrangements=None) -> str:
    above = [o for o in calculated if o["position"] == "above"]
    maybe = [o for o in calculated if o["position"] == "may_be_above"]
    current = [d for d in declared if d["current"]]
    registered = [d for d in controllers if d["current"]]
    # "More than 25%" leaves out a holder at exactly 25%, so the words follow
    # the rule's own operator, and such a holder is not "below" it either.
    strict = rule.operator == ">"
    reach = "above" if strict else "at or above"
    bits = [f"{name or 'The company'} — rule applied: {rule.text}."]
    if entity is not None:
        bits.append(amlr_entity_rules.subject_sentence(
            name or "This entity", entity, amlr, amlr_people.people_sentence(holders) if holders else ""))
    if above:
        bits.append(
            f"Calculated {reach} the threshold: "
            + "; ".join(
                o["name"] + " (" + ", ".join(
                    f"{f['text']} {f['source']}" + (f" as {f['as']}" if f.get("as") else "")
                    + (f", {UNDATED_LABEL}" if f.get("undated") else "")
                    for f in o["figures"] if f["position"] == "above"
                ) + ")"
                for o in above[:8]
            )
            + ("; …" if len(above) > 8 else "") + "."
        )
    elif entity is not None and amlr:
        pass  # "nobody meets the threshold" would answer a test that is not this entity's
    elif rights:
        bits.append(f"No party's shares are calculated {reach} the threshold.")
    else:
        bits.append(f"No party is calculated {reach} the threshold.")
    if maybe:
        bits.append(f"{len(maybe)} more may be above it (a band or an unstated share).")
    named_below = list(below[:BELOW_MAX]) if not above and not maybe else []
    if named_below:
        more = len(below) - len(named_below)
        bits.append(
            ("Largest holders not above it: " if strict else "Largest holders below it: ")
            + "; ".join(
                o["name"] + " (" + ", ".join(
                    f"{f['text']} {f['source']}" + (f" as {f['as']}" if f.get("as") else "")
                    + (f", {UNDATED_LABEL}" if f.get("undated") else "")
                    for f in o["figures"]
                ) + ")"
                for o in named_below
            )
            + (f"; and {more} more, which a lower threshold lists" if more else "") + "."
        )
    for u in unnamed:
        described = str(u["described_as"] or "").strip().rstrip(".")
        if is_own_shares(described):
            bits.append(f"{u['text'] or 'A holding of unstated size'} is the company's own shares "
                        f"(treasury stock), according to {u['source']}.")
            continue
        bits.append(
            f"{u['text'] or 'A holding of unstated size'} is held by parties {u['source']} does not name"
            + (f": {described}" if described else "") + "."
        )
    if any(f.get("undated") for o in [*calculated, *named_below] for f in o["figures"]) or any(
        u["undated"] for u in unnamed
    ):
        bits.append(io.UNDATED_NOTE)
    bits.append(
        f"{len(current)} current declared beneficial owner(s)"
        + (": " + "; ".join(f"{d['name']} ({d['source']})" for d in current[:8])
           + ("; …" if len(current) > 8 else "") if current else "")
        + (f"; {len(both)} in both lists." if both else ".")
    )
    if registered:
        bits.append(
            "Named on a beneficial ownership register as a controlling legal entity, "
            "not a natural person: "
            + "; ".join(f"{d['name']} ({d['source']})" for d in registered[:8])
            + ("; …" if len(registered) > 8 else "") + "."
        )
    if not above and not maybe and not current and not registered:
        # A source whose holders are named just above is not quoted again.
        quoted = {f["source_id"] for o in named_below for f in o["figures"]}
        said = _declared_lines(disclosure, quoted)
        if said:
            bits.append("What the sources say about owners: " + "; ".join(said) + ".")
    other = [s for s in stops if s.get("entity")]
    if len(stops) > len(other):
        bits.append(f"{len(stops) - len(other)} chain(s) stop at a company whose owners were not reached.")
    by_reason: dict[str, list[str]] = {}
    for s in other:
        by_reason.setdefault(s["reason"], []).append(str(s["name"]))
    for reason, names in by_reason.items():
        bits.append(f"The chain stops at {', '.join(names[:8])}: {reason}.")
    bits.extend(dict.fromkeys(s["note"] for s in other if s.get("note")))
    for body in (arrangements or {}).get("bodies") or []:
        bits.append(f"{body['name']}: {amlr_people.people_sentence(body)}")
    return " ".join(bits)


def _declared_lines(
    disclosure: Mapping[str, Any] | None, quoted: Iterable[str] = ()
) -> list[str]:
    """The lookup's ``disclosure_status`` lines for sources that declare
    owners — said when every list above is empty, so the answer never reads
    as "no owners" beside a source that has them on record (Eli Lilly's SEC
    EDGAR shareholders, the MCP testing of 7 Nov 2026)."""
    out = []
    quoted = set(quoted)
    for row in (disclosure or {}).get("by_source") or []:
        if isinstance(row, Mapping) and row.get("source") in quoted and all(
            e.get("value") == "declared" and e.get("covers") == "shareholders"
            for e in row.get("entries") or []
        ):
            continue
        if isinstance(row, Mapping) and "declared" in (row.get("values") or []) and row.get("line"):
            out.append(f"{row.get('source_name') or row.get('source')} — {row['line']}")
    return out


# ----------------------------------------------------------------------
# The map
# ----------------------------------------------------------------------
_ACRONYM = re.compile(r"\(([A-Z][A-Z0-9&-]{1,9})\)")


def short_source(label: str) -> str:
    """A source's name as the drawn map says it: the part before " — "
    ("SEC EDGAR — U.S. Securities and Exchange Commission" → "SEC EDGAR"),
    or, for a long name with no dash, its bracketed acronym after any
    upper-case lead word ("OECD-UNSD Multinational Enterprise Information
    Platform (MEIP), 'Group Register' sheet." → "OECD-UNSD MEIP"). Anything
    else is unchanged. The map's JSON rows keep the full name.

    The post-deploy re-test, 7 Nov 2026: Eli Lilly's figure lines were cut
    at "SEC EDGAR — U.S. Securities and Exchange Commissi…", and Taqa
    Bratani's MEIP label wrapped to four lines."""
    label = label.strip()
    head, dash, _rest = label.partition(" — ")
    if dash and head:
        return head
    if len(label) <= _SHORT_SOURCE_MAX:
        return label
    m = _ACRONYM.search(label)
    if not m:
        return label
    lead = label.split()[0]
    if lead.upper() == lead and lead != m.group(1) and any(ch.isalpha() for ch in lead):
        return f"{lead} {m.group(1)}"
    return m.group(1)


#: A name up to this long is drawn whole ("Estonian e-Business Register
#: (e-Äriregister)" is 44).
_SHORT_SOURCE_MAX = 45


def _clip(text: str, n: int) -> str:
    return text if len(text) <= n else text[: n - 1].rstrip() + "…"


def _bundle_parallel(edges: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One drawn line per owner–owned pair, labelled once per
    source. Two sources naming one party (a referent group, or a folded state)
    used to draw two or three lines on the same corridor with their labels
    stacked on top of each other (Eesti Energia, Equinor — the MCP testing, 7
    Nov 2026). The interest wording is said once when every source words it
    the same way; otherwise each source's line carries its own wording."""
    groups: dict[tuple[str, str, bool], list[dict[str, Any]]] = {}
    for e in edges:
        groups.setdefault((e["from"], e["to"], bool(e["ended"])), []).append(e)
    out = []
    for (frm, to, ended), members in groups.items():
        # The line's style: ownership if any source says ownership, else
        # control, else GLEIF's accounting consolidation, else unknown (roles
        # are never drawn here).
        cats = [m["cat"] for m in members]
        cat = next(
            (c for c in ("ownership", "control", "consolidation", "unknown") if c in cats), cats[0]
        )
        def who(e: dict[str, Any]) -> str:
            return short_source(e["source"]) + (f" (as {'; '.join(e['bodies'])})" if e["bodies"] else "")

        if all(m["interest"] == members[0]["interest"] for m in members):
            lines = [*members[0]["interest"], *([who(m)] for m in members)]
        else:
            lines = [[" · ".join(x for line in m["interest"] for x in line) + " — " + who(m)] for m in members]
        out.append({
            "from": frm, "to": to, "lines": lines,
            "label": " · ".join(x for line in lines for x in line),
            "cat": cat, "ended": ended,
        })
    return out


def _map_layers(
    edges: Iterable[tuple[str, str]],
    subjects: set[str],
    level: Mapping[str, int],
    above: Iterable[tuple[str, str]] = (),
) -> tuple[dict[str, int], set[tuple[str, str]]]:
    """(each node's column, the cross-holdings) for the drawn (owner, owned)
    pairs, nearest the company first.

    A party's column is its **longest** current path down to the company, so a
    direct parent that is also the second layer up sits above the company in
    between. A cross-holding is a pair whose owned company already sits above
    its holder: every other pair points down at least one column. Until 22 Dec
    2026 the column was the shortest path, and a holding between two owners on
    one row — Jaguar Land Rover Automotive over Jaguar Land Rover Holdings —
    was called a cross-holding by the company itself.

    ``above`` are layout-only pairs (upper, lower) — GLEIF's ultimate parent
    over its direct one. One that would contradict a drawn edge is ignored.
    ``level`` (distance from the company) places a party whose way down is
    only through an ended relationship, which is not drawn.
    """
    owned_by: dict[str, set[str]] = {}  # holder → what it holds

    def reaches(top: str, bottom: str) -> bool:
        stack, seen = [top], {top}
        while stack:
            for n in owned_by.get(stack.pop(), ()):
                if n == bottom:
                    return True
                if n not in seen:
                    seen.add(n)
                    stack.append(n)
        return False

    cross: set[tuple[str, str]] = set()
    for holder, owned in edges:
        if holder == owned:
            continue
        if reaches(owned, holder):
            cross.add((holder, owned))
        elif holder not in subjects:  # the company is always the first column
            owned_by.setdefault(holder, set()).add(owned)
    for upper, lower in above:
        if upper != lower and upper not in subjects and not reaches(lower, upper):
            owned_by.setdefault(upper, set()).add(lower)

    layer: dict[str, int] = {}

    def place(n: str) -> int:
        if n not in layer:
            layer[n] = 0 if n in subjects else max(
                (1 + place(m) for m in owned_by.get(n, ())), default=level.get(n, 1)
            )
        return layer[n]

    for n in level:
        place(n)
    return layer, cross


def _paths_as_text(net: Network, as_of: str) -> dict[str, Any]:
    """The path to the top (``ownership_paths``) as lines an agent can quote."""
    from . import ownership_paths

    looked_up = [str(s["statementId"]) for s in net.bods
                 if s.get("recordType") == "entity" and s.get("statementId") and lei_of(s) in net.expanded]
    found = ownership_paths.compute(net.bods, net.subject_ids, looked_up=looked_up, as_of=as_of)
    section = ownership_paths.report_section(found)
    if section is None:
        return {"summary": found["heading"], "why": (found.get("end") or {}).get("text"), "paths": []}
    return {
        "summary": section["heading"],
        "paths": [{"top": p["top"], "lines": p["lines"], "notes": p["notes"]} for p in section["paths"]],
        "notes": section["notes"],
    }


def ownership_map(
    *,
    lei: str | None,
    legal_name: str | None,
    net: Network,
    source: str | None = None,
    as_of: str,
) -> tuple[dict[str, Any], str | None]:
    """(the JSON answer, the SVG). One map of the subject and every party above
    it, every source's edges labelled with the source; role edges (officers,
    board) are left out — this is the ownership and control structure."""
    from .bods.mapper import gleif_consolidation_levels, gleif_reporting_exception
    from .integrated_ownership import _excluded, canonical_names, party_name, source_key
    from .bods.consolidation import parent_words
    from .reporting.diagram import CONSOLIDATION, _edge_label, _node_kind, _node_label, _render, two_names

    bods = net.bods
    canon = party_canon(bods, as_of)
    states = state_groups(bods)
    state_of = {canon.get(sid, sid): group for sid, group in states.items()}

    def c(x: str) -> str:
        x = canon.get(x, x)
        group = state_of.get(x)
        return group[0] if group else x

    resolve = resolver(bods)
    subj = {c(s) for s in net.subject_ids}
    by_canon: dict[str, dict[str, Any]] = {}
    for s in bods:
        if s.get("recordType") in ("entity", "person") and isinstance(s.get("statementId"), str):
            cid = c(s["statementId"])
            prev = by_canon.get(cid)
            if prev is None or (not party_name(prev) and party_name(s)):
                by_canon[cid] = s
    # A folded state is drawn under the country's name (issue 4).
    for state_key, name in {g[0]: g[1] for g in states.values()}.items():
        by_canon[state_key] = {"recordType": "entity",
                         "recordDetails": {"name": name, "entityType": {"type": "state"}}}
    by_sid = {s.get("statementId"): s for s in bods if s.get("recordType") in ("entity", "person")}

    state_names = {g[0]: g[1] for g in states.values()}
    shown_as = {**canonical_names(bods, c), **state_names}
    latin = LatinNames(bods, c, shown_as)

    def filed_as(stmt: Mapping[str, Any], party: str) -> str | None:
        """The body a folded state's edge was filed under, else None."""
        if not party.startswith(STATE_KEY_PREFIX):
            return None
        rd = stmt.get("recordDetails") or {}
        return party_name(by_sid.get(resolve(rd.get("interestedParty")))) or None

    def body_of(stmt: Mapping[str, Any], party: str) -> str | None:
        """``filed_as`` for the drawing: None when the body is just
        "Government of <country>", which the node's own name already says."""
        body = filed_as(stmt, party)
        country = state_names.get(party, "").removesuffix(" (state)").casefold()
        if body and body.casefold().removeprefix("the ") == f"government of {country}":
            return None
        return body

    want = (source or "").strip().casefold() or None
    owners_of: dict[str, list[tuple[str, dict[str, Any], str]]] = {}
    # GLEIF reporting exceptions are filings, not parties: said in words, per
    # company, both levels folded into one entry when the reason is the same.
    # NON_PUBLIC (a parent that exists and is withheld) stays a drawn node.
    exceptions: dict[tuple[str, str], dict[str, Any]] = {}
    withheld: dict[tuple[str, str], dict[str, Any]] = {}
    for s in bods:
        if s.get("recordType") != "relationship":
            continue
        rd = s.get("recordDetails") or {}
        sub, party = resolve(rd.get("subject")), resolve(rd.get("interestedParty"))
        if not sub or not party:
            continue
        if c(sub) == c(party):
            # A state's record of itself (the Emirate of Abu Dhabi and the
            # country are one folded state): no link to draw.
            continue
        sid, label = source_key(s)
        if want and want not in (sid.casefold(), label.casefold()):
            continue
        exc = gleif_reporting_exception(s)
        if exc and not exc["undisclosed"]:
            entry = exceptions.setdefault((c(sub), exc["reason"]), {
                "company": c(sub), "reason": exc["reason"],
                "meaning": exc["meaning"], "levels": [],
            })
            if exc["level"] not in entry["levels"]:
                entry["levels"].append(exc["level"])
            continue
        if exc:
            # A withheld parent (NON_PUBLIC family) is drawn, once: GLEIF
            # files it at the direct and the ultimate level, and the two
            # bridges are the same undisclosed party, not two.
            withheld_key = (c(sub), exc["reason"])
            held = withheld.get(withheld_key)
            if held is not None:
                if exc["level"] not in held["levels"]:
                    held["levels"].append(exc["level"])
                continue
            withheld[withheld_key] = {
                "company": c(sub), "reason": exc["reason"],
                "meaning": exc["meaning"], "levels": [exc["level"]],
            }
        lines, cat = _edge_label(s)
        if cat == "role":
            continue
        owners_of.setdefault(c(sub), []).append((c(party), s, label))

    def consolidation_levels(stmt: dict[str, Any]) -> list[str]:
        """The parent levels when GLEIF says who consolidates the company; a
        withheld parent's are every level GLEIF files it at."""
        exc = gleif_reporting_exception(stmt)
        if exc:
            held = withheld.get((c(resolve((stmt.get("recordDetails") or {}).get("subject"))), exc["reason"]))
            return list(held["levels"]) if held else []
        return gleif_consolidation_levels(stmt)

    def words(stmt: dict[str, Any], levels: list[str]) -> tuple[list[list[str]], str]:
        """``_edge_label``, with the parent levels of an accounting
        consolidation taken from every statement the edge stands for."""
        lines, cat = _edge_label(stmt)
        if levels and cat == CONSOLIDATION:
            lines = [*lines[:-1], [parent_words(levels), *lines[-1][1:]]]
        return lines, cat

    # Breadth-first upward from the subject: nearest edges first.
    seen = set(subj)
    frontier = list(subj)
    level: dict[str, int] = {n: 0 for n in subj}
    ordered: list[tuple[str, str, dict[str, Any], str]] = []
    while frontier:
        nxt = []
        for node in frontier:
            for party, stmt, label in owners_of.get(node, []):
                ordered.append((party, node, stmt, label))
                if party not in seen:
                    seen.add(party)
                    level[party] = level[node] + 1
                    nxt.append(party)
        frontier = nxt

    figures: dict[str, list[str]] = {}
    # The same figures as drawn under a node: the source by its short name,
    # so the line fits the column (the JSON keeps the full name).
    drawn_figures: dict[str, list[str]] = {}
    for h in io.with_figures(net.payload):
        if h.get("status") == io.STATUS_CURRENT:
            # extend, not assign: a folded state gathers each body's figures.
            kept = [f for f in h.get("figures") or [] if f.get("minimum") is not None]
            figures.setdefault(c(str(h.get("party"))), []).extend(
                f"{f.get('text')} ({f.get('source')})" for f in kept
            )
            drawn_figures.setdefault(c(str(h.get("party"))), []).extend(
                f"{f.get('text')} ({short_source(str(f.get('source') or ''))})" for f in kept
            )

    rows = []
    for party, owned, stmt, label in ordered:
        life = statement_lifecycle(stmt, as_of)
        lines, _cat = words(stmt, consolidation_levels(stmt))
        body = filed_as(stmt, party)
        rows.append({
            **latin.fields(shown_as.get(party) or party, "owner", party),
            **(latin.fields(body, "owner_as") if body else {}),
            # A folded state is typed "state", as opencheck_owners types its
            # row (the post-deploy re-test, 7 Nov 2026).
            "owner_kind": (
                "state" if party.startswith(STATE_KEY_PREFIX)
                else "person" if (by_canon.get(party) or {}).get("recordType") == "person"
                else "entity"
            ),
            "interest": " · ".join(x for line in lines for x in line),
            **latin.fields(shown_as.get(owned) or owned, "owned", owned),
            "source": label,
            "status": "ended" if life.ended else "current",
        })

    # The image draws current edges only (an ended one is in the table, marked
    # "ended"), one per owner–owned–source–wording, nearest layers first.
    # GLEIF naming one parent as both the direct and the ultimate one is one
    # drawn edge that says both (two rows in the table).
    current_levels: dict[tuple[str, str, str], list[str]] = {}
    for party, owned, stmt, label in ordered:
        if not statement_lifecycle(stmt, as_of).ended:
            held_levels = current_levels.setdefault((party, owned, label), [])
            held_levels.extend(x for x in consolidation_levels(stmt) if x not in held_levels)
    drawable: list[tuple[str, str, dict[str, Any], str, list[list[str]], str]] = []
    seen_edges: dict[tuple[str, str, str, str], list[str]] = {}
    for party, owned, stmt, label in ordered:
        if statement_lifecycle(stmt, as_of).ended:
            continue
        lines, cat = words(
            stmt, current_levels[(party, owned, label)] if consolidation_levels(stmt) else []
        )
        edge_key = (party, owned, label, repr(lines))
        body = body_of(stmt, party)
        if edge_key in seen_edges:
            # One source naming two bodies of one state the same way is one
            # drawn edge, both bodies named on it.
            if body and body not in seen_edges[edge_key]:
                seen_edges[edge_key].append(body)
            continue
        seen_edges[edge_key] = [body] if body else []
        drawable.append((party, owned, stmt, label, lines, cat))

    def _named_node(n: str) -> str:
        name = shown_as.get(n) or ""
        return two_names(name, latin.of(name, n))

    shown = drawable[:MAP_MAX_EDGES]
    nodes: dict[str, dict[str, Any]] = {}
    edges: list[dict[str, Any]] = []
    for party, owned, stmt, label, interest, cat in shown:
        for n in (party, owned):
            if n not in nodes:
                st = by_canon.get(n)
                # One line per source's figure (three at most — a folded state
                # can carry three sources), each short enough for the column.
                sub = "\n".join(_clip(f, 56) for f in drawn_figures.get(n, [])[:3])
                nodes[n] = {"kind": _node_kind(st), "label": _named_node(n) or (_node_label(st) if st else n),
                            "sublabel": sub}
        bodies = seen_edges.get((party, owned, label, repr(interest))) or []
        edges.append({
            "from": party, "to": owned, "interest": interest, "source": label,
            "bodies": bodies, "cat": cat, "ended": statement_lifecycle(stmt, as_of).ended,
        })
    edges = _bundle_parallel(edges)

    # GLEIF's ultimate parent is above its direct parent by definition, so it
    # is placed so — for the layout only, no edge is drawn between them.
    parents: dict[str, dict[str, set[str]]] = {}
    for party, owned, stmt, _label, _interest, cat in shown:
        if cat == CONSOLIDATION:
            for lv in consolidation_levels(stmt):
                parents.setdefault(owned, {"direct": set(), "ultimate": set()})[lv].add(party)
    placed, cross = _map_layers(
        [(e["from"], e["to"]) for e in edges], subj, level,
        [(u, d) for p in parents.values() for u in p["ultimate"] - p["direct"] for d in p["direct"]],
    )

    svg: str | None = None
    if edges:
        title = f"{latin.show(legal_name or lei or 'Company')} — who owns it"
        layer = {n: placed.get(n, 0) for n in nodes}
        depth_max = max(layer.values())
        # Past one column, room for an edge's label beside a party's name.
        column = 310 if depth_max > 1 else 250
        svg, _summ = _render(
            nodes, edges, title, layer=layer, view_w=max(760, 270 + column * depth_max),
            max_h=None,
            note=map_cut_note(len(shown), len(drawable), ended_rows=sum(1 for r in rows if r["status"] == "ended")),
        )
    returns = len(cross)
    consolidations = sum(1 for d in drawable if d[5] == CONSOLIDATION)
    reporting_exceptions = []
    for entry in exceptions.values():
        levels = sorted(entry["levels"], key=["direct", "ultimate"].index)
        reporting_exceptions.append({
            **latin.fields(shown_as.get(entry["company"]) or entry["company"], "company", entry["company"]),
            "parent_levels": levels,
            "reason": entry["reason"],
            "meaning": entry["meaning"],
        })
    undisclosed_parents = [
        {
            **latin.fields(shown_as.get(e["company"]) or e["company"], "company", e["company"]),
            "parent_levels": sorted(e["levels"], key=["direct", "ultimate"].index),
            "reason": e["reason"],
            "meaning": e["meaning"],
        }
        for e in withheld.values()
    ]
    answer = {
        "lei": lei,
        **latin.fields(legal_name, "legal_name"),
        "source_filter": source,
        "summary": _map_summary(
            latin.show(legal_name or lei or ""), len(drawable) - consolidations, reporting_exceptions,
            undisclosed_parents, consolidations=consolidations,
        ) + (
            f" {returns} edge{'s' if returns != 1 else ''} where a company holds part of one"
            " of its own owners (a cross-holding) "
            f"{'are' if returns != 1 else 'is'} drawn as a curved arrow back to that owner."
            if svg and returns else ""
        ),
        "edges": rows,
        "edges_total": len(rows),
        "chain_entities": chain_entities.block(
            chain_entities.compute(bods, net.subject_ids, as_of, source)
        ),
        # The same map as text: one route per last known owner, that owner
        # first. Every source is read, so a one-source map does not carry it.
        **({} if source else {"paths_to_the_top": _paths_as_text(net, as_of)}),
        "edges_drawn": len(shown),
        "current_edges": len(drawable),
        "omitted_from_image": max(0, len(drawable) - len(shown)),
        "integrated_figures": _figures_by_name(figures, shown_as),
        "depth": {
            "layers_reached": net.depth_reached,
            "extra_lookups": net.hops,
            "hop_limit_reached": net.capped,
        },
        "reporting_exceptions": reporting_exceptions,
        "undisclosed_parents": undisclosed_parents,
        "fullcheck_url": FULLCHECK_URL.format(lei=lei) if lei else None,
        "as_of": as_of,
        "note": (
            "Each edge is one source's relationship, labelled with that source; a "
            "party two sources name appears once with both edges. 'Consolidates "
            "(accounting)' is GLEIF Level 2: the direct or ultimate parent that "
            "consolidates the company's accounts — say 'consolidated by', never "
            "'owned by' or 'controlled by'. The image draws "
            "current edges only (at most 16, nearest the company first) and says "
            "under the picture what it left out; every edge, ended ones included, "
            "is in 'edges'. 'chain_entities' describes each company above this one: "
            "register number, legal form, jurisdiction and its current holdings. "
            "'paths_to_the_top' is one route per last known owner in fixed words, that owner "
            "first and the company last, opening with why the path ends there: quote it when "
            "asked who is at the top. Officers and board roles "
            "— company secretaries included — are left out. A GLEIF reporting "
            "exception names no party, so it is listed under "
            "'reporting_exceptions' rather than drawn; an undisclosed parent "
            "(NON_PUBLIC) is drawn once, whatever levels GLEIF files it at, and "
            "listed under 'undisclosed_parents'. Holder sublabels are integrated figures, "
            "one per source, never added."
        ),
        "image": "attached as SVG" if svg else "no ownership or control edges to draw",
    }
    return answer, svg


def map_cut_note(drawn: int, current: int, *, ended_rows: int = 0) -> str | None:
    """The line the map image prints about what it leaves out, or None when it
    draws everything. The answer's JSON has always said it
    (``omitted_from_image``); the picture did not, so an image passed on alone
    read as the whole structure (T-Rank's shareholder-maps note, 20 Nov 2026:
    say when entities are left out)."""
    parts: list[str] = []
    if current > drawn:
        parts.append(
            f"{drawn} of {current} current relationships drawn, nearest the company first."
        )
    if ended_rows:
        parts.append(
            f"{ended_rows} ended {'relationship is' if ended_rows == 1 else 'relationships are'}"
            " not drawn."
        )
    if not parts:
        return None
    parts.append("Every relationship is listed in the table that comes with this map.")
    return " ".join(parts)


def _map_summary(
    name: str | None,
    current_edges: int,
    exceptions: list[dict[str, Any]],
    withheld: list[dict[str, Any]] | None = None,
    *,
    consolidations: int = 0,
) -> str:
    """One plain sentence on what the map shows — so an empty picture is never
    the whole answer."""
    subject = (name or "the company").rstrip(".")
    if current_edges:
        head = (
            f"{current_edges} current ownership or control "
            f"{'edge' if current_edges == 1 else 'edges'} above {subject}."
        )
    else:
        head = f"No source names a current owner or controller of {subject}."
    parts = [head]
    if consolidations:
        parts.append(
            f"{consolidations} current GLEIF accounting consolidation "
            f"{'edge' if consolidations == 1 else 'edges'}: a parent that consolidates a "
            "company's accounts, which is not a statement of ownership or control."
        )
    for e in withheld or []:
        levels = " and ".join(e["parent_levels"])
        parts.append(
            f"GLEIF records the {levels} parent of {shown_name(e, 'company').rstrip('.')} "
            f"as withheld ({e['reason']}): a parent exists but is not disclosed. "
            "It is drawn once, as an undisclosed parent."
        )
    for e in exceptions:
        levels = " and ".join(e["parent_levels"])
        noun = "parents" if len(e["parent_levels"]) > 1 else "parent"
        meaning = f" — {e['meaning']}" if e.get("meaning") else ""
        parts.append(
            f"GLEIF records a reporting exception for the {levels} {noun} of "
            f"{shown_name(e, 'company').rstrip('.')}: {e['reason']}{meaning}. It names no party."
        )
    return " ".join(parts)


def default_as_of() -> str:
    return today_iso()


def _figures_by_name(
    figures: Mapping[str, list[str]], names: Mapping[str, str]
) -> dict[str, list[str]]:
    """The map's ``integrated_figures``: display name → every figure for a
    node of that name. Two nodes can share a name — Rosneft's "Rosneftegaz
    JSC" from OpenSanctions and from GEM are two records with no shared
    identifier — and a dict keyed by name kept only the last, so the JSON
    disagreed with the image (the MCP testing of 7 Nov 2026, issue 3). Each
    figure names its source, so the gathered list stays readable; nothing is
    added."""
    out: dict[str, list[str]] = {}
    for k, v in figures.items():
        if not v:
            continue
        bucket = out.setdefault(names.get(k) or k, [])
        bucket.extend(f for f in v if f not in bucket)
    return out
