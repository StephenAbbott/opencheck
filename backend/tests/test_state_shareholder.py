"""When a state's holding is control, a shareholding, or a share nobody states.

The state-shareholder ticket (24 Dec 2026). Volkswagen was flagged
``STATE_CONTROLLED`` on the 11.8% Lower Saxony holds. The rule
(``opencheck/state_control.py``): 50% or more of the shares or votes, or a
control right the source states, is state control (risk); a smaller stated
share is a state shareholder (context); no share is said to be unstated
(context). A state is in exactly one of the three, chosen after every source
has been read.
"""

from __future__ import annotations

import pytest
from opencheck.risk import (
    INCLUDING_ENDED,
    STATE_CONTROLLED,
    STATE_OWNERSHIP_CODES,
    STATE_OWNERSHIP_UNSTATED,
    STATE_SHAREHOLDER,
    _state_ownership_signals,
    merge_state_signals,
)
from opencheck.routers.lookup import _merge_signals


def _entity(sid, name, *, etype="registeredEntity", country=None):
    rd = {"entityType": {"type": etype}, "name": name}
    if country:
        rd["jurisdiction"] = {"name": country, "code": country}
    return {"statementId": sid, "recordId": sid, "recordType": "entity", "recordDetails": rd}


def _state(sid="S", name="Ministry of Finance", country="NO"):
    return _entity(sid, name, etype="stateBody", country=country)


def _rel(sid, subject, ip, share=None, *, itype="shareholding", end=None, source=None):
    interest = {"type": itype}
    if share is not None:
        interest["share"] = share if isinstance(share, dict) else {"exact": share}
    if end:
        interest["endDate"] = end
    stmt = {
        "statementId": sid, "recordId": sid, "recordType": "relationship",
        "recordDetails": {
            "isComponent": False, "subject": subject, "interestedParty": ip,
            "interests": [interest],
        },
    }
    if source:
        stmt["source"] = {"opencheckSourceId": source}
    return stmt


def _signals(*rels, entities=(), source="opensanctions"):
    bods = [_entity("T", "Target Co"), _state(), *entities, *rels]
    return _state_ownership_signals(source, "", bods)


def _one(*rels, **kw):
    (sig,) = _signals(*rels, **kw)
    return sig


# --- the ticket's case --------------------------------------------------------


def test_volkswagen_has_a_state_shareholder_not_a_state_controller():
    bods = [
        _entity("T", "VOLKSWAGEN AKTIENGESELLSCHAFT"),
        _entity("S", "State of Niedersachsen", etype="stateBody", country="DE"),
        _rel("r", "T", "S", 11.8),
    ]
    (sig,) = _state_ownership_signals("climatetrace", "", bods)
    assert (sig.code, sig.kind) == (STATE_SHAREHOLDER, "context")
    assert "Germany, 11.8% — State of Niedersachsen" in sig.summary
    assert "shareholder" in sig.summary
    assert "controlling" not in sig.summary
    assert "control" not in sig.evidence["state_holdings"][0]


# --- the line -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("share", "code"),
    [
        (100, STATE_CONTROLLED),
        (50.12, STATE_CONTROLLED),
        (50, STATE_CONTROLLED),
        (49.99, STATE_SHAREHOLDER),
        (0.5, STATE_SHAREHOLDER),
        ({"minimum": 50, "maximum": 75}, STATE_CONTROLLED),
        # The low end is what the source is sure of.
        ({"minimum": 25, "maximum": 75}, STATE_SHAREHOLDER),
        (None, STATE_OWNERSHIP_UNSTATED),
    ],
)
def test_the_line_is_half_of_the_shares_on_the_low_end(share, code):
    assert _one(_rel("r", "T", "S", share)).code == code


def test_half_of_the_votes_is_control_whatever_the_shares():
    sig = _one(
        _rel("r1", "T", "S", 30), _rel("r2", "T", "S", 60, itype="votingRights"),
    )
    assert sig.code == STATE_CONTROLLED
    assert sig.evidence["state_holdings"][0]["control"] == ["majority_of_votes"]


@pytest.mark.parametrize(
    "itype", ["appointmentOfBoard", "controlByLegalFramework", "controlViaCompanyRulesOrArticles"]
)
def test_a_stated_control_right_is_control_with_no_share(itype):
    sig = _one(_rel("r", "T", "S", itype=itype))
    assert (sig.code, sig.kind) == (STATE_CONTROLLED, "risk")
    assert "by a control right the source states" in sig.summary


@pytest.mark.parametrize(
    "itype", ["otherInfluenceOrControl", "rightsGrantedByContract", "unknownInterest"]
)
def test_an_interest_that_does_not_say_control_is_not_read_as_control(itype):
    sig = _one(_rel("r", "T", "S", itype=itype))
    assert (sig.code, sig.kind) == (STATE_OWNERSHIP_UNSTATED, "context")
    assert "does not say how much it holds" in sig.summary


def test_ukraines_executive_power_role_is_not_read_as_control():
    # The ЄДР uses it for state enterprises and for holdings of 25% or more.
    rel = _rel("r", "T", "S", itype="controlByLegalFramework", source="edr_ukraine")
    assert _one(rel, source="edr_ukraine").code == STATE_OWNERSHIP_UNSTATED


# --- chains and several bodies ------------------------------------------------


def test_control_at_every_level_is_control_though_the_product_is_a_minority():
    sig = _one(
        _rel("r1", "A", "S", 60), _rel("r2", "T", "A", 60), entities=[_entity("A", "Holding A")],
    )
    assert sig.code == STATE_CONTROLLED
    assert "Norway, 36% — " in sig.summary
    assert "with control at every level of the chain" in sig.summary


def test_a_minority_link_breaks_the_chain():
    sig = _one(
        _rel("r1", "A", "S", 40), _rel("r2", "T", "A", 100), entities=[_entity("A", "Holding A")],
    )
    assert sig.code == STATE_SHAREHOLDER


def test_two_bodies_of_one_state_are_counted_together():
    sig = _one(
        _rel("r1", "T", "S", 30), _rel("r2", "T", "S2", 25),
        entities=[_state("S2", "State Pension Fund")],
    )
    assert sig.code == STATE_CONTROLLED
    assert "Norway, 55% — " in sig.summary


@pytest.mark.parametrize(("share", "code"), [(67, STATE_CONTROLLED), (60, STATE_CONTROLLED)])
def test_one_majority_named_by_two_bodies_is_still_a_majority(share, code):
    sig = _one(
        _rel("r1", "T", "S", share), _rel("r2", "T", "S2", share),
        entities=[_state("S2", "Government of Norway")],
    )
    assert sig.code == code


def test_two_states_are_never_added_together_and_can_carry_different_codes():
    sigs = _signals(
        _rel("r1", "T", "S", 60), _rel("r2", "T", "S2", 10),
        entities=[_state("S2", "Kingdom of Sweden", "SE")],
    )
    assert [s.code for s in sigs] == [STATE_CONTROLLED, STATE_SHAREHOLDER]
    assert "Sweden" not in sigs[0].summary
    assert "Norway" not in sigs[1].summary

    halves = _signals(
        _rel("r1", "T", "S", 30), _rel("r2", "T", "S2", 30),
        entities=[_state("S2", "Kingdom of Sweden", "SE")],
    )
    assert [s.code for s in halves] == [STATE_SHAREHOLDER]


# --- former holdings ----------------------------------------------------------


@pytest.mark.parametrize(("share", "code"), [
    (67, STATE_CONTROLLED), (12, STATE_SHAREHOLDER), (None, STATE_OWNERSHIP_UNSTATED),
])
def test_a_former_holding_keeps_its_code_and_says_it_ended(share, code):
    sig = _one(_rel("r", "T", "S", share, end="2020-01-01"))
    assert sig.code == code
    assert INCLUDING_ENDED in sig.summary


def test_a_former_majority_does_not_make_todays_minority_control():
    ministry = [_rel("r1", "T", "S", 80, end="2015-01-01")]
    today = [_entity("T", "Target Co"), _state("S2", "State Fund"), _rel("r2", "T", "S2", 12)]
    a = _one(*ministry, source="wikidata").to_dict()
    (b,) = _state_ownership_signals("climatetrace", "", today)
    (merged,) = merge_state_signals([a, b.to_dict()])
    assert merged["code"] == STATE_SHAREHOLDER


# --- across sources -----------------------------------------------------------


def _from(source, sid, share, itype="shareholding"):
    bods = [_entity("T", "Target Co"), _state(sid), _rel(f"r-{sid}", "T", sid, share, itype=itype)]
    return [s.to_dict() for s in _state_ownership_signals(source, "", bods)]


def test_a_majority_in_one_source_outweighs_a_missing_share_in_another():
    gem = _from("climatetrace", "g", 67)
    wikidata = _from("wikidata", "w", None, "otherInfluenceOrControl")
    assert wikidata[0]["code"] == STATE_OWNERSHIP_UNSTATED
    for order in ((gem, wikidata), (wikidata, gem)):
        found = [s for s in _merge_signals(*order) if s["code"] in STATE_OWNERSHIP_CODES]
        assert [s["code"] for s in found] == [STATE_CONTROLLED]
        assert len(found[0]["evidence"]["matches"]) == 2


def test_minorities_in_two_sources_are_not_added_up_to_control():
    found = _merge_signals(_from("climatetrace", "g", 30), _from("wikidata", "w", 29))
    assert [s["code"] for s in found] == [STATE_SHAREHOLDER]
    assert "Norway, 30% (Global Energy Monitor / Climate TRACE) or 29% (Wikidata)" in (
        found[0]["summary"]
    )


def test_merging_a_merged_signal_changes_nothing():
    once = _merge_signals(_from("climatetrace", "g", 67), _from("wikidata", "w", 20))
    assert _merge_signals(once) == once


# --- what the code means elsewhere --------------------------------------------


def test_only_state_control_reaches_the_verdict():
    from opencheck.verdict import _STATE

    assert _STATE == (STATE_CONTROLLED,)


def test_the_glossary_states_the_rule():
    from opencheck.glossary import CONTEXT, RISK, SIGNALS

    rows = {s.code: s for s in SIGNALS}
    assert rows[STATE_CONTROLLED].kind == RISK
    assert "50% or more" in rows[STATE_CONTROLLED].meaning
    assert rows[STATE_SHAREHOLDER].kind == rows[STATE_OWNERSHIP_UNSTATED].kind == CONTEXT
