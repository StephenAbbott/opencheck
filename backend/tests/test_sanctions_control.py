"""The EU's and the UK's control tests, read as context (23 Dec 2026).

A designated party with more than half the votes, or the power to appoint the
board, may control the company under UK regulation 7(2) and the EU's Best
Practices. Stephen's decision: "may meet", context only, for the EU and the
UK. OFAC's rule is ownership only (FAQ 398).
"""

from __future__ import annotations

import pytest

from opencheck import sanctions_ownership as so
from opencheck.risk import SANCTIONS_OWNERSHIP_TEST, SANCTIONS_OWNERSHIP_TEST_POSSIBLE

from tests.test_sanctions_ownership_canada import (
    BOARD, _entity, _listed, _rel, _results, _run, _shares, _votes,
)

OFAC, EU, UK = "us_ofac_sdn", "eu_fsf", "gb_hmt_sanctions"
ALL3 = [OFAC, EU, UK]


def _row(sig, regime):
    [row] = next(r for r in sig["evidence"]["regimes"] if r["regime"] == regime)["sources"]
    return row


@pytest.mark.parametrize(("interest", "limb", "text"), [
    (_votes(minimum=75, maximum=100), so.LIMB_VOTES, "at least 75% up to 100% of the voting rights"),
    (BOARD, so.LIMB_BOARD, so.BOARD_TEXT),
])
def test_votes_or_board_power_may_meet_for_the_eu_and_uk_only(interest, limb, text):
    sig = _run([_rel("P", "T", interest)], [_listed("P", ALL3)])
    assert sig["code"] == SANCTIONS_OWNERSHIP_TEST_POSSIBLE and sig["kind"] == "context"
    assert _results(sig) == {
        "OFAC": so.RESULT_NONE, "EU": so.RESULT_MAY_MEET,
        "UK": so.RESULT_MAY_MEET, "CA": so.RESULT_NONE,
    }
    row = _row(sig, "UK")
    assert (row["test"], row["limb"], row["figure"]["text"]) == (so.TEST_CONTROL, limb, text)
    assert sig["summary"].startswith(
        "A designated party's voting rights or board power may meet the sanctions "
        "control test for EU and UK; this is context, not a finding. "
        "EU and UK: may meet through control"
    )
    assert "ownership test for" not in sig["summary"]
    assert so.report_rows(sig)[2][2] == so.CONTROL_WORDS


def test_control_never_becomes_a_finding():
    sig = _run([_rel("P", "T", _votes(100), BOARD)], [_listed("P", ALL3)])
    assert so.RESULT_MEETS not in _results(sig).values()


def test_a_party_on_ofacs_list_only_is_not_flagged_for_control():
    assert _run([_rel("P", "T", _votes(100), BOARD)], [_listed("P", [OFAC])]) is None


@pytest.mark.parametrize("votes", [_votes(50), _votes(minimum=25, maximum=50)])
def test_half_the_votes_is_not_a_majority(votes):
    """The EU's ownership test is "50% or more"; its control test is a majority."""
    assert _run([_rel("P", "T", votes)], [_listed("P", ALL3)]) is None


def test_two_parties_votes_are_not_added():
    rels = [_rel("P", "T", _votes(30)), _rel("Q", "T", _votes(30))]
    assert _run(rels, [_listed("P", ALL3), _listed("Q", ALL3)]) is None


def test_control_runs_through_a_controlled_company():
    sig = _run([_rel("P", "A", _votes(80)), _rel("A", "T", _shares(75))], [_listed("P", ALL3)])
    row = _row(sig, "UK")
    assert row["result"] == so.RESULT_MAY_MEET and row["test"] == so.TEST_CONTROL
    [holder] = row["holders"]
    assert holder["name"] == "A" and holder["held_by"] == [
        {"name": "P", "stake": "80% of the voting rights"},
    ]
    assert "a company that a designated party owns or controls holds shares (75%)" in sig["summary"]


def test_a_company_two_parties_own_together_can_control():
    """EU: P and Q own A between them, and A has the votes in T."""
    rels = [_rel("P", "A", _shares(30)), _rel("Q", "A", _shares(30)), _rel("A", "T", _votes(80))]
    sig = _run(rels, [_listed("P", ALL3), _listed("Q", ALL3)])
    assert _results(sig)["EU"] == so.RESULT_MAY_MEET
    assert _results(sig)["UK"] == so.RESULT_NOT_MET  # never aggregated


def test_shares_that_meet_the_test_outrank_control():
    sig = _run([_rel("P", "T", _shares(60), _votes(60), BOARD)], [_listed("P", ALL3)])
    assert sig["code"] == SANCTIONS_OWNERSHIP_TEST
    assert "test" not in _row(sig, "UK")


def test_votes_with_no_share_read_clearly():
    sig = _run([_rel("P", "T", _votes())], [_listed("P", ALL3)])
    assert _row(sig, "UK")["figure"]["text"] == "voting rights, share not stated"


def test_ended_control_and_name_only_matches_are_not_flagged():
    ended = {**BOARD, "endDate": "2020-01-01"}
    assert _run([_rel("P", "T", ended)], [_listed("P", ALL3)]) is None
    assert _run([_rel("P", "T", BOARD)], [_listed("P", ALL3, ident=False)]) is None


def test_a_name_only_controller_is_listed_when_there_is_no_signal():
    bods = [_entity("T"), _entity("P"), _rel("P", "T", BOARD)]
    out = so.outcome(bods, ["T"], [_listed("P", ALL3, ident=False)], "2026-12-23")
    [left_out] = out["not_counted"]
    assert left_out["stake"] == so.BOARD_TEXT and left_out["regimes"] == ["EU", "UK"]
    assert "Not counted, because the match is on the name only: P, can appoint" in out["summary"]


def test_the_owners_answer_carries_the_test_a_row_rests_on():
    from opencheck.owners import sanctions_ownership_block

    block = sanctions_ownership_block([_run([_rel("P", "T", BOARD)], [_listed("P", ALL3)])])
    rows = {r["regime"]: r["sources"] for r in block["regimes"]}
    assert rows["UK"][0]["test"] == so.TEST_CONTROL
