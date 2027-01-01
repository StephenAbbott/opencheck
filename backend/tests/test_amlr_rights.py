"""``owners_through_rights``: Article 52(1) of the EU AML Regulation counts 25%
or more of the voting rights, or of the rights to profits or to surplus
assets, as it counts shares (the AMLR Chapter IV ticket, 29 Dec 2026)."""

from __future__ import annotations

import pytest

from tests.test_owners_phase340 import AS_OF, BAND, X, answer, ent, net_for, per, rel  # noqa: F401
from tests.test_owners_phase340 import _before_the_amlr_applies  # noqa: F401 — autouse

V = "votingRights"
PROFIT = "rightsToProfitOrIncome"
SURPLUS = "rightsToSurplusAssetsOnDissolution"


def _rows(bods, jurisdiction="EE", **kw):
    kw.setdefault("rule", "amlr")
    return answer(bods, jurisdiction, **kw)["owners_through_rights"]["parties"]


def _direct(share, t=V):
    return [ent("T", "Target"), per("P", "Pat"), rel("r", "T", "P", share, t=t)]


def _chain(low, high, t_low=V, t_high=V):
    return [ent("T", "Target"), ent("H", "HoldCo"), per("P", "Pat"),
            rel("r1", "T", "H", low, t=t_low), rel("r2", "H", "P", high, t=t_high)]


@pytest.mark.parametrize("right,words", [
    (V, "voting rights"), (PROFIT, "rights to profit or income"),
    (SURPLUS, "rights to surplus assets on dissolution"),
])
def test_a_direct_right_of_25_or_more_counts(right, words):
    a = answer(_direct(X(30), right), "EE", rule="amlr")
    (row,) = a["owners_through_rights"]["parties"]
    assert (row["name"], row["position"], row["right"]) == ("Pat", "above", words)
    assert row["figures"][0]["text"] == "30%"
    assert "No party's shares are calculated at or above the threshold." in a["summary"]
    assert f"Pat (30% OpenSanctions, {words})" in a["summary"]
    # Measured now, so no longer "voting rights, no figure".
    assert a["listed_without_a_figure"] == []


def test_exactly_25_counts_and_less_does_not():
    assert len(_rows(_direct(X(25)))) == 1
    a = answer(_direct(X(24)), "EE", rule="amlr")
    assert a["owners_through_rights"]["parties"] == []
    assert [u["status"] for u in a["listed_without_a_figure"]] == ["voting_rights_only"]
    assert "No party is calculated at or above the threshold." in a["summary"]


def test_votes_multiply_along_a_chain():
    rows = {r["name"]: r["figures"][0]["text"] for r in _rows(_chain(X(50), X(50)))}
    assert rows == {"Pat": "25%", "HoldCo": "50%"}


def test_votes_are_never_multiplied_by_shares():
    """P holds shares of a company that holds votes: no source says those
    shares carry votes in proportion."""
    rows = _rows(_chain(X(50), X(50), t_high="shareholding"))
    assert [r["name"] for r in rows] == ["HoldCo"]


def test_votes_are_never_added_to_shares():
    bods = [ent("T", "Target"), per("P", "Pat"),
            rel("r", "T", "P", X(15), extra=[{"type": V, "share": X(15)}])]
    a = answer(bods, "EE", rule="amlr")
    assert a["calculated_owners"] == [] and a["owners_through_rights"]["parties"] == []


def test_two_sources_are_two_figures_never_a_sum():
    bods = [ent("T", "Target"), per("P", "Pat"), rel("a", "T", "P", X(15), t=V),
            rel("b", "T", "P", X(15), "wikidata", t=V)]
    assert _rows(bods) == []


def test_someone_listed_for_shares_or_control_is_not_repeated():
    both = [ent("T", "Target"), per("P", "Pat"),
            rel("r", "T", "P", X(30), extra=[{"type": V, "share": X(30)}])]
    assert _rows(both) == []
    a = answer(_direct(X(60)), "EE", rule="amlr")
    assert [p["name"] for p in a["owners_through_control"]["people"]] == ["Pat"]
    assert a["owners_through_rights"]["parties"] == []


def test_more_votes_than_shares_is_said():
    bods = [ent("T", "Target"), per("P", "Pat"),
            rel("r", "T", "P", X(10), extra=[{"type": V, "share": X(40)}])]
    (row,) = _rows(bods)
    assert row["figures"][0]["text"] == "40%"


def test_a_uk_band_counts_and_a_straddling_one_is_only_possible():
    (row,) = _rows(_direct(BAND(25, 50)), "GB")
    assert row["position"] == "above"
    a = answer(_direct(BAND(10, 30)), "EE", rule="amlr")
    (row,) = a["owners_through_rights"]["parties"]
    assert row["position"] == "may_be_above"
    assert "May be at or above 25% by other rights" in a["summary"]


def test_an_ended_right_does_not_count():
    bods = [ent("T", "Target"), per("P", "Pat"),
            rel("r", "T", "P", X(30), t=V, end="2020-01-01")]
    assert _rows(bods) == []


def test_only_the_regulations_own_rule_computes_it():
    for kw in ({"rule": None}, {"threshold": 10}):
        a = answer(_direct(X(30)), "EE", **{"rule": "amlr", **kw})
        assert a["owners_through_rights"]["applied"] is False
        assert a["owners_through_rights"]["parties"] == []
        assert len(a["listed_without_a_figure"]) == 1


def test_a_company_reached_by_votes_is_followed():
    lei = "5493001KJTIIGC8Y1R12"
    bods = [ent("T", "Target"), ent("H", "HoldCo", lei=lei), rel("r", "T", "H", X(40), t=V)]
    (stop,) = answer(bods, "BR")["chain_stops"]
    assert stop["name"] == "HoldCo" and stop["figures"] == ["40% of the voting rights"]

    async def hop(got, anchor):
        assert got == lei
        return [per("P", "Pat"), rel("r2", anchor, "P", X(80), t=V)]

    a = answer(bods, "BR", depth=2, hop=hop)
    # 80% of the holder's votes is control of an owner: Article 54(a).
    assert [p["name"] for p in a["owners_through_control"]["people"]] == ["Pat"]
    assert a["chain_stops"] == []
