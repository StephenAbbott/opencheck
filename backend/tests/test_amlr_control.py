"""``owners_through_control``: the people the AMLR reaches whatever their
multiplied share (Articles 53 and 54 of Regulation (EU) 2024/1624)."""

from __future__ import annotations

import pytest

from opencheck import owners as O

from .test_owners_phase340 import BAND, X, answer, ent, per, rel


@pytest.fixture(autouse=True)
def _before_the_amlr_applies(monkeypatch):
    """National rules hold in the EU until 10 July 2027 (``test_national_thresholds``)."""
    monkeypatch.setattr(O, "today_iso", lambda: "2026-12-24")


def _two_layers(person_share, company_share, s="opensanctions", t="shareholding"):
    return [ent("T", "Target", s), ent("H", "HoldCo", s), per("P", "Pat", s),
            rel("r1", "T", "H", company_share, s), rel("r2", "H", "P", person_share, s, t=t)]


def _people(bods, **kw):
    kw.setdefault("rule", "amlr")
    return answer(bods, "EE", **kw)["owners_through_control"]["people"]


def test_controlling_an_owner_counts_at_18_percent():
    a = answer(_two_layers(X(60), X(30)), "EE", rule="amlr")
    assert [o["name"] for o in a["calculated_owners"]] == ["HoldCo"]
    (p,) = a["owners_through_control"]["people"]
    (r,) = p["routes"]
    assert (p["name"], p["result"], r["article"]) == ("Pat", "meets", "54(a)")
    assert r["text"] == "Controls HoldCo, which holds 30%" and r["multiplied_share"] == "18%"
    assert "Pat controls HoldCo, which holds 30% (OpenSanctions)" in a["summary"]


def test_owning_part_of_a_controller_counts_at_18_percent():
    (p,) = _people(_two_layers(X(30), X(60)))
    (r,) = p["routes"]
    assert (p["result"], r["article"]) == ("meets", "54(b)")
    assert r["text"] == "Holds 30% of HoldCo, which controls the company"


@pytest.mark.parametrize("person,company", [
    (50, 30),  # half is not "50% plus one"
    (30, 50),
    (60, 24.9),  # HoldCo's own interest is under 25%
    (24.9, 60),
])
def test_just_short_of_either_limb_is_nobody(person, company):
    assert _people(_two_layers(X(person), X(company))) == []


def test_someone_already_above_is_not_repeated():
    a = answer(_two_layers(X(60), X(60)), "EE", rule="amlr")
    assert "Pat" in [o["name"] for o in a["calculated_owners"]]
    assert a["owners_through_control"]["people"] == []


def test_uk_bands_make_a_possible_owner_a_certain_one():
    """75–100% of a 25–50% holder multiplies to 18.75–50%: unknown. Control of
    the holder, and more than 25% held, are both certain."""
    a = answer(_two_layers(BAND(75, 100), BAND(25, 50), "companies_house"), "GB", rule="amlr")
    assert {o["name"]: o["position"] for o in a["calculated_owners"]}["Pat"] == "may_be_above"
    (p,) = a["owners_through_control"]["people"]
    assert p["result"] == "meets"
    # "more than 50%" is control; "more than 25%, up to 50%" never is.
    assert _people(_two_layers(BAND(50, 75), BAND(25, 50)))[0]["result"] == "meets"
    # Neither limb: a possible 25% multiplied is all there is, and is listed there.
    assert _people(_two_layers(BAND(25, 50), BAND(25, 50))) == []


def test_an_unstated_share_is_only_possible_and_not_said_twice():
    a = answer(_two_layers(None, X(30)), "EE", rule="amlr")
    assert {o["name"]: o["position"] for o in a["calculated_owners"]}["Pat"] == "may_be_above"
    assert a["owners_through_control"]["people"] == []


def test_votes_control_and_a_board_power_only_may():
    (p,) = _people(_two_layers(X(60), X(30), t="votingRights"))
    assert p["result"] == "meets" and p["routes"][0]["multiplied_share"] is None
    (p,) = _people(_two_layers(None, X(30), t="appointmentOfBoard"))
    assert p["result"] == "may_meet" and p["routes"][0]["text"] == "May control HoldCo, which holds 30%"


def test_a_ministers_board_power_over_a_state_company_is_not_a_route():
    """Eesti Energia: the state holds it, and the register names the minister."""
    bods = [*_two_layers(None, X(100), t="appointmentOfBoard"),
            ent("M", "Ministry", etype="stateBody"), rel("r3", "H", "M", X(100))]
    assert _people(bods) == []


def test_control_at_every_level_is_article_53():
    bods = [ent("T", "Target"), ent("A", "A"), ent("B", "B"), per("P", "Pat"),
            rel("r1", "T", "A", X(51)), rel("r2", "A", "B", X(51)), rel("r3", "B", "P", X(51))]
    (p,) = _people(bods)
    assert p["routes"][0]["article"] == "53" and p["routes"][0]["through"] == ["A", "B"]


def test_controlled_companies_are_counted_together():
    bods = [ent("T", "Target"), ent("A", "A"), ent("B", "B"), per("P", "Pat"),
            rel("r1", "T", "A", X(15)), rel("r2", "T", "B", X(15)),
            rel("r3", "A", "P", X(60)), rel("r4", "B", "P", X(60))]
    (p,) = _people(bods)
    assert p["routes"][0]["text"] == "Controls A and B, which together hold 30%"


def test_two_sources_never_make_one_route():
    bods = [ent("T", "Target"), ent("H", "HoldCo"), per("P", "Pat"),
            rel("r1", "T", "H", X(30), "wikidata"), rel("r2", "H", "P", X(60), "opensanctions")]
    assert _people(bods) == []


def test_gleif_consolidation_and_ended_holdings_are_not_routes():
    assert _people(_two_layers(X(60), X(30), "gleif")) == []
    bods = _two_layers(X(60), X(30))[:-1] + [rel("r2", "H", "P", X(60), end="2020-01-01")]
    assert _people(bods) == []


def test_the_companys_own_subsidiary_is_not_a_route():
    """Pat holds 20% of Target; Target owns SubCo, which holds 30% of Target."""
    bods = [ent("T", "Target"), ent("S", "SubCo"), per("P", "Pat"),
            rel("r1", "T", "P", X(20)), rel("r2", "S", "T", X(100)), rel("r3", "T", "S", X(30))]
    assert _people(bods) == []


def test_only_the_regulations_own_rule_computes_it():
    bods = _two_layers(X(60), X(30))
    for kw in ({"rule": None}, {"threshold": 10}):
        block = answer(bods, "EE", **{"rule": "amlr", **kw})["owners_through_control"]
        assert block["applied"] is False and block["people"] == [] and "rule='amlr'" in block["note"]
    # No national rule recorded: the AMLR's is the default.
    assert answer(bods, "BR")["owners_through_control"]["people"]


def test_a_person_the_register_declares_is_marked():
    bods = [*_two_layers(X(60), X(30)), rel("r3", "T", "P", None, t="otherInfluenceOrControl", bo=True)]
    assert _people(bods)[0]["declared_by"] == ["OpenSanctions"]


def test_depth_follows_an_entity_below_the_threshold_that_controls_an_owner():
    """TopCo's 18% was never followed, so whoever holds TopCo stayed unseen."""
    lei_h, lei_a = "HHHHHHHHHHHHHHHHHH00", "AAAAAAAAAAAAAAAAAA00"
    bods = [ent("T", "Target"), ent("H", "HoldCo", lei=lei_h), ent("A", "TopCo", lei=lei_a),
            rel("r1", "T", "H", X(30)), rel("r2", "H", "A", X(60))]

    async def hop(lei, anchor):
        return [per("P", "Pat"), rel("r3", anchor, "P", X(100))] if lei == lei_a else []

    a = answer(bods, "BR", depth=2, hop=hop)
    (p,) = a["owners_through_control"]["people"]
    assert p["name"] == "Pat" and p["routes"][0]["article"] == "54(a)"
    stops = {s["name"] for s in answer(bods, "BR")["chain_stops"]}
    assert stops == {"TopCo"}
    assert O.resolve_rule("BR").basis == "amlr"
