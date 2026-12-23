"""OpenSanctions' trade-risk tag is not an export-control finding.

Until 23 Dec 2026 the verdict opened "The records show export-control findings
on the company itself" for Volkswagen, Glencore and SEB, whose records carry
``export.risk`` from a campaign group's register, and nothing named the list.
"""

from __future__ import annotations

import pytest

from opencheck import trade_risk
from opencheck.risk import EXPORT_RISK, _opensanctions_topic_signals_from_entity
from opencheck.verdict import build_verdict

UANI = "Iran UANI Business Registry, published by United Against Nuclear Iran"

#: Volkswagen's record in production on 23 Dec 2026.
VW = {
    "id": "NK-UPscVy6WpDM2yYFeb3GJVY",
    "schema": "Company",
    "caption": "VOLKSWAGEN AKTIENGESELLSCHAFT",
    "datasets": ["ir_uani_business_registry", "gem_energy_ownership", "ext_ru_egrul"],
    "properties": {"topics": ["export.risk"]},
}


def _sig(code: str, confidence: str = "high", *datasets: str, **evidence) -> dict:
    return {
        "code": code, "kind": "risk", "confidence": confidence,
        "evidence": {**trade_risk.evidence_for(datasets), **evidence},
    }


def _vw_signal() -> dict:
    (signal,) = _opensanctions_topic_signals_from_entity(VW["id"], VW)
    return signal.to_dict()


def test_volkswagen_names_the_list_and_never_says_export_control_finding() -> None:
    signal = _vw_signal()
    assert signal["code"] == EXPORT_RISK
    assert signal["evidence"]["trade_risk_lists"] == [{
        "dataset": "ir_uani_business_registry",
        "title": "Iran UANI Business Registry",
        "publisher": "United Against Nuclear Iran",
    }]
    assert signal["evidence"]["datasets"] == sorted(VW["datasets"])
    assert f"The tag comes from the {UANI}." in signal["summary"]
    assert "This is not an export-control listing." in signal["summary"]
    assert build_verdict([signal], []) == (
        f"The records show a trade-risk listing on the company itself ({UANI})."
    )


def test_a_record_on_no_known_list_says_so() -> None:
    (signal,) = _opensanctions_topic_signals_from_entity("x", {**VW, "datasets": ["permid"]})
    assert "trade_risk_lists" not in signal.evidence
    assert "does not show which list" in signal.summary
    assert build_verdict([signal.to_dict()], []) == (
        "The records show a trade-risk listing on the company itself."
    )


def test_several_lists_are_not_pinned_on_one() -> None:
    note = trade_risk.subject_note(["c4ads_xinjiang", "shu_uyghur_companies"])
    assert note.startswith("The record is on 2 lists that carry the tag: ")
    assert "comes from" not in note


def test_related_party_clause_and_its_possible_form() -> None:
    shell = _sig("RELATED_EXPORT_RISK", "high", "ir_uani_business_registry")
    assert build_verdict([shell], []) == (
        f"The records show trade-risk listings on parties connected to it ({UANI})."
    )
    possible = _sig("RELATED_EXPORT_RISK", "medium", "ir_uani_business_registry")
    assert "possible trade-risk listings" in (build_verdict([possible], []) or "")


def test_the_same_list_is_named_once() -> None:
    v = build_verdict(
        [_vw_signal(), _sig("RELATED_EXPORT_RISK", "high", "ir_uani_business_registry")], []
    ) or ""
    assert v.count("United Against Nuclear Iran") == 1
    assert v.endswith("trade-risk listings on parties connected to it (the same list).")


def test_a_match_that_names_no_list_is_not_credited_to_one() -> None:
    v = build_verdict(
        [_sig("RELATED_EXPORT_RISK", "high", "us_bis_oac"), _sig("RELATED_EXPORT_RISK")], []
    ) or ""
    assert "(including the US Office of Antiboycott Compliance Requester List" in v


def test_trade_risk_does_not_crowd_out_a_firmer_finding() -> None:
    v = build_verdict([_vw_signal(), _sig("EXPORT_CONTROLLED"), _sig("CRIME_RECORD")], []) or ""
    assert "export-control findings on the company itself" in v
    assert "crime topic" in v
    assert "trade-risk" not in v


@pytest.mark.parametrize("code", ["EXPORT_RISK", "RELATED_EXPORT_RISK"])
def test_no_trade_risk_verdict_says_export_control(code: str) -> None:
    for confidence in ("high", "medium"):
        assert "export-control" not in (build_verdict([_sig(code, confidence)], []) or "")
    lead = _sig("RELATED_EXPORT_RISK", "low", name_match_only=True)
    v = build_verdict([lead], []) or ""
    assert "name-only trade-risk match" in v and "export-control" not in v


def test_titles_carry_no_brackets_because_the_verdict_adds_its_own() -> None:
    for item in trade_risk.TRADE_RISK_LISTS.values():
        assert not set("()") & set(item.title + item.publisher)
