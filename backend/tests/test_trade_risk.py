"""OpenSanctions' trade-risk tag is not an export-control finding.

Until 23 Dec 2026 the verdict opened "The records show export-control findings
on the company itself" for Volkswagen, Glencore and SEB, whose records carry
``export.risk`` from a campaign group's register, and nothing named the list.
Since 24 Dec 2026 such a list is context, and only a government's list, or a
tag whose list the record does not show, is a finding.
"""

from __future__ import annotations

import pytest

from opencheck import trade_risk
from opencheck.openaleph_check import _signals_from_percolate
from opencheck.risk import EXPORT_RISK, TRADE_RISK_REPORTED, _opensanctions_topic_signals_from_entity
from opencheck.verdict import build_verdict

UANI = "Iran UANI Business Registry, published by United Against Nuclear Iran"
BIS = "US BIS Alleged Antiboycott Violations, published by the US Bureau of Industry and Security"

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
        "evidence": {**trade_risk.evidence_for(trade_risk.lists_for(datasets)), **evidence},
    }


def _subject(*datasets: str) -> list[dict]:
    record = {**VW, "datasets": list(datasets)}
    return [s.to_dict() for s in _opensanctions_topic_signals_from_entity(VW["id"], record)]


def test_a_campaign_list_is_context_and_out_of_the_verdict() -> None:
    (signal,) = _subject(*VW["datasets"])
    assert (signal["code"], signal["kind"]) == (TRADE_RISK_REPORTED, "context")
    assert signal["evidence"]["trade_risk_lists"] == [{
        "dataset": "ir_uani_business_registry",
        "title": "Iran UANI Business Registry",
        "publisher": "United Against Nuclear Iran",
    }]
    assert signal["evidence"]["datasets"] == sorted(VW["datasets"])
    assert f"The tag comes from the {UANI}." in signal["summary"]
    assert signal["summary"].endswith("This is not a government or export-control listing.")
    assert "trade-risk" not in (build_verdict([signal], []) or "")


def test_a_government_list_is_a_finding_named_in_the_verdict() -> None:
    (signal,) = _subject("us_bis_antiboycott")
    assert (signal["code"], signal["kind"]) == (EXPORT_RISK, "risk")
    assert signal["summary"].endswith("This is not an export-control listing.")
    assert build_verdict([signal], []) == (
        f"The records show a trade-risk listing on the company itself ({BIS})."
    )


def test_a_record_on_both_kinds_gives_one_signal_for_each() -> None:
    signals = _subject("ir_uani_business_registry", "us_bis_antiboycott")
    assert [(s["code"], s["kind"]) for s in signals] == [
        (EXPORT_RISK, "risk"), (TRADE_RISK_REPORTED, "context"),
    ]
    assert "UANI" not in signals[0]["summary"] and "BIS" not in signals[1]["summary"]
    assert "UANI" not in (build_verdict(signals, []) or "")


def test_which_lists_a_government_publishes() -> None:
    assert {d for d, i in trade_risk.TRADE_RISK_LISTS.items() if i.official} == {
        "us_bis_oac", "us_bis_antiboycott", "us_nk_jointventures",
    }


@pytest.mark.parametrize(
    ("collection", "code", "kind"),
    [
        ("Iran UANI Business Registry", "RELATED_TRADE_RISK_REPORTED", "context"),
        ("C4ADS Long Shadows (Xinjiang)", "RELATED_TRADE_RISK_REPORTED", "context"),
        ("US BIS Alleged Antiboycott Violations", "RELATED_EXPORT_RISK", "risk"),
        ("Some other list", "RELATED_EXPORT_RISK", "risk"),
    ],
)
def test_the_openaleph_screen_reads_the_list_from_the_collection(
    collection: str, code: str, kind: str
) -> None:
    item = {
        "id": "x", "schema": "Company", "caption": "Acme Ltd",
        "properties": {"name": ["Acme Ltd"], "topics": ["export.risk"]},
        "collection": {"label": collection},
    }
    target = {"name": "Acme Ltd", "kind": "entity", "statement_id": "s1"}
    (signal,) = _signals_from_percolate(item, target, "Acme Ltd", "Acme Ltd", 1.0)
    assert (signal.code, signal.kind) == (code, kind)
    assert collection.split(" (")[0] in signal.summary


def test_a_record_on_no_known_list_says_so() -> None:
    (signal,) = _opensanctions_topic_signals_from_entity("x", {**VW, "datasets": ["permid"]})
    assert "trade_risk_lists" not in signal.evidence
    assert "does not show which list" in signal.summary
    assert build_verdict([signal.to_dict()], []) == (
        "The records show a trade-risk listing on the company itself."
    )


def test_several_lists_are_not_pinned_on_one() -> None:
    (claim,) = trade_risk.claims(["c4ads_xinjiang", "shu_uyghur_companies"])
    note = trade_risk.subject_note(claim)
    assert note.startswith("The record is on 2 lists that carry the tag: ")
    assert "comes from" not in note


def test_related_party_clause_and_its_possible_form() -> None:
    listed = _sig("RELATED_EXPORT_RISK", "high", "us_bis_antiboycott")
    assert build_verdict([listed], []) == (
        f"The records show trade-risk listings on parties connected to it ({BIS})."
    )
    possible = _sig("RELATED_EXPORT_RISK", "medium", "us_bis_antiboycott")
    assert "possible trade-risk listings" in (build_verdict([possible], []) or "")


def test_the_same_list_is_named_once() -> None:
    v = build_verdict(
        [*_subject("us_bis_antiboycott"), _sig("RELATED_EXPORT_RISK", "high", "us_bis_antiboycott")], []
    ) or ""
    assert v.count("Bureau of Industry and Security") == 1
    assert v.endswith("trade-risk listings on parties connected to it (the same list).")


def test_a_match_that_names_no_list_is_not_credited_to_one() -> None:
    v = build_verdict(
        [_sig("RELATED_EXPORT_RISK", "high", "us_bis_oac"), _sig("RELATED_EXPORT_RISK")], []
    ) or ""
    assert "(including the US Office of Antiboycott Compliance Requester List" in v


def test_trade_risk_does_not_crowd_out_a_firmer_finding() -> None:
    v = build_verdict([*_subject("us_bis_antiboycott"), _sig("EXPORT_CONTROLLED"), _sig("CRIME_RECORD")], []) or ""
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
