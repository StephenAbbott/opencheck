"""A debarment is worded by what the list excludes the party from, and an
investor's exclusion is context (the Glencore ticket, 23 Dec 2026).

Glencore's ``debarment`` topic comes from the companies Norway's sovereign
wealth fund will not hold. The record below is its shape at ``/entities/{id}``.
"""

from __future__ import annotations

import copy
from typing import Any

import pytest

from opencheck import cross_check, debarment, sanction_dates
from opencheck.risk import assess_bundle
from opencheck.sources import SearchKind, SourceHit
from opencheck.verdict import build_verdict

GLENCORE: dict[str, Any] = {
    "id": "NK-f2nzQqB34ZCv5eteMJudUc",
    "caption": "Glencore Plc",
    "schema": "Company",
    "datasets": ["ext_gleif", "ir_uani_business_registry", "no_nbim_exclusions"],
    "properties": {
        "name": ["Glencore Plc"],
        "topics": ["debarment", "export.risk"],
        "sanctions": [
            {
                "schema": "Sanction",
                "datasets": ["no_nbim_exclusions"],
                "properties": {
                    "authority": ["Norges Bank Investment Management"],
                    "description": ["Exclusion"],
                    "listingDate": ["2020-05-13"],
                    "program": ["Product-based"],
                    "reason": ["Production of coal or coal-based energy"],
                },
            },
            {
                "schema": "Sanction",
                "datasets": ["ir_uani_business_registry"],
                "properties": {"authority": ["United Against Nuclear Iran"]},
            },
        ],
    },
}


def _record(datasets: list[str], *, authority: str = "An authority") -> dict[str, Any]:
    return {
        "id": "NK-x",
        "caption": "Acme Ltd",
        "schema": "Company",
        "datasets": datasets,
        "properties": {
            "name": ["Acme Ltd"],
            "topics": ["debarment"],
            "sanctions": [
                {"schema": "Sanction", "datasets": [d], "properties": {"authority": [authority]}}
                for d in datasets
            ],
        },
    }


def _signals(entity: dict[str, Any]) -> list[Any]:
    raw = {"entity_id": entity["id"], "entity": entity}
    return [s for s in assess_bundle("opensanctions", raw) if s.code in debarment.DEBARMENT_CODES]


def test_glencore_is_an_investors_exclusion_and_context():
    (sig,) = _signals(GLENCORE)
    assert (sig.code, sig.kind) == ("INVESTOR_EXCLUSION", "context")
    assert sig.summary == (
        "OpenSanctions lists its record of Glencore Plc as excluded from the investments of "
        "Norway's sovereign wealth fund, which Norges Bank Investment Management runs. "
        "Excluded by Norges Bank Investment Management from 13 May 2020, with no end date "
        'given; reason given: "Production of coal or coal-based energy". This is an '
        "investor's decision about what it holds, not a bar on public contracts."
    )
    # The other list on the record is not read as part of the exclusion.
    assert [t["datasets"] for t in sig.evidence["debarment_terms"]] == [["no_nbim_exclusions"]]


def test_glencores_verdict_does_not_mention_a_debarment():
    raw = {"entity_id": GLENCORE["id"], "entity": GLENCORE}
    verdict = build_verdict([s.to_dict() for s in assess_bundle("opensanctions", raw)]) or ""
    # Its other listing is a campaign group's, so context too.
    assert "trade-risk" not in verdict
    assert "debar" not in verdict and "exclusion" not in verdict


@pytest.mark.parametrize(
    ("datasets", "phrase", "clause"),
    [
        (["us_sam_exclusions"], "as debarred from public contracts.", "procurement debarment"),
        (
            ["worldbank_debarred", "adb_sanctions"],
            "as debarred from contracts funded by a development bank.",
            "development bank debarment",
        ),
        (
            ["us_ca_med_exclusions"],
            "as excluded from a US health programme.",
            "health programme exclusion",
        ),
        (
            ["ps_ohchr_settlement"],
            'on the list "OHCHR List of Companies Linked to Illegal Settlement in the West Bank".',
            "exclusion-list",
        ),
        (["xx_new_list"], "on an exclusion list.", "exclusion-list"),
        (
            ["us_sam_exclusions", "us_hhs_exclusions"],
            "as debarred from public contracts and excluded from a US health programme.",
            "exclusion-list",
        ),
    ],
)
def test_each_kind_has_its_own_words(datasets, phrase, clause):
    (sig,) = _signals(_record(datasets))
    assert (sig.code, sig.kind) == ("DEBARMENT", "risk")
    assert sig.summary.startswith(f"OpenSanctions lists its record of Acme Ltd {phrase}")
    assert build_verdict([sig.to_dict()]) == f"The records show {clause} findings."


def test_a_list_that_bars_nobody_is_not_said_to_have_barred():
    (sig,) = _signals(_record(["ps_ohchr_settlement"], authority="UN Human Rights Council"))
    assert "Listed by UN Human Rights Council" in sig.summary
    assert "Barred" not in sig.summary


def test_a_company_on_both_lists_gets_both_signals():
    both = copy.deepcopy(GLENCORE)
    both["datasets"].append("us_sam_exclusions")
    both["properties"]["sanctions"].append(
        {"datasets": ["us_sam_exclusions"], "properties": {"authority": ["GSA"]}}
    )
    ban, investor = _signals(both)
    assert (ban.code, investor.code) == ("DEBARMENT", "INVESTOR_EXCLUSION")
    assert "Barred by GSA" in ban.summary and "Norges" not in ban.summary


def test_a_company_the_fund_only_watches_is_not_excluded_by_it():
    watched = copy.deepcopy(GLENCORE)
    watched["datasets"].append("us_sam_exclusions")
    watched["properties"]["sanctions"][0]["properties"]["description"] = ["Observation"]
    (sig,) = _signals(watched)
    assert sig.code == "DEBARMENT"
    assert "Norges" not in sig.summary


def test_an_investors_exclusion_is_not_a_sanctions_designation():
    record = copy.deepcopy(GLENCORE)
    record["properties"]["sanctions"] = record["properties"]["sanctions"][:1]
    assert sanction_dates.describe_entity(record)[1] == {}


def _related(entity: dict[str, Any]) -> list[Any]:
    card = copy.deepcopy(entity)
    card["properties"].pop("sanctions")
    hit = SourceHit(
        source_id="opensanctions", hit_id=card["id"], kind=SearchKind.ENTITY,
        name=card["caption"], summary="", identifiers={}, raw=card, is_stub=False,
    )
    target = {"name": card["caption"], "kind": "entity", "statement_id": "s1"}
    return [
        s for s in cross_check._signals_from_os(hit, target, min_score=0.88)
        if s.code in debarment.DEBARMENT_CODES
    ]


async def test_a_related_partys_exclusion_is_context_and_described(monkeypatch):
    (sig,) = _related(GLENCORE)
    assert (sig.code, sig.kind) == ("RELATED_INVESTOR_EXCLUSION", "context")

    async def read(uid: str, *, purpose: str = "debarment") -> dict[str, Any]:
        return GLENCORE

    monkeypatch.setattr(debarment, "_read_record", read)
    (out,) = await debarment.describe_debarment_signals([sig.to_dict()])
    assert out["kind"] == "context"
    assert out["summary"].endswith('reason given: "Production of coal or coal-based energy".')
    assert "public contracts" not in out["summary"]


async def test_a_related_party_the_fund_only_watches_loses_the_signal(monkeypatch):
    watched = copy.deepcopy(GLENCORE)
    watched["datasets"].append("ps_ohchr_settlement")
    watched["properties"]["sanctions"][0]["properties"]["description"] = ["Observation"]
    signals = [s.to_dict() for s in _related(watched)]
    assert {s["code"] for s in signals} == {"RELATED_DEBARMENT", "RELATED_INVESTOR_EXCLUSION"}

    async def read(uid: str, *, purpose: str = "debarment") -> dict[str, Any]:
        return watched

    monkeypatch.setattr(debarment, "_read_record", read)
    out = await debarment.describe_debarment_signals(signals)
    assert [s["code"] for s in out] == ["RELATED_DEBARMENT"]


def test_a_related_medicaid_exclusion_names_the_programme():
    (sig,) = _related(_record(["us_tx_med_exclusions"]))
    assert sig.code == "RELATED_DEBARMENT"
    assert "excluded from a US health programme" in sig.summary
