"""Sanctions signals say when each listing was made and last changed.

The record below is invented, in the nested shape OpenSanctions'
``/entities/{id}`` serves (the company with its ``Sanction`` entities under
``properties.sanctions``); the property names and the authority wording are
those of the bulk export of 17 Dec 2026, after changelog 55.
"""

from __future__ import annotations

import copy

import pytest

from opencheck import sanction_dates
from opencheck.risk import assess_bundle


def _sanction(dataset: str, **props: list[str]) -> dict:
    return {
        "id": f"{dataset}-sanc-1",
        "schema": "Sanction",
        "datasets": [dataset],
        "properties": {"entity": ["NK-example"], **props},
    }


@pytest.fixture
def record() -> dict:
    return {
        "id": "NK-example",
        "schema": "Company",
        "caption": "Example Trading LLC",
        "datasets": ["us_ofac_sdn", "eu_fsf", "gb_fcdo_sanctions"],
        "properties": {
            "name": ["Example Trading LLC"],
            "topics": ["sanction"],
            "sanctions": [
                _sanction(
                    "eu_fsf",
                    authority=["Directorate‑General for Financial Stability, Financial Services and Capital Markets Union"],
                    listingDate=["2022-02-25"],
                    startDate=["2022-02-25"],
                    modifiedAt=["2026-12-09"],
                    program=["UKR"],
                ),
                _sanction(
                    "us_ofac_sdn",
                    authority=["Office of Foreign Assets Control"],
                    listingDate=["2020-09-17"],
                    startDate=["2020-09-17"],
                    modifiedAt=["2024-05-01"],
                    program=["IRAN-HR"],
                    sourceUrl=["https://ofac.treasury.gov/"],
                ),
                _sanction(
                    "gb_fcdo_sanctions",
                    authority=["UK", "Foreign, Commonwealth & Development Office"],
                    startDate=["2026-02-24"],
                ),
            ],
        },
    }


def test_each_listing_carries_its_own_dates_earliest_first(record):
    rows = sanction_dates.designation_dates(record)
    assert [r["datasets"] for r in rows] == [["us_ofac_sdn"], ["eu_fsf"], ["gb_fcdo_sanctions"]]
    assert rows[0] == {
        "datasets": ["us_ofac_sdn"],
        "authority": "Office of Foreign Assets Control",
        "program": "IRAN-HR",
        "listing_date": "2020-09-17",
        "start_date": "2020-09-17",
        "modified_at": "2024-05-01",
        "source_url": "https://ofac.treasury.gov/",
    }


def test_a_missing_date_is_left_out_never_filled_from_another(record):
    uk = sanction_dates.designation_dates(record)[2]
    assert uk["start_date"] == "2026-02-24"
    assert "listing_date" not in uk
    assert "modified_at" not in uk


def test_the_authority_passes_over_a_bare_code_and_opensanctions():
    assert sanction_dates.authority_name(
        {"authority": ["UK", "Foreign, Commonwealth & Development Office"]}
    ) == "Foreign, Commonwealth & Development Office"
    assert sanction_dates.authority_name(
        {"authority": ["OpenSanctions", "Ministry of Foreign Affairs"]}
    ) == "Ministry of Foreign Affairs"
    assert sanction_dates.authority_name({"authority": ["UK"]}) == "UK"
    assert sanction_dates.authority_name({}) is None


def test_debarment_and_counter_sanction_lists_are_not_designations(record):
    rec = copy.deepcopy(record)
    rec["properties"]["sanctions"] = [
        _sanction("us_sam_exclusions", listingDate=["2019-01-01"]),
        _sanction("cn_sanctions", listingDate=["2024-05-22"], modifiedAt=["2024-05-22"]),
        _sanction("ru_mfa_sanctions", listingDate=["2022-03-15"]),
    ]
    assert sanction_dates.designation_dates(rec) == []


def test_a_listing_with_no_date_and_a_search_card_add_nothing(record):
    rec = copy.deepcopy(record)
    rec["properties"]["sanctions"] = [_sanction("us_ofac_sdn", authority=["Office of Foreign Assets Control"])]
    assert sanction_dates.designation_dates(rec) == []
    del rec["properties"]["sanctions"]
    assert sanction_dates.designation_dates(rec) == []
    assert sanction_dates.designation_dates(None) == []


def test_a_value_that_is_not_a_date_is_dropped(record):
    rec = copy.deepcopy(record)
    rec["properties"]["sanctions"] = [_sanction("us_ofac_sdn", listingDate=["unknown"], modifiedAt=["2025-13-01"])]
    assert sanction_dates.designation_dates(rec) == []


def test_the_sentence_gives_the_first_listing_the_latest_change_and_the_count(record):
    rows = sanction_dates.designation_dates(record)
    assert sanction_dates.dates_summary(rows) == (
        "First listed on 17 September 2020 (Office of Foreign Assets Control). "
        "The source last changed its record on 9 December 2026 "
        "(Directorate‑General for Financial Stability, Financial Services and Capital Markets Union). "
        "Dates for all 3 listings are in the evidence."
    )


def test_one_listing_with_only_a_start_date_says_in_effect_since():
    rows = [{"datasets": ["gb_fcdo_sanctions"], "start_date": "2026-02-24"}]
    assert sanction_dates.dates_summary(rows) == "In effect since 24 February 2026."
    assert sanction_dates.dates_summary([]) == ""


def test_the_subject_signal_from_deepen_carries_the_dates(record):
    raw = {"entity_id": record["id"], "entity": record}
    (sig,) = [s for s in assess_bundle("opensanctions", raw) if s.code == "SANCTIONED"]
    assert sig.confidence == "high"
    assert sig.summary.startswith(
        "OpenSanctions lists its record of Example Trading LLC as sanctioned. "
        "First listed on 17 September 2020 (Office of Foreign Assets Control)."
    )
    assert len(sig.evidence["designation_dates"]) == 3
    assert sig.evidence["datasets"] == ["eu_fsf", "gb_fcdo_sanctions", "us_ofac_sdn"]


def test_a_search_card_keeps_the_old_sentence(record):
    card = copy.deepcopy(record)
    del card["properties"]["sanctions"]
    raw = {"entity_id": card["id"], "entity": card}
    (sig,) = [s for s in assess_bundle("opensanctions", raw) if s.code == "SANCTIONED"]
    assert sig.summary == "OpenSanctions lists its record of Example Trading LLC as sanctioned."
    assert "designation_dates" not in sig.evidence


class _Adapter:
    def __init__(self, records: dict[str, dict], fail: bool = False):
        self.records = records
        self.fail = fail
        self.calls: list[str] = []

    async def fetch(self, hit_id: str) -> dict:
        self.calls.append(hit_id)
        if self.fail:
            raise RuntimeError("upstream down")
        return {"source_id": "opensanctions", "entity_id": hit_id, "entity": self.records[hit_id]}


def _related(hit_id: str, code: str = "RELATED_SANCTIONED") -> dict:
    return {
        "code": code,
        "confidence": "medium",
        "summary": "Related entity 'Example Trading LLC' matches a record on OpenSanctions: sanctioned.",
        "source_id": "opensanctions",
        "hit_id": hit_id,
        "evidence": {"subject_statement_id": "s1", "topics": ["sanction"]},
    }


async def test_related_matches_are_read_once_and_described(record, monkeypatch):
    from opencheck.sources import REGISTRY

    adapter = _Adapter({record["id"]: record})
    monkeypatch.setitem(REGISTRY, "opensanctions", adapter)
    pep = {"code": "RELATED_PEP", "source_id": "opensanctions", "hit_id": "x", "evidence": {}}
    signals = [_related(record["id"]), _related(record["id"]), pep]
    out = await sanction_dates.describe_sanction_signals(signals)
    assert adapter.calls == [record["id"]]
    assert out[2] is pep
    for sig in out[:2]:
        assert sig["confidence"] == "medium"
        assert sig["summary"].endswith("Dates for all 3 listings are in the evidence.")
        assert sig["evidence"]["designation_dates"][0]["listing_date"] == "2020-09-17"
    assert "designation_dates" not in signals[0]["evidence"]


async def test_a_record_that_cannot_be_read_leaves_the_signal_as_it_was(record, monkeypatch):
    from opencheck.sources import REGISTRY

    monkeypatch.setitem(REGISTRY, "opensanctions", _Adapter({}, fail=True))
    sig = _related(record["id"])
    assert await sanction_dates.describe_sanction_signals([sig]) == [sig]


async def test_signals_that_already_carry_dates_are_not_read_again(record, monkeypatch):
    from opencheck.sources import REGISTRY

    adapter = _Adapter({record["id"]: record})
    monkeypatch.setitem(REGISTRY, "opensanctions", adapter)
    sig = _related(record["id"])
    sig["evidence"]["designation_dates"] = [{"listing_date": "2020-01-01"}]
    await sanction_dates.describe_sanction_signals([sig])
    assert adapter.calls == []


async def test_reads_are_capped(record, monkeypatch):
    from opencheck.sources import REGISTRY

    records = {f"NK-{i}": {**record, "id": f"NK-{i}"} for i in range(sanction_dates.MAX_READS + 5)}
    adapter = _Adapter(records)
    monkeypatch.setitem(REGISTRY, "opensanctions", adapter)
    await sanction_dates.describe_sanction_signals([_related(k) for k in records])
    assert len(adapter.calls) == sanction_dates.MAX_READS


def test_counter_datasets_include_china_and_russia():
    assert {"cn_sanctions", "ru_mfa_sanctions"} <= sanction_dates.COUNTER_DATASETS


# ---------------------------------------------------------------------------
# "All" is said only of every listing (the "dates for all N listings" ticket,
# 18 Dec 2026): Rosneft's record nested 18 listings and the summary said
# "Dates for all 16 listings", dropping the two with no date in silence.


def _with_undated(record: dict, *datasets: str) -> dict:
    rec = copy.deepcopy(record)
    for ds in datasets:
        rec["properties"]["sanctions"].append(_sanction(ds, authority=[f"{ds} authority"]))
    return rec


def test_undated_listings_are_counted_not_dropped(record):
    rec = _with_undated(record, "ua_war_sanctions", "gb_hmt_invbans")
    assert len(sanction_dates.designation_dates(rec)) == 3
    assert sanction_dates.undated_listings(rec) == [
        {"datasets": ["gb_hmt_invbans"], "authority": "gb_hmt_invbans authority"},
        {"datasets": ["ua_war_sanctions"], "authority": "ua_war_sanctions authority"},
    ]
    sentence, evidence = sanction_dates.describe_entity(rec)
    assert sentence.endswith(
        "3 of 5 listings are dated, and their dates are in the evidence; "
        "2 carry no date at the source."
    )
    assert len(evidence["designation_dates"]) == 3
    assert len(evidence["undated_listings"]) == 2


def test_the_count_sentence_reads_right_in_every_case():
    c = sanction_dates._count_sentence
    assert c(3, 0) == "Dates for all 3 listings are in the evidence."
    assert c(1, 0) == ""
    assert c(0, 0) == ""
    assert c(16, 2) == (
        "16 of 18 listings are dated, and their dates are in the evidence; "
        "2 carry no date at the source."
    )
    assert c(2, 1) == (
        "2 of 3 listings are dated, and their dates are in the evidence; "
        "1 carries no date at the source."
    )
    assert c(1, 3) == (
        "1 of 4 listings is dated, and its dates are in the evidence; "
        "3 carry no date at the source."
    )
    assert c(0, 3) == "None of its 3 listings carries a date at the source."
    assert c(0, 1) == "Its one listing carries no date at the source."


def test_one_dated_listing_beside_undated_ones_says_so(record):
    rec = copy.deepcopy(record)
    rec["properties"]["sanctions"] = [
        _sanction("eu_journal_sanctions", authority=["Council of the European Union"], listingDate=["2026-11-16"]),
        _sanction("fr_tresor_gels_avoir"),
        _sanction("mc_fund_freezes"),
        _sanction("ua_war_sanctions"),
    ]
    sentence, _ = sanction_dates.describe_entity(rec)
    assert sentence == (
        "First listed on 16 November 2026 (Council of the European Union). "
        "1 of 4 listings is dated, and its dates are in the evidence; "
        "3 carry no date at the source."
    )


def test_a_record_with_only_undated_listings_states_the_absence(record):
    rec = copy.deepcopy(record)
    rec["properties"]["sanctions"] = [_sanction("fr_tresor_gels_avoir"), _sanction("eu_travel_bans")]
    raw = {"entity_id": rec["id"], "entity": rec}
    (sig,) = [s for s in assess_bundle("opensanctions", raw) if s.code == "SANCTIONED"]
    assert sig.summary == (
        "OpenSanctions lists its record of Example Trading LLC as sanctioned. "
        "None of its 2 listings carries a date at the source."
    )
    assert "designation_dates" not in sig.evidence
    assert [r["datasets"] for r in sig.evidence["undated_listings"]] == [["eu_travel_bans"], ["fr_tresor_gels_avoir"]]


def test_debarment_and_counter_listings_are_not_counted_as_undated(record):
    rec = copy.deepcopy(record)
    rec["properties"]["sanctions"].extend(
        [_sanction("us_sam_exclusions"), _sanction("cn_sanctions"), _sanction("ru_mfa_sanctions")]
    )
    assert sanction_dates.undated_listings(rec) == []
    assert sanction_dates.describe_entity(rec)[0].endswith("Dates for all 3 listings are in the evidence.")


async def test_a_related_signal_with_undated_listings_is_counted_and_not_read_again(record, monkeypatch):
    from opencheck.sources import REGISTRY

    rec = _with_undated(record, "ua_war_sanctions")
    adapter = _Adapter({rec["id"]: rec})
    monkeypatch.setitem(REGISTRY, "opensanctions", adapter)
    (out,) = await sanction_dates.describe_sanction_signals([_related(rec["id"])])
    assert out["summary"].endswith(
        "3 of 4 listings are dated, and their dates are in the evidence; 1 carries no date at the source."
    )
    assert out["evidence"]["undated_listings"] == [
        {"datasets": ["ua_war_sanctions"], "authority": "ua_war_sanctions authority"}
    ]
    await sanction_dates.describe_sanction_signals([out])
    assert adapter.calls == [rec["id"]]
