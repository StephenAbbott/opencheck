"""AMLA draft risk factor guidelines para 23(b): public contracts and
extractives gathered for the profile band (the AMLA sector ticket, 18 Dec
2026). Pins the traps: buyer is not supplier, GEM counts only its mines."""

from __future__ import annotations

from typing import Any

from opencheck.sector_exposure import sector_exposure
from opencheck.sources import SearchKind, SourceHit


def _hit(source_id: str, raw: dict[str, Any], finding: str | None = "A finding.") -> SourceHit:
    return SourceHit(
        source_id=source_id, hit_id="x", kind=SearchKind.ENTITY, name="ACME", summary="", finding=finding, raw=raw, is_stub=False
    )


def test_a_supplier_award_is_listed_with_the_source_sentence() -> None:
    out = sector_exposure(
        [_hit("find_tender_uk", {"supplier": {"awards": 8, "buyers": 7}}, "8 UK public contract awards from 7 buyers.")]
    )
    assert out == {
        "public_contracts": [
            {"source_id": "find_tender_uk", "source_name": out["public_contracts"][0]["source_name"],
             "finding": "8 UK public contract awards from 7 buyers."}
        ],
        "extractives": [],
    }


def test_ted_counts_only_confirmed_wins_never_buyer_notices() -> None:
    assert sector_exposure([_hit("ted_eu", {"total_notice_count": 5, "confirmed_wins": 0})]) is None
    out = sector_exposure([_hit("ted_eu", {"total_notice_count": 5, "confirmed_wins": 2})])
    assert [e["source_id"] for e in out["public_contracts"]] == ["ted_eu"]


def test_a_supplier_registration_with_no_contracts_is_not_listed() -> None:
    hit = _hit("dgcp_dominican", {"supplier": {"rpe": "1"}, "totals": {"contracts": 0}}, "No Dominican public contracts published.")
    assert sector_exposure([hit]) is None


def test_stubs_and_not_found_are_never_listed() -> None:
    assert sector_exposure([_hit("austender", {"is_stub": True, "supplier": {"contracts": 3}})]) is None
    assert sector_exposure([_hit("austender", {"not_found": True, "supplier": {"contracts": 3}})]) is None


def test_extractives_sources_are_listed_with_their_dated_sentence() -> None:
    out = sector_exposure([_hit("eiti", {"reports": [1]}, "Reported to Norway EITI, 2012 to 2015.")])
    assert out["extractives"][0]["finding"] == "Reported to Norway EITI, 2012 to 2015."


def test_gem_counts_only_its_mine_trackers() -> None:
    plants_only = {"projects": {"trackers": {"gas_plant": [11, 9, 3], "steel_plant": [2, 2, 0]}}}
    assert sector_exposure([_hit("climatetrace", plants_only)]) is None
    mines = {
        "projects": {
            "trackers": {"coal_mine": [3, 2, 1], "iron_mine": [1, 1, 0], "gas_plant": [4, 4, 4]},
            "meta": {"release": "November 2026"},
        }
    }
    out = sector_exposure([_hit("climatetrace", mines)])
    assert out["extractives"][0]["finding"] == (
        "3 live coal mine projects and 1 live iron ore mine project in the Global "
        "Energy Ownership Tracker (November 2026 release)."
    )
    retired = {"projects": {"trackers": {"coal_mine": [0, 0, 0]}}}
    assert sector_exposure([_hit("climatetrace", retired)]) is None


def test_other_sources_are_ignored() -> None:
    assert sector_exposure([_hit("companies_house", {"supplier": {"awards": 3}})]) is None
