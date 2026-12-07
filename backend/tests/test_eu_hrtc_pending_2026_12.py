"""The Commission's update of 7 December 2026 to the EU list of high-risk
third countries (Delegated Regulation (EU) 2016/1675): adopted, not yet in
force.

Announced 7 Dec 2026: Iraq, Kuwait and Papua New Guinea added; Algeria,
Côte d'Ivoire, the Democratic Republic of the Congo, Monaco and Namibia
removed. A delegated act applies only after the Parliament and the Council
have let the objection period pass and 20 days after Official Journal
publication, so the in-force Annex — and the codes that fire — are
unchanged. What changes is what the signals say about the pending update.
"""

from __future__ import annotations

import pytest

from opencheck.risk import (
    EU_HIGH_RISK_THIRD_COUNTRY,
    EU_HIGH_RISK_THIRD_COUNTRY_CODES,
    EU_HRTC_PENDING_ADDITIONS,
    EU_HRTC_PENDING_REMOVALS,
    FATF_GREY_LIST,
    FATF_GREY_LIST_CODES,
    assess_amla,
    assess_structure,
)
from opencheck.routers.lookup import _merge_signals


def _entity(sid: str, code: str, name: str) -> dict:
    return {
        "statementId": sid,
        "recordId": sid,
        "recordType": "entity",
        "recordDetails": {
            "entityType": {"type": "registeredEntity"},
            "name": "Acme",
            "jurisdiction": {"code": code, "name": name},
        },
    }


def _signals(code: str, name: str, source: str = "gleif"):
    return assess_amla(source, {"entity_id": "X"}, [_entity(f"{source}-E1", code, name)])


def test_the_pending_sets_are_the_announcement() -> None:
    assert EU_HRTC_PENDING_ADDITIONS == {"IQ", "KW", "PG"}
    assert EU_HRTC_PENDING_REMOVALS == {"DZ", "CI", "CD", "MC", "NA"}


def test_the_in_force_list_is_unchanged_until_the_act_applies() -> None:
    """Removals are still listed, additions are not, and the count is the
    26 of the Annex as amended to 29 January 2026. When the act is published,
    this test is the one to rewrite (see the comment in risk.py)."""
    assert EU_HRTC_PENDING_REMOVALS <= EU_HIGH_RISK_THIRD_COUNTRY_CODES
    assert not EU_HRTC_PENDING_ADDITIONS & EU_HIGH_RISK_THIRD_COUNTRY_CODES
    assert len(EU_HIGH_RISK_THIRD_COUNTRY_CODES) == 26


def test_the_additions_are_fatf_grey_so_a_signal_fires_for_them_today() -> None:
    assert EU_HRTC_PENDING_ADDITIONS <= FATF_GREY_LIST_CODES


@pytest.mark.parametrize(
    "code,name",
    [("DZ", "Algeria"), ("CI", "Côte d'Ivoire"), ("CD", "Democratic Republic of the Congo"),
     ("MC", "Monaco"), ("NA", "Namibia")],
)
def test_a_pending_removal_still_fires_and_says_it_is_pending(code: str, name: str) -> None:
    sig = next(s for s in _signals(code, name) if s.code == EU_HIGH_RISK_THIRD_COUNTRY)
    assert sig.confidence == "high"
    assert f"removing {name} from the list" in sig.summary
    assert "7 December 2026" in sig.summary
    assert "not yet in force" in sig.summary
    assert sig.evidence["jurisdictions"][0]["eu_pending_change"] == "removal"
    pending = sig.evidence["eu_pending_amendment"]
    assert pending["in_force"] is False
    assert code in pending["removals"]


@pytest.mark.parametrize(
    "code,name", [("IQ", "Iraq"), ("KW", "Kuwait"), ("PG", "Papua New Guinea")]
)
def test_a_pending_addition_fires_fatf_grey_naming_the_eu_update(code: str, name: str) -> None:
    sigs = _signals(code, name)
    assert EU_HIGH_RISK_THIRD_COUNTRY not in {s.code for s in sigs}
    grey = next(s for s in sigs if s.code == FATF_GREY_LIST)
    assert f"adding {name} to the EU list of high-risk third countries" in grey.summary
    assert "not yet in force" in grey.summary
    assert grey.evidence["jurisdictions"][0]["eu_pending_change"] == "addition"
    assert grey.evidence["eu_pending_amendment"]["in_force"] is False


def test_a_listing_the_update_leaves_alone_says_nothing_about_it() -> None:
    eu = next(s for s in _signals("VG", "British Virgin Islands") if s.code == EU_HIGH_RISK_THIRD_COUNTRY)
    assert "7 December 2026" not in eu.summary
    assert "eu_pending_amendment" not in eu.evidence
    grey = next(s for s in _signals("BA", "Bosnia and Herzegovina") if s.code == FATF_GREY_LIST)
    assert "7 December 2026" not in grey.summary
    assert "eu_pending_amendment" not in grey.evidence


def test_the_pooled_signal_keeps_the_pending_note_whichever_source_carried_it() -> None:
    """Two sources: one sees only the BVI registration, the other Algeria.
    The merged sentence names the pending removal once, from the pooled hits,
    even though the incumbent signal carried no pending note."""
    lei = "5493000000000000PEND"

    def sigs(source: str, code: str, name: str) -> list[dict]:
        e = _entity(f"{source}-S", code, name)
        e["recordDetails"]["identifiers"] = [{"id": lei, "scheme": "XI-LEI"}]
        return [s.to_dict() for s in assess_structure(source, {"entity_id": lei}, [e], hit_id=lei)]

    a = sigs("gleif", "VG", "British Virgin Islands")
    b = sigs("wikidata", "DZ", "Algeria")
    assert "eu_pending_amendment" not in next(
        s for s in a if s["code"] == EU_HIGH_RISK_THIRD_COUNTRY
    )["evidence"]
    merged = [s for s in _merge_signals(a, b) if s["code"] == EU_HIGH_RISK_THIRD_COUNTRY]
    assert len(merged) == 1
    assert merged[0]["summary"].count("removing Algeria from the list") == 1
    assert merged[0]["evidence"]["eu_pending_amendment"]["in_force"] is False
