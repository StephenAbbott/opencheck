"""AMLA's draft risk factor guidelines, Section 6: a PEP's higher-risk
category (para 14) and when a former PEP's positions ended (para 4).

Stephen, 18 Dec 2026: name the category only for OpenSanctions' ``gov.head``
topic (heads of state and government). Ministers share their topics with
civil servants, so they are never categorised from the post's name.
"""

from __future__ import annotations

from typing import Any

import pytest

from opencheck import pep_merge
from opencheck.cross_check import RELATED_PEP
from opencheck.sources import REGISTRY


def _occ(
    name: str,
    topics: list[str],
    *,
    start: str | None = None,
    end: str | None = None,
    status: str | None = None,
) -> dict[str, Any]:
    props: dict[str, Any] = {
        "post": [{"schema": "Position", "caption": name, "properties": {"name": [name], "topics": topics}}]
    }
    if start:
        props["startDate"] = [start]
    if end:
        props["endDate"] = [end]
    if status:
        props["status"] = [status]
    return {"schema": "Occupancy", "properties": props}


def _person(uid: str, occupancies: list[dict[str, Any]], positions: list[str] = ()) -> dict[str, Any]:
    return {
        "id": uid,
        "schema": "Person",
        "properties": {"topics": ["role.pep"], "positionOccupancies": occupancies, "position": list(positions)},
    }


RECORDS = {
    # A serving head of government.
    "pm": _person("pm", [_occ("Prime Minister of Ruritania", ["gov.head", "gov.national"], start="2024-07-05", status="current")]),
    # A minister: gov.executive + gov.national, which civil servants share.
    "min": _person("min", [_occ("Minister of Finance", ["gov.executive", "gov.national"], start="2021-01-10", status="current")]),
    # A former head of state: every occupancy ended, with a date.
    "former": _person(
        "former",
        [
            _occ("President of Ruritania", ["gov.head", "gov.national"], start="2008-05-07", end="2012-05-21", status="ended"),
            _occ("Deputy Chairman of the Government", ["gov.executive"], start="2004-01-01", end="2008-05-07", status="ended"),
        ],
    ),
    # One ended, one undated: may still be current, so never called former.
    "undated": _person(
        "undated",
        [
            _occ("Member of Parliament", ["gov.legislative"], end="2016-03-01", status="ended"),
            _occ("Member of the Board, State Oil", ["gov.soe"]),
        ],
    ),
    # Only a flat string with a span: display text, never read as a date.
    "flat": _person("flat", [], positions=["Minister of Defence (2009-2013)"]),
}


class _FakeOS:
    async def fetch(self, hit_id: str) -> dict[str, Any]:
        return {"source_id": "opensanctions", "entity_id": hit_id, "entity": RECORDS[hit_id]}


@pytest.fixture(autouse=True)
def fake_os(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(REGISTRY, "opensanctions", _FakeOS())


def _sig(uid: str) -> dict[str, Any]:
    return {
        "code": RELATED_PEP,
        "confidence": "high",
        "summary": f"Related party '{uid}' matches a record on OpenSanctions: PEP.",
        "source_id": "opensanctions",
        "hit_id": uid,
        "kind": "risk",
        "evidence": {"subject_statement_id": f"st-{uid}", "search_name": uid, "kind": "person"},
    }


async def _one(uid: str) -> dict[str, Any]:
    out = await pep_merge.consolidate_pep_signals([_sig(uid)], subject_names=["ACME HOLDINGS LTD"])
    assert len(out) == 1
    return out[0]


async def test_a_head_of_government_is_named_as_the_higher_risk_category() -> None:
    sig = await _one("pm")
    assert sig["code"] == RELATED_PEP and sig["kind"] == "risk"
    assert sig["evidence"]["pep_higher_risk_positions"] == ["Prime Minister of Ruritania"]
    assert "as head of state or government" in sig["summary"]
    assert "(Section 6, para 14)" in sig["summary"]
    assert "pep_former_since" not in sig["evidence"]
    assert sig["evidence"]["pep_occupancies"] == [
        {"name": "Prime Minister of Ruritania", "start_date": "2024-07-05", "end_date": None, "status": "current"}
    ]


async def test_a_minister_is_never_categorised_from_the_post_name() -> None:
    sig = await _one("min")
    assert "pep_higher_risk_positions" not in sig["evidence"]
    assert "para 14" not in sig["summary"]


async def test_a_former_pep_names_the_latest_end_date_in_house_style() -> None:
    sig = await _one("former")
    assert sig["evidence"]["pep_former_since"] == "2012-05-21"
    assert "the latest on 21 May 2012" in sig["summary"]
    assert "2012-05-21" not in sig["summary"]
    assert "at least 12 months" in sig["summary"]
    # A former head of state is still named in the category.
    assert sig["evidence"]["pep_higher_risk_positions"] == ["President of Ruritania"]


async def test_an_undated_position_means_nothing_is_said_about_former_status() -> None:
    sig = await _one("undated")
    assert "pep_former_since" not in sig["evidence"]
    assert "has ended" not in sig["summary"]


async def test_a_flat_position_span_is_not_read_as_a_date() -> None:
    sig = await _one("flat")
    assert sig["evidence"]["pep_occupancies"][0]["end_date"] is None
    assert "pep_former_since" not in sig["evidence"]
    assert "pep_higher_risk_positions" not in sig["evidence"]


def test_latest_end_if_former_needs_every_position_ended() -> None:
    ended = {"end_date": "2016-01-01", "status": "ended"}
    assert pep_merge.latest_end_if_former([]) is None
    assert pep_merge.latest_end_if_former([ended, {"end_date": "2019-06-30", "status": None}]) == "2019-06-30"
    assert pep_merge.latest_end_if_former([ended, {"end_date": "2019-06-30", "status": "unknown"}]) is None
    assert pep_merge.latest_end_if_former([ended, {"end_date": None, "status": "ended"}]) is None
