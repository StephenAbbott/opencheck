"""PEP signals say no more than the record does (the PEP-wording ticket).

The three examples are live OpenSanctions records, read on 24 Dec 2026: Shell's
Charles Roxburgh (``role.rca`` only), Sir Howard Davies ("Booker Prize judge
(2007)" and no occupancy) and the Mayor of Terminiers, two terms, whose post is
tagged ``gov.head`` + ``gov.muni``.
"""

from __future__ import annotations

from typing import Any

import pytest

from opencheck import joint_bo, og_image, pep_merge, pep_wording
from opencheck.cross_check import RELATED_PEP, _signal_from_ep, _signals_from_os
from opencheck.narrative.packet import build_evidence_packet
from opencheck.reporting.html_report import _signal_label
from opencheck.risk import PEP, assess_hit
from opencheck.sources import REGISTRY, SearchKind, SourceHit
from opencheck.verdict import build_verdict


def _post(name: str, topics: list[str] | None, start: str, end: str | None = None) -> dict[str, Any]:
    post: dict[str, Any] = {"name": [name], "country": ["fr"]}
    if topics:
        post["topics"] = topics
    props: dict[str, Any] = {
        "startDate": [start],
        "post": [{"schema": "Position", "caption": name, "properties": post}],
    }
    if end:
        props |= {"endDate": [end], "status": ["ended"]}
    return {"schema": "Occupancy", "properties": props}


def _person(uid: str, caption: str, born: str, topics: list[str], **props: Any) -> dict[str, Any]:
    return {
        "id": uid,
        "caption": caption,
        "schema": "Person",
        "properties": {"name": [caption], "birthDate": [born], "topics": topics, **props},
    }


ROXBURGH = _person(
    "Q56279561", "Charles Roxburgh", "1959-10-25", ["role.rca"], alias=["Charles Fergusson Roxburgh"]
)
DAVIES = _person(
    "Q1631770", "Sir Howard Davies", "1951-02-12", ["role.pep"],
    alias=["Howard Davies"], position=["Booker Prize judge (2007)"],
)
MAYOR = _person(
    "Q65595553",
    "Benoît Pellegrin",
    "1961-12-06",
    ["role.pep", "role.pol"],
    position=["Mayor of Terminiers (2026-)", "Mayor of Terminiers (2020-2026)"],
    positionOccupancies=[
        _post("Municipal councillor of Terminiers", None, "2026-03-15"),
        _post("Mayor of Terminiers", ["gov.executive", "gov.head", "gov.muni"], "2026-03-22"),
        _post("Mayor of Terminiers", ["gov.executive", "gov.head", "gov.muni"], "2020-05-23", "2026-03-21"),
    ],
)
RECORDS = {r["id"]: r for r in (ROXBURGH, DAVIES, MAYOR)}


class _FakeOS:
    info = REGISTRY["opensanctions"].info
    reads: list[str] = []

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        self.reads.append(hit_id)
        return {"entity_id": hit_id, "entity": RECORDS[hit_id]}


@pytest.fixture(autouse=True)
def fake_os(monkeypatch: pytest.MonkeyPatch) -> None:
    _FakeOS.reads = []
    monkeypatch.setitem(REGISTRY, "opensanctions", _FakeOS())


def _hit(record: dict[str, Any], source: str = "opensanctions") -> SourceHit:
    """A search result: the record without its posts."""
    raw = {**record, "properties": {k: v for k, v in record["properties"].items() if k != "positionOccupancies"}}
    return SourceHit(
        source_id=source, hit_id=record["id"], kind=SearchKind.PERSON, name=record["caption"],
        summary="", identifiers={}, raw=raw, is_stub=False,
    )


def _target(name: str, year: int) -> dict[str, Any]:
    return {"kind": "person", "name": name, "birth_year": year, "statement_id": "st-1"}


async def _related(record: dict[str, Any], name: str, year: int, subject: str = "SHELL PLC") -> dict[str, Any]:
    found = _signals_from_os(_hit(record), _target(name, year), min_score=0.88)
    out = await pep_merge.consolidate_pep_signals([s.to_dict() for s in found], subject_names=[subject])
    assert [s["code"] for s in out] == [RELATED_PEP]
    return out[0]


# 1. A relative or close associate ------------------------------------------


async def test_a_relative_or_associate_is_never_called_a_pep() -> None:
    sig = await _related(ROXBURGH, "Charles Fergusson Roxburgh", 1959)
    assert sig["kind"] == "risk"
    assert sig["summary"].endswith(": a relative or close associate of a PEP.")
    assert sig["evidence"]["pep_relation"] == "associate"
    # The record lists no position, but nothing says it should explain a PEP tag.
    assert "do not say why" not in sig["summary"] and "lists no position" not in sig["summary"]

    assert build_verdict([sig], []) == (
        "The records show a relative or close associate of a politically exposed person "
        "among the parties named."
    )
    assert _signal_label(RELATED_PEP, sig) == "Relative or associate of a PEP"
    assert "Relative or associate of a PEP" in og_image.card_alt_text("SHELL PLC", "21380068P1DRHMJ8KU70", [sig])
    packet = build_evidence_packet({"risk_signals": [sig]})
    assert packet.risks[0].label == "Relative or associate of a PEP"


def test_the_subjects_own_record_says_relative_too() -> None:
    [sig] = assess_hit(_hit(ROXBURGH))
    assert sig.code == PEP
    assert sig.summary == (
        "OpenSanctions tags its record of Charles Roxburgh as a relative or close "
        "associate of a politically exposed person."
    )


def test_a_person_tagged_both_ways_is_a_pep() -> None:
    assert not pep_wording.associate_only(["role.rca", "role.pep"])
    both = {**ROXBURGH, "properties": {**ROXBURGH["properties"], "topics": ["role.pep", "role.rca"]}}
    [sig] = assess_hit(_hit(both))
    assert sig.summary.endswith("as a politically exposed person.")
    assert "pep_relation" not in sig.evidence


def _sig(confidence: str, **evidence: Any) -> dict[str, Any]:
    return {"code": RELATED_PEP, "kind": "risk", "confidence": confidence, "evidence": evidence}


def test_the_verdict_names_a_pep_before_a_relative_at_the_peps_own_confidence() -> None:
    relative = _sig("high", pep_relation="associate")
    assert build_verdict([relative, _sig("high")], []) == (
        "The records show a politically exposed person among the parties named."
    )
    assert build_verdict([relative, _sig("medium")], []) == (
        "The records show a possible politically exposed person among the parties named."
    )
    assert build_verdict([{**relative, "confidence": "medium"}], []) == (
        "The records show a possible relative or close associate of a politically exposed "
        "person among the parties named."
    )


async def test_a_relative_with_a_role_here_is_not_one_because_of_it(monkeypatch: pytest.MonkeyPatch) -> None:
    here = {
        **ROXBURGH,
        "properties": {**ROXBURGH["properties"], "position": ["Director, SHELL PLC"]},
    }
    monkeypatch.setitem(RECORDS, ROXBURGH["id"], here)
    sig = await _related(ROXBURGH, "Charles Fergusson Roxburgh", 1959)
    assert "only by virtue of a role" not in sig["summary"]


def test_a_relatives_co_owner_gets_no_joint_ownership_note() -> None:
    assert joint_bo._corroborated_pep(_sig("high"))
    assert not joint_bo._corroborated_pep(_sig("high", pep_relation="associate"))


# 2. Head of state or government --------------------------------------------


async def test_a_mayor_is_not_a_head_of_state_and_is_listed_once() -> None:
    sig = await _related(MAYOR, "Benoît Pellegrin", 1961, subject="BPCE")
    assert "head of state" not in sig["summary"]
    assert "pep_higher_risk_positions" not in sig["evidence"]
    assert sig["evidence"]["pep_positions"] == ["Municipal councillor of Terminiers", "Mayor of Terminiers"]
    # Each term keeps its own dates.
    assert len(sig["evidence"]["pep_occupancies"]) == 3
    assert "do not say why" not in sig["summary"]


def test_a_national_post_held_twice_is_named_once() -> None:
    post = {"name": "Prime Minister", "topics": ["gov.head", "gov.national"]}
    igo = {"name": "President of the European Council", "topics": ["gov.igo", "gov.head"]}
    assert pep_merge.higher_risk_positions([post, post, igo]) == ["Prime Minister"]


# 3. No public office on the record -----------------------------------------

DAVIES_NOTE = (
    "OpenSanctions tags this person as a PEP but the positions on its record do not say "
    "why. The only position listed is Booker Prize judge (2007)."
)


async def test_a_record_with_no_public_office_says_so() -> None:
    sig = await _related(DAVIES, "Howard Davies", 1951, subject="NATWEST GROUP PLC")
    assert sig["summary"].endswith(DAVIES_NOTE)
    assert sig["evidence"]["pep_reason_stated"] is False

    ep = _signal_from_ep(_hit(DAVIES, "everypolitician"), _target("Sir Howard Davies", 1951), min_score=0.88)
    assert ep is not None and ep.summary.endswith(": PEP.")


async def test_the_person_check_says_it_too_and_reads_only_the_unexplained_record() -> None:
    hits = [_hit(DAVIES), _hit(DAVIES, "everypolitician"), _hit(MAYOR), _hit(ROXBURGH)]
    signals = [s.to_dict() for h in hits for s in assess_hit(h)]
    out = await pep_merge.explain_person_peps(signals, {(h.source_id, h.hit_id): h.raw for h in hits})
    assert [s["summary"].endswith(DAVIES_NOTE) for s in out] == [True, True, False, False]
    assert set(_FakeOS.reads) == {DAVIES["id"]}


@pytest.mark.parametrize(
    "position",
    [
        "Minister of Defence (1990-1993)",
        "conseiller municipal de Terminiers (2014-2020)",
        "Judge of the High Court",
        "Riksdagsledamot",
        "Министр обороны",
    ],
)
def test_a_position_that_may_be_an_office_is_never_called_unexplained(position: str) -> None:
    record = {"properties": {"topics": ["role.pep"], "position": [position, "Booker Prize judge"]}}
    assert pep_wording.unexplained_note(record) == ""


def test_a_record_with_no_position_at_all_says_that() -> None:
    assert pep_wording.unexplained_note({"properties": {"topics": ["role.pep"]}}) == (
        "OpenSanctions tags this person as a PEP but its record lists no position that says why."
    )
    # A post OpenSanctions linked is why, even when the post carries no topic.
    post = _post("Municipal councillor of Terminiers", None, "2026-03-15")
    assert pep_wording.unexplained_note(
        {"properties": {"topics": ["role.pep"], "positionOccupancies": [post]}}
    ) == ""
