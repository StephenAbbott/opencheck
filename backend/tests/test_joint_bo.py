"""AMLA draft risk factor guidelines, Section 6 paras 6-7: joint beneficial
owners with a PEP, as context (the joint-BO ticket, Stephen 18 Dec 2026:
corroborated PEP matches only; both must hold an ownership or control
interest, so directors and officers do not count)."""

from __future__ import annotations

from typing import Any

from opencheck.cross_check import RELATED_PEP
from opencheck.joint_bo import JOINT_BO_WITH_PEP, beneficial_interest, joint_bo_with_pep_signals
from opencheck.signal_tally import tally


def _src(source_id: str = "companies_house") -> dict[str, Any]:
    return {"type": ["officialRegister"], "description": "Companies House", "opencheckSourceId": source_id}


def _entity(sid: str, name: str, etype: str = "registeredEntity") -> dict[str, Any]:
    return {
        "statementId": sid,
        "recordId": sid,
        "recordType": "entity",
        "recordDetails": {"name": name, "entityType": {"type": etype}},
        "source": _src(),
    }


def _person(sid: str, name: str) -> dict[str, Any]:
    return {
        "statementId": sid,
        "recordId": sid,
        "recordType": "person",
        "recordDetails": {"names": [{"fullName": name}]},
        "source": _src(),
    }


def _rel(sid: str, subject: str, party: str, *interests: dict[str, Any]) -> dict[str, Any]:
    return {
        "statementId": sid,
        "recordId": f"r-{sid}",
        "recordType": "relationship",
        "recordDetails": {"subject": subject, "interestedParty": party, "interests": list(interests)},
        "source": _src(),
    }


def _bo(itype: str = "shareholding", **extra: Any) -> dict[str, Any]:
    return {"type": itype, "beneficialOwnershipOrControl": True, **extra}


def _pep(statement: str, name: str, confidence: str = "medium", *, name_only: bool = False) -> dict[str, Any]:
    return {
        "code": RELATED_PEP,
        "kind": "risk",
        "confidence": confidence,
        "source_id": "opensanctions",
        "hit_id": "Q123",
        "summary": f"Related party '{name}' matches a record on OpenSanctions: PEP.",
        "evidence": {
            "subject_statement_id": statement,
            "search_name": name,
            "kind": "person",
            "name_match_only": name_only,
        },
    }


# A small UK company with two PSCs, one a PEP, and a director.
BODS = [
    _entity("co", "WIDGET HOLDINGS LTD"),
    _person("p-pep", "Jane Minister"),
    _person("p-co", "John Partner"),
    _person("p-dir", "Dana Director"),
    _rel("r1", "co", "p-pep", _bo("shareholding"), _bo("votingRights")),
    _rel("r2", "co", "p-co", _bo("shareholding")),
    _rel("r3", "co", "p-dir", {"type": "seniorManagingOfficial"}),
]


def test_a_co_owner_of_a_corroborated_pep_gets_one_context_note() -> None:
    out = joint_bo_with_pep_signals([_pep("p-pep", "Jane Minister")], BODS)
    assert len(out) == 1
    sig = out[0]
    assert sig["code"] == JOINT_BO_WITH_PEP and sig["kind"] == "context"
    assert sig["evidence"]["subject_statement_id"] == "p-co"
    assert sig["evidence"]["pep_statement_id"] == "p-pep"
    assert sig["evidence"]["entity_name"] == "WIDGET HOLDINGS LTD"
    assert sig["evidence"]["relationship_statement_ids"] == ["r1", "r2"]
    assert sig["source_id"] == "companies_house"
    assert "'John Partner' and 'Jane Minister'" in sig["summary"]
    assert "(Section 6, paras 6 and 7). Context, not a finding." in sig["summary"]
    assert "suspic" not in sig["summary"].lower()


def test_a_name_only_lead_produces_nothing() -> None:
    lead = _pep("p-pep", "Jane Minister", "low", name_only=True)
    assert joint_bo_with_pep_signals([lead], BODS) == []


def test_directors_officers_and_unflagged_holdings_do_not_count() -> None:
    bods = [
        _entity("co", "WIDGET HOLDINGS LTD"),
        _person("p-pep", "Jane Minister"),
        _person("p-off", "Olly Officer"),
        _person("p-reg", "Rita Registered"),
        _rel("r1", "co", "p-pep", _bo("shareholding")),
        # An OpenCorporates officer arrives as otherInfluenceOrControl.
        _rel("r2", "co", "p-off", _bo("otherInfluenceOrControl", opencheckOfficerPosition="secretary")),
        # A registered holding the source does not call beneficial.
        _rel("r3", "co", "p-reg", {"type": "shareholding"}),
    ]
    assert joint_bo_with_pep_signals([_pep("p-pep", "Jane Minister")], bods) == []


def test_the_pep_must_hold_a_beneficial_interest_too() -> None:
    bods = [
        _entity("co", "WIDGET HOLDINGS LTD"),
        _person("p-pep", "Jane Minister"),
        _person("p-co", "John Partner"),
        _rel("r1", "co", "p-pep", {"type": "boardMember"}),
        _rel("r2", "co", "p-co", _bo("shareholding")),
    ]
    assert joint_bo_with_pep_signals([_pep("p-pep", "Jane Minister")], bods) == []


def test_a_state_held_entity_gets_no_note() -> None:
    """The Eesti Energia trap: a minister listed as owner of the state's share."""
    bods = [
        _entity("ee", "Eesti Energia AS"),
        _entity("state", "Republic of Estonia", "state"),
        _person("p-min", "Jürgen Ligi"),
        _person("p-co", "Someone Else"),
        _rel("r0", "ee", "state", {"type": "shareholding", "share": {"exact": 100}}),
        _rel("r1", "ee", "p-min", _bo("appointmentOfBoard")),
        _rel("r2", "ee", "p-co", _bo("shareholding")),
    ]
    assert joint_bo_with_pep_signals([_pep("p-min", "Jürgen Ligi", "high")], bods) == []


def test_ended_interests_do_not_count() -> None:
    bods = [
        *BODS[:3],
        _rel("r1", "co", "p-pep", _bo("shareholding")),
        _rel("r2", "co", "p-co", _bo("shareholding", endDate="2020-01-01")),
    ]
    assert joint_bo_with_pep_signals([_pep("p-pep", "Jane Minister")], bods) == []


def test_the_same_person_under_another_statement_is_not_their_own_co_owner() -> None:
    bods = [*BODS, _person("p-pep2", "JANE MINISTER"), _rel("r4", "co", "p-pep2", _bo("shareholding"))]
    out = joint_bo_with_pep_signals([_pep("p-pep", "Jane Minister")], bods)
    assert [s["evidence"]["search_name"] for s in out] == ["John Partner"]


def test_context_pep_codes_do_not_produce_notes() -> None:
    sig = {**_pep("p-pep", "Jane Minister"), "code": "RELATED_PEP_SUBJECT_ROLE", "kind": "context"}
    assert joint_bo_with_pep_signals([sig], BODS) == []


def test_counted_as_context_by_signal_tally() -> None:
    signals = [_pep("p-pep", "Jane Minister"), *joint_bo_with_pep_signals([_pep("p-pep", "Jane Minister")], BODS)]
    counts = tally(signals)
    assert JOINT_BO_WITH_PEP in counts.context_codes
    assert JOINT_BO_WITH_PEP not in counts.risk_codes


def test_beneficial_interest_rules() -> None:
    assert beneficial_interest(_bo("shareholding"))
    assert beneficial_interest(_bo("settlor"))
    assert not beneficial_interest(_bo("nominee"))
    assert not beneficial_interest(_bo("seniorManagingOfficial"))
    assert not beneficial_interest({"type": "shareholding", "beneficialOwnershipOrControl": False})
