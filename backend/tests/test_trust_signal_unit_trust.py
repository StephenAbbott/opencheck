"""TRUST_OR_ARRANGEMENT reads the subject's ownership chain, and a subject
GLEIF files as a fund does not count itself (the unit-trust ticket, 7 Dec
2026).

Found by the weekly explorer: VG GLOBAL PRIVATE DEBT FUND I
(635400NGWBBPRJK8KC64, IE, GLEIF category FUND, ELF 9999 with other legal
form "Unit Trust", RA000404 C432640) carried a high-confidence
"Trust / arrangement" risk chip about itself, and the verdict said its
ownership was "recorded in a form that obscures who benefits"."""

from __future__ import annotations

from typing import Any

from opencheck.bods.mapper import GLEIF_FUND_DETAILS, map_gleif
from opencheck.risk import TRUST_OR_ARRANGEMENT, assess_amla

LEI = "635400NGWBBPRJK8KC64"


def _unit_trust_bundle(*, category: str | None = "FUND") -> dict[str, Any]:
    entity: dict[str, Any] = {
        "legalName": {"name": "VG GLOBAL PRIVATE DEBT FUND I"},
        "jurisdiction": "IE",
        "legalForm": {"id": "9999", "other": "Unit Trust"},
        "registeredAt": {"id": "RA000404"},
        "registeredAs": "C432640",
        "status": "ACTIVE",
    }
    if category is not None:
        entity["category"] = category
    return {
        "lei": LEI,
        "record": {
            "attributes": {
                "lei": LEI,
                "entity": entity,
                "registration": {
                    "status": "ISSUED",
                    "lastUpdateDate": "2026-01-01T00:00:00Z",
                },
            }
        },
    }


def _entity_of(stmts: Any) -> dict[str, Any]:
    return next(s for s in stmts if s["recordType"] == "entity")


def _codes(source: str, hit_id: str, bods: list[dict[str, Any]]) -> set[str]:
    return {s.code for s in assess_amla(source, {"entity_id": hit_id}, bods)}


def test_gleif_says_the_fund_category_in_entity_type_details() -> None:
    ent = _entity_of(map_gleif(_unit_trust_bundle()).statements)
    assert ent["recordDetails"]["entityType"]["details"] == GLEIF_FUND_DETAILS
    assert ent["recordDetails"]["legalFormLabel"] == "Unit Trust"


def test_a_non_fund_category_writes_no_details() -> None:
    ent = _entity_of(map_gleif(_unit_trust_bundle(category="GENERAL")).statements)
    assert "details" not in ent["recordDetails"]["entityType"]


def test_a_unit_trust_fund_draws_no_trust_signal_about_itself() -> None:
    bods = list(map_gleif(_unit_trust_bundle()).statements)
    assert TRUST_OR_ARRANGEMENT not in _codes("gleif", LEI, bods)


def test_the_same_legal_form_outside_the_fund_category_still_fires() -> None:
    """The exclusion is GLEIF's FUND category, not the words "Unit Trust": a
    subject GLEIF does not file as a fund keeps the Phase-era rule that its
    own trust legal form is read."""
    bods = list(map_gleif(_unit_trust_bundle(category=None)).statements)
    assert TRUST_OR_ARRANGEMENT in _codes("gleif", LEI, bods)


# Hand-built chains: the subject E1, an owner above it, a subsidiary below.


def _entity(sid: str, *, legal_form: str | None = None,
            details: str | None = None) -> dict[str, Any]:
    et: dict[str, Any] = {"type": "registeredEntity"}
    if details:
        et["details"] = details
    rd: dict[str, Any] = {"entityType": et, "name": sid,
                          "jurisdiction": {"code": "IE", "name": "Ireland"},
                          # The hit id names the subject, as a register's
                          # own number does in every mapper's identifiers.
                          "identifiers": [{"id": sid, "scheme": "XI-LEI"}]}
    if legal_form:
        rd["legalFormLabel"] = legal_form
    return {"statementId": sid, "recordId": sid, "recordType": "entity",
            "recordDetails": rd}


def _owns(sid: str, subject: str, owner: str) -> dict[str, Any]:
    return {
        "statementId": sid,
        "recordId": sid,
        "recordType": "relationship",
        "recordDetails": {
            "subject": subject,
            "interestedParty": owner,
            "interests": [{"type": "shareholding", "share": {"exact": 100}}],
        },
    }


def test_a_trust_above_the_subject_fires() -> None:
    bods = [_entity("E1"), _entity("T1", legal_form="Unit Trust"),
            _owns("R1", "E1", "T1")]
    signals = assess_amla("companies_house", {"entity_id": "E1"}, bods)
    sig = next(s for s in signals if s.code == TRUST_OR_ARRANGEMENT)
    assert [m["statement_id"] for m in sig.evidence["matches"]] == ["T1"]


def test_a_fund_above_the_subject_still_fires() -> None:
    """Only the subject is excused for being a fund: a unit trust that owns
    the company is a trust in its ownership chain."""
    bods = [_entity("E1"),
            _entity("T1", legal_form="Unit Trust", details=GLEIF_FUND_DETAILS),
            _owns("R1", "E1", "T1")]
    assert TRUST_OR_ARRANGEMENT in _codes("companies_house", "E1", bods)


def test_a_trust_below_the_subject_does_not_fire() -> None:
    """A company that owns a foundation has no trust in its ownership chain."""
    bods = [_entity("E1"), _entity("S1", legal_form="Foundation"),
            _owns("R1", "S1", "E1")]
    assert TRUST_OR_ARRANGEMENT not in _codes("companies_house", "E1", bods)


def test_a_fund_subject_with_a_trust_owner_fires_for_the_owner_only() -> None:
    bods = [_entity("E1", legal_form="Unit Trust", details=GLEIF_FUND_DETAILS),
            _entity("T1", legal_form="Family Trust"),
            _owns("R1", "E1", "T1")]
    signals = assess_amla("companies_house", {"entity_id": "E1"}, bods)
    sig = next(s for s in signals if s.code == TRUST_OR_ARRANGEMENT)
    assert [m["statement_id"] for m in sig.evidence["matches"]] == ["T1"]
