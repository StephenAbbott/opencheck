"""A company matched on its name alone is a possible match, never ``high``
(the company-name ticket, 24 Dec 2026).

Shell's ``RELATED_EXPORT_RISK`` rested on a 1.2% holder called "Clearstream",
one of several companies of that name, and read ``high`` with ``corroboration``
empty and ``name_match_only`` false. An identifier or a country in common
confirms a company's name; nothing else does. (On the live records both sides
say Luxembourg, so Shell's match stays ``high`` and says the country agrees:
``test_a_country_in_common_confirms_the_name`` is that shape.)
"""

from __future__ import annotations

from typing import Any

import pytest

from opencheck.config import get_settings
from opencheck.cross_check import (
    _subject_targets,
    assess_cross_source_names,
    corroborating_attributes,
    match_confidence,
)
from opencheck.icij_check import _signal_from_match
from opencheck.openaleph_check import _collapse_collections, _signals_from_percolate
from opencheck.sanctions_ownership import (
    BASIS_CORROBORATED,
    BASIS_IDENTIFIER,
    BASIS_NAME_ONLY,
    match_basis,
)
from opencheck.sources import REGISTRY, SearchKind, SourceHit
from opencheck.subject_identity import subject_identity
from opencheck.verdict import build_verdict, is_name_only_lead


@pytest.fixture(autouse=True)
def _live(monkeypatch):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENSANCTIONS_API_KEY", "test-key")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _entity(name: str = "Clearstream", **details: Any) -> dict[str, Any]:
    return {
        "statementId": "holder",
        "recordId": "holder",
        "recordType": "entity",
        "recordDetails": {
            "isComponent": False,
            "entityType": {"type": "registeredEntity"},
            "name": name,
            **details,
        },
    }


def _screen(monkeypatch, name: str = "Clearstream", topic: str = "export.risk", **props: Any):
    hit = SourceHit(
        source_id="opensanctions",
        hit_id="NK-clear",
        kind=SearchKind.ENTITY,
        name=name,
        summary="",
        identifiers={},
        raw={
            "id": "NK-clear",
            "schema": "Company",
            "properties": {"name": [name], "topics": [topic], **props},
        },
        is_stub=False,
    )

    class _Stub:
        async def search(self, query: str, kind: SearchKind):
            return [hit]

    monkeypatch.setitem(REGISTRY, "opensanctions", _Stub())


_JURISDICTION = {"jurisdiction": {"name": "Luxembourg", "code": "LU"}}


@pytest.mark.parametrize(
    ("details", "props"),
    [
        ({}, {}),
        ({}, {"country": ["lu"]}),  # silence on one side is not agreement
        (_JURISDICTION, {}),
        (_JURISDICTION, {"country": ["de"]}),
    ],
)
async def test_clearstream_with_nothing_in_common(monkeypatch, details, props) -> None:
    _screen(monkeypatch, **props)
    [sig] = await assess_cross_source_names([_entity(**details)])
    assert sig.confidence == "medium"
    assert sig.evidence["name_match_only"] is True
    assert sig.evidence["corroboration"] == []
    assert sig.summary.startswith(
        "Possible name match only: related entity 'Clearstream' shares a name with a "
        "record on OpenSanctions, with no identifier or country in common to confirm "
        "they are the same organisation — "
    )
    # A lead since 2 Jan 2027: listed for review, never in the headline.
    assert is_name_only_lead(sig.to_dict())
    assert build_verdict([sig.to_dict()]) == (
        "No risk signals surfaced across the sources that answered. A possible "
        "name-only trade-risk match on one related party is listed for review."
    )


async def test_a_country_in_common_confirms_the_name(monkeypatch) -> None:
    _screen(monkeypatch, country=["lu"])
    [sig] = await assess_cross_source_names([_entity(**_JURISDICTION)])
    assert sig.confidence == "high"
    assert sig.evidence["name_match_only"] is False
    assert sig.evidence["corroboration"] == ["country"]
    assert "(country also agrees)" in sig.summary


async def test_an_identifier_in_common_confirms_the_name(monkeypatch) -> None:
    _screen(monkeypatch, registrationNumber=["B 9248 11"])
    ident = {"identifiers": [{"scheme": "LU-RCS", "id": "B924811"}]}
    [sig] = await assess_cross_source_names([_entity(**ident)])
    assert sig.confidence == "high"
    assert sig.evidence["name_match_only"] is False
    assert sig.evidence["identifier_match"] is True


async def test_the_records_own_spelling_is_printed(monkeypatch) -> None:
    _screen(monkeypatch, name="Clearstream Holdings Ltd")
    [sig] = await assess_cross_source_names([_entity("Clearstream Holdings Limited")])
    assert "under the name 'Clearstream Holdings Ltd'" in sig.summary


def test_confidence_ladder() -> None:
    company = {"kind": "entity", "name": "X"}
    assert match_confidence(company, 1.0, ()) == "medium"
    assert match_confidence(company, 0.9, ()) == "medium"
    assert match_confidence(company, 0.9, ("country",)) == "medium"
    assert match_confidence(company, 1.0, ("country",)) == "high"
    assert match_confidence(company, 0.5, ("identifier",)) == "high"


def test_which_country_codes_agree() -> None:
    def agrees(ours: str, **props: list[str]) -> bool:
        target = {"kind": "entity", "name": "X", "countries": [ours]}
        return corroborating_attributes(target, {"properties": props}) == ("country",)

    assert agrees("us", jurisdiction=["us-de"])
    assert agrees("ru", mainCountry=["ru"])
    # The Soviet Union's code is not Sweden's, or anyone's, first two letters.
    assert not agrees("su", country=["suhh"])


# --- The looked-up company's own name (Phase 290) ----------------------


def _subject(**details: Any) -> list[dict[str, Any]]:
    stmt = _entity(
        "METASTAR INVEST LLP",
        identifiers=[{"scheme": "GB-COH", "id": "OC346224"}],
        **details,
    )
    return [stmt]


async def test_the_subjects_own_name_alone_is_a_lead(monkeypatch) -> None:
    _screen(monkeypatch, name="METASTAR INVEST LLP", topic="sanction")
    [sig] = await assess_cross_source_names(
        _subject(), subject_lei="GB-COH:OC346224", screen_subject=True
    )
    assert (sig.code, sig.confidence) == ("SANCTIONED", "medium")
    assert sig.evidence["name_match_only"] is True
    assert sig.summary.startswith("Possible name match only: the looked-up company's name")
    assert build_verdict([sig.to_dict()]) == (
        "No risk signals surfaced across the sources that answered. A possible "
        "name-only sanctions match on the company's own name is listed for review."
    )


async def test_the_subjects_register_number_confirms_it(monkeypatch) -> None:
    _screen(
        monkeypatch, name="METASTAR INVEST LLP", topic="sanction",
        registrationNumber=["OC346224"],
    )
    [sig] = await assess_cross_source_names(
        _subject(), subject_lei="GB-COH:OC346224", screen_subject=True
    )
    assert sig.confidence == "high"
    assert sig.evidence["name_match_only"] is False
    assert "(an identifier also agrees)" in sig.summary
    assert build_verdict([sig.to_dict()]) == (
        "The records show sanctions findings on the company itself."
    )


def test_subject_targets_carry_what_can_confirm_them() -> None:
    bods = _subject(jurisdiction={"name": "United Kingdom", "code": "GB"})
    [target] = _subject_targets(subject_identity("GB-COH:OC346224", bods))
    assert target["countries"] == ["gb"]
    assert "OC346224" in target["identifier_keys"]


def test_a_medium_listing_read_by_lei_is_not_called_possible() -> None:
    by_lei = {"code": "SANCTIONS_LINKED", "confidence": "medium", "kind": "risk", "evidence": {}}
    assert "possible" not in (build_verdict([by_lei]) or "")


# --- OpenAleph ---------------------------------------------------------


def _percolate(target: dict[str, Any], score: float = 1.0, **item: Any):
    record = {
        "id": "oa-1",
        "schema": "Company",
        "caption": "Clearstream",
        "collection": {"label": item.pop("label", "List A")},
        **item,
    }
    record["properties"] = {
        "name": ["Clearstream"], "topics": ["sanction"], **record.get("properties", {})
    }
    return _signals_from_percolate(
        record,
        {"kind": "entity", "statement_id": "holder", "name": "Clearstream", **target},
        "Clearstream", "Clearstream", score,
    )


def test_openaleph_follows_the_same_rule() -> None:
    [alone] = _percolate({"countries": ["lu"]})
    assert alone.confidence == "medium"
    assert alone.evidence["name_match_only"] is True
    assert "no identifier or country in common" in alone.summary

    [country] = _percolate({"countries": ["lu"]}, properties={"country": ["lu"]})
    assert (country.confidence, country.evidence["name_match_only"]) == ("high", False)

    [number] = _percolate(
        {"identifier_keys": ["B924811"]}, properties={"registrationNumber": ["B924811"]}
    )
    assert number.evidence["identifier_match"] is True
    assert (number.confidence, number.evidence["name_match_only"]) == ("high", False)


def test_openaleph_knows_its_copy_of_the_partys_own_record() -> None:
    target = {"identifier_keys": ["NKCLEAR"]}
    [copy] = _percolate(target, id="NK-clear." + "a" * 40)
    assert copy.evidence["identifier_match"] is True
    [other] = _percolate(target, id="NK-other." + "a" * 40)
    assert other.evidence["name_match_only"] is True


def test_collapsed_copies_keep_the_sentence_their_evidence_supports() -> None:
    exact = _percolate({"countries": ["lu"]}, score=1.0)
    fuzzy = _percolate(
        {"countries": ["lu"]}, score=0.9, label="List B", properties={"country": ["lu"]}
    )
    assert {s.confidence for s in exact + fuzzy} == {"medium"}
    [one] = _collapse_collections(exact + fuzzy)
    assert one.evidence["name_match_only"] is False
    assert "Possible name match only" not in one.summary


# --- ICIJ and the 50% test ---------------------------------------------


@pytest.mark.parametrize(("node_country", "name_only"), [(None, True), ("LU", False)])
def test_offshore_leaks_says_it_too(node_country, name_only) -> None:
    sig = _signal_from_match(
        {
            "id": "1", "name": "CLEARSTREAM", "score": 100, "match": True,
            "types": [{"id": "x/entity", "name": "Entity"}],
            "description": "Entity node extracted from the Panama Papers data.",
        },
        {"kind": "entity", "statement_id": "holder", "name": "CLEARSTREAM", "countries": ["LU"]},
        min_score=70,
        node={"country_codes": [node_country] if node_country else []},
        details_answered=True,
    )
    assert sig is not None
    assert sig.evidence["name_match_only"] is name_only
    assert sig.summary.startswith("Possible name match only") is name_only
    assert sig.confidence == ("medium" if name_only else "high")


def test_the_50_percent_test_does_not_count_a_name_and_a_country() -> None:
    """Counting them made Rosneft "meet" Canada's test on the live records of
    24 Dec 2026, a stronger claim than the ticket asked for."""
    company = {"kind": "entity", "corroboration": ["country"], "name_match_only": False}
    assert match_basis(company) == BASIS_NAME_ONLY
    assert match_basis({**company, "identifier_match": True}) == BASIS_IDENTIFIER
    person = {"kind": "person", "corroboration": ["nationality"]}
    assert match_basis(person) == BASIS_CORROBORATED
