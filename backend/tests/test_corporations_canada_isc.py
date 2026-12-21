"""Individuals with significant control from the Federal Corporation API
(the Canada ISC ticket, 17 Dec 2026).

The API serves the register as BODS 0.4 statements that differ from the
standard in known ways (``bods/mappers/canada.py``); the fixtures below carry
each difference as the API writes it. Names and addresses are invented.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from opencheck import degradation, disclosure
from opencheck.bods import map_corporations_canada
from opencheck.bods.bo_regimes import get_regime
from opencheck.bods.validator import assert_valid
from opencheck.config import get_settings
from opencheck.findings import finding_corporations_canada
from opencheck.sources import corporations_canada as cc
from opencheck.sources.corporations_canada import CorporationsCanadaAdapter

GATEWAY = "https://apigateway-passerelledapi.ised-isde.canada.ca/corporations/api"
FEDERAL = cc.FEDERAL_API_BASE
CORP = "18179271"

RECORD: dict[str, Any] = {
    "corporationId": CORP,
    "act": "Canada Business Corporations Act",
    "status": "Active",
    "corporationNames": [
        {"CorporationName": {"name": "Example Holdings Inc.", "nameType": "Primary", "current": True}}
    ],
    "activities": [{"activity": {"activity": "Incorporation", "date": "2026-08-01"}}],
}


def _entity(unspecified: dict[str, Any] | None = None) -> dict[str, Any]:
    details: dict[str, Any] = {
        "isComponent": False,
        "entityType": {"type": "legalEntity"},
        "identifiers": [{"id": CORP, "scheme": "CA-CC"}],
    }
    if unspecified:
        details["unspecifiedEntityDetails"] = unspecified
    return {
        "statementId": "0b0f6d3e-5d0e-5c55-9c0a-3a3f7a0c0001",
        "statementDate": "2026-08-19",
        "declarationSubject": CORP,
        "recordId": CORP,
        "recordType": "entity",
        "recordDetails": details,
    }


PERSON = {
    "statementId": "0b0f6d3e-5d0e-5c55-9c0a-3a3f7a0c0002",
    "statementDate": "2026-08-19",
    "declarationSubject": CORP,
    "recordId": "7d9c2a4e-1111-4222-8333-444455556666",
    "recordType": "person",
    "recordDetails": {
        "isComponent": False,
        "personType": "knownPerson",
        "names": [{"fullName": "Jane Example"}],
        # A code and no name: BODS 0.4 requires the name.
        "addresses": [
            {"type": "residence", "address": "1 Main Street\nOttawa ON",
             "postCode": "K1A 0A1", "country": {"code": "CA"}}
        ],
    },
}

RELATIONSHIP = {
    "statementId": "0b0f6d3e-5d0e-5c55-9c0a-3a3f7a0c0003",
    "statementDate": "2026-08-19",
    "declarationSubject": CORP,
    "recordId": "5e5e5e5e-0000-5000-8000-000000000003",
    "recordType": "relationship",
    "recordDetails": {
        "isComponent": False,
        # Objects where BODS 0.4 takes the recordId as a string.
        "subject": {"description": CORP},
        "interestedParty": {"description": PERSON["recordId"]},
        "interests": [
            {"type": "shareholding", "directOrIndirect": "indirect",
             "beneficialOwnershipOrControl": True, "details": "IN_CONCERT",
             "share": {"maximum": 50, "minimum": 25}, "startDate": "2026-08-19"},
            # The register leaves the flag and the directness off this one.
            {"type": "otherInfluenceOrControl", "startDate": "2026-08-18"},
        ],
    },
}

WITHHELD = {
    "statementId": "0b0f6d3e-5d0e-5c55-9c0a-3a3f7a0c0004",
    "statementDate": "2026-08-19",
    "declarationSubject": CORP,
    "recordType": "person",  # served with no recordId
    "recordDetails": {
        "isComponent": False,
        "personType": "anonymousPerson",
        "unspecifiedPersonDetails": {"reason": "interestedPartyExemptFromDisclosure"},
    },
}


def _bundle(statements: list[dict[str, Any]], *, isc_read: bool = True) -> dict[str, Any]:
    return {
        "source_id": "corporations_canada",
        "corp_id": CORP,
        "corporation": RECORD,
        "directors": [],
        "directors_read": True,
        "control_statements": statements,
        "isc_read": isc_read,
        "index": None,
        "is_stub": False,
    }


def _relationships(statements: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [s for s in statements if s["recordType"] == "relationship"]


# ---------------------------------------------------------------------------
# The mapper
# ---------------------------------------------------------------------------


def test_a_named_individual_becomes_a_person_and_a_relationship() -> None:
    out = list(map_corporations_canada(_bundle([_entity(), PERSON, RELATIONSHIP])))
    assert_valid(out)
    company, person, rel = out
    assert person["recordType"] == "person"
    assert person["recordDetails"]["names"][0]["fullName"] == "Jane Example"
    address = person["recordDetails"]["addresses"][0]
    assert address["type"] == "residence" and address["postCode"] == "K1A 0A1"
    assert address["country"] == {"name": "Canada", "code": "CA"}
    details = rel["recordDetails"]
    # References are OpenCheck recordIds, as strings.
    assert details["subject"] == company["recordId"]
    assert details["interestedParty"] == person["recordId"]
    # The register dated the claim; the statements carry its date.
    assert person["statementDate"] == rel["statementDate"] == "2026-08-19"


def test_interests_keep_the_band_and_say_how_the_holding_is_held() -> None:
    out = list(map_corporations_canada(_bundle([_entity(), PERSON, RELATIONSHIP])))
    holding, control = _relationships(out)[0]["recordDetails"]["interests"]
    assert holding == {
        "type": "shareholding",
        "directOrIndirect": "indirect",
        "beneficialOwnershipOrControl": True,
        "share": {"minimum": 25, "maximum": 50},
        "details": "Held in concert with others",
        "startDate": "2026-08-19",
    }
    # No directness served is "unknown", never assumed direct; the flag the
    # register left off comes from the regime: everyone listed is an ISC.
    assert control["directOrIndirect"] == "unknown"
    assert control["beneficialOwnershipOrControl"] is True
    assert "share" not in control and "details" not in control


@pytest.mark.parametrize(
    ("reason", "code", "value", "words"),
    [
        ("noBeneficialOwners", "NO_INDIVIDUALS", "none_exist", "no individual has significant control"),
        ("subjectUnableToConfirmOrIdentifyBeneficialOwner", "NONE_IDENTIFIABLE",
         "not_provided", "could not identify"),
        ("subjectExemptFromDisclosure", "REPORTING_ISSUER", "exempt", "REPORTING_ISSUER"),
    ],
)
def test_a_declaration_moves_from_the_entity_to_a_relationship(
    reason: str, code: str, value: str, words: str
) -> None:
    served = [_entity({"reason": reason, "description": code})]
    out = list(map_corporations_canada(_bundle(served)))
    assert_valid(out)
    company, rel = out
    assert "unspecifiedEntityDetails" not in company["recordDetails"]
    party = rel["recordDetails"]["interestedParty"]
    assert party["reason"] == reason and words in party["description"]
    assert rel["recordDetails"]["subject"] == company["recordId"]
    # No interest is invented for an owner the register does not name.
    assert rel["recordDetails"]["interests"] == []
    assert disclosure.REASON_VALUES[reason] == value


def test_a_withheld_individual_is_an_unspecified_party_with_no_interest() -> None:
    out = list(map_corporations_canada(_bundle([_entity(), PERSON, RELATIONSHIP, WITHHELD])))
    assert_valid(out)
    assert [s["recordType"] for s in out] == ["entity", "person", "relationship", "relationship"]
    party = _relationships(out)[1]["recordDetails"]["interestedParty"]
    assert party["reason"] == "interestedPartyExemptFromDisclosure"
    assert _relationships(out)[1]["recordDetails"]["interests"] == []


def test_a_statement_served_twice_is_mapped_once() -> None:
    out = list(map_corporations_canada(_bundle([_entity(), PERSON, RELATIONSHIP, RELATIONSHIP])))
    assert len(_relationships(out)) == 1


def test_a_reference_that_resolves_to_nothing_is_dropped_not_guessed() -> None:
    dangling = {**RELATIONSHIP, "recordDetails": {
        **RELATIONSHIP["recordDetails"], "interestedParty": {"description": "no-such-record"}}}
    out = list(map_corporations_canada(_bundle([_entity(), PERSON, dangling])))
    assert [s["recordType"] for s in out] == ["entity"]


def test_a_string_reference_is_read_too() -> None:
    """The form BODS asks for, for the day the API is corrected."""
    fixed = {**RELATIONSHIP, "recordDetails": {
        **RELATIONSHIP["recordDetails"], "subject": CORP, "interestedParty": PERSON["recordId"]}}
    out = list(map_corporations_canada(_bundle([_entity(), PERSON, fixed])))
    assert len(_relationships(out)) == 1


def test_no_statements_map_to_the_corporation_alone() -> None:
    out = list(map_corporations_canada(_bundle([])))
    assert [s["recordType"] for s in out] == ["entity"]


def test_the_regime_and_the_disclosure_table_name_the_source() -> None:
    regime = get_regime("corporations_canada")
    assert regime is not None and regime.regime_kind == "bo_register"
    assert regime.record_kinds == {"isc_individual": "assert_true"}
    assert disclosure.DISCLOSES["corporations_canada"] == ("beneficial_owners",)


# ---------------------------------------------------------------------------
# The row sentence
# ---------------------------------------------------------------------------


def test_the_finding_counts_named_and_withheld_individuals() -> None:
    sentence = finding_corporations_canada(_bundle([_entity(), PERSON, RELATIONSHIP, WITHHELD]))
    assert "2 individuals with significant control (1 not made public)" in sentence


def test_the_finding_says_a_declaration_in_plain_words() -> None:
    served = [_entity({"reason": "noBeneficialOwners", "description": "NO_INDIVIDUALS"})]
    assert "declares no individual with significant control" in finding_corporations_canada(
        _bundle(served)
    )


def test_the_finding_is_silent_when_nothing_was_served_or_read() -> None:
    # No statements: outside the regime or nothing filed; the API does not say.
    assert "significant control" not in finding_corporations_canada(_bundle([]))
    assert "significant control" not in finding_corporations_canada(
        _bundle([_entity(), PERSON, RELATIONSHIP], isc_read=False)
    )


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------


@pytest.fixture()
def live(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path / "root"))
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("CORPORATIONS_CANADA_API_KEY", "old-key")
    monkeypatch.setenv("CORPORATION_CANADA_V1_API_KEY", "new-key")
    monkeypatch.delenv("CORPORATIONS_CANADA_DB_FILE", raising=False)
    get_settings.cache_clear()
    cc.reset_connection()
    yield
    get_settings.cache_clear()
    cc.reset_connection()


def _older_api(mock: respx.MockRouter) -> None:
    mock.get(f"{GATEWAY}/v1/corporations/{CORP}.json").mock(
        return_value=httpx.Response(200, json=[RECORD, None])
    )
    mock.get(f"{GATEWAY}/v2/corporations/{CORP}/directors").mock(
        return_value=httpx.Response(404)
    )


@respx.mock
async def test_the_statements_are_read_with_the_new_key_in_the_header(live) -> None:
    _older_api(respx.mock)
    route = respx.get(f"{FEDERAL}/corporations/{CORP}").mock(
        return_value=httpx.Response(
            200, json={"corporationNumber": int(CORP), "controlStatements": [_entity(), PERSON, RELATIONSHIP]}
        )
    )
    degradation.begin()
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    assert degradation.collect() == []
    assert bundle["isc_read"] is True and len(bundle["control_statements"]) == 3
    request = route.calls.last.request
    assert request.headers["user_key"] == "new-key"
    assert request.url.params["include"] == "isc,directors"
    assert "new-key" not in str(request.url)
    # A second fetch is served from the cache.
    await CorporationsCanadaAdapter().fetch(CORP)
    assert route.call_count == 1


@respx.mock
async def test_without_the_new_key_nothing_is_asked_and_nothing_degraded(
    live, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CORPORATION_CANADA_V1_API_KEY")
    get_settings.cache_clear()
    _older_api(respx.mock)
    route = respx.get(f"{FEDERAL}/corporations/{CORP}").mock(return_value=httpx.Response(200, json={}))
    degradation.begin()
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    assert degradation.collect() == []
    assert not route.called
    assert bundle["isc_read"] is False and bundle["control_statements"] == []


@respx.mock
async def test_an_outage_is_a_degradation_and_is_never_cached(live) -> None:
    _older_api(respx.mock)
    route = respx.get(f"{FEDERAL}/corporations/{CORP}").mock(return_value=httpx.Response(500))
    degradation.begin()
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    notes = degradation.collect()
    assert bundle["isc_read"] is False and bundle["control_statements"] == []
    assert len(notes) == 1 and "individuals with significant control" in str(notes[0])
    await CorporationsCanadaAdapter().fetch(CORP)
    assert route.call_count == 2, "a failure must be asked again, not remembered"


@respx.mock
async def test_a_corporation_with_no_statements_was_still_read(live) -> None:
    _older_api(respx.mock)
    respx.get(f"{FEDERAL}/corporations/{CORP}").mock(
        return_value=httpx.Response(200, json={"corporationNumber": int(CORP)})
    )
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    assert bundle["isc_read"] is True and bundle["control_statements"] == []


# ── Directors: the older API first, the Federal Corporation API as fallback
# (the directors ticket, 20 Dec 2026) ───────────────────────────────────────

BOARD = {
    "minimum": 1,
    "maximum": 10,
    "directors": [
        {"givenName": "Jane", "familyName": "Example",
         "address": {"line1": "1 Main Street", "city": "Ottawa", "subdivision": "ON",
                     "postalCode": "K1A 0A1", "country": "CA"}},
    ],
}
V2_DIRECTORS = {
    "_embedded": {"directors": [
        {"firstName": "Jane", "middleName": "Q.", "lastName": "Example",
         "serviceAddress": {"line1": "1 Main Street", "city": "Ottawa",
                            "subdivisionCode": "ON", "countryCode": "CA"},
         "uuid": "11111111-2222-4333-8444-555555555555"},
    ]}
}


def _record_only(mock: respx.MockRouter) -> None:
    mock.get(f"{GATEWAY}/v1/corporations/{CORP}.json").mock(
        return_value=httpx.Response(200, json=[RECORD, None])
    )


def _federal(mock: respx.MockRouter, body: dict[str, Any] | None = None, status: int = 200):
    return mock.get(f"{FEDERAL}/corporations/{CORP}").mock(
        return_value=httpx.Response(
            status, json=body if body is not None else {"corporationNumber": int(CORP), "board": BOARD}
        )
    )


@respx.mock
async def test_directors_come_from_the_older_api_when_it_answers(live) -> None:
    _record_only(respx.mock)
    respx.get(f"{GATEWAY}/v2/corporations/{CORP}/directors").mock(
        return_value=httpx.Response(200, json=V2_DIRECTORS)
    )
    _federal(respx.mock)
    degradation.begin()
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    assert degradation.collect() == []
    assert bundle["directors_via"] == "gateway" and bundle["directors_note"] is None
    assert bundle["directors"][0]["middleName"] == "Q."


@respx.mock
async def test_a_failed_older_call_falls_back_to_the_federal_api(live) -> None:
    _record_only(respx.mock)
    respx.get(f"{GATEWAY}/v2/corporations/{CORP}/directors").mock(
        side_effect=httpx.ReadTimeout("slow")
    )
    _federal(respx.mock)
    degradation.begin()
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    assert degradation.collect() == [], "a director list was read, so nothing is degraded"
    assert bundle["directors_read"] is True and bundle["directors_via"] == "federal"
    assert bundle["directors"] == [{
        "firstName": "Jane", "lastName": "Example",
        "serviceAddress": {"line1": "1 Main Street", "city": "Ottawa", "subdivisionCode": "ON",
                           "postalCode": "K1A 0A1", "countryCode": "CA"},
    }]
    assert "middle names" in bundle["directors_note"]
    names = [
        s["recordDetails"]["names"][0]["fullName"]
        for s in map_corporations_canada(bundle) if s["recordType"] == "person"
    ]
    assert names == ["Jane Example"]


@respx.mock
async def test_without_the_older_key_the_federal_directors_are_used(
    live, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CORPORATIONS_CANADA_API_KEY")
    get_settings.cache_clear()
    respx.get(f"{cc.LEGACY_API_BASE}/corporations/{CORP}.json").mock(
        return_value=httpx.Response(200, json=[RECORD, None])
    )
    v2 = respx.get(f"{GATEWAY}/v2/corporations/{CORP}/directors").mock(
        return_value=httpx.Response(200, json=V2_DIRECTORS)
    )
    _federal(respx.mock)
    degradation.begin()
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    assert not v2.called
    assert degradation.collect() == []
    assert bundle["directors_via"] == "federal" and len(bundle["directors"]) == 1


@respx.mock
async def test_a_definitive_none_from_the_older_api_is_not_overridden(live) -> None:
    _older_api(respx.mock)  # v2 directors answer 404: none on file
    _federal(respx.mock)
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    assert bundle["directors_read"] is True and bundle["directors"] == []
    assert bundle["directors_via"] == "gateway"


@respx.mock
async def test_both_failing_is_a_degradation_never_no_directors(live) -> None:
    _record_only(respx.mock)
    respx.get(f"{GATEWAY}/v2/corporations/{CORP}/directors").mock(
        return_value=httpx.Response(503)
    )
    _federal(respx.mock, status=500, body={})
    degradation.begin()
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    notes = [str(n) for n in degradation.collect()]
    assert bundle["directors_read"] is False and bundle["directors_via"] is None
    assert any("directors" in n for n in notes)
    assert any("individuals with significant control" in n for n in notes)


@respx.mock
async def test_a_federal_body_without_a_board_is_no_fallback(live) -> None:
    _record_only(respx.mock)
    respx.get(f"{GATEWAY}/v2/corporations/{CORP}/directors").mock(
        return_value=httpx.Response(503)
    )
    _federal(respx.mock, body={"corporationNumber": int(CORP), "controlStatements": []})
    degradation.begin()
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    notes = [str(n) for n in degradation.collect()]
    assert bundle["directors_read"] is False
    assert len(notes) == 1 and "directors" in notes[0]


@respx.mock
async def test_the_federal_directors_are_cached_with_the_statements(live) -> None:
    _record_only(respx.mock)
    v2 = respx.get(f"{GATEWAY}/v2/corporations/{CORP}/directors").mock(
        return_value=httpx.Response(503)
    )
    federal = _federal(respx.mock)
    await CorporationsCanadaAdapter().fetch(CORP)
    bundle = await CorporationsCanadaAdapter().fetch(CORP)
    assert federal.call_count == 1 and v2.call_count == 2
    assert bundle["directors_via"] == "federal" and len(bundle["directors"]) == 1


def test_a_long_record_keeps_the_declaration_and_drops_a_later_clause() -> None:
    """FCA Canada on production (17 Dec 2026): the status, the Act and three
    directors filled the sentence, and the declaration, placed after them, was
    cut by the length cap. Who controls the corporation now follows the status."""
    served = [_entity({"reason": "noBeneficialOwners", "description": "NO_INDIVIDUALS"})]
    bundle = _bundle(served)
    bundle["index"] = {
        "status": "Active",
        "anniversary": "1979-12-31",
        "act": "Canada Business Corporations Act",
        "last_filing_year": "2026",
    }
    bundle["directors"] = [{"name": "A"}, {"name": "B"}, {"name": "C"}]
    sentence = finding_corporations_canada(bundle)
    assert sentence is not None
    assert sentence.startswith(
        "Active since 31 December 1979, declares no individual with significant control"
    )
