"""Tests for the OpenCorporates → BODS v0.4 mapper."""

from __future__ import annotations

import pytest

from opencheck.bods import validate_shape
from opencheck.bods.mapper import (
    _oc_match_position,
    _oc_parse_network_relationships,
    map_opencorporates,
)


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------


def _minimal_bundle(
    ocid: str = "gb/00102498",
    name: str = "Test Co Ltd",
    officers: list | None = None,
    network: dict | None = None,
) -> dict:
    return {
        "source_id": "opencorporates",
        "hit_id": ocid,
        "ocid": ocid,
        "company": {
            "name": name,
            "company_number": ocid.split("/")[-1],
            "jurisdiction_code": ocid.split("/")[0],
            "incorporation_date": "2000-01-01",
            "opencorporates_url": f"https://opencorporates.com/companies/{ocid}",
        },
        "officers": officers or [],
        "network": network,
    }


def _officer(
    name: str,
    position: str,
    officer_id: str = "123",
    end_date: str | None = None,
    officer_type: str | None = None,
) -> dict:
    data: dict = {
        "id": officer_id,
        "name": name,
        "position": position,
    }
    if end_date:
        data["end_date"] = end_date
    if officer_type:
        data["type"] = officer_type
    return {"officer": data}


# ---------------------------------------------------------------------
# Officer position → interest type mapping
# ---------------------------------------------------------------------


@pytest.mark.parametrize("position,expected", [
    # Directors. Phase 196: these read `appointmentOfBoard` until then, which
    # BODS defines as the POWER TO APPOINT OR REMOVE directors — a UK PSC
    # statutory condition, not a job. Being on a board is not choosing who is.
    ("director", "seniorManagingOfficial"),
    ("managing director", "seniorManagingOfficial"),
    ("non-executive director", "seniorManagingOfficial"),
    # Board chair
    ("chairman", "boardChair"),
    ("chair", "boardChair"),
    ("chairperson", "boardChair"),
    # Board members
    ("board member", "boardMember"),
    # Senior managing officials
    # Secretaries. Phase 197: an administrative officer, which is why
    # Companies House keeps `secretary` out of its managing-official roles and
    # emits nothing for one. Visible, without the claim that they run it.
    ("secretary", "otherInfluenceOrControl"),
    ("company secretary", "otherInfluenceOrControl"),
    ("chief executive officer", "seniorManagingOfficial"),
    ("ceo", "seniorManagingOfficial"),
    ("treasurer", "seniorManagingOfficial"),
    # Nominees
    ("nominee director", "nominee"),
    ("nominee", "nominee"),
    # Trust roles
    ("trustee", "trustee"),
    ("settlor", "settlor"),
    ("protector", "protector"),
    # Ownership
    ("shareholder", "shareholding"),
    ("owner", "shareholding"),
    # Substring matches
    ("Executive Director (Finance)", "seniorManagingOfficial"),
    ("Joint Company Secretary", "otherInfluenceOrControl"),
    ("Independent Non-Executive Director", "seniorManagingOfficial"),
    # Regex fallbacks
    ("Directeur Général", "seniorManagingOfficial"),
    ("Management Chair", "boardChair"),
    # Empty / unknown
    ("", "otherInfluenceOrControl"),
    ("customs agent", "otherInfluenceOrControl"),
])
def test_oc_match_position(position: str, expected: str) -> None:
    assert _oc_match_position(position) == expected, (
        f"position={position!r}: expected {expected!r}, "
        f"got {_oc_match_position(position)!r}"
    )


# ---------------------------------------------------------------------
# Basic bundle mapping
# ---------------------------------------------------------------------


def test_map_opencorporates_produces_entity() -> None:
    bundle = _minimal_bundle()
    statements = list(map_opencorporates(bundle))
    entities = [s for s in statements if s["recordType"] == "entity"]
    assert len(entities) == 1
    assert entities[0]["recordDetails"]["name"] == "Test Co Ltd"


def test_map_opencorporates_entity_identifiers() -> None:
    bundle = _minimal_bundle(ocid="gb/00102498")
    statements = list(map_opencorporates(bundle))
    entity = next(s for s in statements if s["recordType"] == "entity")
    schemes = {i["scheme"] for i in entity["recordDetails"]["identifiers"]}
    assert "OpenCorporates" in schemes
    assert "GB-COH" in schemes


def test_map_opencorporates_entity_jurisdiction() -> None:
    bundle = _minimal_bundle(ocid="gb/00102498")
    statements = list(map_opencorporates(bundle))
    entity = next(s for s in statements if s["recordType"] == "entity")
    jur = entity["recordDetails"]["jurisdiction"]
    assert jur["code"] == "GB"
    assert "United Kingdom" in jur["name"]


def test_map_opencorporates_passes_validator_no_officers() -> None:
    bundle = _minimal_bundle()
    issues = validate_shape(map_opencorporates(bundle))
    assert issues == [], issues


def test_map_opencorporates_empty_company_returns_empty() -> None:
    bundle = {"source_id": "opencorporates", "company": {}, "officers": []}
    assert list(map_opencorporates(bundle)) == []


# ---------------------------------------------------------------------
# Officer mapping
# ---------------------------------------------------------------------


def test_map_opencorporates_director_interest_type() -> None:
    """Phase 196: the same code Companies House emits for the same role from
    the same register — see tests/test_interest_type_agreement.py."""
    bundle = _minimal_bundle(officers=[_officer("Jane Smith", "Director")])
    statements = list(map_opencorporates(bundle))
    rel = next(s for s in statements if s["recordType"] == "relationship")
    assert rel["recordDetails"]["interests"][0]["type"] == "seniorManagingOfficial"
    assert rel["recordDetails"]["interests"][0]["beneficialOwnershipOrControl"] is False


def test_map_opencorporates_secretary_interest_type() -> None:
    """Phase 197 — see tests/test_interest_type_agreement.py for why a
    secretary is not a senior managing official."""
    bundle = _minimal_bundle(officers=[_officer("Bob Jones", "Company Secretary")])
    statements = list(map_opencorporates(bundle))
    rel = next(s for s in statements if s["recordType"] == "relationship")
    assert rel["recordDetails"]["interests"][0]["type"] == "otherInfluenceOrControl"


def test_map_opencorporates_resigned_officer_skipped() -> None:
    bundle = _minimal_bundle(officers=[
        _officer("Jane Smith", "Director", end_date="2023-01-01"),
        _officer("Bob Jones", "Secretary"),
    ])
    statements = list(map_opencorporates(bundle))
    people = [s for s in statements if s["recordType"] == "person"]
    assert len(people) == 1
    assert people[0]["recordDetails"]["names"][0]["fullName"] == "Bob Jones"


def test_map_opencorporates_corporate_officer_emits_entity() -> None:
    """A corporate officer should emit an entity statement, not a person statement."""
    bundle = _minimal_bundle(officers=[
        _officer("Acme Holdings Ltd", "Director", officer_type="Company")
    ])
    statements = list(map_opencorporates(bundle))
    entities = [s for s in statements if s["recordType"] == "entity"]
    # focal company entity + corporate officer entity
    assert len(entities) == 2
    people = [s for s in statements if s["recordType"] == "person"]
    assert len(people) == 0


def test_map_opencorporates_one_person_per_officer_with_a_role_each() -> None:
    """OpenCorporates lists one officer item per role. A director who is also
    the secretary is one person with two relationships, not two people (the
    PROFELIUM LIMITED ticket, 14 Dec 2026)."""
    bundle = _minimal_bundle(officers=[
        _officer("ΝΙΚΟΛΑΟΣ ΤΑΤΑΡΑΚΗΣ", "director", officer_id="1"),
        _officer("ΝΙΚΟΛΑΟΣ  ΤΑΤΑΡΑΚΗΣ", "secretary", officer_id="2"),
        _officer("Acme Holdings Ltd", "director", officer_id="3", officer_type="Company"),
        _officer("Acme Holdings Ltd", "secretary", officer_id="4", officer_type="Company"),
    ])
    statements = list(map_opencorporates(bundle))
    people = [s for s in statements if s["recordType"] == "person"]
    entities = [s for s in statements if s["recordType"] == "entity"]
    rels = [s for s in statements if s["recordType"] == "relationship"]
    assert len(people) == 1
    assert len(entities) == 2  # the company and its corporate officer
    assert len(rels) == 4
    person_id = people[0]["recordId"]
    person_rels = [
        r for r in rels
        if r["recordDetails"]["interestedParty"] == person_id
    ]
    assert {r["recordDetails"]["interests"][0]["type"] for r in person_rels} == {
        "seniorManagingOfficial",
        "otherInfluenceOrControl",
    }
    assert len({r["statementId"] for r in rels}) == 4
    assert validate_shape(statements) == []


def test_map_opencorporates_same_name_different_birth_month_stays_two() -> None:
    """A birth month that differs says two people; they are never joined."""
    a = _officer("Jane Smith", "director", officer_id="1")
    a["officer"]["date_of_birth"] = "1970-01"
    b = _officer("Jane Smith", "secretary", officer_id="2")
    b["officer"]["date_of_birth"] = "1985-06"
    statements = list(map_opencorporates(_minimal_bundle(officers=[a, b])))
    assert len([s for s in statements if s["recordType"] == "person"]) == 2


def test_map_opencorporates_passes_validator_with_officers() -> None:
    bundle = _minimal_bundle(officers=[
        _officer("Jane Smith", "Director"),
        _officer("Bob Jones", "Company Secretary", officer_id="456"),
    ])
    issues = validate_shape(map_opencorporates(bundle))
    assert issues == [], issues


# ---------------------------------------------------------------------
# Network relationship parsing — _oc_parse_network_relationships
# ---------------------------------------------------------------------


def _network_style_a(rel_type: str = "subsidiary") -> dict:
    """Style A: network["relationships"] → list of {"relationship": {...}}"""
    return {
        "relationships": [
            {
                "relationship": {
                    "relationship_type": rel_type,
                    "source": {
                        "company": {
                            "name": "Parent Corp",
                            "jurisdiction_code": "gb",
                            "company_number": "99999999",
                        }
                    },
                    "target": {
                        "company": {
                            "name": "Test Co Ltd",
                            "jurisdiction_code": "gb",
                            "company_number": "00102498",
                        }
                    },
                    "percentage_min_share_ownership": 75.0,
                    "percentage_max_share_ownership": 100.0,
                    "start_date": "2015-06-01",
                    "end_date": None,
                }
            }
        ]
    }


def _network_style_b(rel_type: str = "control_statement") -> dict:
    """Style B: network["network"] → flat list (no 'relationship' wrapper)."""
    return {
        "network": [
            {
                "relationship_type": rel_type,
                "source": {
                    "name": "Parent Corp",
                    "jurisdiction_code": "us",
                    "company_number": "12345",
                },
                "target": {
                    "name": "Sub Inc",
                    "jurisdiction_code": "us",
                    "company_number": "67890",
                },
                "start_date": "2018-01-01",
                "end_date": None,
            }
        ]
    }


def test_parse_network_style_a_subsidiary() -> None:
    parsed = _oc_parse_network_relationships(_network_style_a(), "gb/00102498")
    assert len(parsed) == 1
    rel = parsed[0]
    assert rel["relationship_type"] == "subsidiary"
    assert rel["source"]["company_number"] == "99999999"
    assert rel["target"]["company_number"] == "00102498"
    assert rel["percentage_min_share_ownership"] == 75.0
    assert rel["percentage_max_share_ownership"] == 100.0
    assert rel["start_date"] == "2015-06-01"


def test_parse_network_style_b_flat() -> None:
    parsed = _oc_parse_network_relationships(_network_style_b(), "us/67890")
    assert len(parsed) == 1
    assert parsed[0]["relationship_type"] == "control_statement"
    assert parsed[0]["source"]["company_number"] == "12345"


def test_parse_network_keeps_historical_relationships_with_their_end() -> None:
    """Phase 317: an ended network relationship is ended ownership — kept
    with its end date (so the factory closes it), never dropped."""
    network = {
        "relationships": [
            {
                "relationship": {
                    "relationship_type": "subsidiary",
                    "source": {"company_number": "AAA", "jurisdiction_code": "gb", "name": "A"},
                    "target": {"company_number": "BBB", "jurisdiction_code": "gb", "name": "B"},
                    "end_date": "2020-01-01",
                }
            },
            {
                "relationship": {
                    "relationship_type": "subsidiary",
                    "source": {"company_number": "CCC", "jurisdiction_code": "gb", "name": "C"},
                    "target": {"company_number": "BBB", "jurisdiction_code": "gb", "name": "B"},
                    "end_date": None,
                }
            },
        ]
    }
    parsed = _oc_parse_network_relationships(network, "gb/BBB")
    assert [p["source"]["company_number"] for p in parsed] == ["AAA", "CCC"]
    assert parsed[0]["end_date"] == "2020-01-01"
    assert parsed[1]["end_date"] is None


def test_parse_network_empty_returns_empty() -> None:
    assert _oc_parse_network_relationships({}, "gb/00102498") == []
    assert _oc_parse_network_relationships({"relationships": []}, "gb/00102498") == []


# ---------------------------------------------------------------------
# Network relationships → BODS statements
# ---------------------------------------------------------------------


def test_map_opencorporates_network_subsidiary_emits_relationship() -> None:
    bundle = _minimal_bundle(network=_network_style_a("subsidiary"))
    statements = list(map_opencorporates(bundle))
    rels = [s for s in statements if s["recordType"] == "relationship"]
    assert len(rels) == 1
    interests = rels[0]["recordDetails"]["interests"]
    assert interests[0]["type"] == "shareholding"
    # OpenCorporates network relationships are registered holdings between
    # companies, not beneficial ownership declarations. A percentage makes the
    # holding more precise, not more beneficial — so the flag is omitted, which
    # BODS reads as "not stated".
    assert "beneficialOwnershipOrControl" not in interests[0]
    assert interests[0]["share"] == {"minimum": 75.0, "maximum": 100.0}


def test_map_opencorporates_network_emits_two_entities_for_related_companies() -> None:
    """Parent entity + focal entity = 2 entities; no duplicate for focal company."""
    bundle = _minimal_bundle(network=_network_style_a("subsidiary"))
    statements = list(map_opencorporates(bundle))
    entities = [s for s in statements if s["recordType"] == "entity"]
    # focal (Test Co Ltd) + Parent Corp
    assert len(entities) == 2
    names = {e["recordDetails"]["name"] for e in entities}
    assert "Parent Corp" in names
    assert "Test Co Ltd" in names


def test_map_opencorporates_network_control_statement_no_percentages() -> None:
    """control_statement with no percentage data falls back to otherInfluenceOrControl."""
    network = {
        "relationships": [
            {
                "relationship": {
                    "relationship_type": "control_statement",
                    "source": {"company_number": "CTRL01", "jurisdiction_code": "gb", "name": "Controller"},
                    "target": {"company_number": "00102498", "jurisdiction_code": "gb", "name": "Test Co Ltd"},
                    "end_date": None,
                }
            }
        ]
    }
    bundle = _minimal_bundle(network=network)
    statements = list(map_opencorporates(bundle))
    rel = next(s for s in statements if s["recordType"] == "relationship")
    assert rel["recordDetails"]["interests"][0]["type"] == "otherInfluenceOrControl"


def test_map_opencorporates_network_no_duplicate_focal_entity() -> None:
    """If the focal company appears as target in the network, it must not be emitted twice."""
    bundle = _minimal_bundle(network=_network_style_a("subsidiary"))
    statements = list(map_opencorporates(bundle))
    focal_sids = [
        s["statementId"] for s in statements
        if s["recordType"] == "entity"
        and s["recordDetails"]["name"] == "Test Co Ltd"
    ]
    assert len(focal_sids) == 1, f"Focal entity emitted {len(focal_sids)} times"


def test_map_opencorporates_network_passes_validator() -> None:
    bundle = _minimal_bundle(network=_network_style_a("subsidiary"))
    issues = validate_shape(map_opencorporates(bundle))
    assert issues == [], issues


def test_map_opencorporates_network_with_officers_passes_validator() -> None:
    """Officers + network together must produce valid BODS output."""
    bundle = _minimal_bundle(
        officers=[_officer("Jane Smith", "Director")],
        network=_network_style_a("subsidiary"),
    )
    issues = validate_shape(map_opencorporates(bundle))
    assert issues == [], issues


def test_map_opencorporates_network_none_skipped_gracefully() -> None:
    """When network is None (Supplement not available) no crash, just officers."""
    bundle = _minimal_bundle(
        officers=[_officer("Jane Smith", "Director")],
        network=None,
    )
    statements = list(map_opencorporates(bundle))
    types = [s["recordType"] for s in statements]
    assert "entity" in types
    assert "person" in types
    assert "relationship" in types
