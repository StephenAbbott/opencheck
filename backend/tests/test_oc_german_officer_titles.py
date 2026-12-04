"""German, Austrian and Danish officer titles from OpenCorporates.

The German officer titles ticket (3 Dec 2026). On the Azerbaijani Laundromat
release, Deutsche Bank's OpenCorporates officers — Prokuristen and Vorstand
members — reached no row of ``_OC_POSITION_TO_INTEREST_TYPE`` and no regex
fallback, so they were published as ``otherInfluenceOrControl``: drawn as
control, counted by the network measures as parties above the bank.

Each title takes the code OpenCheck's own register mappers already give the
same role, and a title with no clear code keeps the officer-marked default
rather than an approximation (Stephen's code-list rule).
"""

from __future__ import annotations

import copy

import pytest

from opencheck.bods.mappers.wikidata import (
    _oc_match_position,
    map_opencorporates,
    retype_oc_officer_interests,
)
from opencheck.bods.officer_roles import OFFICER_POSITION_KEY
from opencheck.bods.statements import stale_statement_id
from opencheck.sources.firmenbuch import _AT_ROLE_MAP


@pytest.mark.parametrize(
    "position,expected",
    [
        # German / Austrian
        ("prokurist", "seniorManagingOfficial"),
        ("Prokuristin", "seniorManagingOfficial"),
        ("Gesamtprokurist", "seniorManagingOfficial"),
        ("vorstand", "boardMember"),
        ("Vorstandsmitglied", "boardMember"),
        ("Vorstandsvorsitzender", "boardMember"),
        ("Aufsichtsratsvorsitzender", "boardChair"),
        ("Geschäftsführer", "seniorManagingOfficial"),
        ("geschäftsführerin", "seniorManagingOfficial"),
        ("abwickler", "seniorManagingOfficial"),
        ("persönlich haftender Gesellschafter", "seniorManagingOfficial"),
        ("Kommanditist", "rightsToProfitOrIncome"),
        # Danish, as OpenCorporates spells them on the same release
        ("direktØr", "seniorManagingOfficial"),
        ("adm. dir.", "seniorManagingOfficial"),
        ("bestyrelsesmedlem", "boardMember"),
        ("formand", "boardChair"),
        ("nÆstformand", "boardMember"),
        # The fold must not cost the Swedish fallback its match
        ("Directör", "seniorManagingOfficial"),
    ],
)
def test_the_title_takes_its_code(position: str, expected: str) -> None:
    assert _oc_match_position(position) == expected


@pytest.mark.parametrize(
    "position",
    ["Handlungsbevollmächtigter", "suppleant", "bæredygtighedsrevision"],
)
def test_a_title_with_no_clear_code_is_left_to_the_default(position: str) -> None:
    """Never approximated: it stays ``otherInfluenceOrControl``, which the
    mapper marks as an officer appointment."""
    assert _oc_match_position(position) == "otherInfluenceOrControl"


def test_the_codes_agree_with_the_austrian_register() -> None:
    """One role, one code, whichever source names it."""
    assert _AT_ROLE_MAP["PK"][0] == _oc_match_position("Prokurist")
    assert _AT_ROLE_MAP["VW"][0] == _oc_match_position("Vorstandsmitglied")
    assert _AT_ROLE_MAP["VWV"][0] == _oc_match_position("Vorstandsvorsitzender")


def _bundle(*officers: tuple[str, str]) -> dict:
    # A GB number: the subject's own identifier is not what is under test,
    # and OpenCorporates' German scheme has no identifier kind yet.
    ocid = "gb/00102498"
    return {
        "source_id": "opencorporates",
        "hit_id": ocid,
        "ocid": ocid,
        "company": {
            "name": "DEUTSCHE BANK AKTIENGESELLSCHAFT",
            "company_number": "00102498",
            "jurisdiction_code": "gb",
            "opencorporates_url": f"https://opencorporates.com/companies/{ocid}",
        },
        "officers": [
            {"officer": {"id": str(i), "name": name, "position": position}}
            for i, (name, position) in enumerate(officers, 1)
        ],
        "network": None,
    }


def _interests(statements: list[dict]) -> dict[str, dict]:
    names = {
        s["recordId"]: s["recordDetails"]["names"][0]["fullName"]
        for s in statements
        if s["recordType"] == "person"
    }
    out = {}
    for s in statements:
        if s["recordType"] != "relationship":
            continue
        ip = s["recordDetails"]["interestedParty"]
        out[names.get(ip, ip)] = s["recordDetails"]["interests"][0]
    return out


def test_the_live_mapper_no_longer_types_a_prokurist_as_control() -> None:
    statements = list(
        map_opencorporates(
            _bundle(("ANNA BEISPIEL", "prokurist"), ("JAN MUSTER", "vorstand"),
                    ("KAI ANDERS", "Handlungsbevollmächtigter"))
        )
    )
    interests = _interests(statements)
    assert interests["ANNA BEISPIEL"]["type"] == "seniorManagingOfficial"
    assert interests["JAN MUSTER"]["type"] == "boardMember"
    other = interests["KAI ANDERS"]
    assert other["type"] == "otherInfluenceOrControl"
    assert other[OFFICER_POSITION_KEY] == "Handlungsbevollmächtigter"


def _as_published_on_6_oct(statements: list[dict]) -> list[dict]:
    """The shape the Laundromat raws carry: every officer interest left at
    ``otherInfluenceOrControl`` with its position in ``details`` and no
    marker (both before the table change and before the 15 Oct marking)."""
    old = copy.deepcopy(statements)
    for s in old:
        if s["recordType"] != "relationship":
            continue
        for interest in s["recordDetails"]["interests"]:
            interest.pop(OFFICER_POSITION_KEY, None)
    return old


def test_retyping_a_published_bundle_matches_the_live_mapper() -> None:
    live = list(
        map_opencorporates(
            _bundle(("ANNA BEISPIEL", "prokurist"), ("KAI ANDERS", "Handlungsbevollmächtigter"))
        )
    )
    old = _as_published_on_6_oct(live)
    # Put the Prokurist back the way the old table typed it.
    for s in old:
        if s["recordType"] != "relationship":
            continue
        interest = s["recordDetails"]["interests"][0]
        if interest["type"] == "seniorManagingOfficial":
            interest["type"] = "otherInfluenceOrControl"
            interest["details"] = "Officer position: prokurist"
    record_ids = [s["recordId"] for s in old]

    changed = retype_oc_officer_interests(old)

    assert changed == 2
    assert _interests(old) == _interests(live)
    assert [s["recordId"] for s in old] == record_ids
    assert not any(stale_statement_id(s) for s in old)
    # A second pass finds nothing to do.
    assert retype_oc_officer_interests(old) == 0


def test_retyping_leaves_other_sources_alone() -> None:
    other = {
        "statementId": "x",
        "recordId": "opencheck-abc",
        "recordType": "relationship",
        "source": {"opencheckSourceId": "companies_house"},
        "recordDetails": {
            "interests": [
                {"type": "otherInfluenceOrControl", "details": "Officer position: prokurist"}
            ]
        },
    }
    before = copy.deepcopy(other)
    assert retype_oc_officer_interests([other]) == 0
    assert other == before
