"""A company named as an officer is an entity, not a person (the
companies-as-people ticket, 23 Dec 2026).

The five names are the ticket's, each read on production on 23 Dec 2026.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from opencheck.bods import map_gcis_taiwan, map_opencorporates
from opencheck.bods.company_names import (
    AMBIGUOUS_ENDINGS,
    CERTAIN_ENDINGS,
    names_a_company,
)
from opencheck.bods.mappers.wikidata import _oc_position
from opencheck.findings import finding_gcis_taiwan


@pytest.mark.parametrize(
    "name",
    [
        # The ticket's five, and Ørsted's auditor.
        "漁仁企業股份有限公司",
        "准迅股份有限公司",
        "極簡投資有限公司",
        "FIDUCITRUST SECRETARIES LIMITED",
        "CORPORATION SERVICE COMPANY",
        "PRICEWATERHOUSECOOPERS STATSAUTORISERET REVISIONSPARTNERSELSKAB",
        "Acme Ltd.",
        "Acme, Inc.",
        "Acme Co., Ltd.",
        "Acme L.L.C.",
        "Acme Limited (UK)",
        "Ernst & Young LLP",
        "Smith & Co",
        "The Northern Trust Company",
        "Muster Verwaltungs GmbH & Co. KG",
        "Vistra Management S.A.",
        "Intertrust Management B.V.",
        "Acme S.à r.l.",
        "Acme Sp. z o.o.",
        "Nordea Bank Oyj",
        "Ørsted Services A/S",
        "ООО Ромашка ООО",
        "株式会社日立製作所",
        "㈜한화",
    ],
)
def test_a_name_ending_in_a_legal_form_is_a_company(name: str) -> None:
    assert names_a_company(name)


@pytest.mark.parametrize(
    "name",
    [
        # Surnames, given names and initials that look like an ending.
        "Arcadi Company",
        "Michael Co",
        "CO, Maria",
        "Maria Sá",
        "MARIA SA",
        "Ali AS",
        "Kim Se",
        "Li Ag",
        "Anna Doo",
        "Fritz Aps",
        "Arthur Sarl",
        "Isabella Sia",
        "Jean Corp",
        "John Trust",
        "Jansen, B.V.",
        "JANSEN B.V.",
        "Smith S.A.",
        "Jens Bank",
        "Robert Service",
        "Mary Banks",
        "Peter Holding",
        # A person beside a company, and a care-of address: unclear, so left.
        "JONATHAN MAIO, WHITE ASH INDUSTRIES LLC",
        "C/O BROWN HARRIS STEVENS RESIDENTIAL MANAGEMENT LLC",
        "John Smith for and on behalf of Acme Limited",
        # No legal form, or nothing but one.
        "王崇旭",
        "Government of Norway",
        "Limited",
        "公司",
        "",
        None,
    ],
)
def test_an_unclear_name_is_left_as_it_is(name: str | None) -> None:
    assert not names_a_company(name)


def test_the_two_lists_do_not_overlap_and_come_from_gleifs() -> None:
    assert not CERTAIN_ENDINGS & AMBIGUOUS_ENDINGS
    path = Path(__file__).parents[1] / "opencheck/data/elf_forms.json"
    listed: set[str] = set()
    for form in json.loads(path.read_text(encoding="utf-8"))["forms"]:
        for text in [n["local"] for n in form["names"]] + [str(a) for a in form["abbreviations"]]:
            listed |= {w.strip("(),'\"[]{}:").replace(".", "") for w in text.casefold().split()}
    # Spellings registers use that GLEIF's list does not carry.
    extra = {"scrl", "ggmbh", "λτδ", "λιμιτεδ", "aktiebolaget"}
    assert CERTAIN_ENDINGS - listed <= extra


# --- Taiwan ---------------------------------------------------------------

_TW_ROWS = [
    {"Person_Position_Name": "董事長", "Person_Name": "王崇旭", "Juristic_Person_Name": "", "Person_Shareholding": 2268000},
    {"Person_Position_Name": "董事", "Person_Name": "漁仁企業股份有限公司", "Juristic_Person_Name": "", "Person_Shareholding": 400000},
    {"Person_Position_Name": "董事", "Person_Name": "准迅股份有限公司", "Juristic_Person_Name": "", "Person_Shareholding": 221186},
    {"Person_Position_Name": "董事", "Person_Name": "極簡投資有限公司", "Juristic_Person_Name": "", "Person_Shareholding": 60000},
]


def _tw_bundle(rows: list[dict[str, Any]]) -> dict[str, Any]:
    fixture = Path(__file__).parent / "fixtures/gcis_taiwan/visionbay_juristic.json"
    raw = json.loads(fixture.read_text(encoding="utf-8"))
    return {
        "source_id": "gcis_taiwan",
        "company": json.loads(raw["basic"])[0],
        "directors": rows,
    }


def _named(statements: list[dict[str, Any]], name: str) -> dict[str, Any]:
    [found] = [
        s for s in statements
        if name in (
            s["recordDetails"].get("name"),
            *(n.get("fullName") for n in s["recordDetails"].get("names") or []),
        )
    ]
    return found


def test_a_taiwanese_company_in_its_own_name_holds_its_seat_as_an_entity() -> None:
    bundle = _tw_bundle(_TW_ROWS)
    statements = list(map_gcis_taiwan(bundle))
    people = [s for s in statements if s["recordType"] == "person"]
    assert [p["recordDetails"]["names"][0]["fullName"] for p in people] == ["王崇旭"]
    for row in _TW_ROWS[1:]:
        party = _named(statements, row["Person_Name"])
        assert party["recordType"] == "entity"
        assert any(a["statementPointerTarget"] == "/recordType" for a in party["annotations"])
        [rel] = [
            s for s in statements
            if s["recordType"] == "relationship"
            and s["recordDetails"]["interestedParty"] == party["recordId"]
        ]
        seat, holding = rel["recordDetails"]["interests"]
        assert (seat["type"], seat["details"]) == ("boardMember", "Director (董事)")
        assert holding["type"] == "shareholding"
    bundle["company"] = {**bundle["company"], "Company_Setup_Date": ""}  # room for the clause
    assert "3 legal persons on the board" in (finding_gcis_taiwan(bundle) or "")


# --- OpenCorporates --------------------------------------------------------


def _oc(*officers: dict[str, Any]) -> list[dict[str, Any]]:
    return list(map_opencorporates({
        "source_id": "opencorporates",
        "ocid": "gb/00000001",
        "company": {"name": "Subject", "jurisdiction_code": "gb", "company_number": "00000001"},
        "officers": [{"officer": {"id": i, "position": "secretary", **o}} for i, o in enumerate(officers)],
    }))


@pytest.mark.parametrize("name", ["FIDUCITRUST SECRETARIES LIMITED", "CORPORATION SERVICE COMPANY"])
def test_an_opencorporates_company_officer_is_an_entity(name: str) -> None:
    statements = _oc({"name": name}, {"name": name, "position": "director"})
    party = _named(statements, name)  # one party for its two roles
    assert party["recordType"] == "entity"
    assert any(a["statementPointerTarget"] == "/recordType" for a in party["annotations"])
    rels = [s for s in statements if s["recordType"] == "relationship"]
    assert {r["recordDetails"]["interestedParty"] for r in rels} == {party["recordId"]}


@pytest.mark.parametrize(
    "officer",
    [
        {"name": "Arcadi Company"},
        {"name": "Odd Name Limited", "date_of_birth": "1970-01"},
        {"name": "Odd Name Limited", "type": "Person"},
    ],
)
def test_a_person_on_opencorporates_stays_a_person(officer: dict[str, Any]) -> None:
    assert _named(_oc(officer), officer["name"])["recordType"] == "person"


def test_opencorporates_ascii_lower_casing_is_undone() -> None:
    assert _oc_position("bÆredygtighedsrevision") == "bæredygtighedsrevision"
    for kept in ("Øverste leder", "Company Secretary", "GESCHÄFTSFÜHRER", "Geschäftsführer", ""):
        assert _oc_position(kept) == kept
