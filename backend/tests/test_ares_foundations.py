"""Czech foundations as ARES files them (30 Dec 2026).

Nadace OSF (IČO 24053538) had its founders drawn as shareholders and was
called "Legal form 117". The records below keep the shape of the live answers
for it and for Tělocvičná jednota Sokol Praha Dejvice I. (IČO 43002188), read
that day and trimmed; the people in them are invented."""

from __future__ import annotations

from typing import Any

import pytest

from opencheck.amlr_people import Links, role_holders
from opencheck.bods import map_ares
from opencheck.bods.mapper import _GLEIF_RA_TO_ORG_ID
from opencheck.disclosure import entries_from_statements
from opencheck.sources.ares import _LEGAL_FORMS, AresAdapter
from opencheck.sources.gleif import _CZ_RA_CODES

ICO = "24053538"


def _person(name: str, born: str | None, **more: Any) -> dict[str, Any]:
    given, family = name.split()
    fo = {"jmeno": given, "prijmeni": family, "statniObcanstvi": "CZ"}
    if born:
        fo["datumNarozeni"] = born
    return {"fyzickaOsoba": fo, **more}


def _founder(name: str, born: str | None, since: str, struck: str | None = None) -> dict[str, Any]:
    row: dict[str, Any] = {
        "datumZapisu": since,
        "osoba": _person(name, born, typAngazma="ZAKLADATEL_S_VKLADEM", nazevAngazma="Zakladatel s vkladem"),
        "podil": [{"datumZapisu": since, "vklad": {"typObnos": "KORUNY", "hodnota": "100000;00"}}],
    }
    return {**row, "datumVymazu": struck} if struck else row


def _seat(name: str, born: str, role: str | None, **more: Any) -> dict[str, Any]:
    return _person(name, born, datumZapisu="2025-12-10", clenstvi={"funkce": {"nazev": role}} if role else {}, **more)


AGGREGATE = {"ico": ICO, "obchodniJmeno": "Nadace OSF", "pravniForma": "117", "datumVzniku": "2025-12-10"}
RECORD: dict[str, Any] = {
    "rejstrik": "N",
    "primarniZaznam": True,
    "stavSubjektu": "AKTIVNI",
    "spolecnici": [{
        "typOrganu": "ZAKLADATEL_SEKCE",
        "nazevOrganu": "Zakladatel",
        "spolecnik": [
            _founder("Jana Nová", "1960-01-01", "2025-12-10"),
            _founder("Petr Malý", "1961-01-01", "2025-12-10"),
            # The same founder before an address change, filed without a birth date.
            _founder("Petr Malý", None, "2024-01-01", "2025-12-10"),
            _founder("Karel Starý", "1930-01-01", "2024-01-01", "2025-06-01"),
        ],
    }],
    "statutarniOrgany": [{
        "typOrganu": "STATUTARNI_ORGAN",
        "nazevOrganu": "Správní rada",
        "clenoveOrganu": [
            _seat("Jana Nová", "1960-01-01", "Předseda správní rady"),
            _seat("Ivan Černý", "1970-01-01", "člen"),
        ],
    }],
    "ostatniOrgany": [
        {
            "typOrganu": "DOZORCI_RADA",
            "nazevOrganu": "Dozorčí rada",
            "clenoveOrganu": [
                _seat("Eva Bílá", "1971-01-01", "předseda"),
                _seat("Hana Tichá", "1972-01-01", None),
                _seat("Olga Dávná", "1973-01-01", "člen dozorčí rady", datumVymazu="2025-12-20"),
            ],
        },
        {
            "typOrganu": "REVIZOR_SEKCE",
            "nazevOrganu": "Revizor",
            "clenoveOrganu": [_seat("Adam Revizní", "1974-01-01", None)],
        },
    ],
}


def _bundle(*records: dict[str, Any], **aggregate: Any) -> dict[str, Any]:
    return AresAdapter()._build_bundle(ICO, {**AGGREGATE, **aggregate}, {"zaznamy": list(records)})


@pytest.fixture(name="bods")
def _bods() -> list[dict[str, Any]]:
    return list(map_ares(_bundle(RECORD)))


def _interests(bods: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [i for s in bods if s["recordType"] == "relationship" for i in s["recordDetails"]["interests"]]


def test_founders_are_never_shareholders(bods) -> None:
    bundle = _bundle(RECORD)
    assert bundle["owners"] == bundle["former_owners"] == []
    assert "shareholding" not in {i["type"] for i in _interests(bods)}
    founders = [i for i in _interests(bods) if i["type"] == "otherInfluenceOrControl"]
    assert {i["opencheckOfficerPosition"] for i in founders} == {"Founder (zakladatel s vkladem)"}
    assert len(founders) == 3


def test_a_founder_entered_again_is_one_founder_from_the_first_entry() -> None:
    rows = {f["name"]: f for f in _bundle(RECORD)["founders"]}
    assert rows["Petr Malý"]["start_date"] == "2024-01-01"
    assert "end_date" not in rows["Petr Malý"]
    assert rows["Karel Starý"]["end_date"] == "2025-06-01"


def test_a_founder_is_not_declared_as_a_shareholder(bods) -> None:
    entries = entries_from_statements("ares", bods, "2026-12-30")
    assert "declared" not in {e["value"] for e in entries}


def test_the_foundation_is_said_to_be_one(bods) -> None:
    assert bods[0]["recordDetails"]["entityType"] == {
        "type": "registeredEntity", "details": "Nadace — foundation",
    }


def test_the_aml_regulation_section_lists_founders_and_both_boards(bods) -> None:
    held = role_holders(Links(bods, {}, "2026-12-30"), [bods[0]["statementId"]], "foundation")
    roles = {p["name"]: [r["role"] for r in p["roles"]] for p in held["people"]}
    assert roles == {
        "Jana Nová": ["founder", "management_board"],
        "Petr Malý": ["founder"],
        "Karel Starý": ["founder"],
        "Ivan Černý": ["management_board"],
        "Eva Bílá": ["supervisory_board"],
        "Hana Tichá": ["supervisory_board"],
    }
    assert held["roles_not_given"] == ["the beneficiaries"]


def test_the_record_in_force_is_read_not_the_closed_one_before_it() -> None:
    closed = {"rejstrik": "SR", "primarniZaznam": False, "stavSubjektu": "HISTORICKY"}
    bundle = _bundle(closed, RECORD)
    assert bundle["entity"]["status"] == "active"
    assert len(bundle["directors"]) == 2


def test_company_partners_are_still_shareholders() -> None:
    partner = {
        "datumZapisu": "2020-01-01",
        "osoba": _person("Jana Nová", "1960-01-01", typAngazma="SPOLECNIK_OSOBA"),
        "podil": [{"velikostPodilu": {"typObnos": "PROCENTA", "hodnota": "60;00"}}],
    }
    group = {"typOrganu": "SPOLECNIK", "nazevOrganu": "Společníci", "spolecnik": [partner]}
    bods = list(map_ares(_bundle({"spolecnici": [group]}, pravniForma="112")))
    (interest,) = _interests(bods)
    assert interest["type"] == "shareholding" and interest["share"] == {"exact": 60.0}


@pytest.mark.parametrize(("code", "said"), [
    ("117", "Nadace"), ("118", "Nadační fond"), ("161", "Ústav"), ("205", "Družstvo"),
    ("301", "Státní podnik"), ("706", "Spolek"), ("711", "Politická strana"), ("801", "Obec"),
])
def test_legal_forms_follow_ares_own_code_list(code: str, said: str) -> None:
    assert _LEGAL_FORMS[code].startswith(said)


def test_a_cooperative_is_no_state_body() -> None:
    assert list(map_ares(_bundle(pravniForma="205")))[0]["recordDetails"]["entityType"]["type"] == "registeredEntity"
    assert list(map_ares(_bundle(pravniForma="301")))[0]["recordDetails"]["entityType"]["type"] == "stateBody"


@pytest.mark.parametrize("ra_code", ["RA000163", "RA000164", "RA000165", "RA000166", "RA000167"])
def test_every_czech_public_register_reaches_ares(ra_code: str) -> None:
    (deriver,) = AresAdapter.lookup_derivers
    assert ra_code in deriver.ra_codes and deriver.normalise(ICO) == ICO
    assert ra_code in _CZ_RA_CODES
    assert _GLEIF_RA_TO_ORG_ID[ra_code][0] == "CZ-ICO"
