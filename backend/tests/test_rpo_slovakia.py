"""The Slovak Register of Legal Persons (RPO): reading a record, the API path
and the BODS mapper. The index is in ``test_rpo_slovakia_index.py``."""

from __future__ import annotations

from typing import Any

import httpx
import pytest
import respx

from opencheck.bods.mapper import map_rpo_slovakia
from opencheck.config import get_settings
from opencheck.sources import rpo_slovakia as rpo
from opencheck.sources.base import SearchKind
from opencheck.sources.rpo_slovakia import (
    RpoSlovakiaAdapter,
    best_record,
    extract_address,
    extract_ico,
    normalise_ico,
    record_from_item,
)

def _entry(value: str, start: str, end: str | None = None) -> dict[str, Any]:
    return {"value": value, "validFrom": start, **({"validTo": end} if end else {})}


_SK = {"value": "Slovenská republika", "code": "703", "codelistCode": "CL000086"}
_OR = {"value": "Obchodný register", "code": "1", "codelistCode": "CL010112"}

# Records below are copied from the register (30 Dec 2026), shortened. An
# identifier carries no type and an address entry is flat: fixtures invented in
# another shape hid that no search returned a company.
SLOVNAFT: dict[str, Any] = {
    "id": 1003617,
    "identifiers": [_entry("31322832", "1992-04-29")],
    "fullNames": [
        _entry("SLOVNAFT a.s.", "1992-04-29", "1998-11-29"),
        _entry("SLOVNAFT , a.s.", "1998-11-30", "2008-05-29"),
        _entry("SLOVNAFT, a.s.", "2008-05-30"),
    ],
    "addresses": [
        {
            "validFrom": "2006-06-16", "street": "Vlčie hrdlo", "regNumber": 0,
            "buildingNumber": "1", "postalCodes": ["82412"],
            "municipality": {"value": "Bratislava"}, "country": _SK,
        },
        {
            "validFrom": "1992-04-29", "validTo": "2006-06-15", "street": "Vlčie hrdlo",
            "regNumber": 0, "postalCodes": ["82412"],
            "municipality": {"value": "Bratislava"}, "country": _SK,
        },
    ],
    "establishment": "1992-05-01",
    "sourceRegister": {
        "value": _OR,
        "registrationOffices": [_entry("Mestský súd Bratislava III", "1992-04-29")],
        "registrationNumbers": [_entry("Sa/426/B", "1992-04-29")],
    },
}

IMAFEX: dict[str, Any] = {
    "id": 642838,
    "identifiers": [_entry("36396567", "2001-01-29")],
    "fullNames": [_entry("IMAFEX, spol. s r.o.", "2001-01-29", "2023-02-08")],
    "addresses": [],
    "establishment": "2001-01-29",
    "termination": "2023-02-09",
    "sourceRegister": {"value": _OR, "registrationNumbers": [_entry("Sro/12684/L", "2001-01-29")]},
}

#: Three records under one IČO, in the order the API returns them.
VUB: list[dict[str, Any]] = [
    {
        "id": 590949, "identifiers": [_entry("31320155", "1992-08-21")],
        "fullNames": [
            _entry("Všeobecná úverová banka a.s. Bratislava, pobočka Modrý Kameň", "1992-08-21", "1996-10-20"),
            _entry("Všeobecná úverová banka a.s. pobočka Veľký Krtíš", "1996-10-21", "2003-08-19"),
        ],
        "establishment": "1992-08-21", "termination": "2003-08-20",
        "sourceRegister": {"value": _OR, "registrationNumbers": [_entry("Sa/133/S", "1992-08-21")]},
    },
    {
        "id": 777733, "identifiers": [_entry("31320155", "1992-08-12")],
        "fullNames": [_entry("Všeobecná úverová banka a.s. Bratislava, pobočka Bardejov", "1992-08-12", "1999-07-06")],
        "establishment": "1992-08-12", "termination": "1999-07-07",
        "sourceRegister": {"value": _OR, "registrationNumbers": [_entry("Sa/121/P", "1992-08-12")]},
    },
    {
        "id": 1039155, "identifiers": [_entry("31320155", "1992-03-25")],
        "fullNames": [_entry("Všeobecná úverová banka, a.s.; skrátený názov: VÚB, a.s.", "1992-03-25")],
        "establishment": "1992-04-01",
        "sourceRegister": {"value": _OR, "registrationNumbers": [_entry("Sa/341/B", "1992-03-25")]},
    },
]

NO_ICO: dict[str, Any] = {
    "id": 5, "identifiers": [_entry("Neuvedené", "2010-01-01")],
    "fullNames": [_entry("Bez čísla", "2010-01-01")], "establishment": "2010-01-01",
}

#: Dated in the future: no name and no number yet.
FUTURE: dict[str, Any] = {
    "id": 20891417, "establishment": "2027-01-01",
    "sourceRegister": {"value": _OR}, "containsInconsistency": False,
}


@pytest.fixture
def live(monkeypatch, tmp_path):
    """Live mode, an empty cache and no index."""
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    get_settings.cache_clear()
    rpo.reset_connection()
    yield tmp_path
    rpo.reset_connection()
    get_settings.cache_clear()


def _api(*items: dict[str, Any]) -> httpx.Response:
    return httpx.Response(200, json={"results": list(items), "license": "CC BY 4.0"})


@pytest.mark.parametrize("raw", ["603481", "00603481", " 00603481 ", 603481])
def test_an_ico_has_eight_digits(raw):
    assert normalise_ico(raw) == "00603481"


def test_the_ico_is_read_without_a_type():
    assert extract_ico(SLOVNAFT["identifiers"]) == "31322832"
    assert extract_ico(NO_ICO["identifiers"]) is None
    assert extract_ico([]) is None


def test_the_current_ico_wins_over_an_earlier_one():
    assert extract_ico([
        _entry("11111111", "2000-01-01", "2010-01-01"), _entry("22222222", "2010-01-02"),
    ]) == "22222222"


def test_a_record_has_its_current_name_address_and_former_names():
    record = record_from_item(SLOVNAFT)
    assert record is not None
    assert record["name"] == "SLOVNAFT, a.s."
    assert record["former_names"] == ["SLOVNAFT a.s.", "SLOVNAFT , a.s."]
    assert (record["address"], record["address_country"]) == (
        "Vlčie hrdlo 1, 82412 Bratislava", "SK",
    )
    assert record["registration_number"] == "Sa/426/B"


def test_a_dissolved_company_keeps_the_last_name_it_had():
    record = record_from_item(IMAFEX)
    assert record is not None
    assert record["name"] == "IMAFEX, spol. s r.o."
    assert record["former_names"] == []


@pytest.mark.parametrize("item", [NO_ICO, FUTURE])
def test_a_record_with_no_number_is_not_read(item):
    assert record_from_item(item) is None


@pytest.mark.parametrize(("entry", "expected"), [
    ({"street": "Plechotická", "regNumber": 1059, "buildingNumber": "52", "postalCodes": ["07801"],
      "municipality": {"value": "Sečovce"}, "country": _SK},
     ("Plechotická 1059/52, 07801 Sečovce", "SK")),
    # A village with no street names.
    ({"regNumber": 12, "postalCodes": ["97213"], "municipality": {"value": "Nitrica"}, "country": _SK},
     ("Nitrica 12, 97213 Nitrica", "SK")),
    ({"municipality": {"value": "Praha"}, "country": {"value": "Česká republika", "code": "203"}},
     ("Praha", "CZ")),
])
def test_an_address_line(entry, expected):
    assert extract_address([{"validFrom": "2020-01-01", **entry}]) == expected


def test_an_ico_stands_for_the_live_bank_not_its_dissolved_branch():
    records = [r for item in VUB if (r := record_from_item(item))]
    best = best_record(records)
    assert best is not None and best["id"] == 1039155
    # With no live record, the one that ended last.
    ended = best_record(records[:2])
    assert ended is not None and ended["id"] == 590949


@respx.mock
async def test_a_name_search_returns_the_companies_the_api_names(live):
    respx.get(url__startswith="https://api.statistics.sk/rpo/v1/search").mock(
        return_value=_api(IMAFEX, NO_ICO, SLOVNAFT)
    )
    hits = await RpoSlovakiaAdapter().search("Slovnaft", SearchKind.ENTITY)
    assert [(h.name, h.identifiers) for h in hits] == [
        ("SLOVNAFT, a.s.", {"sk_ico": "31322832"}),
        ("IMAFEX, spol. s r.o.", {"sk_ico": "36396567"}),
    ]
    assert hits[0].summary == "IČO 31322832 · Vlčie hrdlo 1, 82412 Bratislava · active"
    assert hits[1].summary == "IČO 36396567 · dissolved"


async def test_a_person_search_asks_nothing(live):
    assert await RpoSlovakiaAdapter().search("Alice Example", SearchKind.PERSON) == []


@respx.mock
async def test_a_lookup_reads_the_live_record_of_a_shared_number(live):
    respx.get(url__startswith="https://api.statistics.sk/rpo/v1/search").mock(return_value=_api(*VUB))
    bundle = await RpoSlovakiaAdapter().fetch("31320155")
    assert bundle["name"].startswith("Všeobecná úverová banka, a.s.;")
    assert (bundle["status"], bundle["termination"]) == ("active", None)
    assert bundle["registration_numbers"] == ["Sa/341/B"]


async def test_a_lookup_is_a_stub_when_live_is_off(monkeypatch, live):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    get_settings.cache_clear()
    assert (await RpoSlovakiaAdapter().fetch("31320155"))["is_stub"] is True


# ---------------------------------------------------------------------------
# BODS mapper
# ---------------------------------------------------------------------------


def _statement(item: dict[str, Any]) -> dict[str, Any]:
    record = record_from_item(item)
    assert record is not None
    statements = list(map_rpo_slovakia(RpoSlovakiaAdapter()._build_bundle(record)))
    assert len(statements) == 1
    return statements[0]["recordDetails"]


def test_the_statement_carries_the_registered_address_and_both_numbers():
    details = _statement(SLOVNAFT)
    assert details["name"] == "SLOVNAFT, a.s."
    assert details["foundingDate"] == "1992-05-01"
    assert details["addresses"] == [{
        "type": "registered", "address": "Vlčie hrdlo 1, 82412 Bratislava",
        "country": {"name": "Slovakia", "code": "SK"},
    }]
    assert {i["scheme"]: i["id"] for i in details["identifiers"]} == {
        "SK-ICO": "31322832", "SK-OR": "Sa/426/B",
    }


def test_a_dissolved_company_has_its_dissolution_date():
    assert _statement(IMAFEX)["dissolutionDate"] == "2023-02-09"


def test_another_registers_number_is_not_a_business_register_number():
    association = {**SLOVNAFT, "sourceRegister": {
        **SLOVNAFT["sourceRegister"], "value": {"value": "Register občianskych združení"},
    }}
    assert [i["scheme"] for i in _statement(association)["identifiers"]] == ["SK-ICO"]


@pytest.mark.parametrize("bundle", [{}, {"is_stub": True}])
def test_a_stub_maps_to_nothing(bundle):
    assert list(map_rpo_slovakia(bundle)) == []
