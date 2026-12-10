"""Mongolia's state register: the adapter, the mapper and the hit builder.

``fixtures/burtgel_mongolia/entity_2072572.json`` is the register's real
answer for Mobicom Corporation (register number 2072572), read on 10 Dec 2026
from ``opendata.burtgel.gov.mn/api/v1/entity``, with every person's name
replaced by a test name and the company's branches, activities and holdings
emptied. ``person.json`` is the shape of ``/api/v1/person``; ``search_*`` the
shape of ``/api/v1/entities``.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest
import respx

from opencheck import degradation, provenance
from opencheck.bods import map_burtgel_mongolia
from opencheck.bods.mapper import gleif_registration_scheme, mn_nationality
from opencheck.config import get_settings
from opencheck.sources import REGISTRY, SearchKind
from opencheck.sources.burtgel_mongolia import (
    API_BASE,
    MN_RA_CODES,
    SHAREHOLDER_CAP,
    BurtgelMongoliaAdapter,
    finding_of,
    normalise_mn_number,
    record_url,
    select_relationships,
    status_label,
)

_FIX = Path(__file__).parent / "fixtures" / "burtgel_mongolia"
REG = "2072572"
SRN = "9019005111"
BO_PERSON = "mn-person-d3980ff62489de77b74ad83038ffa4ebd35e480292a279138e106197702ee9a9"


def _load(name: str) -> dict:
    return json.loads((_FIX / name).read_text())


@pytest.fixture
def entity_answer() -> dict:
    return _load("entity_2072572.json")


@pytest.fixture
def live(monkeypatch, tmp_path):
    """Live mode, and a cache of this test's own."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _mock_register(entity_answer: dict, *, entity_status: int = 200) -> dict:
    routes = {
        "entity": respx.get(f"{API_BASE}/entity").mock(
            return_value=httpx.Response(entity_status, json=entity_answer)
            if entity_status == 200
            else httpx.Response(entity_status)
        ),
        "person": respx.get(f"{API_BASE}/person").mock(
            return_value=httpx.Response(200, json=_load("person.json"))
        ),
        "entities": respx.get(f"{API_BASE}/entities").mock(
            return_value=httpx.Response(200, json=_load("search_9019005111.json"))
        ),
    }
    return routes


# ---------------------------------------------------------------------------
# Keys
# ---------------------------------------------------------------------------


class TestKeys:
    @pytest.mark.parametrize(
        "raw, expected",
        [("2072572", "2072572"), (" 207 2572 ", "2072572"), ("9019005111", "9019005111"),
         ("9019-005-111", "9019005111")],
    )
    def test_seven_or_ten_digits(self, raw, expected):
        assert normalise_mn_number(raw) == expected

    @pytest.mark.parametrize("raw", ["", "123456", "12345678", "0111-01-034411x", "хоосон@1", None])
    def test_anything_else_is_refused(self, raw):
        with pytest.raises(ValueError):
            normalise_mn_number(raw)

    def test_the_deriver_covers_both_authorities(self):
        (deriver,) = BurtgelMongoliaAdapter.lookup_derivers
        assert deriver.ra_codes == MN_RA_CODES == {"RA000454", "RA000952"}
        assert deriver.derived_key == "mn_reg"

    def test_gleif_writes_mn_reg_for_seven_digits_and_mn_srn_for_ten(self):
        assert gleif_registration_scheme("RA000454", "MN", None, "2072572")[0] == "MN-REG"
        assert gleif_registration_scheme("RA000952", "MN", None, "9011857431")[0] == "MN-SRN"
        # Not a Mongolian number: the RA code stays the scheme.
        assert gleif_registration_scheme("RA000454", "MN", None, "12-34")[0] == "RA000454"

    def test_both_schemes_are_register_hops(self):
        from opencheck.register_hops import hop_for

        for scheme in ("MN-REG", "MN-SRN", "REG-MN"):
            hop = hop_for(scheme)
            assert hop is not None and hop.source_id == "burtgel_mongolia", scheme
            assert hop.normalise("9019005111") == "9019005111"

    def test_both_schemes_are_register_kinds(self):
        from opencheck.bods.identifier_kinds import REGISTER, scheme_kind

        assert scheme_kind("MN-REG") == REGISTER
        assert scheme_kind("MN-SRN") == REGISTER

    def test_the_schemes_agree_across_modules(self):
        from opencheck.bods import mapper
        from opencheck.sources import burtgel_mongolia as adapter

        assert mapper.MN_REG_SCHEME == adapter.MN_REG_SCHEME
        assert mapper.MN_SRN_SCHEME == adapter.MN_SRN_SCHEME


# ---------------------------------------------------------------------------
# What is kept
# ---------------------------------------------------------------------------


class TestSelection:
    def test_placeholders_are_dropped_and_counted(self, entity_answer):
        kept, counts = select_relationships(entity_answer["relationships"])
        assert counts["placeholders_dropped"] == 6
        assert not any("хоосон" in r["interestedParty"] for r in kept)

    def test_officers_serving_only_owners_always(self, entity_answer):
        kept, _ = select_relationships(entity_answer["relationships"])
        officers = [r for r in kept if r["role"] in ("governingBody", "executive")]
        assert officers and all(r["status"] == "Идэвхтэй" for r in officers)
        owners = [r for r in kept if r["role"] == "beneficialOwner"]
        assert {r["status"] for r in owners} == {"Идэвхтэй", "Идэвхгүй"}

    def test_shareholders_are_capped_active_first(self):
        rows = [
            {
                "recordId": f"mn-rel-{i}",
                "interestedParty": f"mn-person-{i}",
                "role": "shareholderOrMember",
                "status": "Идэвхгүй" if i % 2 else "Идэвхтэй",
                "sequence": str(i),
                "partyName": f"Holder {i}",
                "partyType": "person",
                "interests": [{"type": "shareholding"}],
            }
            for i in range(SHAREHOLDER_CAP * 2)
        ]
        kept, counts = select_relationships(rows)
        assert len(kept) == SHAREHOLDER_CAP
        assert all(r["status"] == "Идэвхтэй" for r in kept)
        assert counts["holders_omitted"] == SHAREHOLDER_CAP
        assert counts["holders_active_total"] == SHAREHOLDER_CAP


# ---------------------------------------------------------------------------
# Fetch
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_record_with_the_owners_nationality(live, entity_answer):
    with respx.mock:
        routes = _mock_register(entity_answer)
        with provenance.recording() as rec:
            bundle = await BurtgelMongoliaAdapter().fetch(REG)
    assert bundle["is_stub"] is False
    assert bundle["entity"]["name"] == "Мобиком корпораци"
    assert bundle["register_number"] == REG
    assert bundle["record_url"] == record_url(REG)
    assert routes["entity"].calls.last.request.url.params["id"] == REG
    # The active beneficial owner's nationality is read; nobody else's.
    assert bundle["nationalities"] == {BO_PERSON: "Япон Улс"}
    assert routes["person"].call_count == 1
    assert not routes["entities"].called
    assert rec.resolve().liveness == "live"


@pytest.mark.asyncio
async def test_a_state_number_is_resolved_first(live, entity_answer):
    with respx.mock:
        routes = _mock_register(entity_answer)
        bundle = await BurtgelMongoliaAdapter().fetch(SRN)
    assert bundle["register_number"] == REG
    assert routes["entities"].calls.last.request.url.params["q"] == SRN
    assert routes["entity"].calls.last.request.url.params["id"] == REG


@pytest.mark.asyncio
async def test_a_state_number_the_register_lacks_is_no_record(live, entity_answer):
    with respx.mock, degradation.recording() as degraded:
        routes = _mock_register(entity_answer)
        routes["entities"].mock(
            return_value=httpx.Response(200, json={"page": 1, "pageSize": 20, "total": 0, "items": []})
        )
        bundle = await BurtgelMongoliaAdapter().fetch("9070003042")
    assert bundle["not_found"] is True
    assert not routes["entity"].called
    assert degraded == []


@pytest.mark.asyncio
async def test_a_404_is_an_answer_not_a_failure(live, entity_answer):
    with respx.mock, degradation.recording() as degraded:
        _mock_register(entity_answer, entity_status=404)
        bundle = await BurtgelMongoliaAdapter().fetch("1234567")
    assert bundle["not_found"] is True
    assert degraded == []


@pytest.mark.asyncio
async def test_a_failure_is_said_and_never_cached(live, entity_answer):
    adapter = BurtgelMongoliaAdapter()
    with respx.mock, degradation.recording() as degraded:
        _mock_register(entity_answer, entity_status=503)
        bundle = await adapter.fetch(REG)
    assert bundle["is_stub"] is True
    assert [d.reason for d in degraded] == ["upstream_error"]
    with respx.mock:
        _mock_register(entity_answer)
        assert (await adapter.fetch(REG))["is_stub"] is False


@pytest.mark.asyncio
async def test_a_second_fetch_is_served_from_the_cache(live, entity_answer):
    adapter = BurtgelMongoliaAdapter()
    with respx.mock:
        routes = _mock_register(entity_answer)
        first = await adapter.fetch(REG, legal_name="MOBICOM")
        second = await adapter.fetch(REG, legal_name="MOBICOM CORPORATION")
    assert routes["entity"].call_count == 1
    assert second["entity"] == first["entity"]
    assert second["legal_name"] == "MOBICOM CORPORATION"


@pytest.mark.asyncio
async def test_a_failed_person_read_leaves_the_nationality_out(live, entity_answer):
    with respx.mock:
        routes = _mock_register(entity_answer)
        routes["person"].mock(return_value=httpx.Response(500))
        bundle = await BurtgelMongoliaAdapter().fetch(REG)
    assert bundle["is_stub"] is False
    assert bundle["nationalities"] == {}


@pytest.mark.asyncio
async def test_a_malformed_key_never_reaches_the_network(live):
    with respx.mock(assert_all_called=False) as mock:
        bundle = await BurtgelMongoliaAdapter().fetch("12-34")
    assert bundle["is_stub"] is True
    assert not mock.calls


@pytest.mark.asyncio
async def test_offline_it_reads_nothing(monkeypatch):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    get_settings.cache_clear()
    try:
        bundle = await BurtgelMongoliaAdapter().fetch(REG)
    finally:
        get_settings.cache_clear()
    assert bundle["is_stub"] is True


# ---------------------------------------------------------------------------
# Search
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_latin_name_is_not_sent(live):
    with respx.mock(assert_all_called=False) as mock:
        hits = await BurtgelMongoliaAdapter().search("Mobicom", SearchKind.ENTITY)
    assert hits == []
    assert not mock.calls


@pytest.mark.asyncio
async def test_a_cyrillic_name_finds_the_company(live):
    with respx.mock:
        respx.get(f"{API_BASE}/entities").mock(
            return_value=httpx.Response(200, json=_load("search_9019005111.json"))
        )
        hits = await BurtgelMongoliaAdapter().search("Мобиком", SearchKind.ENTITY)
    (hit,) = hits
    assert hit.hit_id == REG
    assert hit.identifiers == {"mn_reg": REG, "mn_state_reg": SRN}
    assert hit.summary == "MN-REG 2072572 · normal (Хэвийн)"


def test_the_register_search_can_follow_a_hit():
    from opencheck.register_search import LIVE_SOURCES, register_of
    from opencheck.sources.burtgel_mongolia import search_hit

    assert "burtgel_mongolia" in LIVE_SOURCES
    item = _load("search_9019005111.json")["items"][0]
    hop, local_id = register_of(search_hit(item))
    assert (hop.scheme, local_id) == ("MN-REG", REG)


# ---------------------------------------------------------------------------
# Mapper
# ---------------------------------------------------------------------------


def _bundle(entity_answer: dict, **extra) -> dict:
    kept, counts = select_relationships(entity_answer["relationships"])
    return {
        "source_id": "burtgel_mongolia",
        "key": REG,
        "legal_name": "",
        "is_stub": False,
        "register_number": REG,
        "record_url": record_url(REG),
        "entity": entity_answer["entity"],
        "relationships": kept,
        "nationalities": {BO_PERSON: "Япон Улс"},
        **counts,
        **extra,
    }


def _bods(bundle: dict) -> list[dict]:
    read = provenance.Provenance(liveness="live", retrieved_at=datetime.now(timezone.utc))
    with provenance.mapping_provenance(read):
        return list(map_burtgel_mongolia(bundle))


class TestMapper:
    def test_the_company(self, entity_answer):
        subject = _bods(_bundle(entity_answer))[0]
        details = subject["recordDetails"]
        assert details["name"] == "Мобиком корпораци"
        assert details["jurisdiction"] == {"name": "Mongolia", "code": "MN"}
        assert {(i["scheme"], i["id"]) for i in details["identifiers"]} == {
            ("MN-REG", REG), ("MN-SRN", SRN)
        }
        assert details["foundingDate"] == "2005-12-01"
        # The register's own form wording goes to details, never subtype.
        assert "subtype" not in details["entityType"]
        assert details["entityType"]["details"].startswith("Гадаадын хөрөнгө оруулалттай")
        assert subject["source"]["url"] == record_url(REG)

    def test_the_owner_flag_is_the_registers_own(self, entity_answer):
        statements = _bods(_bundle(entity_answer))
        by_id = {s["recordId"]: s for s in statements}
        owners = [
            s for s in statements
            if s["recordType"] == "relationship"
            and s["recordDetails"]["interests"][0]["details"].startswith("Ultimate owner")
        ]
        assert owners
        for rel in owners:
            party = by_id[rel["recordDetails"]["interestedParty"]]
            flags = {i["beneficialOwnershipOrControl"] for i in rel["recordDetails"]["interests"]}
            # True only ever on a person: BODS' rule, and the register's.
            if party["recordType"] == "entity":
                assert flags == {False}
            assert all(i["type"] == "otherInfluenceOrControl" for i in rel["recordDetails"]["interests"])
            assert all("share" not in i for i in rel["recordDetails"]["interests"])
        assert any(
            True in {i["beneficialOwnershipOrControl"] for i in r["recordDetails"]["interests"]}
            for r in owners
        )

    def test_holdings_and_officers_carry_no_flag(self, entity_answer):
        statements = _bods(_bundle(entity_answer))
        for rel in (s for s in statements if s["recordType"] == "relationship"):
            for interest in rel["recordDetails"]["interests"]:
                if interest["type"] in ("shareholding", "boardMember", "seniorManagingOfficial"):
                    assert "beneficialOwnershipOrControl" not in interest

    def test_ended_rows_close(self, entity_answer):
        statements = _bods(_bundle(entity_answer))
        closed = [s for s in statements if s["recordType"] == "relationship" and s["recordStatus"] == "closed"]
        assert closed
        assert all(
            any(i.get("endDate") for i in s["recordDetails"]["interests"]) for s in closed
        )

    def test_the_owner_carries_a_coded_nationality(self, entity_answer):
        statements = _bods(_bundle(entity_answer))
        people = [s for s in statements if s["recordType"] == "person"]
        coded = [p for p in people if p["recordDetails"].get("nationalities")]
        assert [p["recordDetails"]["nationalities"] for p in coded] == [[{"name": "Japan", "code": "JP"}]]

    def test_relationships_name_parties_by_record_id(self, entity_answer):
        statements = _bods(_bundle(entity_answer))
        record_ids = {s["recordId"] for s in statements if s["recordType"] != "relationship"}
        for rel in (s for s in statements if s["recordType"] == "relationship"):
            assert rel["recordDetails"]["subject"] in record_ids
            assert rel["recordDetails"]["interestedParty"] in record_ids

    def test_a_party_on_two_rows_is_one_statement(self, entity_answer):
        statements = _bods(_bundle(entity_answer))
        people = [s for s in statements if s["recordType"] == "person"]
        assert len(people) == len({p["recordId"] for p in people})

    def test_a_stub_or_no_record_maps_to_nothing(self):
        assert list(map_burtgel_mongolia({"source_id": "burtgel_mongolia", "is_stub": True})) == []
        assert list(map_burtgel_mongolia({"source_id": "burtgel_mongolia", "is_stub": False, "not_found": True})) == []


class TestNationality:
    def test_a_clear_name_is_coded(self):
        assert mn_nationality("Монгол Улс") == {"name": "Mongolia", "code": "MN"}
        assert mn_nationality("Бүгд Найрамдах Солонгос Улс")["code"] == "KR"
        assert mn_nationality("Бүгд Найрамдах Ардчилсан Солонгос Ард Улс")["code"] == "KP"

    def test_anything_unclear_is_the_name_alone(self):
        assert mn_nationality("Югослав") == {"name": "Югослав"}
        assert mn_nationality("Вермуд") == {"name": "Вермуд"}

    @pytest.mark.parametrize("raw", ["", ".", None, "Харьяалалгүй иргэн"])
    def test_blank_or_stateless_is_nothing(self, raw):
        assert mn_nationality(raw) is None


# ---------------------------------------------------------------------------
# The row and the hit
# ---------------------------------------------------------------------------


class TestHit:
    def test_status_label(self):
        assert status_label("Хэвийн") == "normal (Хэвийн)"
        assert status_label("Хориг тавьсан") == "under a registration ban (Хориг тавьсан)"
        assert status_label("Шинэ үг") == "Шинэ үг"

    def test_the_finding(self, entity_answer):
        assert finding_of(_bundle(entity_answer)) == (
            "Recorded as normal (Хэвийн), 1 beneficial owner on file, "
            "4 current shareholders or founders, 5 serving officers."
        )

    def test_the_finding_says_when_shareholders_were_left_out(self, entity_answer):
        text = finding_of(
            _bundle(entity_answer, holders_omitted=8250, holders_total=8300, holders_active_total=4146)
        )
        assert "4,146 current shareholders or founders (50 of 8,300 shown)" in text
        assert len(text) <= 140

    def test_no_record(self):
        assert finding_of({"is_stub": False, "not_found": True}) == (
            "No record in Mongolia's state register under this number."
        )

    def test_the_hit_names_only_what_the_register_states(self, entity_answer):
        from opencheck.routers.hit_builders import _bh_burtgel_mongolia, _LookupCtx

        hit = _bh_burtgel_mongolia(_bundle(entity_answer), REG, _LookupCtx(lei="LEI0000000000000000X"))
        assert hit.name == "Мобиком корпораци"
        assert hit.identifiers == {"mn_reg": REG, "mn_state_reg": SRN}
        assert hit.raw["status"] == "normal (Хэвийн)"

    def test_a_note_card_asserts_nothing(self):
        from opencheck.routers.hit_builders import _bh_burtgel_mongolia, _LookupCtx

        hit = _bh_burtgel_mongolia(
            {"is_stub": False, "not_found": True}, "1234567", _LookupCtx(lei="", legal_name="X LLC")
        )
        assert hit.identifiers == {}
        assert hit.finding


def test_it_is_registered_and_open():
    adapter = REGISTRY["burtgel_mongolia"]
    assert isinstance(adapter, BurtgelMongoliaAdapter)
    assert adapter.info.license == "CC-BY-4.0"
    assert adapter.info.requires_api_key is False
    assert adapter.info.country == "MN"
