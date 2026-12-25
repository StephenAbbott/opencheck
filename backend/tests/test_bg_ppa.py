"""CAIS EOP (Bulgarian public contracts, bg_ppa).

The fixture rows are shaped from the Public Procurement Agency's open data
on storage.eop.bg as read on 14 Dec 2026: JSON contract rows with
``supplierRegisterNumber`` (several joined by "; " for a group, "не се
публикува" for a person), values with a decimal comma and dates as
``dd.mm.yyyy``; OCDS releases with suppliers in ``parties`` under a
``BG-EIK`` identifier whatever the number is, and a person's identifier
withheld but their name, address and email published. They are run through
the real builder, so the index the adapter reads is one ``build_index``
actually wrote.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
from datetime import date
from pathlib import Path

import httpx
import pytest

from opencheck.bods import map_bg_ppa
from opencheck.config import get_settings
from opencheck.findings import finding_bg_ppa
from opencheck.routers.hit_builders import _LookupCtx
from opencheck.routers.lookup import _build_derived, _build_result_hit, _dispatch
from opencheck.sources import REGISTRY, bg_ppa
from opencheck.sources.bg_ppa import (
    ReadCounts,
    build_index,
    candidate_eik,
    clean_text,
    contracts_from_json,
    contracts_from_ocds,
    eik_root,
    iter_json_rows,
    iter_ocds_releases,
    parse_amount,
    parse_day,
)

UBB = "000694959"  # Обединена българска банка — a real ЕИК
PARAFLOW = "831913775"
ZIELA = "147123434"
KOLELA = "205561733"
MUNICIPALITY = "102164063"  # Община Приморско (a buyer)
EGN_SHAPED = "7501010010"  # ten digits: never read
PERSON = "Иван Петров"
PERSON_STREET = "ул. Шипка 1"
PERSON_EMAIL = "ivan@example.bg"


# ---------------------------------------------------------------------------
# Identifiers, text, values and dates
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("eik", [UBB, PARAFLOW, ZIELA, KOLELA, MUNICIPALITY])
def test_real_eiks_pass(eik: str) -> None:
    assert eik_root(eik) == eik


def test_a_branch_code_is_its_root() -> None:
    assert eik_root(f"{PARAFLOW}0001") == PARAFLOW
    assert eik_root(f"BG{PARAFLOW}") == PARAFLOW


@pytest.mark.parametrize(
    "raw",
    ["831913776", EGN_SHAPED, "0", "000000000", "99999999", ".............",
     "не се публикува", "неприложимо", "5210084655", "HRB 148256", ""],
)
def test_never_read(raw: str) -> None:
    assert eik_root(raw) is None


def test_candidate_eik_by_registration_authority() -> None:
    assert candidate_eik("RA000065", PARAFLOW) == PARAFLOW
    assert candidate_eik("RA000730", UBB) == UBB
    assert candidate_eik("RA000731", ZIELA) == ZIELA
    # The FSC files fund codes; another country's authority; a bad number.
    assert candidate_eik("RA000066", PARAFLOW) is None
    assert candidate_eik("RA000181", PARAFLOW) is None
    assert candidate_eik("RA000065", "831913776") is None


def test_values_and_dates() -> None:
    assert parse_amount("17678500,00") == 17678500
    assert parse_amount("8,78") == 9
    assert parse_amount(150500.0) == 150500
    assert parse_amount("") is None and parse_amount(None) is None
    assert parse_day("29.05.2025") == "2025-05-29"
    assert parse_day("2026-11-10T00:00:00Z") == "2026-11-10"
    assert parse_day("") is None


def test_clean_text_removes_ten_digit_numbers() -> None:
    assert clean_text(f"Услуга от {EGN_SHAPED}  ЕООД") == "Услуга от [number removed] ЕООД"
    assert clean_text("x" * 200).endswith("…")
    assert len(clean_text("x" * 200)) == 160


# ---------------------------------------------------------------------------
# Fixture files
# ---------------------------------------------------------------------------


def _row(contract_no: str, suppliers: str, **over) -> dict:
    row = {
        "noticeId": 692665,
        "publicationDate": "2025-06-02T09:52:57",
        "uniqueProcurementNumber": "00563-2025-0009",
        "tenderId": 482856,
        "procedureType": "Открита процедура",
        "tenderName": "Доставка на питейна вода",
        "buyerName": "ОБЩИНА  ПРИМОРСКО",
        "buyerRegistryNumber": MUNICIPALITY,
        "lotIdentifier": "LOT-0001",
        "contractNumber": contract_no,
        "contractDate": "12.05.2025",
        "contractValue": "1000,00",
        "contractCurrency": "BGN",
        "contractSubject": "Доставка на питейна вода",
        "awardedToGroup": "Не",
        "supplierRegisterNumber": suppliers,
        "supplierName": "ПАРАФЛОУ; " + PERSON,
        "isEuFunded": "Не",
        "linkToOjEu": "",
        "noAwarding": "Не",
    }
    row.update(over)
    return row


JSON_ROWS = [
    _row("100", PARAFLOW, contractDate="02.03.2020", publicationDate="2020-03-03T10:00:00",
         contractValue="250000,50", linkToOjEu="https://ted.europa.eu/x", isEuFunded="Да"),
    # A group: two companies, a person (withheld) and a ten-digit number.
    _row("101", f"{PARAFLOW}; {UBB}; не се публикува; {EGN_SHAPED}", awardedToGroup="Да",
         contractValue="90000,00", procedureType="Пряко договаряне",
         contractSubject=f"Услуга по договор с {EGN_SHAPED}"),
    # No award: no supplier.
    _row("102", "", noAwarding="Да", contractValue="0,00"),
    # Published after the OCDS began: read from the OCDS file instead.
    _row("103", ZIELA, publicationDate="2026-01-05T09:00:00"),
    # A contract the OCDS amends in 2026 (same id): replaced, not added.
    _row("235292", ZIELA, contractValue="60000,00", contractDate="20.12.2025",
         publicationDate="2025-12-22T09:00:00"),
]


def _party(pid: str, name: str, ident: str | None, *, country: str = "BGR",
           roles=("supplier",)) -> dict:
    party = {
        "id": pid, "name": name, "roles": list(roles),
        "address": {"countryName": country, "streetAddress": "ул. КНЯЗ АЛ.БАТЕНБЕРГ 8"},
        "contactPoint": {"name": "Асен Атанасов", "email": "ziela@example.bg"},
        "identifier": {"id": ident if ident is not None else "не се публикува", "legalName": name},
    }
    if ident is not None:
        party["identifier"]["scheme"] = "BG-EIK"
    return party


OCDS_PACKAGE = {
    "uri": "https://data.egov.bg/releases/2026-01-31.json",
    "license": "https://opendefinition.org/licenses/cc-zero/",
    "releases": [
        {
            "ocid": "ocds-e82gsb-280588",
            "date": "2026-01-30T06:17:04.203+00:00",
            "tag": ["award", "contract"],
            "buyer": {"id": "ORG-0001", "name": "ОБЩИНА ПРИМОРСКО"},
            "tender": {"id": "280588", "title": "Доставка на съдове", "procurementMethod": "open"},
            "parties": [
                _party("ORG-0001", "ОБЩИНА ПРИМОРСКО", MUNICIPALITY, roles=("buyer",)),
                _party("ORG-0003", "ЗИЕЛА ООД", ZIELA),
                _party("ORG-0004", "КОЛЕЛА А2 ЕООД", KOLELA),
                # A person: identifier withheld, name, street and email published.
                {**_party("ORG-0005", PERSON, None),
                 "address": {"countryName": "BGR", "streetAddress": PERSON_STREET},
                 "contactPoint": {"email": PERSON_EMAIL}},
                # A foreign company whose number happens to pass the check.
                _party("ORG-0006", "TRIMPEKS D.O.O.", PARAFLOW, country="HRV"),
            ],
            "awards": [
                {"id": "RES-0001", "suppliers": [{"id": "ORG-0003"}]},
                {"id": "RES-0002", "suppliers": [{"id": "ORG-0004"}, {"id": "ORG-0005"}]},
                {"id": "RES-0003", "suppliers": [{"id": "ORG-0006"}]},
            ],
            "contracts": [
                # Amends contract 235292, first published as JSON in 2025.
                {"id": "235292", "awardID": "RES-0001", "title": "Обособена позиция 1",
                 "value": {"amount": 33745.26, "currency": "EUR"},
                 "dateSigned": "2026-01-28T00:00:00Z"},
                {"id": "235293", "awardID": "RES-0002", "title": "Обособена позиция 2",
                 "value": {"amount": 1200.0, "currency": "EUR"},
                 "dateSigned": "2026-01-29T00:00:00Z"},
                {"id": "235294", "awardID": "RES-0003", "title": "Обособена позиция 3",
                 "value": {"amount": 5.0, "currency": "EUR"},
                 "dateSigned": "2026-01-29T00:00:00Z"},
            ],
        },
        # A tender notice: no contracts.
        {"ocid": "ocds-e82gsb-1", "date": "2026-01-30T07:00:00Z", "tag": ["tender"],
         "tender": {"id": "1"}, "parties": []},
    ],
}


def _build(tmp_path: Path) -> tuple[Path, dict]:
    json_path = tmp_path / "contracts-2025.json"
    json_path.write_text(json.dumps(JSON_ROWS, ensure_ascii=False), encoding="utf-8")
    ocds_path = tmp_path / "ocds-2026-01.json"
    ocds_path.write_text(json.dumps(OCDS_PACKAGE, ensure_ascii=False), encoding="utf-8")
    counts = ReadCounts()

    def contracts():
        yield from contracts_from_json(iter_json_rows(json_path), counts)
        yield from contracts_from_ocds(iter_ocds_releases(ocds_path), counts)

    out = tmp_path / "data" / "bg_ppa.sqlite"
    meta = build_index(contracts(), out, counts=counts,
                       source_meta={"source_as_of": "2026-12-13"})
    return out, meta


@pytest.fixture()
def built(tmp_path: Path):
    out, meta = _build(tmp_path)
    os.environ["BG_PPA_DB_FILE"] = str(out)
    get_settings.cache_clear()
    bg_ppa.reset_connection()
    yield out, meta
    os.environ.pop("BG_PPA_DB_FILE", None)
    get_settings.cache_clear()
    bg_ppa.reset_connection()


@pytest.fixture()
def no_index(tmp_path: Path):
    os.environ.pop("BG_PPA_DB_FILE", None)
    previous_root = os.environ.get("OPENCHECK_DATA_ROOT")
    os.environ["OPENCHECK_DATA_ROOT"] = str(tmp_path / "empty-data-root")
    get_settings.cache_clear()
    bg_ppa.reset_connection()
    yield
    if previous_root is None:
        os.environ.pop("OPENCHECK_DATA_ROOT", None)
    else:
        os.environ["OPENCHECK_DATA_ROOT"] = previous_root
    get_settings.cache_clear()
    bg_ppa.reset_connection()


# ---------------------------------------------------------------------------
# The builder
# ---------------------------------------------------------------------------


def test_builder_counts(built) -> None:
    path, meta = built
    assert meta["json_rows"] == "5"
    assert meta["json_rows_from_ocds_period"] == "1"
    assert meta["json_rows_without_supplier"] == "1"
    assert meta["supplier_entries_withheld"] == "2"  # one JSON, one OCDS
    assert meta["supplier_entries_ten_digit"] == "1"
    assert meta["supplier_entries_abroad"] == "1"
    # 100, 101, 235292 (JSON, then replaced by the OCDS), 235293, 235294.
    assert meta["contracts"] == "5"
    assert meta["contracts_json"] == "2" and meta["contracts_ocds"] == "3"
    assert meta["contracts_with_eik"] == "4"
    assert meta["contracts_shared"] == "1"
    assert meta["data_to"] == "2026-01-29"
    conn = sqlite3.connect(path)
    assert {r[0] for r in conn.execute("SELECT eik FROM supplier")} == {
        int(PARAFLOW), int(UBB), int(ZIELA), int(KOLELA)
    }


def test_builder_stores_no_person_name_address_contact_or_ten_digit_number(built) -> None:
    path, _ = built
    dump = "\n".join(sqlite3.connect(path).iterdump())
    for text in (PERSON, PERSON_STREET, PERSON_EMAIL, EGN_SHAPED, "ПАРАФЛОУ", "ЗИЕЛА ООД",
                 "КОЛЕЛА А2", "TRIMPEKS", "БАТЕНБЕРГ", "ziela@example.bg", "Асен Атанасов"):
        assert text not in dump


def test_an_ocds_amendment_replaces_the_json_contract(built) -> None:
    path, _ = built
    row = sqlite3.connect(path).execute(
        "SELECT contracts, value_bgn, value_eur, first_date, last_date FROM supplier WHERE eik = ?",
        (int(ZIELA),),
    ).fetchone()
    assert row == (1, 0, 33745, "2026-01-28", "2026-01-28")


def test_totals_are_kept_per_currency(built) -> None:
    path, _ = built
    row = sqlite3.connect(path).execute(
        "SELECT contracts, value_bgn, value_eur, shared, eu_funded, ted, buyers"
        " FROM supplier WHERE eik = ?",
        (int(PARAFLOW),),
    ).fetchone()
    # 250,000.50 → 250,001 (half up) + the group's whole 90,000; the foreign
    # party with the same number is not read.
    assert row == (2, 340001, 0, 1, 1, 1, 1)


def test_a_framework_agreement_is_counted_never_summed_or_ranked(tmp_path: Path) -> None:
    """One 2025 Ministry of Health agreement reads BGN 2.56 billion across 16
    suppliers: the agreement's value, not any one supplier's."""
    rows = [
        _row("910", f"{PARAFLOW}; {UBB}", isFrameworkAgreement="Да",
             contractValue="2555702419,40", contractDate="12.09.2025"),
        _row("911", PARAFLOW, contractValue="500,00", contractDate="01.10.2025",
             publicationDate="2025-10-02T09:00:00"),
    ]
    path = tmp_path / "c.json"
    path.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    counts = ReadCounts()
    out = tmp_path / "bg_ppa.sqlite"
    build_index(contracts_from_json(iter_json_rows(path), counts), out, counts=counts)
    conn = sqlite3.connect(out)
    assert conn.execute(
        "SELECT contracts, value_bgn, framework, no_value FROM supplier WHERE eik = ?",
        (int(PARAFLOW),),
    ).fetchone() == (2, 500, 1, 0)
    assert conn.execute(
        "SELECT framework, value FROM contract WHERE eik = ? AND key = '910'", (int(PARAFLOW),)
    ).fetchone() == (1, 2555702419)
    bundle = {"is_stub": False, "supplier": {"contracts": 2, "value_bgn": 500, "framework": 1,
                                             "buyers": 1, "last_date": "2025-10-01"}}
    assert finding_bg_ppa(bundle) == (
        "Bulgarian public contracts 2025: 2 contracts with 1 public body, "
        "published values BGN 500."
    )


def test_a_signing_day_after_its_notice_is_not_believed(tmp_path: Path) -> None:
    """One real contract reads 2029-05-14: the publication day stands in."""
    rows = [_row("900", PARAFLOW, contractDate="14.05.2029",
                 publicationDate="2025-06-02T09:52:57")]
    path = tmp_path / "c.json"
    path.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    counts = ReadCounts()
    out = tmp_path / "bg_ppa.sqlite"
    meta = build_index(contracts_from_json(iter_json_rows(path), counts), out, counts=counts)
    assert meta["data_to"] == "2025-06-02"
    row = sqlite3.connect(out).execute("SELECT first_date, last_date FROM supplier").fetchone()
    assert row == ("2025-06-02", "2025-06-02")


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------


async def test_fetch_by_identifiers(built) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch_by_identifiers(
        "X", PARAFLOW, "RA000065", legal_name="ПАРАФЛОУ КОМУНИКЕЙШЪНС"
    )
    assert bundle["eik"] == PARAFLOW and bundle["is_stub"] is False
    assert bundle["supplier"]["contracts"] == 2
    latest, earlier = bundle["contracts"]
    assert latest["key"] == "101" and latest["signed"] == "2025-05-12"
    assert latest["procedure"] == "Direct negotiation"
    assert latest["other_suppliers"] == 1
    assert latest["title"] == "Услуга по договор с [number removed]"
    assert latest["currency"] == "BGN" and latest["value"] == 90000
    assert latest["url"] == "https://app.eop.bg/today/482856"
    assert earlier["ted"] is True and earlier["eu_funded"] is True
    assert bundle["buyers"] == [{"name": "ОБЩИНА ПРИМОРСКО", "contracts": 2}]


async def test_ocds_contract_fields(built) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch(KOLELA)
    (c,) = bundle["contracts"]
    assert c["title"] == "Обособена позиция 2"
    assert c["value"] == 1200 and c["currency"] == "EUR"
    assert c["procedure"] == "Open procedure"
    assert c["url"] == "https://app.eop.bg/today/280588"
    # The person who shared the award is not counted as a supplier.
    assert c["other_suppliers"] == 0


async def test_fetch_a_company_with_no_contracts(built) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch(MUNICIPALITY)
    assert bundle["not_found"] is True and bundle["is_stub"] is False


async def test_fetch_without_an_index_is_a_stub(no_index) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch(PARAFLOW)
    assert bundle["is_stub"] is True


async def test_search_is_empty(built) -> None:
    from opencheck.sources.base import SearchKind

    assert await REGISTRY["bg_ppa"].search("Paraflow", SearchKind.ENTITY) == []


def test_not_a_register_adapter() -> None:
    adapter = REGISTRY["bg_ppa"]
    assert adapter.lookup_derivers == ()
    assert adapter.info.is_national_register is False
    assert adapter.info.license == "CC0-1.0"


# ---------------------------------------------------------------------------
# Finding, hit and BODS
# ---------------------------------------------------------------------------


async def test_finding(built) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch(PARAFLOW)
    assert finding_bg_ppa(bundle) == (
        "Bulgarian public contracts 2020–2025: 2 contracts with 1 public body, "
        "published values BGN 340,001."
    )


async def test_finding_keeps_currencies_apart() -> None:
    bundle = {
        "is_stub": False,
        "supplier": {"contracts": 3, "value_bgn": 1000, "value_eur": 500, "buyers": 2,
                     "first_date": "2025-01-01", "last_date": "2026-02-01"},
    }
    assert "BGN 1,000 and EUR 500" in finding_bg_ppa(bundle)


async def test_finding_fits_the_cap_with_large_sums() -> None:
    """Sopharma Trading on the first production build: every clause must fit."""
    bundle = {
        "is_stub": False,
        "supplier": {"contracts": 3323, "value_bgn": 1929675641, "value_eur": 467338771,
                     "buyers": 173, "framework": 3,
                     "first_date": "2020-08-12", "last_date": "2026-12-10"},
    }
    assert finding_bg_ppa(bundle) == (
        "Bulgarian public contracts 2020–2026: 3,323 contracts with 173 public bodies, "
        "published values BGN 1,929,675,641 and EUR 467,338,771."
    )


async def test_result_hit_asserts_no_identifier(built) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch(PARAFLOW, legal_name="PARAFLOW")
    hit = _build_result_hit("bg_ppa", bundle, _LookupCtx(lei="X", legal_name="Paraflow"))
    assert hit is not None
    assert hit.identifiers == {}
    assert hit.name == "PARAFLOW"
    assert hit.summary == f"2 Bulgarian public contracts · 2020–2025 · ЕИК {PARAFLOW}"


async def test_no_card_for_a_company_with_no_contracts(built) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch(MUNICIPALITY)
    assert _build_result_hit("bg_ppa", bundle, _LookupCtx(lei="X")) is None


async def test_mapper_emits_one_entity_with_the_eik(built) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch(ZIELA, legal_name="ЗИЕЛА ООД")
    statements = list(map_bg_ppa(bundle))
    assert len(statements) == 1
    rd = statements[0]["recordDetails"]
    assert rd["name"] == "ЗИЕЛА ООД"
    assert rd["identifiers"][0] == {
        "id": ZIELA, "scheme": "BG-EIK",
        "schemeName": "ЕИК — Unified Identification Code (Bulgaria, Registry Agency)",
    }
    assert "relationship" not in statements[0]["recordType"]
    assert "EUR 33,745" in rd["entityType"]["details"]
    assert "not money paid" in rd["entityType"]["details"]
    assert statements[0]["statementDate"] == "2026-01-28"


async def test_mapper_draws_nothing_without_a_name(built) -> None:
    bundle = await REGISTRY["bg_ppa"].fetch(PARAFLOW)
    assert list(map_bg_ppa(bundle)) == []


async def test_statements_pass_libcovebods(built, tmp_path: Path) -> None:
    pytest.importorskip("libcovebods")
    from libcovebods.data_reader import DataReader
    from libcovebods.jsonschemavalidate import JSONSchemaValidator
    from libcovebods.schema import SchemaBODS

    bundle = await REGISTRY["bg_ppa"].fetch(PARAFLOW, legal_name="PARAFLOW")
    path = tmp_path / "bg_ppa.json"
    path.write_text(json.dumps(list(map_bg_ppa(bundle))), encoding="utf-8")
    reader = DataReader(str(path))
    errors = JSONSchemaValidator(SchemaBODS(reader)).validate(reader)
    assert errors == [], [e.json()["message"] for e in errors]


# ---------------------------------------------------------------------------
# Lookup wiring
# ---------------------------------------------------------------------------


def _dispatched(ctx: _LookupCtx) -> set[str]:
    tasks = _dispatch(ctx, only="bg_ppa")
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


@pytest.mark.parametrize("ra", ["RA000065", "RA000730", "RA000731"])
def test_dispatched_for_an_eik(built, ra) -> None:
    ctx = _LookupCtx(lei="X", jurisdiction="BG", registered_as=PARAFLOW)
    _build_derived(ctx, ra)
    assert _dispatched(ctx) == {"bg_ppa"}


@pytest.mark.parametrize(
    ("jurisdiction", "ra", "registered_as"),
    [
        ("EE", "RA000181", "10421629"),
        ("BG", "RA000065", "831913776"),  # fails the check
        ("BG", "RA000066", PARAFLOW),  # the FSC files fund codes
    ],
)
def test_not_announced_for_an_anchor_it_cannot_answer(built, jurisdiction, ra, registered_as) -> None:
    ctx = _LookupCtx(lei="X", jurisdiction=jurisdiction, registered_as=registered_as)
    _build_derived(ctx, ra)
    assert _dispatched(ctx) == set()


def test_not_announced_without_an_index(no_index) -> None:
    ctx = _LookupCtx(lei="X", jurisdiction="BG", registered_as=PARAFLOW)
    _build_derived(ctx, "RA000065")
    assert _dispatched(ctx) == set()


def test_a_register_anchored_lookup_asks_by_the_eik(built) -> None:
    from opencheck.routers.lookup import _register_procurement

    asked = _register_procurement("BG-EIK", PARAFLOW, "PARAFLOW")
    for _, coro in asked:
        coro.close()
    assert [sid for sid, _ in asked] == ["bg_ppa"]


def test_warm_index_without_a_url(no_index, monkeypatch) -> None:
    monkeypatch.setenv("BG_PPA_DB_URL", "")
    get_settings.cache_clear()
    assert bg_ppa.warm_index()["bg_ppa"].startswith("absent")


def test_warm_index_never_raises(no_index, monkeypatch) -> None:
    import opencheck.entity_pages as entity_pages

    def boom(*args, **kwargs):
        raise RuntimeError("network down")

    monkeypatch.setattr(entity_pages, "download_db", boom)
    assert bg_ppa.warm_index()["bg_ppa"].startswith("failed")


def _builder():
    spec = importlib.util.spec_from_file_location(
        "build_bg_ppa_index", Path(__file__).resolve().parents[1] / "scripts" / "build_bg_ppa_index.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_build_plan_reads_years_then_months_then_days(monkeypatch) -> None:
    """The builder finds each period's file by its kind in the bucket listing."""
    module = _builder()

    def listing(_client, bucket):
        if bucket.count("-") == 2 and bucket[-4:].isdigit() and len(bucket) == 14:  # a year
            return [f"... договори ... {bucket}.json", f"... поръчки ... {bucket}.json"]
        if bucket.endswith("-12-01"):
            return None  # no file that day
        return [f"... обявления ... {bucket}, съгласно стандарт OCDS.json"]

    monkeypatch.setattr(module, "list_bucket", listing)
    files, refused = module.plan(None, date(2026, 3, 4))
    assert refused == []
    buckets = [(b, kind) for b, _k, kind in files]
    assert buckets[:6] == [(f"open-data-{y}", "json") for y in range(2020, 2026)]
    assert buckets[6:] == [
        ("open-data-2026-01", "ocds"), ("open-data-2026-02", "ocds"),
        ("open-data-2026-03-01", "ocds"), ("open-data-2026-03-02", "ocds"),
        ("open-data-2026-03-03", "ocds"),
    ]


def _store(module, monkeypatch, statuses: dict[str, int]) -> httpx.Client:
    """The agency's store, answering 200 but for the buckets in ``statuses``."""
    monkeypatch.setattr(module.time, "sleep", lambda _s: None)

    def answer(request: httpx.Request) -> httpx.Response:
        bucket = request.url.path.strip("/")
        status = statuses.get(bucket, 200)
        if status == 403:
            return httpx.Response(403, text="<Error><Code>AccessDenied</Code></Error>")
        if status != 200:
            return httpx.Response(status)
        keys = f"<Key>договори {bucket}.json</Key><Key>OCDS {bucket}.json</Key>"
        return httpx.Response(200, text=keys)

    return httpx.Client(transport=httpx.MockTransport(answer))


def test_a_refused_day_is_left_out_and_named(monkeypatch, capsys) -> None:
    """17 December 2026 answered 403 while every other day opened."""
    module = _builder()
    client = _store(module, monkeypatch, {"open-data-2026-12-17": 403})
    files, refused = module.plan(client, date(2026, 12, 24))
    days = [b for b, _k, _kind in files if b.startswith("open-data-2026-12-")]
    assert refused == [date(2026, 12, 17)]
    assert len(days) == 22
    assert "open-data-2026-12-17" not in days
    assert "::warning::bucket open-data-2026-12-17 is refused" in capsys.readouterr().out


@pytest.mark.parametrize(
    "statuses",
    [
        pytest.param({f"open-data-2026-12-{d}": 403 for d in (15, 16, 17)}, id="three days"),
        pytest.param({"open-data-2026-11": 403}, id="a month"),
        pytest.param({"open-data-2023": 403}, id="a year"),
        pytest.param({"open-data-2026-12-17": 503}, id="a day that failed, not refused"),
    ],
)
def test_anything_wider_than_two_refused_days_stops_the_build(monkeypatch, statuses) -> None:
    module = _builder()
    with pytest.raises(SystemExit):
        module.plan(_store(module, monkeypatch, statuses), date(2026, 12, 24))


def test_the_data_date_is_never_a_refused_day() -> None:
    module = _builder()
    today = date(2026, 12, 24)
    assert module.newest_day(today, []) == date(2026, 12, 23)
    assert module.newest_day(today, [date(2026, 12, 17)]) == date(2026, 12, 23)
    assert module.newest_day(today, [date(2026, 12, 22), date(2026, 12, 23)]) == date(2026, 12, 21)
