"""Tests for Canada's federal Grants and Contributions disclosure: the index
builder, the adapter, the dispatch, the agreements list, the mapper, the hit builder and the
finding.

The CSV fixture has the columns open.canada.ca publishes and the traps the
real file has: blank, placeholder and malformed Business Numbers, a row of
recipient type ``P`` (an individual) carrying a number, an agreement amended
twice (each amendment restating the whole value), names written
``"EN|FR"``, and a for-profit recipient that is not a federal corporation.
"""

from __future__ import annotations

import csv
import io
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from opencheck import degradation
from opencheck.bods import map_grants_canada, validate_shape
from opencheck.bods.mappers.canada import grants_canada_names_note
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_grants_canada
from opencheck.routers.hit_builders import _bh_grants_canada
from opencheck.routers.lookup import (
    _build_derived,
    _build_result_hit,
    _dispatch,
    _LookupCtx,
    _register_procurement,
)
from opencheck.sources import REGISTRY
from opencheck.sources import grants_canada as gc

DUCKS_CORP, DUCKS_BN = "407356", "118888957"
NISSAN_CORP, NISSAN_BN = "11328930", "889525010"
CHARITY_BN = "119430577"  # not a federal corporation; RR program account
SHOP_BN = "777777770"  # a for-profit, not federal: out of scope
PERSON_BN = "555123456"  # entered on an individual's row
SHARED_BN = "100000066"  # held by two active federal corporations
CUT = "2026-12-21"

HEADER = (
    "ref_number,amendment_number,amendment_date,agreement_type,recipient_type,"
    "recipient_business_number,recipient_legal_name,recipient_operating_name,"
    "research_organization_name,recipient_country,recipient_province,recipient_city,"
    "recipient_postal_code,prog_name_en,prog_name_fr,agreement_title_en,agreement_number,"
    "agreement_value,agreement_start_date,agreement_end_date,owner_org,owner_org_title"
).split(",")


def _row(ref: str, bn: str, name: str, *, kind: str = "N", amendment: str = "0",
         amended_on: str = "", value: str = "10000.0", start: str = "2024-04-01",
         org: str = "eccc", dept: str = "Environment and Climate Change Canada | Environnement",
         title: str = "Wetland conservation", agreement_type: str = "C") -> dict[str, str]:
    cols = dict.fromkeys(HEADER, "")
    cols.update(
        ref_number=ref, amendment_number=amendment, amendment_date=amended_on,
        agreement_type=agreement_type, recipient_type=kind, recipient_business_number=bn,
        recipient_legal_name=name, recipient_city="Oak Hammock", recipient_province="MB",
        recipient_postal_code="R0C 2Z0", prog_name_en="Habitat Stewardship Program",
        agreement_title_en=title, agreement_value=value, agreement_start_date=start,
        agreement_end_date="2026-03-31", owner_org=org, owner_org_title=dept,
    )
    return cols


def _csv(tmp_path: Path) -> Path:
    rows = [
        _row("A-1", DUCKS_BN + "RR0001", "DUCKS UNLIMITED CANADA|CANARDS ILLIMITÉS CANADA",
             value="100000.0", start="2021-04-01"),
        _row("A-1", DUCKS_BN + "RR0001", "DUCKS UNLIMITED CANADA", amendment="2",
             amended_on="2023-01-10", value="250000.0", start="2021-04-01"),
        _row("A-1", DUCKS_BN, "DUCKS UNLIMITED CANADA", amendment="1",
             amended_on="2022-01-10", value="180000.0", start="2021-04-01"),
        _row("A-2", "118 888 957", "Ducks Unlimited Canada", value="5000.0", start="2025-06-01",
             org="pch", dept="Canadian Heritage | Patrimoine canadien", agreement_type="G"),
        _row("B-1", NISSAN_BN, "AMI JUNIOR NISSAN|AMI JUNIOR NISSAN", kind="F",
             value="7500.0", start="2026-07-01", org="tc", dept="Transport Canada | Transports Canada",
             agreement_type="G"),
        _row("C-1", CHARITY_BN + "RR0001", "PACIFIC PILOTAGE AUTHORITY", kind="",
             value="20000.0", start="2023-02-01"),
        _row("D-1", SHOP_BN, "CORNER SHOP LTD", kind="F"),
        _row("E-1", PERSON_BN, "Jane Q. Public", kind="P"),
        _row("E-2", PERSON_BN + "RR0001", "Jane Q. Public", kind="P"),
        _row("F-1", "999999999", "PLACEHOLDER SOCIETY"),
        _row("F-2", "0", "ZERO SOCIETY"),
        _row("F-3", "", "BLANK SOCIETY"),
        _row("F-4", "N/A", "NA SOCIETY"),
        _row("G-1", SHARED_BN, "SHARED NUMBER INC", kind="F"),
    ]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=HEADER)
    writer.writeheader()
    writer.writerows(rows)
    path = tmp_path / "grants.csv"
    path.write_text("\ufeff" + buf.getvalue(), encoding="utf-8")
    return path


def _cc_index(tmp_path: Path) -> Path:
    path = tmp_path / "corporations_canada.sqlite"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE corp (id INTEGER PRIMARY KEY, bn TEXT, status TEXT)")
    conn.executemany(
        "INSERT INTO corp VALUES (?,?,?)",
        [
            (int(DUCKS_CORP), DUCKS_BN, "Active"),
            (int(NISSAN_CORP), NISSAN_BN, "Active"),
            (2359448, SHARED_BN, "Active"),
            (4217888, SHARED_BN, "Active"),
            (5000001, None, "Active"),
        ],
    )
    conn.commit()
    conn.close()
    return path


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("GRANTS_CANADA_DB_FILE", None)
    else:
        os.environ["GRANTS_CANADA_DB_FILE"] = str(path)
    get_settings.cache_clear()
    gc.reset_connection()


@pytest.fixture()
def index(tmp_path: Path):
    out = tmp_path / "data" / "grants_canada.sqlite"
    federal = gc.federal_bns_from_index(_cc_index(tmp_path))
    meta = gc.build_index(
        gc.iter_rows(_csv(tmp_path)), out, federal_bns=federal,
        source_meta={"cut": CUT}, minimums=False,
    )
    _point_at(out)
    yield out, meta
    _point_at(None)


@pytest.fixture()
def no_index(tmp_path: Path):
    _point_at(tmp_path / "absent.sqlite")
    yield
    _point_at(None)


async def _fetch(key: str, legal_name: str = "") -> dict[str, Any]:
    return await REGISTRY["grants_canada"].fetch(key, legal_name=legal_name)


# -- parsing -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("889525010", ("889525010", "")),
        ("119430577RT0001", ("119430577", "RT")),
        ("106863038 RR 0001", ("106863038", "RR")),
        ("118-888-957", ("118888957", "")),
        ("999999999", None),
        ("000000000", None),
        ("123456789", None),
        ("0", None),
        ("N/A", None),
        ("3200000000000", None),
        ("R106987522", None),
        ("", None),
    ],
)
def test_parse_bn(raw, expected):
    assert gc.parse_bn(raw) == expected


def test_normalise_bn_raises_on_a_non_number():
    assert gc.normalise_bn("119430577RT0001") == "119430577"
    with pytest.raises(ValueError):
        gc.normalise_bn("ABC")


def test_amount_and_names():
    assert gc.amount("2420.0") == 2420
    assert gc.amount("1455272.5") == 1455273
    assert gc.amount("") is None and gc.amount("n/a") is None
    assert gc.recipient_name("AMI JUNIOR NISSAN|AMI JUNIOR NISSAN") == "AMI JUNIOR NISSAN"
    assert gc.department_name("Canadian Heritage | Patrimoine canadien") == "Canadian Heritage"


def test_a_shared_number_names_no_federal_corporation(tmp_path):
    federal = gc.federal_bns_from_index(_cc_index(tmp_path))
    assert federal[DUCKS_BN] == int(DUCKS_CORP)
    assert SHARED_BN not in federal


# -- the builder -------------------------------------------------------------


def test_builder_keeps_federal_corporations_and_charities_only(index):
    out, meta = index
    conn = sqlite3.connect(out)
    bns = {b for (b,) in conn.execute("SELECT bn FROM recipient")}
    assert bns == {DUCKS_BN, NISSAN_BN, CHARITY_BN}
    assert meta["rows_individual"] == "2"
    assert meta["rows_without_bn"] == "4"
    assert meta["rows_out_of_scope"] == "2"  # the shop and the shared number
    assert meta["cut"] == CUT and meta["schema_version"] == gc.INDEX_SCHEMA_VERSION
    federal = dict(conn.execute("SELECT corp, bn FROM federal"))
    assert federal == {int(DUCKS_CORP): DUCKS_BN, int(NISSAN_CORP): NISSAN_BN}


def test_builder_stores_no_individual(index):
    out, _ = index
    dump = "\n".join(sqlite3.connect(out).iterdump())
    assert "Jane" not in dump and PERSON_BN not in dump


def test_builder_keeps_the_latest_amendment_of_each_agreement(index):
    out, _ = index
    rows = sqlite3.connect(out).execute(
        "SELECT ref_number, value_cad, amendment FROM agreement WHERE bn = ? ORDER BY ref_number",
        (DUCKS_BN,),
    ).fetchall()
    assert rows == [("A-1", 250000, 2), ("A-2", 5000, 0)]
    head = sqlite3.connect(out).execute(
        "SELECT agreements, value_cad FROM recipient WHERE bn = ?", (DUCKS_BN,)
    ).fetchone()
    assert head == (2, 255000)


def test_builder_refuses_a_file_without_the_columns(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(gc.IndexBuildError):
        list(gc.iter_rows(path))


def test_builder_refuses_too_little(tmp_path):
    federal = gc.federal_bns_from_index(_cc_index(tmp_path))
    with pytest.raises(gc.IndexBuildError):
        gc.build_index(gc.iter_rows(_csv(tmp_path)), tmp_path / "x.sqlite", federal_bns=federal)
    assert not (tmp_path / "x.sqlite").exists()


# -- the adapter -------------------------------------------------------------


async def test_fetch_by_corporation_number(index):
    bundle = await _fetch(DUCKS_CORP, "DUCKS UNLIMITED CANADA")
    assert not bundle["is_stub"]
    assert bundle["bn"] == DUCKS_BN and bundle["corp_id"] == DUCKS_CORP
    recipient = bundle["recipient"]
    assert (recipient["agreements"], recipient["value_cad"]) == (2, 255000)
    assert (recipient["first_start"], recipient["last_start"]) == ("2021-04-01", "2025-06-01")
    assert recipient["departments"] == 2
    assert bundle["names_agree"] is True
    assert bundle["cut"] == CUT


async def test_the_agreements_are_a_list_newest_first(index):
    bundle = await _fetch(DUCKS_CORP, "DUCKS UNLIMITED CANADA")
    assert bundle["agreements"] == [
        {
            "key": "pch,A-2",
            "url": "https://search.open.canada.ca/grants/record/pch%2CA-2%2Ccurrent",
            "title": "Wetland conservation", "program": "Habitat Stewardship Program",
            "department": "Canadian Heritage", "type": "Grant", "value_cad": 5000,
            "start": "2025-06-01", "end": "2026-03-31", "amendments": 0,
        },
        {
            "key": "eccc,A-1",
            "url": "https://search.open.canada.ca/grants/record/eccc%2CA-1%2Ccurrent",
            "title": "Wetland conservation", "program": "Habitat Stewardship Program",
            "department": "Environment and Climate Change Canada", "type": "Contribution",
            "value_cad": 250000, "start": "2021-04-01", "end": "2026-03-31", "amendments": 2,
        },
    ]


@pytest.mark.parametrize(
    ("title", "program", "expected"),
    [
        ("Wetlands", "Habitat", ("Wetlands", "Habitat")),
        ("", "Habitat", ("Habitat", "")),
        ("506527", "Habitat", ("Habitat", "")),  # a bare file number
        ("HABITAT", "Habitat", ("HABITAT", "")),
        ("506527", "", ("506527", "")),
    ],
)
def test_a_title_that_says_nothing_gives_way_to_the_program(title, program, expected):
    assert gc.agreement_title(title, program) == expected


async def test_fetch_by_business_number_keys(index):
    assert (await _fetch(CHARITY_BN))["recipient"]["agreements"] == 1
    assert (await _fetch(f"BN{DUCKS_BN}"))["bn"] == DUCKS_BN


async def test_names_that_disagree_are_said(index):
    bundle = await _fetch(NISSAN_CORP, "Nissan Canada Inc.")
    assert bundle["recipient"]["names"] == ["AMI JUNIOR NISSAN"]
    assert bundle["names_agree"] is False


@pytest.mark.parametrize("key", ["5000001", "9999999", SHOP_BN, PERSON_BN])
async def test_a_key_with_no_agreement_answers_with_no_card(index, key):
    bundle = await _fetch(key)
    assert bundle["not_found"] and not bundle["is_stub"]
    assert bundle["recipient"] is None and bundle["agreements"] == []
    assert _build_result_hit("grants_canada", bundle, _LookupCtx(lei="X")) is None
    assert list(map_grants_canada(bundle)) == []


async def test_no_index_is_a_stub_and_not_announced(no_index):
    adapter = REGISTRY["grants_canada"]
    assert not adapter.covers_lei("549300BPZYXJ0IQG6K48")
    assert (await _fetch(DUCKS_CORP))["is_stub"]


async def test_an_unreadable_index_is_degraded(index, monkeypatch):
    def broken(_bn: str):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(gc, "recipient_record", broken)
    with degradation.recording() as recorded:
        bundle = await _fetch(DUCKS_CORP)
    assert bundle["is_stub"]
    assert [d.source_id for d in recorded] == ["grants_canada"]
    assert "not a confirmation" in recorded[0].detail


def test_registered_as_a_context_source_and_not_a_register():
    adapter = REGISTRY["grants_canada"]
    assert adapter.lookup_derivers == () and adapter.lookup_keys() == ()
    assert adapter.lookup_pass_legal_name
    info = adapter.info
    assert info.country is None and not info.is_national_register
    assert info.license == "OGL-Canada-2.0"


# -- dispatch ----------------------------------------------------------------


def _dispatched(ra: str, registered_as: str, jurisdiction: str = "CA") -> set[str]:
    ctx = _LookupCtx(lei="X", jurisdiction=jurisdiction, registered_as=registered_as)
    _build_derived(ctx, ra)
    tasks = _dispatch(ctx, only="grants_canada")
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


@pytest.mark.parametrize(
    ("ra", "registered_as"),
    [("RA000072", "040735-6"), ("RA000072", "118888957RC0001"), ("RA001121", "119430577RT0001")],
)
def test_dispatched_for_a_federal_corporation_or_a_charity(index, ra, registered_as):
    assert _dispatched(ra, registered_as) == {"grants_canada"}


@pytest.mark.parametrize(
    ("ra", "registered_as", "jurisdiction"),
    [
        ("RA000081", "8811141181", "CA-QC"),  # a provincial number, never a BN
        ("RA001121", "not a number", "CA"),
        ("RA000072", "", "CA"),
        ("RA000181", "10421629", "EE"),
    ],
)
def test_not_announced_for_a_filing_it_cannot_answer(index, ra, registered_as, jurisdiction):
    assert _dispatched(ra, registered_as, jurisdiction) == set()


def test_not_announced_without_an_index(no_index):
    assert _dispatched("RA000072", "040735-6") == set()


async def test_the_entry_point_reads_both_filings(index):
    adapter = REGISTRY["grants_canada"]
    ducks = await adapter.fetch_by_identifiers("X", "040735-6", "RA000072", legal_name="D")
    charity = await adapter.fetch_by_identifiers("X", "119430577RT0001", "RA001121")
    assert (ducks["bn"], charity["bn"]) == (DUCKS_BN, CHARITY_BN)
    assert await adapter.fetch_by_identifiers("X", "10421629", "RA000181") is None


def test_a_register_anchored_lookup_asks_by_the_corporation_number(index):
    asked = _register_procurement("CA-CC", DUCKS_CORP, "DUCKS UNLIMITED CANADA")
    for _, coro in asked:
        coro.close()
    assert [sid for sid, _ in asked] == ["grants_canada"]


# -- mapper, hit, finding ----------------------------------------------------


async def test_mapper_draws_one_entity_with_the_business_number(index):
    stmts = list(map_grants_canada(await _fetch(DUCKS_CORP, "DUCKS UNLIMITED CANADA")))
    validate_shape(stmts)
    assert [s["recordType"] for s in stmts] == ["entity"]
    details = stmts[0]["recordDetails"]
    assert details["identifiers"] == [{
        "id": DUCKS_BN, "scheme": "CA-BN", "schemeName": "Canada Revenue Agency Business Number",
    }]
    assert "jurisdiction" not in details
    assert details["name"] == "DUCKS UNLIMITED CANADA"
    notes = " ".join(a["description"] for a in stmts[0]["annotations"])
    assert "2 federal agreements disclosed" in notes
    assert "CAD 255,000" in notes and "not money paid" in notes
    assert "not ownership or control" in notes
    assert "2021-04-01" not in notes  # dates in the house style
    assert "differ from the company's" not in notes


async def test_mapper_says_when_the_names_differ(index):
    stmts = list(map_grants_canada(await _fetch(NISSAN_CORP, "Nissan Canada Inc.")))
    notes = " ".join(a["description"] for a in stmts[0]["annotations"])
    assert "AMI JUNIOR NISSAN" in notes and "former or other-language name" in notes


def test_a_name_ending_in_a_full_stop_gets_no_second_one():
    note = grants_canada_names_note({"names_agree": False, "recipient": {"names": ["OLD NAME INC."]}})
    assert note and "company's: OLD NAME INC. It may be" in note


def test_mapper_ignores_stubs():
    assert list(map_grants_canada({"is_stub": True})) == []
    assert list(map_grants_canada({})) == []


async def test_hit_carries_the_list_and_asserts_no_identifier(index):
    bundle = await _fetch(DUCKS_CORP, "DUCKS UNLIMITED CANADA")
    hit = _bh_grants_canada(bundle, _LookupCtx(lei="549300BPZYXJ0IQG6K48",
                                               legal_name="DUCKS UNLIMITED CANADA"))
    assert hit.identifiers == {}
    assert hit.hit_id == DUCKS_BN  # what a re-fetch asks by
    assert hit.summary == f"2 federal funding agreements · 2021–2025 · BN {DUCKS_BN}"
    assert len(hit.raw["agreements"]) == 2
    assert hit.finding and len(hit.finding) <= MAX_FINDING_CHARS
    assert "2021–2025" in hit.finding and "CAD 255,000" in hit.finding


async def test_finding_says_another_name(index):
    finding = finding_grants_canada(await _fetch(NISSAN_CORP, "Nissan Canada Inc."))
    assert finding and "entered under another name" in finding


def test_finding_degrades():
    assert finding_grants_canada({}) is None
    assert finding_grants_canada({"is_stub": True}) is None
    assert finding_grants_canada({"recipient": {"agreements": 0}}) is None
