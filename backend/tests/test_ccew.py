"""The CCEW charities wiring (30 Nov 2026) — the Charity Commission for
England and Wales's Register of Charities, read from an index of its daily
extract.

Every index here is built by the **real builder** (``scripts/build_ccew_index.py``)
from tab-separated files in the extract's exact shape (BOM, ``QUOTE_NONE``,
``YYYY-MM-DD 00:00:00.0000000`` dates, ``True`` / ``False`` flags) and read
back through the **real adapter**. Stephen's decisions D1–D6 are pinned by
name.
"""

from __future__ import annotations

import importlib.util
import os
import re
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from opencheck import provenance
from opencheck.bods.mapper import CH_DIRECTORS_NOTE, gleif_registration_scheme, map_ccew
from opencheck.config import get_settings
from opencheck.findings import MAX_FINDING_CHARS, finding_ccew
from opencheck.routers.lookup import (
    _build_derived,
    _build_gleif_hit,
    _build_result_hit,
    _dispatch,
    _LookupCtx,
)
from opencheck.sources import REGISTRY, ccew
from opencheck.sources.base import SearchKind
from opencheck.sources.ccew import CCEW_RA_CODE, normalise_charity_number, postcode_district
from opencheck.sources.name_fts import has_name_index

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_ccew_index.py"
_FRONTEND = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib" / "charityCard.ts"


def _load_builder():
    spec = importlib.util.spec_from_file_location("_build_ccew_index", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


builder = _load_builder()

CUT = "2026-11-30"
D = f"{CUT} 00:00:00.0000000"
TRUST = "205846"        # a registered trust, a chair and an organisation trustee
COMPANY = "1089464"     # a registered charitable company, 04325234
LINKED = "1089464-1"    # its linked charity
GONE = "1153096"        # a removed charitable company with an inquiry report
ENDED = "200028"        # a removed trust that ceased to exist
CIO = "1200001"         # a registered CIO
ABSENT = "1999999"
LEI = "5493001547UHQZO6QX67"

CHARITY_HEADER = [
    "date_of_extract", "organisation_number", "registered_charity_number",
    "linked_charity_number", "charity_name", "charity_type",
    "charity_registration_status", "date_of_registration", "date_of_removal",
    "charity_reporting_status", "latest_acc_fin_period_start_date",
    "latest_acc_fin_period_end_date", "latest_income", "latest_expenditure",
    "charity_contact_address1", "charity_contact_address2", "charity_contact_address3",
    "charity_contact_address4", "charity_contact_address5", "charity_contact_postcode",
    "charity_contact_phone", "charity_contact_email", "charity_contact_web",
    "charity_company_registration_number", "charity_insolvent",
    "charity_in_administration", "charity_previously_excepted",
    "charity_is_cdf_or_cif", "charity_is_cio", "cio_is_dissolved",
    "date_cio_dissolution_notice", "charity_activities", "charity_gift_aid",
    "charity_has_land",
]


def _charity(org, reg, linked, name, ctype, status, registered, removed="", reporting="",
             company="", address=("", "", "", "", ""), postcode="", is_cio="False",
             insolvent="False"):
    row = {h: "" for h in CHARITY_HEADER}
    row.update({
        "date_of_extract": D, "organisation_number": str(org),
        "registered_charity_number": reg, "linked_charity_number": linked,
        "charity_name": name, "charity_type": ctype,
        "charity_registration_status": status,
        "date_of_registration": f"{registered} 00:00:00.0000000",
        "date_of_removal": f"{removed} 00:00:00.0000000" if removed else "",
        "charity_reporting_status": reporting,
        "latest_acc_fin_period_start_date": "2024-03-01 00:00:00.0000000" if reporting else "",
        "latest_acc_fin_period_end_date": "2025-02-28 00:00:00.0000000" if reporting else "",
        "latest_income": "12345678.00", "latest_expenditure": "1234.00",
        "charity_contact_postcode": postcode,
        "charity_contact_phone": "01793 817400", "charity_contact_email": "someone@example.org",
        "charity_company_registration_number": company,
        "charity_insolvent": insolvent, "charity_in_administration": "False",
        "charity_is_cio": is_cio, "cio_is_dissolved": "False",
    })
    for i, line in enumerate(address, start=1):
        row[f"charity_contact_address{i}"] = line
    return [row[h] for h in CHARITY_HEADER]


def _tables() -> dict[str, tuple[list[str], list[list[str]]]]:
    return {
        "charity": (CHARITY_HEADER, [
            _charity(1, TRUST, "0", "THE NATIONAL TRUST", "Trust", "Registered", "1962-11-05",
                     reporting="Submission Received",
                     address=("Heelis", "Kemble Drive", "SWINDON", "", ""), postcode="SN2 2NA"),
            _charity(2, COMPANY, "0", "CANCER RESEARCH UK", "Charitable company", "Registered",
                     "2001-11-23", reporting="Submission Overdue", company="4325234",
                     address=("2 Redman Place", "", "", "", ""), postcode="E20 1JQ"),
            _charity(3, COMPANY, "1", "CANCER RESEARCH UK TRADING FUND", "", "Registered", "2002-01-01"),
            _charity(5038828, GONE, "0", "CONSOLE SUICIDE PREVENTION LIMITED", "Charitable company",
                     "Removed", "2013-07-29", removed="2019-02-22", reporting="Removed"),
            _charity(4, ENDED, "0", "TOWN LANDS CHARITY", "", "Removed", "1961-10-19",
                     removed="1997-09-17", reporting="Removed"),
            _charity(6, CIO, "0", "A NEW CIO", "CIO", "Registered", "2023-01-10",
                     reporting="New", is_cio="True", insolvent="True"),
        ]),
        "charity_trustee": (
            ["date_of_extract", "organisation_number", "registered_charity_number",
             "linked_charity_number", "trustee_id", "trustee_name", "trustee_is_chair",
             "individual_or_organisation", "trustee_date_of_appointment"],
            [
                [D, "1", TRUST, "0", "11", "Ms Jane Example", "True", "P", "2019-10-01 00:00:00.0000000"],
                [D, "1", TRUST, "0", "12", "John Sample", "False", "P", ""],
                [D, "1", TRUST, "0", "13", "Example Trust Corporation Limited", "False", "O", "2020-01-01 00:00:00.0000000"],
                [D, "2", COMPANY, "0", "21", "Dr Anne Director", "True", "P", "2018-05-02 00:00:00.0000000"],
            ],
        ),
        "charity_event_history": (
            ["date_of_extract", "organisation_number", "registered_charity_number",
             "linked_charity_number", "charity_name", "charity_event_order", "event_type",
             "date_of_event", "reason", "assoc_organisation_number",
             "assoc_registered_charity_number", "assoc_charity_name"],
            [
                [D, "1", TRUST, "0", "THE NATIONAL TRUST", "1", "Standard registration", "1962-11-05 00:00:00.0000000", "", "", "", ""],
                [D, "1", TRUST, "0", "THE NATIONAL TRUST", "2", "Asset transfer in", "2010-04-01 00:00:00.0000000", "", "99", "212345", "OLD FRIENDS FUND"],
                [D, "5038828", GONE, "0", "CONSOLE", "2", "Removed", "2019-02-22 00:00:00.0000000", "Ceased to exist", "", "", ""],
                [D, "4", ENDED, "0", "TOWN LANDS", "2", "Removed", "1997-09-17 00:00:00.0000000", "Ceased to exist", "", "", ""],
            ],
        ),
        "charity_other_names": (
            ["date_of_extract", "organisation_number", "registered_charity_number",
             "linked_charity_number", "charity_name_id", "charity_name_type", "charity_name"],
            [
                [D, "1", TRUST, "0", "1", "Working name", "NATIONAL TRUST"],
                [D, "1", TRUST, "0", "2", "Previous name", "THE NATIONAL TRUST FOR PLACES OF HISTORIC INTEREST"],
            ],
        ),
        "charity_published_report": (
            ["date_of_extract", "organisation_number", "registered_charity_number",
             "linked_charity_number", "report_name", "report_location", "date_published"],
            [
                [D, "5038828", GONE, "0", "STATEMENT OF INQUIRY",
                 "HTTPS://WWW.GOV.UK/GOVERNMENT/NEWS/NEW-CHARITY-INVESTIGATION-CONSOLE-SUICIDE-PREVENTION-LTD",
                 "2016-07-11 00:00:00.0000000"],
            ],
        ),
    }


def _write_tables(src: Path, tables=None) -> dict[str, Path]:
    src.mkdir(parents=True, exist_ok=True)
    paths = {}
    for table, (header, rows) in (tables or _tables()).items():
        path = src / f"publicextract.{table}.txt"
        lines = ["\t".join(header), *("\t".join(r) for r in rows)]
        path.write_text("﻿" + "\r\n".join(lines) + "\r\n", encoding="utf-8")
        paths[table] = path
    return paths


def _build(tmp_path: Path, tables=None) -> tuple[Path, dict]:
    paths = _write_tables(tmp_path / "src", tables)
    out = tmp_path / "data" / "ccew.sqlite"
    out.parent.mkdir(exist_ok=True)
    return out, builder.build(paths, out, min_rows={})


def _point_at(path: Path | None) -> None:
    if path is None:
        os.environ.pop("CCEW_DB_FILE", None)
    else:
        os.environ["CCEW_DB_FILE"] = str(path)
    get_settings.cache_clear()
    ccew.reset_connection()


@pytest.fixture()
def index(tmp_path: Path):
    out, stats = _build(tmp_path)
    _point_at(out)
    yield out, stats
    _point_at(None)


@pytest.fixture()
def no_index(tmp_path: Path):
    previous_root = os.environ.get("OPENCHECK_DATA_ROOT")
    os.environ["OPENCHECK_DATA_ROOT"] = str(tmp_path / "empty-data-root")
    _point_at(None)
    yield
    if previous_root is None:
        os.environ.pop("OPENCHECK_DATA_ROOT", None)
    else:
        os.environ["OPENCHECK_DATA_ROOT"] = previous_root
    _point_at(None)


async def _fetch(key: str, legal_name: str = "") -> dict[str, Any]:
    return await REGISTRY["ccew"].fetch(key, legal_name=legal_name)


def _by_type(statements) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {"entity": [], "person": [], "relationship": []}
    for s in statements:
        out[s["recordType"]].append(s)
    return out


# ---------------------------------------------------------------------------
# The builder
# ---------------------------------------------------------------------------


def test_the_builder_reads_the_extract_shape(index):
    out, stats = index
    assert stats["charity"] == 6 and stats["charity_trustee"] == 4
    assert ccew.read_meta()["cut"] == CUT
    assert ccew.read_meta()["schema_version"] == ccew.INDEX_SCHEMA_VERSION


def test_the_index_holds_no_street_phone_email_or_money(index):
    """Stephen, D4 and D5: a town and a postcode district, never a street, a
    phone, an e-mail or an amount."""
    import sqlite3

    out, _ = index
    conn = sqlite3.connect(out)
    dump = "\n".join(conn.iterdump())
    for forbidden in ("Kemble Drive", "Heelis", "2 Redman Place", "01793", "example.org",
                      "12345678", "SN2 2NA"):
        assert forbidden not in dump, forbidden
    row = conn.execute("SELECT locality, postcode_district FROM charity WHERE reg_no = ?", (TRUST,)).fetchone()
    assert row == ("SWINDON", "SN2")
    # A single street line is never kept as a place.
    row = conn.execute("SELECT locality, postcode_district FROM charity WHERE reg_no = ? AND suffix = 0", (COMPANY,)).fetchone()
    assert row == (None, "E20")


def test_the_builder_refuses_a_changed_format(tmp_path):
    tables = _tables()
    header, rows = tables["charity"]
    tables["charity"] = ([h if h != "charity_name" else "name" for h in header], rows)
    with pytest.raises(builder.RefusedInput):
        _build(tmp_path, tables)


def test_the_builder_refuses_files_of_two_days(tmp_path):
    tables = _tables()
    header, rows = tables["charity_trustee"]
    rows[0][0] = "2026-11-29 00:00:00.0000000"
    with pytest.raises(builder.RefusedInput):
        _build(tmp_path, tables)


def test_the_builder_writes_nothing_when_it_refuses(tmp_path):
    tables = _tables()
    tables["charity"] = (tables["charity"][0], [])
    with pytest.raises(builder.RefusedInput):
        paths = _write_tables(tmp_path / "src", tables)
        builder.build(paths, tmp_path / "ccew.sqlite")
    assert not (tmp_path / "ccew.sqlite").exists()


def test_gov_uk_report_links_are_lowered():
    assert builder.report_url("HTTPS://WWW.GOV.UK/GOVERNMENT/NEWS/X") == "https://www.gov.uk/government/news/x"
    assert builder.report_url("https://example.org/Report") == "https://example.org/Report"


# ---------------------------------------------------------------------------
# Numbers
# ---------------------------------------------------------------------------


def test_the_charity_number_and_its_linked_suffix():
    assert normalise_charity_number("205846") == "205846"
    assert normalise_charity_number(" 1089464-1 ") == "1089464-1"
    assert normalise_charity_number("1089464-0") == "1089464"
    for bad in ("NIC 105105", "04325234", "12345", "SC012345", ""):
        with pytest.raises(ValueError):
            normalise_charity_number(bad)


def test_postcode_district():
    assert postcode_district("SN2 2NA") == "SN2"
    assert postcode_district("ec1m6dd") == "EC1M"
    assert postcode_district("") is None
    assert postcode_district("NOT A POSTCODE") is None


def test_the_adapter_declares_its_lookup_wiring():
    adapter = REGISTRY["ccew"]
    (deriver,) = adapter.lookup_derivers
    assert deriver.ra_codes == frozenset({CCEW_RA_CODE})
    assert deriver.derived_key == "gb_chc"
    assert adapter.info.license == "OGL-3.0"
    assert adapter.lookup_pass_legal_name is True


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------


async def test_a_registered_charity_is_a_dated_snapshot(index):
    with provenance.recording() as rec:
        bundle = await _fetch(TRUST)
    assert bundle["name"] == "THE NATIONAL TRUST" and bundle["status_class"] == "live"
    assert [t["name"] for t in bundle["trustees"]][0] == "Ms Jane Example"  # chair first
    assert bundle["link"].endswith("/charity-details/1")
    assert "charity_contact_phone" not in bundle and "latest_income" not in bundle
    resolved = rec.resolve(is_stub=False)
    assert resolved.liveness == "snapshot"
    assert resolved.source_as_of.date().isoformat() == CUT


async def test_a_linked_charity_is_its_own_record(index):
    """Stephen, D2."""
    bundle = await _fetch(LINKED)
    assert bundle["name"] == "CANCER RESEARCH UK TRADING FUND"
    assert bundle["suffix"] == 1 and bundle["key"] == LINKED


async def test_a_removal_is_terminal_only_when_the_charity_ended(index):
    assert (await _fetch(ENDED))["status_class"] == "terminal"
    # A charitable company's existence is Companies House's to say.
    gone = await _fetch(GONE)
    assert gone["status"] == "Removed" and gone["status_class"] == "unknown"
    assert ccew.status_class({"status": "Removed", "removal_reason": "Voluntary removal"}) == "unknown"
    assert (await _fetch(CIO))["status_class"] == "pending"  # insolvent


async def test_a_number_outside_the_index_is_a_note_card(index):
    from opencheck import degradation

    degradation.begin()
    with provenance.recording() as rec:
        bundle = await _fetch(ABSENT, legal_name="GHOST CHARITY")
    assert bundle["not_found"] is True and bundle["is_stub"] is False
    assert degradation.collect() == []
    # The index was read: the card says which snapshot, not "placeholder".
    resolved = rec.resolve(is_stub=False)
    assert resolved.liveness == "snapshot" and resolved.source_as_of is not None


async def test_without_an_index_nothing_is_announced(no_index):
    adapter = REGISTRY["ccew"]
    assert adapter.covers_lei(LEI) is False
    assert (await _fetch(TRUST))["is_stub"] is True
    assert await adapter.search("TRUST", SearchKind.ENTITY) == []


async def test_search_reads_the_names(index):
    hits = await REGISTRY["ccew"].search("CANCER", SearchKind.ENTITY)
    assert [h.hit_id for h in hits] == [COMPANY, LINKED]
    assert hits[0].identifiers == {"gb_chc": COMPANY}


async def test_the_name_index_and_the_scan_find_the_same_charities(index):
    """The daily build carries ``entity_fts``; one from before it answers."""
    adapter = REGISTRY["ccew"]
    conn = ccew._shared_conn()
    assert conn is not None and has_name_index(conn)
    queries = ("CANCER", "trust", "--")
    indexed = [{h.hit_id for h in await adapter.search(q, SearchKind.ENTITY)} for q in queries]
    assert indexed[0] == {COMPANY, LINKED}
    writer = sqlite3.connect(get_settings().ccew_db_file)
    writer.execute("DROP TABLE entity_fts")
    writer.commit()
    writer.close()
    ccew.reset_connection()
    assert [{h.hit_id for h in await adapter.search(q, SearchKind.ENTITY)} for q in queries] == indexed


async def test_registered_then_unlinked_charities_come_first(index):
    conn = sqlite3.connect(get_settings().ccew_db_file)
    conn.execute("DROP TABLE entity_fts")
    conn.executemany(
        "INSERT INTO charity (org_no, reg_no, suffix, name, status) VALUES (?, ?, ?, ?, ?)",
        [(900 + n, "88", n, "ZENON", "Removed") for n in range(1, 61)]
        + [(990, "91", 0, "ZENON", "Removed"),
           (991, "92", 1, "ZENON FUND", "Registered"),
           (992, "93", 0, "THE OLD ZENON HOSPITAL FUND", "Registered")],
    )
    conn.executescript(builder.NAME_FTS)
    conn.close()
    ccew.reset_connection()
    hits = await REGISTRY["ccew"].search("zenon", SearchKind.ENTITY)
    assert len(hits) == 10
    assert [h.hit_id for h in hits[:2]] == ["93", "92-1"]


def test_a_company_number_finds_its_charity(index):
    assert ccew.charity_for_company("04325234") == COMPANY
    assert ccew.charity_for_company("4325234") == COMPANY
    assert ccew.charity_for_company("99999999") is None


# ---------------------------------------------------------------------------
# The mapper
# ---------------------------------------------------------------------------


async def test_trustees_are_board_members_never_owners(index):
    with provenance.recording():
        out = _by_type(map_ccew(await _fetch(TRUST)))
    charity = out["entity"][0]
    assert charity["recordDetails"]["identifiers"] == [
        {"id": TRUST, "scheme": "GB-CHC", "schemeName": "Charity Commission for England and Wales"}
    ]
    assert charity["recordDetails"]["jurisdiction"] == {"name": "United Kingdom", "code": "GB"}
    # Registration is not founding for a trust; it is said in a note.
    assert "foundingDate" not in charity["recordDetails"]
    notes = [a["description"] for a in charity.get("annotations", [])]
    assert any("Registered as a charity on 5 Nov 1962" in n for n in notes)
    assert any("Assets received from OLD FRIENDS FUND (charity 212345)" in n for n in notes)
    assert charity["recordDetails"]["alternateNames"] == [
        "NATIONAL TRUST", "THE NATIONAL TRUST FOR PLACES OF HISTORIC INTEREST",
    ]
    assert charity["recordDetails"]["addresses"][0]["address"] == "SWINDON, SN2"
    types = sorted(i["type"] for r in out["relationship"] for i in r["recordDetails"]["interests"])
    assert types == ["boardChair", "boardMember", "boardMember"]
    for rel in out["relationship"]:
        for interest in rel["recordDetails"]["interests"]:
            assert interest["beneficialOwnershipOrControl"] is False
    org = [e for e in out["entity"] if e["recordDetails"]["name"].startswith("Example Trust")]
    assert org and "jurisdiction" not in org[0]["recordDetails"]
    assert len(out["person"]) == 2


async def test_a_charitable_company_carries_both_numbers_and_the_d3_note(index):
    with provenance.recording():
        out = _by_type(map_ccew(await _fetch(COMPANY)))
    charity = out["entity"][0]
    schemes = {i["scheme"]: i["id"] for i in charity["recordDetails"]["identifiers"]}
    assert schemes == {"GB-CHC": COMPANY, "GB-COH": "04325234"}
    notes = [a["description"] for a in charity.get("annotations", [])]
    assert CH_DIRECTORS_NOTE in notes


async def test_a_linked_charity_draws_no_relationship_to_its_main_charity(index):
    with provenance.recording():
        out = _by_type(map_ccew(await _fetch(LINKED)))
    assert out["relationship"] == []
    notes = [a["description"] for a in out["entity"][0].get("annotations", [])]
    assert any("no relationship is drawn" in n for n in notes)


async def test_a_regulatory_report_is_a_note_never_a_signal(index):
    """Stephen, D6."""
    with provenance.recording():
        (charity,) = map_ccew(await _fetch(GONE))
    report = [a for a in charity["annotations"] if "Statement of inquiry" in a["description"]]
    assert report and report[0]["motivation"] == "commenting"
    assert report[0]["url"].startswith("https://www.gov.uk/government/news/")
    # A removed charitable company is not dissolved by this register.
    assert "dissolutionDate" not in charity["recordDetails"]
    assert any("does not by itself mean" in a["description"] for a in charity["annotations"])


async def test_a_cio_is_founded_on_registration(index):
    with provenance.recording():
        charity = next(iter(map_ccew(await _fetch(CIO))))
    assert charity["recordDetails"]["foundingDate"] == "2023-01-10"


def test_stubs_and_note_cards_map_to_nothing():
    assert list(map_ccew({"is_stub": True})) == []
    assert list(map_ccew({"is_stub": False, "not_found": True, "key": ABSENT})) == []


# ---------------------------------------------------------------------------
# The finding and the hit
# ---------------------------------------------------------------------------


async def test_the_finding(index):
    s = finding_ccew(await _fetch(TRUST))
    assert s == (
        "Registered charity since 5 Nov 1962, trust, 3 trustees on file, "
        "accounts and annual return received for the year to 28 Feb 2025."
    )
    s = finding_ccew(await _fetch(GONE))
    assert s.startswith("Removed from the register on 22 Feb 2019 (ceased to exist), statement of inquiry published 11 July 2016")
    assert "insolvent" in finding_ccew(await _fetch(CIO))
    assert finding_ccew(await _fetch(ABSENT)).startswith("Not in the Charity Commission's register extract")
    for key in (TRUST, COMPANY, LINKED, GONE, ENDED, CIO):
        assert len(finding_ccew(await _fetch(key))) <= MAX_FINDING_CHARS
    # Never an amount (D5), never "owner".
    for key in (TRUST, COMPANY, CIO):
        text = finding_ccew(await _fetch(key))
        assert not re.search(r"£|\d{4,}\.\d\d|owner", text)


async def test_the_hit_builder(index):
    from opencheck.routers.hit_builders import _bh_ccew

    ctx = _LookupCtx(lei=LEI, legal_name="CANCER RESEARCH UK")
    hit = _bh_ccew(await _fetch(COMPANY), COMPANY, ctx)
    assert hit.identifiers == {"gb_chc": COMPANY, "gb_coh": "04325234"}
    assert hit.summary == f"GB-CHC {COMPANY} · charitable company"
    ghost = _bh_ccew(await _fetch(ABSENT, "GHOST"), ABSENT, ctx)
    assert ghost.identifiers == {} and ghost.raw["not_found"] is True


# ---------------------------------------------------------------------------
# The lookup (D1)
# ---------------------------------------------------------------------------


def _dispatched(ctx: _LookupCtx, only: str) -> set[str]:
    tasks = _dispatch(ctx, only=only)
    for _, awaitable in tasks:
        close = getattr(awaitable, "close", None)
        if close:
            close()
    return {sid for sid, _ in tasks}


def test_a_charity_number_under_ra000589_is_not_a_company_number(index):
    ctx = _LookupCtx(lei=LEI, jurisdiction="GB", registered_as=TRUST)
    _build_derived(ctx, CCEW_RA_CODE)
    assert ctx.derived.get("gb_chc") == TRUST
    assert "gb_coh" not in ctx.derived
    assert _dispatched(ctx, "ccew") == {"ccew"}
    assert _dispatched(ctx, "companies_house") == set()
    hit = _build_gleif_hit(ctx, {"record": {}})
    assert hit.identifiers.get("gb_chc") == TRUST


def test_a_charitable_companys_number_reaches_its_charity(index):
    ctx = _LookupCtx(lei=LEI, jurisdiction="GB", registered_as="04325234")
    _build_derived(ctx, "RA000585")
    assert ctx.derived["gb_coh"] == "04325234"
    assert ctx.derived["gb_chc"] == COMPANY
    assert _dispatched(ctx, "ccew") == {"ccew"}
    # GLEIF filed the company number, not the charity number.
    hit = _build_gleif_hit(ctx, {"record": {}})
    assert "gb_chc" not in hit.identifiers and hit.identifiers["gb_coh"] == "04325234"


def test_not_dispatched_without_an_index(no_index):
    ctx = _LookupCtx(lei=LEI, jurisdiction="GB", registered_as=TRUST)
    _build_derived(ctx, CCEW_RA_CODE)
    assert _dispatched(ctx, "ccew") == set()


async def test_the_note_card_survives_the_pipelines_stub_drop(index):
    ctx = _LookupCtx(lei=LEI, legal_name="GHOST", jurisdiction="GB", registered_as=ABSENT)
    _build_derived(ctx, CCEW_RA_CODE)
    hit = _build_result_hit("ccew", await _fetch(ABSENT, "GHOST"), ctx)
    assert hit is not None and hit.identifiers == {}


def test_gleif_writes_the_charity_number_as_gb_chc_and_reg_gb_stays_companies_house():
    from opencheck.register_hops import hop_for

    assert gleif_registration_scheme("RA000589", "GB")[0] == "GB-CHC"
    assert hop_for("GB-CHC").source_id == "ccew"
    assert hop_for("REG-GB").source_id == "companies_house"


def test_the_card_note_matches_the_frontend():
    """Stephen, D3: the same sentence on the card and in the BODS note."""
    text = _FRONTEND.read_text(encoding="utf-8")
    m = re.search(r"CCEW_DIRECTORS_NOTE =\s*\"([^\"]+)\"", text)
    assert m and m.group(1) == CH_DIRECTORS_NOTE
