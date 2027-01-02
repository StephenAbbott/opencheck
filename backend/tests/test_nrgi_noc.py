"""Tests for the NRGI National Oil Company Database source: extract builder,
adapter, mapper, hit builder, finding and the committed crosswalk.

The extract is built from rows in the exact shape of NRGI's CSV
(``scripts.build_nrgi_noc.HEADER``), with the traps the real file has: money
filed twice (local currency and USD, the USD row converted by NRGI), a
percentage written ``65%``, a trailing space in ``Reserves `` and YES/NO
reporting questions.
"""

from __future__ import annotations

import csv
import gzip
import json
from pathlib import Path
from typing import Any

import pytest

from opencheck import provenance
from opencheck.bods import map_nrgi_noc, validate_shape
from opencheck.findings import MAX_FINDING_CHARS, finding_nrgi_noc
from opencheck.licensing import classify
from opencheck.routers.lookup import _bh_nrgi_noc, _build_result_hit, _LookupCtx
from opencheck.sources import REGISTRY, nrgi_noc
from scripts import build_nrgi_noc as build

EQUINOR_LEI = "OW6OFBNCKXC4US5C7523"
REVIEW_LEI = "549300REVIEW000000X1"
BUILT_AT = "2026-11-02T09:00:00Z"
CONVERTED = "Calculated from original reporting currency; transformed from local currency to USD"


def _row(company: str, indicator: str, units: str, year: str, obs: str, **kw: str) -> dict[str, str]:
    row = {h: "" for h in build.HEADER}
    row.update(
        company=company, country="Norway", countryISO="NOR", dataSource="Company Reporting",
        region="Western Europe", productionLevel="Above 500,000 boe/day",
        productionGroup="Internationalized operators", audited="YES",
        indicatorName=indicator, units=units, year=year, observation=obs,
    )
    row.update(kw)
    return row


ROWS = [
    _row("Equinor", "Total revenue", "USD million", "2024", "42864", notes=CONVERTED,
         source="Annual Report 2024"),
    _row("Equinor", "Total revenue", "LCU million", "2024", "460609.4"),
    _row("Equinor", "Total transfers to government", "USD million", "2024", "27904.259999999998"),
    _row("Equinor", "Royalties", "USD million", "2024", ""),
    _row("Equinor", "NOC transfers to government / total NOC revenues", "%", "2024", "65%"),
    _row("Equinor", "Reserves ", "barrels of oil equivalent", "2024", "5571000000"),
    _row("Equinor", "Report audited by independent external auditor?", "question", "2024", "YES"),
    _row("Equinor", "Any shares publicly traded?", "question", "2024", "YES"),
    _row("Equinor", "Total revenue", "USD million", "2012", "120000", dataSource="EITI"),
    # A company with figures but no accepted crosswalk row.
    _row("ENOC", "Total revenue", "USD million", "2018", "100", country="United Arab Emirates"),
]


def _write_csv(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=build.HEADER)
        w.writeheader()
        w.writerows(rows)


@pytest.fixture
def extract(tmp_path, monkeypatch):
    data = build.build(ROWS, edition="December 2025", built_at=BUILT_AT, min_companies=1)
    out = tmp_path / "nrgi_noc.json.gz"
    build.write(data, out)
    xwalk = tmp_path / "xwalk.csv"
    with xwalk.open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["nrgi_company", "nrgi_id", "country", "lei", "gleif_name", "decision", "method", "note"])
        w.writerow(["Equinor", "Statoil", "Norway", EQUINOR_LEI, "EQUINOR ASA", "accepted", "reviewed", ""])
        w.writerow(["ENOC", "ENOC", "United Arab Emirates", REVIEW_LEI, "X", "review", "reviewed", ""])
    monkeypatch.setattr(nrgi_noc, "EXTRACT_PATH", out)
    monkeypatch.setattr(nrgi_noc, "CROSSWALK_PATH", xwalk)
    nrgi_noc._reset_for_tests()
    yield data
    nrgi_noc._reset_for_tests()


async def _bundle() -> dict[str, Any]:
    with provenance.recording():
        bundle = await REGISTRY["nrgi_noc"].fetch_by_lei(EQUINOR_LEI)
    assert bundle is not None
    return bundle


# --- builder ---------------------------------------------------------------


def test_builder_keeps_usd_figures_percentages_and_answers(extract):
    eq = extract["companies"]["Equinor"]
    latest = eq["years"][0]
    assert latest["year"] == "2024"
    assert latest["figures"]["total_revenue"] == 42864.0  # USD, never the LCU row
    assert latest["figures"]["transfers_total"] == 27904.26  # float noise rounded
    assert latest["figures"]["transfers_share_of_revenue"] == 65.0
    assert latest["figures"]["reserves_boe"] == 5571000000.0  # "Reserves " read
    assert "royalties" not in latest["figures"]  # blank is absent, never zero
    assert latest["answers"] == {"audited": True, "shares_traded": True}
    assert latest["converted"] is True
    assert latest["data_source"] == "Company Reporting"
    assert latest["documents"] == ["Annual Report 2024"]
    assert eq["years"][-1]["data_source"] == "EITI"


def _petroci(*rows: tuple[str, str, str, str, str]) -> list[dict[str, str]]:
    return [
        _row("Petroci", ind, units, "2018", obs, dataSource=src, source=doc)
        for src, ind, units, obs, doc in rows
    ]


TWO_SOURCES = _petroci(
    ("Company Reporting", "Total revenue", "USD million", "464.95", "Petroci report"),
    ("EITI", "Total revenue", "USD million", "122.85", "EITI report"),
    ("Company Reporting", "Total transfers to government", "USD million", "54", "Petroci report"),
    ("Company Reporting", "Royalties", "USD million", "50", "Petroci report"),
    ("EITI", "Total transfers to government", "USD million", "200", "EITI report"),
    ("EITI", "Proceeds of state profit/equity petroleum", "USD million", "150", "EITI report"),
    ("EITI", "Oil & gas production", "barrels of oil equiv./day", "30000", "EITI report"),
    ("Company Reporting", "Report audited by independent external auditor?", "question", "YES", "Petroci report"),
    ("EITI", "Report audited by independent external auditor?", "question", "NO", "EITI report"),
)


@pytest.mark.parametrize("rows", [TWO_SOURCES, TWO_SOURCES[::-1]], ids=["filed", "reversed"])
def test_the_companys_own_reports_win_whatever_the_row_order(rows):
    data = build.build(rows, edition=None, built_at=BUILT_AT, min_companies=1)
    (year,) = data["companies"]["Petroci"]["years"]
    # EITI's profit petroleum is left out: it is not part of the company's total.
    assert year["figures"] == {
        "total_revenue": 464.95, "transfers_total": 54.0, "royalties": 50.0, "production_boe_d": 30000.0,
    }
    assert year["data_source"] == "Company Reporting"
    assert year["figure_sources"] == {"production_boe_d": "EITI"}
    assert year["answers"] == {"audited": True}
    assert year["documents"] == ["Petroci report", "EITI report"]


def test_transfers_come_whole_from_the_first_source_stating_a_total():
    rows = _petroci(
        ("Company Reporting", "Total revenue", "USD million", "10", ""),
        ("Company Reporting", "Total assets", "USD million", "20", ""),
        ("Company Reporting", "Total liabilities", "USD million", "5", ""),
        ("Company Reporting", "Dividends", "USD million", "1", ""),
        ("EITI", "Total transfers to government", "USD million", "7", ""),
        ("EITI", "Royalties", "USD million", "7", ""),
    )
    (year,) = build.build(rows, edition=None, built_at=BUILT_AT, min_companies=1)["companies"]["Petroci"]["years"]
    assert "dividends" not in year["figures"]
    assert year["figure_sources"] == {"transfers_total": "EITI", "royalties": "EITI"}


def test_an_eiti_report_never_says_the_company_was_not_audited():
    rows = _petroci(
        ("EITI", "Total revenue", "USD million", "10", ""),
        ("EITI", "Report audited by independent external auditor?", "question", "NO", ""),
        ("EITI", "Any shares publicly traded?", "question", "NO", ""),
    )
    (year,) = build.build(rows, edition=None, built_at=BUILT_AT, min_companies=1)["companies"]["Petroci"]["years"]
    assert year["answers"] == {"shares_traded": False}
    assert year["data_source"] == "EITI" and "figure_sources" not in year


def test_builder_refuses_a_changed_header(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text("company,year\nEquinor,2024\n", encoding="utf-8")
    with pytest.raises(build.RefusedError):
        build.read_csv(path)


def test_builder_refuses_a_short_file(tmp_path):
    path = tmp_path / "x.csv"
    _write_csv(path, ROWS)
    with pytest.raises(build.RefusedError):
        build.read_csv(path)


def test_builder_refuses_too_few_companies():
    with pytest.raises(build.RefusedError):
        build.build(ROWS, edition=None, built_at=BUILT_AT)


def test_written_extract_is_deterministic(tmp_path):
    data = {"meta": {"schema_version": "1"}, "companies": {"A": {"name": "A", "years": []}}}
    a, b = tmp_path / "a.json.gz", tmp_path / "b.json.gz"
    build.write(data, a)
    build.write(data, b)
    assert a.read_bytes() == b.read_bytes()
    assert json.loads(gzip.decompress(a.read_bytes())) == data


# --- adapter ---------------------------------------------------------------


def test_info_is_esg_share_alike_with_citation(extract):
    info = REGISTRY["nrgi_noc"].info
    assert info.category == "esg" and info.country is None
    assert info.license == "CC-BY-SA-4.0"
    assert classify(info.license).share_alike
    assert "Natural Resource Governance Institute" in info.attribution
    assert "investment" in info.attribution


def test_covers_only_accepted_crosswalk_rows(extract):
    adapter = REGISTRY["nrgi_noc"]
    assert adapter.covers_lei(EQUINOR_LEI)
    assert not adapter.covers_lei(REVIEW_LEI)
    assert not adapter.covers_lei("549300NOTHERE00000X9")


async def test_fetch_by_lei_is_a_snapshot_with_no_identifier(extract):
    with provenance.recording() as rec:
        bundle = await REGISTRY["nrgi_noc"].fetch_by_lei(EQUINOR_LEI)
    assert bundle is not None
    assert bundle["identifiers"] == {}
    assert bundle["edition"] == "December 2025"
    assert bundle["latest_year"] == "2024"
    company = bundle["companies"][0]
    assert company["name"] == "Equinor" and company["nrgi_id"] == "Statoil"
    assert company["match"]["gleif_name"] == "EQUINOR ASA"
    prov = rec.resolve()
    assert prov.liveness == "snapshot"
    assert prov.source_as_of is None  # a month edition is never completed into a day
    assert prov.retrieved_at is not None


async def test_review_rows_are_not_fetched(extract):
    assert await REGISTRY["nrgi_noc"].fetch_by_lei(REVIEW_LEI) is None


# --- mapper ----------------------------------------------------------------


async def test_mapper_draws_one_entity_and_no_owner(extract):
    bundle = await _bundle()
    with provenance.mapping_provenance(provenance.Provenance(
        liveness="snapshot", retrieved_at=provenance.parse_moment(BUILT_AT),
    )):
        stmts = list(map_nrgi_noc(bundle))
    assert len(stmts) == 1
    stmt = stmts[0]
    assert stmt["recordType"] == "entity"
    assert stmt["recordDetails"].get("identifiers", []) == []
    assert "jurisdiction" not in stmt["recordDetails"]
    assert not [s for s in stmts if s["recordType"] == "relationship"]
    notes = [a for a in stmt.get("annotations") or []]
    assert any(a["motivation"] == "identifying" and EQUINOR_LEI in a["description"] for a in notes)
    assert any("no ownership" in a["description"] for a in notes)
    assert stmt["statementDate"] == "2026-11-02"
    validate_shape(stmts)


def test_mapper_ignores_stubs():
    assert list(map_nrgi_noc({"is_stub": True})) == []
    assert list(map_nrgi_noc({})) == []


# --- hit and finding -------------------------------------------------------


async def test_hit_asserts_nothing_and_carries_a_finding(extract):
    bundle = await _bundle()
    ctx = _LookupCtx(lei=EQUINOR_LEI, legal_name="EQUINOR ASA")
    hit = _bh_nrgi_noc(bundle, ctx)
    assert hit.identifiers == {}
    assert hit.summary == "NRGI national oil company · 2012–2024"
    assert hit.finding and len(hit.finding) <= MAX_FINDING_CHARS
    assert _build_result_hit("nrgi_noc", bundle, ctx) is not None
    assert _build_result_hit("nrgi_noc", {"companies": []}, ctx) is None


async def test_finding_names_years_transfers_and_audit_never_ownership(extract):
    sentence = finding_nrgi_noc(await _bundle())
    assert sentence == (
        "National oil company in NRGI's database, figures for 2012–2024; "
        "transfers to government stated for 2024; 2024 report externally audited."
    )
    for word in ("own", "state-owned", "shareholder", "%"):
        assert word not in sentence


def test_finding_degrades():
    assert finding_nrgi_noc({}) is None
    assert finding_nrgi_noc({"companies": [{"years": []}]}) is None


# --- committed files -------------------------------------------------------


def test_committed_crosswalk_is_well_formed():
    with open(nrgi_noc.CROSSWALK_PATH, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 71
    assert {r["decision"] for r in rows} <= {"accepted", "review", "no_lei"}
    accepted = [r for r in rows if r["decision"] == "accepted"]
    assert len(accepted) == 40
    for r in accepted:
        assert len(r["lei"]) == 20 and r["gleif_name"] and r["method"] in nrgi_noc.MATCH_BASIS
    assert len({r["nrgi_company"] for r in rows}) == 71


def test_committed_extract_names_every_crosswalk_company():
    nrgi_noc._reset_for_tests()
    data = nrgi_noc.load_extract()
    assert data["meta"]["schema_version"] == nrgi_noc.EXTRACT_SCHEMA_VERSION
    with open(nrgi_noc.CROSSWALK_PATH, encoding="utf-8", newline="") as fh:
        names = {r["nrgi_company"] for r in csv.DictReader(fh)}
    assert names == set(data["companies"])
