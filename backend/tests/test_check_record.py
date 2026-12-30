"""The Article 77 ticket: "About this check" and the export manifest.

A kept report has to say which sources were asked, when, and where each
answer can be looked up again, and the ZIP's manifest has to list the sources
asked rather than every source OpenCheck reads.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import zipfile
from typing import Any

import pytest
from fastapi.testclient import TestClient

from opencheck import check_record as cr
from opencheck.config import get_settings
from opencheck.coverage import report_coverage
from opencheck.reporting import build_report_html, build_report_markdown
from opencheck.routers import export as export_mod
from opencheck.routers.lookup import LookupResponse, ReportResponse
from opencheck.sources import REGISTRY, SearchKind

LEI = "549300IVCS91O4IUFA35"


def _hit(source_id: str, hit_id: str, **extra: Any) -> dict[str, Any]:
    return {
        "source_id": source_id, "hit_id": hit_id, "kind": "entity", "name": "ASDA STORES LIMITED",
        "summary": "x", "identifiers": {}, "raw": {}, "is_stub": False, **extra,
    }


def _entity(source_id: str, url: str, ident: str) -> dict[str, Any]:
    return {
        "statementId": f"s-{source_id}", "recordId": f"s-{source_id}", "recordType": "entity",
        "recordDetails": {
            "name": "ASDA STORES LIMITED",
            "identifiers": [{"id": LEI, "scheme": "XI-LEI"}, {"id": ident, "scheme": "X"}],
        },
        "source": {"opencheckSourceId": source_id, "url": url},
    }


def _report(**extra: Any) -> dict[str, Any]:
    return {
        "query": LEI, "kind": "entity", "lei": LEI, "legal_name": "ASDA STORES LIMITED",
        "run_completed_at": "2026-12-29T12:42:29+00:00",
        "derived_identifiers": {"gb_coh": "00464777"},
        "sources_applicable": [
            "companies_house", "opencorporates", "opensanctions", "wikirate", "ted_eu", "find_tender_uk",
            "climatetrace",
        ],
        "hits": [
            _hit("gleif", LEI, identifiers={"lei": LEI}),
            _hit("companies_house", "00464777", identifiers={"gb_coh": "00464777"}),
            _hit("opencorporates", "gb/00464777"),
            _hit("wikirate", "5568", raw={"wikirate_url": "https://wikirate.org/company/5568"}),
            _hit("find_tender_uk", "00464777", raw={"link": "https://www.find-tender.service.gov.uk/Search"}),
        ],
        "errors": {"ted_eu": "HTTP 503", "opencorporates": "ReadTimeout"},
        "source_liveness": {
            "companies_house": {"liveness": "live", "retrieved_at": "2026-12-29T12:42:11Z", "source_as_of": None},
            "find_tender_uk": {
                "liveness": "snapshot", "retrieved_at": "2026-12-27T14:06:56Z",
                "source_as_of": "2026-12-26T11:30:46Z",
            },
            "opensanctions": {"liveness": "snapshot", "retrieved_at": "2026-12-29T00:00:00Z"},
            "climatetrace": {"liveness": "stub", "retrieved_at": None, "source_as_of": None},
        },
        "bods": [
            _entity("opencorporates", "https://opencorporates.com/companies/gb/00464777", "00464777"),
            _entity("find_tender_uk", "https://www.find-tender.service.gov.uk/Search", "00464777"),
        ],
        "bods_issues": [], "license_notices": [], "cross_source_links": [], "risk_signals": [],
        **extra,
    }


def _rows(report: dict[str, Any], **kw: Any) -> dict[str, dict[str, Any]]:
    return {r["id"]: r for r in cr.source_rows(report, **kw)}


def test_one_row_per_source_asked_and_no_others() -> None:
    report = _report()
    assert list(_rows(report)) == report_coverage(report)["applicable_ids"]


def test_each_result_is_said_in_words() -> None:
    rows = {k: cr.row_words(v) for k, v in _rows(_report()).items()}
    assert rows["companies_house"]["result"] == "Record found"
    assert rows["opensanctions"]["result"] == "No record"
    assert rows["ted_eu"]["result"] == "Did not answer"
    assert rows["opencorporates"]["result"] == "Record found, but not all of it could be read"


def test_times_are_the_runs_own_and_a_gap_is_said() -> None:
    rows = {k: cr.row_words(v)["retrieved"] for k, v in _rows(_report()).items()}
    assert rows["companies_house"] == "29 Dec 2026, 12:42 UTC"
    assert rows["find_tender_uk"] == "27 Dec 2026, 14:06 UTC (data as of 26 Dec 2026)"
    assert rows["opensanctions"] == "29 Dec 2026"  # a file's day, never "00:00 UTC"
    assert rows["climatetrace"] == rows["ted_eu"] == "Not recorded"


def test_a_link_is_called_a_record_only_when_it_names_the_record() -> None:
    rows = {k: cr.row_words(v) for k, v in _rows(_report()).items()}
    assert (rows["companies_house"]["link_kind"], rows["companies_house"]["link"]) == (
        "Record", "https://find-and-update.company-information.service.gov.uk/company/00464777",
    )
    assert rows["gleif"]["link"] == f"https://www.gleif.org/lei/{LEI}"
    assert rows["opencorporates"]["link"].endswith("/gb/00464777")
    assert rows["wikirate"]["link"].endswith("/company/5568")
    # A search form and a source with nothing on the company get the website.
    assert rows["find_tender_uk"]["link_kind"] == rows["opensanctions"]["link_kind"] == "Source website"


@pytest.mark.parametrize("build", [build_report_html, build_report_markdown])
def test_reports_carry_the_section(build: Any) -> None:
    text = build(_report())
    assert "About this check" in text
    assert text.count("29 Dec 2026, 12:42 UTC") >= 3  # cover, facts, Companies House
    assert f"LEI {LEI}" in text
    for sid in report_coverage(_report())["applicable_ids"]:
        assert REGISTRY[sid].info.name in text


def test_a_company_with_no_lei_names_its_register_number() -> None:
    report = _report(lei=None, scheme="GB-COH", id="OC346224", legal_name="METASTAR INVEST LLP")
    assert ("Identifier searched", "GB-COH OC346224") in cr.facts(report)
    assert "gleif" not in {r["id"] for r in cr.source_rows({**report, "hits": []})}


def test_sources_left_out_are_named() -> None:
    report = _report(on_demand_sources=[{"source_id": "paid", "source_name": "Paid Register"}])
    assert "Not asked, because they are read only on request: Paid Register." in build_report_markdown(report)


def test_the_keep_line_states_the_instances_own_retention(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = get_settings().model_copy(
        update={"saved_reports_db_file": "/x.sqlite", "saved_reports_retention_days": 30}
    )
    monkeypatch.setattr("opencheck.config.get_settings", lambda: settings)
    assert cr.keep_line() == (
        "Download and keep this file in your own records. "
        "OpenCheck deletes saved reports after 30 days unless extended."
    )
    off = settings.model_copy(update={"saved_reports_db_file": None})
    monkeypatch.setattr("opencheck.config.get_settings", lambda: off)
    assert cr.keep_line() == "Download and keep this file in your own records."


def test_a_saved_report_states_its_own_version_and_licence() -> None:
    saved = {
        "generator_version": "2026.9.1", "expires_at": "2027-03-29T12:00:00Z",
        "licensing": {"per_source": [{"source_id": "companies_house", "license": "OLD-1.0"}]},
    }
    assert ("OpenCheck version", "2026.9.1") in cr.facts(_report(), saved)
    assert _rows(_report(), saved=saved)["companies_house"]["license"] == "OLD-1.0"


# ---- the manifest ---------------------------------------------------------------


def _unzip(content: bytes) -> dict[str, bytes]:
    zf = zipfile.ZipFile(io.BytesIO(content))
    return {n.split("/", 1)[1]: zf.read(n) for n in zf.namelist()}


def _check_digests(files: dict[str, bytes]) -> dict[str, Any]:
    manifest = json.loads(files["manifest.json"])
    assert set(manifest["files"]) == set(files) - {"manifest.json"}
    for name, entry in manifest["files"].items():
        assert entry == {"sha256": hashlib.sha256(files[name]).hexdigest(), "bytes": len(files[name])}
    return manifest


@pytest.mark.parametrize("params, depth", [({}, 5), ({"deepen_top": 2}, 2)])
def test_the_manifest_lists_the_sources_asked(
    monkeypatch: pytest.MonkeyPatch, params: dict[str, int], depth: int
) -> None:
    from opencheck.app import app

    async def held(*, lei: str, deepen_top: int = 5, refresh: bool = False) -> LookupResponse:
        return LookupResponse(**_report(bods=[]))

    monkeypatch.setattr(export_mod, "_lookup_impl", held)
    r = TestClient(app).get("/export", params={"lei": LEI, "format": "zip", **params})
    assert r.status_code == 200, r.text
    manifest = _check_digests(_unzip(r.content))
    assert [s["id"] for s in manifest["sources_consulted"]] == report_coverage(_report())["applicable_ids"]
    assert manifest["deepen_top"] == depth
    assert manifest["run_completed_at"] == "2026-12-29T12:42:29+00:00"


def test_a_free_text_export_lists_the_sources_that_were_searched(monkeypatch: pytest.MonkeyPatch) -> None:
    from opencheck.app import app

    async def searched(q: str, kind: SearchKind, deepen_top: int) -> ReportResponse:
        keep = {k: v for k, v in _report(bods=[], hits=[], errors={}).items() if k in ReportResponse.model_fields}
        return ReportResponse(**{**keep, "query": q})

    monkeypatch.setattr(export_mod, "_build_report", searched)
    r = TestClient(app).get("/export", params={"q": "asda", "kind": "person", "format": "zip"})
    assert r.status_code == 200, r.text
    manifest = _check_digests(_unzip(r.content))
    people = [sid for sid, a in REGISTRY.items() if SearchKind.PERSON in a.info.supports]
    assert [s["id"] for s in manifest["sources_consulted"]] == people
    assert len(people) < len(REGISTRY)
    assert manifest["deepen_top"] == 3


def test_the_network_zip_hashes_its_files() -> None:
    files = _unzip(export_mod._build_network_zip([], slug="x", stamp="20261229"))
    _check_digests(files)
    assert re.fullmatch(r"[0-9a-f]{64}", json.loads(files["manifest.json"])["files"]["bods.json"]["sha256"])
