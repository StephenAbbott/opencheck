"""RÚZ Slovakia — the Register of Financial Statements (Register účtovných
závierok), published by the Ministry of Finance of the Slovak Republic.

Fixtures in ``tests/fixtures/ruz_slovakia/responses.json`` are real answers
from the RÚZ Open API captured on 1 Dec 2026, with every report's table data
cut to one zero (the adapter never reads it): SLOVNAFT, a.s. (IČO 31322832,
one live unit plus a deleted duplicate, IFRS statements with auditor's
reports, annual reports) and TimeTax Group, s. r. o. (IČO 55369405, a micro
company filing the "Úč MUJ" template).

Stephen's decisions (1 Dec 2026, the RÚZ ticket): its own source; filing facts
only, never a figure; the register's PDFs linked; live, cached a day; one
identity-only entity statement in BODS.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import httpx
import pytest
from pytest_httpx import HTTPXMock

from opencheck import degradation
from opencheck.bods.mapper import map_ruz_slovakia
from opencheck.cache import Cache
from opencheck.config import get_settings
from opencheck.disclosure import DISCLOSES
from opencheck.findings import MAX_FINDING_CHARS, finding_ruz_slovakia
from opencheck.knowability import BANNED_VOCABULARY
from opencheck.routers.hit_builders import _bh_ruz_slovakia, _LookupCtx
from opencheck.sources import REGISTRY
from opencheck.sources.documents import DOCUMENT_HOSTS
from opencheck.sources.ruz_slovakia import (
    API_BASE,
    RuzSlovakiaAdapter,
    documents,
    period_words,
    template_words,
)
from opencheck.sources.schemas.ruz_slovakia import RuzSlovakiaBundle

_RESPONSES: dict[str, Any] = json.loads(
    (Path(__file__).parent / "fixtures" / "ruz_slovakia" / "responses.json").read_text(encoding="utf-8")
)

SLOVNAFT = "31322832"
TIMETAX = "55369405"


@pytest.fixture
def live(monkeypatch, tmp_path):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _answer(request: httpx.Request) -> httpx.Response:
    url = unquote(str(request.url))
    assert url.startswith(API_BASE), url
    key = url[len(API_BASE):]
    if key in _RESPONSES:
        return httpx.Response(200, json=_RESPONSES[key])
    if key.startswith("/uctovne-jednotky?"):
        return httpx.Response(200, json={"id": [], "existujeDalsieId": False})
    return httpx.Response(404, json={"error": "not in fixture"})


def _mock_register(httpx_mock: HTTPXMock) -> None:
    httpx_mock.add_callback(_answer, is_reusable=True, is_optional=True)


async def _fetch(httpx_mock: HTTPXMock, ico: str) -> dict[str, Any]:
    _mock_register(httpx_mock)
    return await RuzSlovakiaAdapter().fetch(ico)


# ---------------------------------------------------------------------------
# The bundle: identity and filing facts, never a figure
# ---------------------------------------------------------------------------


async def test_slovnaft_skips_the_deleted_duplicate_and_reads_the_latest_year(
    live, httpx_mock: HTTPXMock
) -> None:
    bundle = await _fetch(httpx_mock, SLOVNAFT)
    assert bundle["unit"]["id"] == 449752
    assert bundle["unit"]["nazovUJ"] == "SLOVNAFT, a.s."
    assert bundle["units_under_ico"] == 1
    accounts = bundle["accounts"]
    assert accounts["status"] == "filed"
    assert (accounts["period_from"], accounts["period_to"]) == ("2025-01", "2025-12")
    assert accounts["filed"] == "2026-06-30"
    assert accounts["ifrs"] is True
    assert accounts["auditor_report"] is True
    assert accounts["statements_total"] == 23
    assert accounts["annual_report"]["period_to"] == "2025-12"
    # Three statements and two annual reports read, no more.
    periods = {f["period_to"] for f in bundle["filings"]}
    assert periods == {"2023-12", "2024-12", "2025-12"}


async def test_no_figure_and_no_ownership_class_reach_the_bundle(live, httpx_mock: HTTPXMock) -> None:
    bundle = await _fetch(httpx_mock, SLOVNAFT)
    text = json.dumps(bundle, ensure_ascii=False)
    for key in ("obsah", "tabulky", "velkostOrganizacie", "druhVlastnictva", "skNace", "dic"):
        assert f'"{key}"' not in text, key


def test_the_schema_refuses_a_table() -> None:
    with pytest.raises(ValueError):
        RuzSlovakiaBundle.model_validate({
            "source_id": "ruz_slovakia",
            "ico": SLOVNAFT,
            "unit": {"id": 1},
            "accounts": {"status": "filed"},
            "filings": [{"kind": "accounts", "title": "x", "public": True, "tabulky": []}],
        })


async def test_a_micro_company_files_the_muj_template(live, httpx_mock: HTTPXMock) -> None:
    bundle = await _fetch(httpx_mock, TIMETAX)
    accounts = bundle["accounts"]
    assert accounts["status"] == "filed"
    assert accounts["period_to"] == "2025-12"
    assert accounts["ifrs"] is False
    assert "annual_report" not in accounts
    titles = {f["title"] for f in bundle["filings"]}
    assert "Financial statements (Úč MUJ) 2025" in titles


async def test_an_ico_the_register_lacks_is_a_note_card(live, httpx_mock: HTTPXMock) -> None:
    bundle = await _fetch(httpx_mock, "57981234")
    assert bundle["not_found"] is True
    hit = _bh_ruz_slovakia(bundle, "57981234", _LookupCtx(lei="X", legal_name="NEW s.r.o."))
    assert hit.identifiers == {}
    assert hit.raw["not_found"] is True
    assert "No accounting unit" in (hit.finding or "")
    assert list(map_ruz_slovakia(bundle)) == []


async def test_a_failed_filings_read_is_a_degradation_and_not_cached(
    live, httpx_mock: HTTPXMock
) -> None:
    def answer(request: httpx.Request) -> httpx.Response:
        url = unquote(str(request.url))
        if "/uctovna-zavierka?" in url or "/vyrocna-sprava?" in url:
            return httpx.Response(503)
        return _answer(request)

    httpx_mock.add_callback(answer, is_reusable=True, is_optional=True)
    with degradation.recording() as records:
        bundle = await RuzSlovakiaAdapter().fetch(TIMETAX)
    assert bundle["accounts"]["status"] == "unavailable"
    assert bundle["filings"] == []
    assert any(r.source_id == "ruz_slovakia" and r.check == degradation.CHECK_SOURCE_READ for r in records)
    assert finding_ruz_slovakia(bundle) == "Financial statements not read."
    assert Cache().get_payload(f"ruz_slovakia/bundle-v1/{TIMETAX}", max_age_days=1) is None


async def test_the_unit_read_failing_raises(live, httpx_mock: HTTPXMock) -> None:
    httpx_mock.add_response(status_code=500, is_reusable=True)
    with pytest.raises(httpx.HTTPStatusError):
        await RuzSlovakiaAdapter().fetch(SLOVNAFT)


async def test_offline_is_a_stub(monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    get_settings.cache_clear()
    try:
        bundle = await RuzSlovakiaAdapter().fetch(SLOVNAFT)
    finally:
        get_settings.cache_clear()
    assert bundle["is_stub"] is True


# ---------------------------------------------------------------------------
# Documents: the register's own PDFs, linked never fetched
# ---------------------------------------------------------------------------


async def test_documents_are_the_registers_own_pdfs(live, httpx_mock: HTTPXMock) -> None:
    bundle = await _fetch(httpx_mock, SLOVNAFT)
    docs = documents(bundle)
    assert docs
    assert all(d.url.startswith("https://www.registeruz.sk/cruz-public/domain/financialreport/") for d in docs)
    assert all(d.format == "pdf" for d in docs)
    assert DOCUMENT_HOSTS["ruz_slovakia"] == frozenset({"www.registeruz.sk"})
    titles = [d.title for d in docs]
    assert "Auditor's report 2025" in titles
    assert "IFRS financial statements 2025" in titles
    assert "Annual report 2025" in titles
    hit = _bh_ruz_slovakia(bundle, SLOVNAFT, _LookupCtx(lei="213800SQ8HA3IZPO1G03"))
    assert hit.identifiers == {"sk_ico": SLOVNAFT}
    assert len(hit.documents) <= 10
    assert hit.documents_total == len(docs)


def test_a_non_public_filing_is_counted_never_linked() -> None:
    bundle = {
        "filings": [
            {"kind": "accounts", "title": "Financial statements 2025", "public": False, "url": None},
        ]
    }
    assert documents(bundle) == []


# ---------------------------------------------------------------------------
# Words
# ---------------------------------------------------------------------------


def test_period_and_template_words() -> None:
    assert period_words("2025-01", "2025-12") == "2025"
    assert period_words("2024-07", "2025-06") == "07/2024–06/2025"
    assert template_words("Správa audítora") == ("filing", "Auditor's report")
    assert template_words("IFRS účtovná závierka") == ("accounts", "IFRS financial statements")


async def test_the_finding_states_filing_facts_only(live, httpx_mock: HTTPXMock) -> None:
    bundle = await _fetch(httpx_mock, SLOVNAFT)
    sentence = finding_ruz_slovakia(bundle) or ""
    assert sentence == "Latest financial statements for 2025 filed 30 June 2026; IFRS; auditor's report attached; annual report filed for 2025."
    assert len(sentence) <= MAX_FINDING_CHARS
    lowered = sentence.lower()
    for word in BANNED_VOCABULARY:
        assert word not in lowered.split(), word


def test_no_statements_yet_is_said() -> None:
    sentence = finding_ruz_slovakia({
        "unit": {"id": 1, "nazovUJ": "X"},
        "accounts": {"status": "none", "statements_total": 0, "annual_reports_total": 0},
        "filings": [],
    })
    assert sentence == "No financial statements filed yet."


# ---------------------------------------------------------------------------
# BODS: one identity-only entity statement
# ---------------------------------------------------------------------------


async def test_map_is_one_identity_only_entity_statement(live, httpx_mock: HTTPXMock) -> None:
    bundle = await _fetch(httpx_mock, SLOVNAFT)
    statements = list(map_ruz_slovakia(bundle))
    assert len(statements) == 1
    rd = statements[0]["recordDetails"]
    assert rd["name"] == "SLOVNAFT, a.s."
    assert rd["identifiers"] == [{
        "id": SLOVNAFT,
        "scheme": "SK-ICO",
        "schemeName": "Identifikačné číslo organizácie — IČO (Slovakia)",
    }]
    assert rd["foundingDate"] == "1992-05-01"
    assert rd["jurisdiction"]["code"] == "SK"
    assert "82107 Bratislava" in rd["addresses"][0]["address"]
    assert statements[0]["source"]["url"].startswith("https://www.registeruz.sk/")


def test_a_dissolved_unit_carries_its_dissolution_date() -> None:
    statements = list(map_ruz_slovakia({
        "source_id": "ruz_slovakia",
        "ico": "12345678",
        "unit": {"id": 9, "ico": "12345678", "nazovUJ": "Old s.r.o.", "datumZrusenia": "2020-03-31"},
        "accounts": {"status": "none"},
        "filings": [],
        "link": "https://www.registeruz.sk/cruz-public/domain/accountingentity/show/9",
    }))
    assert statements[0]["recordDetails"]["dissolutionDate"] == "2020-03-31"


# ---------------------------------------------------------------------------
# Wiring
# ---------------------------------------------------------------------------


def test_registered_on_the_ico_and_not_an_ownership_source() -> None:
    adapter = REGISTRY["ruz_slovakia"]
    assert adapter.lookup_dispatch_keys == ("sk_ico",)
    assert adapter.info.license == "CC0-1.0"
    assert adapter.info.country == "SK"
    assert "ruz_slovakia" not in DISCLOSES
