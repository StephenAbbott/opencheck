"""The licence verdict covers the sources the risk signals quote.

The ticket (22 Dec 2026): Synergy Realty Network OÜ read "Safe for commercial
use" while three of its signals quoted OpenSanctions (CC BY-NC) records about
related parties. OpenSanctions held nothing on the company itself, and only
sources with a record of it were counted. Every test here is that shape: a
related-party match is the only OpenSanctions content in the answer.
"""

from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from opencheck import batch as _batch
from opencheck.app import app
from opencheck.config import get_settings
from opencheck.licensing import answer_source_ids, signal_source_ids
from opencheck.mcp import shaping
from opencheck.risk import RiskSignal
from opencheck.routers import lookup as lookup_mod
from opencheck.routers.batch import build_batch_zip

LEI = "2138000000000000Z933"  # no such company: no curated source lists it
SAFE = "Safe for commercial use"


@pytest.fixture(autouse=True)
def _offline(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    # As in test_lookup_pipeline: no GEM download mid-test.
    import opencheck.sources.climatetrace as _ct

    monkeypatch.setattr(_ct, "_lei_index", {})
    monkeypatch.setattr(_ct, "_entity_index", {})
    get_settings.cache_clear()
    bundle = tmp_path / "cache" / "bods_data" / "gleif" / f"{LEI}.jsonl"
    bundle.parent.mkdir(parents=True)
    bundle.write_text(json.dumps({
        "statementId": "e-subject",
        "recordType": "entity",
        "recordDetails": {
            "name": "Bundle Co P.L.C.",
            "jurisdiction": {"name": "United Kingdom", "code": "GB"},
            "identifiers": [{"id": LEI, "scheme": "XI-LEI"}],
        },
    }) + "\n")
    yield
    get_settings.cache_clear()


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def _screen(monkeypatch, *signals: RiskSignal) -> None:
    async def screened(*_a, **_k):
        return list(signals)

    monkeypatch.setattr(lookup_mod, "assess_cross_source_names", screened)


RELATED = RiskSignal(
    code="RELATED_SANCTIONED",
    confidence="medium",
    summary="A related party matches a sanctions record.",
    source_id="opensanctions",
    hit_id="NK-related",
    evidence={"subject_statement_id": "e-subject", "search_name": "Someone"},
)


def test_signal_sources_include_merged_and_collapsed_ones() -> None:
    signals = [
        {"source_id": "wikidata", "evidence": {"reported_by": ["wikidata", "sec_edgar"]}},
        {"source_id": "openaleph", "evidence": {"also_reported_by": [{"source_id": "opensanctions"}]}},
        {"source_id": "opencheck", "evidence": None},  # computed here: not a source
    ]
    assert signal_source_ids(signals) == ["openaleph", "opensanctions", "sec_edgar", "wikidata"]
    assert signal_source_ids(None) == []
    assert answer_source_ids(["gleif", None], signals[:1]) == ["gleif", "sec_edgar", "wikidata"]


def test_without_the_match_the_same_company_is_safe(client, monkeypatch) -> None:
    _screen(monkeypatch)
    body = client.get("/lookup", params={"lei": LEI}).json()
    assert body["license_notices"] == []
    shaped = shaping.shape_lookup(lookup_mod.LookupResponse.model_validate(body))
    assert shaped["licensing"]["headline"].startswith(SAFE)


def test_a_related_party_match_makes_every_answer_non_commercial(client, monkeypatch) -> None:
    _screen(monkeypatch, RELATED)
    body = client.get("/lookup", params={"lei": LEI}).json()
    # The premise: OpenSanctions returned no record of the company itself.
    assert not [h for h in body["hits"] if h["source_id"] == "opensanctions" and not h["is_stub"]]
    notice, = body["license_notices"]
    assert (notice["source_id"], notice["hit_id"]) == ("opensanctions", "NK-related")
    assert "CC-BY-NC-4.0" in notice["notice"]

    resp = lookup_mod.LookupResponse.model_validate(body)
    for answer in (shaping.shape_lookup(resp), shaping.shape_batch_row(resp)):
        assert answer["licensing"]["commercial_use"] == "no"
        assert any("OpenSanctions" in w for w in answer["licensing"]["warnings"])
    assert SAFE not in shaping.shape_lookup(resp)["summary"]

    r = client.get("/export", params={"lei": LEI, "format": "zip"})
    with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
        files = {n.rsplit("/", 1)[1]: zf.read(n).decode() for n in zf.namelist()}
    manifest = json.loads(files["manifest.json"])
    assert manifest["licensing"]["commercial_use"] == "no"
    assert "opensanctions" in manifest["contributing_source_ids"]
    assert "(`opensanctions`)" in files["LICENSES.md"] and SAFE not in files["LICENSES.md"]

    md = client.post("/export/markdown", json={"lei": LEI}).text
    assert "NOT for commercial use" in md and SAFE not in md


@pytest.mark.asyncio
async def test_the_batch_download_counts_the_match(monkeypatch) -> None:
    _screen(monkeypatch, RELATED)
    result = await _batch.collect_batch([LEI])
    assert "opensanctions" in result.contributing_ids
    assert [n["source_id"] for n in result.license_notices] == ["opensanctions"]
    body = build_batch_zip(result, parsed=_batch.parse_lei_list(LEI), stamp="20261222")
    with zipfile.ZipFile(io.BytesIO(body)) as zf:
        manifest = json.loads(zf.read("opencheck-batch-20261222/manifest.json"))
    assert manifest["licensing"]["commercial_use"] == "no"


def test_a_saved_report_freezes_the_same_verdict(client, monkeypatch) -> None:
    from opencheck.saved_reports import _contributing_ids

    _screen(monkeypatch, RELATED)
    body = client.get("/lookup", params={"lei": LEI}).json()
    assert "opensanctions" in _contributing_ids(lookup_mod.LookupResponse.model_validate(body))
