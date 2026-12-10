"""Acme Company Data: the adapter, the mapper and the hit builder.

Written by ``scripts/new_source.py``. The fixture is the example API's
answer; replace it with a real answer from your API (with personal data
replaced) when you replace the API calls. Every test here should still pass.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest
import respx

from opencheck import degradation, provenance
from opencheck.bods import map_acme_data
from opencheck.config import get_settings
from opencheck.sources import REGISTRY
from opencheck.sources.acme_data import API_BASE, AcmeDataAdapter

FIXTURE = Path(__file__).parent / "fixtures" / "acme_data" / "company.json"
LOOKUP_KEY = "984500EXAMPLE0ACME07"


@pytest.fixture
def answer() -> dict:
    return json.loads(FIXTURE.read_text())


@pytest.fixture
def live(monkeypatch, tmp_path):
    """Live mode with a key, and a cache of this test's own."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("ACME_DATA_API_KEY", "test-key")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_it_is_registered():
    assert isinstance(REGISTRY.get("acme_data"), AcmeDataAdapter)


@pytest.mark.asyncio
async def test_a_record_is_read_with_the_key_in_a_header(live, answer):
    with respx.mock:
        route = respx.get(f"{API_BASE}/companies").mock(
            return_value=httpx.Response(200, json=answer)
        )
        with provenance.recording() as rec:
            bundle = await AcmeDataAdapter().fetch(LOOKUP_KEY)
    assert bundle["is_stub"] is False
    assert bundle["company"]["name"] == "Example Industries PLC"
    request = route.calls.last.request
    assert request.headers["Authorization"] == "Bearer test-key"
    assert "test-key" not in str(request.url)
    # A read that went to the network is recorded as live, or the card says
    # "Placeholder data".
    assert rec.resolve().liveness == "live"


@pytest.mark.asyncio
async def test_no_record_is_an_answer_not_a_failure(live):
    with respx.mock, degradation.recording() as degraded:
        respx.get(f"{API_BASE}/companies").mock(
            return_value=httpx.Response(200, json={"data": []})
        )
        bundle = await AcmeDataAdapter().fetch(LOOKUP_KEY)
    assert bundle["not_found"] is True
    assert degraded == []


@pytest.mark.asyncio
async def test_a_failure_is_said_and_never_cached(live, answer):
    adapter = AcmeDataAdapter()
    with respx.mock, degradation.recording() as degraded:
        respx.get(f"{API_BASE}/companies").mock(return_value=httpx.Response(503))
        bundle = await adapter.fetch(LOOKUP_KEY)
    assert bundle["is_stub"] is True
    assert [d.reason for d in degraded] == ["upstream_error"]
    # The next call asks again rather than reading the failure back.
    with respx.mock:
        respx.get(f"{API_BASE}/companies").mock(
            return_value=httpx.Response(200, json=answer)
        )
        assert (await adapter.fetch(LOOKUP_KEY))["is_stub"] is False


@pytest.mark.asyncio
async def test_without_a_key_it_says_not_configured(monkeypatch):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.delenv("ACME_DATA_API_KEY", raising=False)
    get_settings.cache_clear()
    try:
        with degradation.recording() as degraded:
            bundle = await AcmeDataAdapter().fetch(LOOKUP_KEY)
    finally:
        get_settings.cache_clear()
    assert bundle["is_stub"] is True
    assert [d.reason for d in degraded] == ["not_configured"]


def _bods(answer: dict) -> list[dict]:
    bundle = {
        "source_id": "acme_data",
        "key": LOOKUP_KEY,
        "company": answer["data"][0],
        "legal_name": "",
        "is_stub": False,
    }
    read = provenance.Provenance(liveness="live", retrieved_at=datetime.now(timezone.utc))
    # A mapper's statements are dated by the read they come from, so map
    # inside its provenance, as the lookup does.
    with provenance.mapping_provenance(read):
        return list(map_acme_data(bundle))


def test_the_mapper_draws_the_company_and_its_shareholders(answer):
    statements = _bods(answer)
    kinds = [s["recordType"] for s in statements]
    assert kinds.count("entity") == 2
    assert kinds.count("person") == 1
    assert kinds.count("relationship") == 2
    subject = statements[0]
    assert subject["recordDetails"]["name"] == "Example Industries PLC"
    schemes = {i["scheme"] for i in subject["recordDetails"]["identifiers"]}
    assert schemes == {"XI-LEI", "REG-GB"}
    shares = sorted(
        i["share"]["exact"]
        for s in statements
        if s["recordType"] == "relationship"
        for i in s["recordDetails"]["interests"]
    )
    assert shares == [40.0, 60.0]
    # A shareholder is never asserted to be a beneficial owner.
    assert not any(
        i.get("beneficialOwnershipOrControl")
        for s in statements
        if s["recordType"] == "relationship"
        for i in s["recordDetails"]["interests"]
    )


def test_relationships_name_parties_by_record_id(answer):
    statements = _bods(answer)
    record_ids = {s["recordId"] for s in statements if s["recordType"] != "relationship"}
    for rel in (s for s in statements if s["recordType"] == "relationship"):
        assert rel["recordDetails"]["subject"] in record_ids
        assert rel["recordDetails"]["interestedParty"] in record_ids


def test_a_stub_maps_to_nothing():
    assert list(map_acme_data({"source_id": "acme_data", "is_stub": True})) == []


def test_the_hit_builder_names_only_what_the_source_states(answer):
    from opencheck.routers.hit_builders import _bh_acme_data, _LookupCtx

    ctx = _LookupCtx(lei="984500EXAMPLE0ACME07")
    bundle = {"company": answer["data"][0], "is_stub": False}
    hit = _bh_acme_data(bundle, LOOKUP_KEY, ctx)
    assert hit.name == "Example Industries PLC"
    assert hit.identifiers["acme_data_id"] == "c-0001"
    # The LEI is on the hit because the source's own record carries it.
    assert hit.identifiers["lei"] == "984500EXAMPLE0ACME07"
