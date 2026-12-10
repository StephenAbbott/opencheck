"""The plugin's own behaviour: what its API answers becomes."""

from __future__ import annotations

import httpx
import pytest
import respx

from opencheck import degradation
from opencheck.config import get_settings
from opencheck.sources.base import RegistrationKey

from opencheck_acme import plugin
from opencheck_acme.adapter import API_BASE, api_number


@pytest.fixture
def live(monkeypatch):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("ACME_REGISTRY_API_KEY", "test-key")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _key(**kw) -> RegistrationKey:
    base = dict(country="GB", number="102498", ra_code="RA000585", lei="5493000IBP32UQZ0KL24",
                derived=(("gb_coh", "00102498"), ("lei", "5493000IBP32UQZ0KL24")))
    base.update(kw)
    return RegistrationKey(**base)


def test_a_uk_number_is_asked_for_as_companies_house_wrote_it():
    assert api_number(_key(), "GB", "102498") == "00102498"
    assert api_number(None, "FR", "552 032 534") == "552032534"


@respx.mock
async def test_a_record_is_read_and_mapped(live):
    company = plugin.sample_bundle()["company"]
    route = respx.get(f"{API_BASE}/companies/GB/00102498").mock(
        return_value=httpx.Response(200, json=company)
    )
    bundle = await plugin.adapter.fetch("GB:102498", registration=_key())
    assert route.called and route.calls[0].request.headers["X-Api-Key"] == "test-key"
    assert bundle["company"]["name"] == "Example Holdings Limited"
    assert not bundle["is_stub"]


@respx.mock
async def test_a_404_is_no_record_and_no_failure(live):
    respx.get(f"{API_BASE}/companies/FR/552032534").mock(return_value=httpx.Response(404))
    with degradation.recording() as degraded:
        bundle = await plugin.adapter.fetch("FR:552032534")
    assert bundle.get("not_found") and bundle["is_stub"]
    assert degraded == []


@respx.mock
async def test_a_failure_is_said_and_not_kept(live):
    respx.get(f"{API_BASE}/companies/DE/HRB1").mock(return_value=httpx.Response(503))
    with degradation.recording() as degraded:
        bundle = await plugin.adapter.fetch("DE:HRB1")
    assert bundle["is_stub"] and not bundle.get("not_found")
    assert [d.source_id for d in degraded] == ["acme_registry"]


async def test_a_country_the_api_does_not_cover_is_not_asked():
    bundle = await plugin.adapter.fetch("US:123")
    assert bundle["is_stub"]
