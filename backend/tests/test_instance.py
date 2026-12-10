"""The instance's name and what follows from it (opencheck/instance.py)."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from starlette.applications import Starlette
from starlette.responses import HTMLResponse, JSONResponse, PlainTextResponse
from starlette.routing import Route

from opencheck import instance
from opencheck.app import app
from opencheck.config import get_settings
from opencheck.sources import REGISTRY

PAGE = (
    "<!doctype html><html><head><title>Acme Ltd - OpenCheck</title>"
    '<meta property="og:site_name" content="OpenCheck">'
    '<meta property="og:title" content="OpenCheck — See who owns a company" />'
    '<meta name="description" content="OpenCheck is a free, open-source tool.">'
    "</head><body>"
    '<header><a href="https://example.org/">OpenCheck</a><span>tagline</span></header>'
    "<p>OpenCheck reads the register.</p></body></html>"
)


@pytest.fixture
def named(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("OPENCHECK_INSTANCE_NAME", "Acme Data")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(autouse=True)
def _fresh_settings() -> Iterator[None]:
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_the_default_is_the_reference_instance() -> None:
    assert instance.name() == "OpenCheck"
    assert instance.is_reference()
    assert instance.powered_by() is None
    assert instance.blog_enabled()
    assert instance.analytics_endpoint() == instance.REFERENCE_ANALYTICS
    assert instance.rebrand_html(PAGE) == PAGE


def test_a_blank_name_is_the_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_INSTANCE_NAME", "   ")
    get_settings.cache_clear()
    assert instance.is_reference()


def test_a_named_instance_is_powered_by_opencheck(named: None) -> None:
    assert instance.name() == "Acme Data"
    assert not instance.is_reference()
    assert instance.powered_by() == "Acme Data, powered by OpenCheck"


def test_the_blog_and_analytics_stay_with_the_reference_instance(named: None) -> None:
    assert not instance.blog_enabled()
    assert instance.analytics_endpoint() == ""


def test_a_named_instance_may_switch_them_on(
    named: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENCHECK_BLOG", "on")
    monkeypatch.setenv("OPENCHECK_GOATCOUNTER_ENDPOINT", "https://acme.goatcounter.com/count")
    get_settings.cache_clear()
    assert instance.blog_enabled()
    assert instance.analytics_endpoint() == "https://acme.goatcounter.com/count"


def test_the_reference_instance_may_switch_the_blog_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_BLOG", "off")
    get_settings.cache_clear()
    assert not instance.blog_enabled()


def test_rebranding_touches_brand_places_only(named: None) -> None:
    out = instance.rebrand_html(PAGE)
    assert "<title>Acme Ltd - Acme Data</title>" in out
    assert '<meta property="og:site_name" content="Acme Data">' in out
    assert 'content="Acme Data — See who owns a company"' in out
    # A sentence about the software keeps the software's name.
    assert 'content="OpenCheck is a free, open-source tool."' in out
    assert "<p>OpenCheck reads the register.</p>" in out
    # The header names the instance and says what it is built on.
    assert '<a href="https://example.org/">Acme Data</a>' in out
    assert "Acme Data, powered by OpenCheck" in out
    assert instance.PROJECT_URL in out


def test_a_name_is_escaped(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_INSTANCE_NAME", 'A & B "Data"')
    get_settings.cache_clear()
    out = instance.rebrand_html(PAGE)
    assert "<title>Acme Ltd - A &amp; B &quot;Data&quot;</title>" in out


def _mini_app() -> Starlette:
    async def page(request: object) -> HTMLResponse:
        return HTMLResponse(PAGE)

    async def data(request: object) -> JSONResponse:
        return JSONResponse({"title": "OpenCheck"})

    async def text(request: object) -> PlainTextResponse:
        return PlainTextResponse("OpenCheck")

    mini = Starlette(routes=[Route("/p", page), Route("/j", data), Route("/t", text)])
    mini.add_middleware(instance.InstanceBrandMiddleware)
    return mini


def test_the_middleware_rewrites_html_only(named: None) -> None:
    client = TestClient(_mini_app())
    page = client.get("/p")
    assert "<title>Acme Ltd - Acme Data</title>" in page.text
    assert int(page.headers["content-length"]) == len(page.content)
    assert client.get("/j").json() == {"title": "OpenCheck"}
    assert client.get("/t").text == "OpenCheck"


def test_the_middleware_passes_through_on_the_reference_instance() -> None:
    assert TestClient(_mini_app()).get("/p").text == PAGE


def test_the_instance_endpoint(named: None) -> None:
    body = TestClient(app).get("/instance").json()
    assert body["name"] == "Acme Data"
    assert body["reference"] is False
    assert body["powered_by"] == "Acme Data, powered by OpenCheck"
    assert body["project_url"] == instance.PROJECT_URL
    assert body["features"] == {"blog": False, "analytics": False}
    assert body["source_count"] == len(REGISTRY)


def test_a_named_instance_serves_no_blog_and_lists_none(named: None) -> None:
    client = TestClient(app)
    assert client.get("/blog").status_code == 404
    assert client.get("/blog/feed.xml").status_code == 404
    assert "/blog" not in client.get("/sitemap.xml").text
    assert "/blog" not in client.get("/robots.txt").text
    llms = client.get("/llms.txt").text
    assert "/blog" not in llms
    assert llms.startswith("# Acme Data, powered by OpenCheck")


def test_the_reference_instance_still_lists_its_blog() -> None:
    client = TestClient(app)
    assert client.get("/blog").status_code == 200
    assert "/blog" in client.get("/sitemap.xml").text
    assert "Sitemap: https://opencheck.world/blog/sitemap.xml" in client.get("/robots.txt").text


def test_the_share_card_names_the_instance_and_its_address(
    named: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from opencheck import og_image

    monkeypatch.setenv("OPENCHECK_FRONTEND_ORIGIN", "https://check.acme.example/")
    get_settings.cache_clear()
    assert instance.site_host() == "check.acme.example"
    alt = og_image.card_alt_text("SHELL PLC", "21380068P1DRHMJ8KU70", signals=None)
    assert alt.startswith("Acme Data shareable card")
    assert "check.acme.example" in alt
    assert "OpenCheck" not in alt and "opencheck.world" not in alt


def test_the_reference_share_card_is_unchanged() -> None:
    from opencheck import og_image

    assert instance.site_host() == "opencheck.world"
    alt = og_image.card_alt_text("SHELL PLC", "21380068P1DRHMJ8KU70", signals=None)
    assert alt.startswith("OpenCheck shareable card")
    assert "opencheck.world" in alt
