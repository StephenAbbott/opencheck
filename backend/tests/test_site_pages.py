"""The SPA's pages as crawlers read them, the site sitemap, llms.txt and the
robots.txt changes that go with them (opencheck/site_pages.py)."""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from opencheck import site_pages
from opencheck.app import app
from opencheck.knowability_pages import recorded_paths

REPO = Path(__file__).resolve().parents[2]
INDEX_HTML = (REPO / "frontend" / "index.html").read_text(encoding="utf-8")
VIEWS_TS = (REPO / "frontend" / "src" / "lib" / "views.ts").read_text(encoding="utf-8")
SITE = "https://opencheck.world"


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def _head(page: str, pattern: str) -> list[str]:
    return re.findall(pattern, page)


@pytest.mark.parametrize("page", site_pages.PAGES, ids=lambda p: p.path)
def test_every_page_gets_its_own_head(page: site_pages.SitePage) -> None:
    out = site_pages.render_shell(INDEX_HTML, page.path, SITE)
    assert out is not None
    url = SITE + page.path
    assert f"<title>{page.title}</title>" in out
    assert _head(out, r'<link rel="canonical" href="([^"]*)"') == [url]
    assert _head(out, r'<meta property="og:url" content="([^"]*)"') == [url]
    for tag in ('name="description"', 'property="og:description"', 'name="twitter:description"'):
        assert f'<meta {tag} content="{page.description.replace(chr(39), "&#x27;")}"' in out
    for tag in ('property="og:title"', 'name="twitter:title"'):
        assert f'<meta {tag} content="{page.title}"' in out
    # Nothing of the homepage's head is left behind.
    assert 'href="https://opencheck.world/"' not in out
    # The app is the same; only the empty mount point gained the page's text.
    body = out.split("</head>")[1]
    before, after = INDEX_HTML.split("</head>")[1].split(site_pages.ROOT_DIV)
    assert body.startswith(before + '<div id="root"><div class="oc-static">')
    assert body.endswith("</div></div>" + after)
    assert '<div class="oc-static">' in body


def test_every_head_tag_pattern_matches_the_real_shell() -> None:
    """A renamed tag in index.html must fail here, not silently keep the
    homepage's value."""
    for pattern, _ in site_pages._HEAD_TAGS:
        assert re.search(pattern, INDEX_HTML), pattern


def test_reports_and_unknown_paths_get_no_page_of_their_own() -> None:
    for path in ("/report/abc", "/entity-ish", "/features/extra"):
        assert site_pages.render_shell(INDEX_HTML, path, SITE) is None


def test_the_homepage_keeps_its_head_and_gains_its_text() -> None:
    out = site_pages.render_shell(INDEX_HTML, "/", SITE)
    assert out is not None
    assert out.split("</head>")[0].startswith(INDEX_HTML.split("</head>")[0])
    assert '<div class="oc-static"><h1>OpenCheck</h1>' in out
    assert site_pages.page_for("features") is site_pages.page_for("/features/")


def test_titles_match_the_frontend() -> None:
    """The server's titles are the ones the app sets in document.title."""
    block = VIEWS_TS.split("export const VIEW_DOCUMENT_TITLES", 1)[1].split("};", 1)[0]
    titles = dict(re.findall(r'(\w+): "([^"]+)"', block))
    paths = dict(re.findall(r'if \(v === "(\w+)"\) return "(/[^"]*)"', VIEWS_TS))
    assert {paths[v]: t for v, t in titles.items()} == {
        p.path: p.title for p in site_pages.PAGES
    }


def test_the_site_sitemap_lists_every_page(client: TestClient) -> None:
    r = client.get("/sitemap.xml")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("application/xml")
    ns = {"s": "http://www.sitemaps.org/schemas/sitemap/0.9"}
    locs = [e.text for e in ET.fromstring(r.content).findall("s:url/s:loc", ns)]
    assert locs[0] == f"{SITE}/"
    assert set(locs) == {f"{SITE}/", f"{SITE}/blog"} | {SITE + p.path for p in site_pages.PAGES} | {
        SITE + p for p in recorded_paths()
    }


def test_llms_txt_names_the_pages_and_the_mcp_server(client: TestClient) -> None:
    r = client.get("/llms.txt")
    assert r.status_code == 200  # not swallowed by the IndexNow /{key}.txt route
    assert r.headers["content-type"].startswith("text/markdown")
    text = r.text
    assert text.startswith("# OpenCheck\n\n> ")
    assert "/.well-known/mcp.json" in text and "/mcp" in text
    for page in site_pages.PAGES:
        assert f"]({SITE}{page.path})" in text
    assert not re.search(r"\b\d{2,}\s+(sources|registers|datasets)\b", text)


def test_robots_lets_link_previews_read_share_pages(client: TestClient) -> None:
    text = client.get("/robots.txt").text
    assert "Disallow: /share" not in text
    assert "Allow: /share/" in text
    assert f"Sitemap: {SITE}/sitemap.xml" in text
    # The live lookup paths stay closed.
    for path in ("/lookup", "/lookup-stream", "/batch-stream", "/saved-reports", "/mcp"):
        assert f"Disallow: {path}\n" in text


def test_share_pages_stay_out_of_search_results(client: TestClient) -> None:
    """Allowing /share/ is for link previews only: the page says noindex."""
    from opencheck.routers import share

    src = Path(share.__file__).read_text(encoding="utf-8")
    assert src.count('<meta name="robots" content="noindex') == 2


def test_the_page_text_is_hidden_from_a_browser_that_runs_javascript() -> None:
    """The text inside ``#root`` is for readers that run no JavaScript. A
    browser that does must not show it before the app mounts (the homepage
    flashed it on refresh), so the head hides it before the body is parsed,
    and shows it again only if the app never mounts."""
    out = site_pages.render_shell(INDEX_HTML, "/", SITE)
    assert out is not None
    head, body = out.split("</head>", 1)
    assert ".oc-js .oc-static{display:none}" in head
    assert "classList.add('oc-js')" in head
    assert "classList.remove('oc-js')" in head
    assert str(site_pages.STATIC_REVEAL_AFTER_MS) in head
    # Hidden by a class only: the text itself is still in the HTML.
    assert '<div class="oc-static"><h1>OpenCheck</h1>' in body
    assert "<noscript" not in body
