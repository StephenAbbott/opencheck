"""Agent readiness: Markdown pages, llms-full.txt, JSON-LD and the MCP server
card (the agent-readiness ticket, 4 Dec 2026)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from opencheck import mcp as mcp_pkg
from opencheck import site_markdown
from opencheck.app import app

REPO = Path(__file__).resolve().parents[2]
SITE = "https://opencheck.world"
API = "https://api.opencheck.world"


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def test_every_page_has_markdown_with_a_heading() -> None:
    for path in site_markdown.known_paths():
        md = site_markdown.page_markdown(path, SITE, API)
        assert md and md.lstrip().startswith("# "), path
        html = site_markdown.page_html(path, SITE, API)
        assert html and "<h1>" in html, path


def test_markdown_names_round_trip() -> None:
    for path in site_markdown.known_paths():
        name = site_markdown.markdown_path(path).lstrip("/").removesuffix(".md")
        assert site_markdown.page_from_markdown_name(name) == path
    assert site_markdown.page_from_markdown_name("nope") is None


def test_markdown_routes(client: TestClient) -> None:
    r = client.get("/about.md")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/markdown")
    assert r.text.startswith("# ")
    assert client.get("/index.md").status_code == 200
    assert client.get("/nope.md").status_code == 404


def test_llms_full_txt_holds_every_page(client: TestClient) -> None:
    r = client.get("/llms-full.txt")
    assert r.status_code == 200
    for path in site_markdown.known_paths():
        assert f"Source: {SITE}{path}" in r.text or f"Source: {SITE}/" in r.text


@pytest.mark.parametrize(
    ("accept", "want"),
    [
        ("text/markdown", True),
        ("text/markdown, text/html;q=0.9", True),
        ("text/html, text/markdown;q=0.5", False),
        ("text/html,application/xhtml+xml,*/*;q=0.8", False),
        ("*/*", False),
        ("", False),
        ("text/markdown;q=0", False),
    ],
)
def test_accepts_markdown(accept: str, want: bool) -> None:
    assert site_markdown.accepts_markdown(accept) is want


def test_json_ld_is_valid_json_and_escaped() -> None:
    for path in site_markdown.known_paths():
        tag = site_markdown.json_ld_script(path, SITE, API)
        body = re.fullmatch(r'<script type="application/ld\+json">(.*)</script>', tag)
        assert body, path
        assert "<" not in body.group(1)
        doc = json.loads(body.group(1))
        assert doc["@context"] == "https://schema.org"
    types = {n["@type"] for n in site_markdown.json_ld("/api", SITE, API)[0]["@graph"]}
    assert "WebAPI" in types


def test_server_card_meets_the_schema_constraints() -> None:
    desc = mcp_pkg.descriptor()
    card = site_markdown.server_card(API, desc["version"], desc["protocolVersions"])
    for key in ("$schema", "name", "description", "version"):
        assert card[key]
    assert re.fullmatch(r"[a-zA-Z0-9.-]+/[a-zA-Z0-9._-]+", card["name"])
    assert len(card["description"]) <= 100
    assert card["remotes"][0]["url"] == f"{API}/mcp"


def test_server_json_matches_the_card() -> None:
    server = json.loads((REPO / "server.json").read_text(encoding="utf-8"))
    assert server["name"] == site_markdown.MCP_NAME
    assert server["description"] == site_markdown.MCP_DESCRIPTION
    assert server["repository"]["url"] == site_markdown.REPOSITORY
    assert server["remotes"][0]["url"] == f"{API}/mcp"


def test_server_card_route(client: TestClient) -> None:
    r = client.get("/mcp/server-card")
    assert r.status_code == 200
    assert r.json()["name"] == site_markdown.MCP_NAME


def test_ai_catalog_points_at_the_server_card() -> None:
    catalog = json.loads(
        (REPO / "frontend" / "public" / ".well-known" / "ai-catalog.json").read_text(encoding="utf-8")
    )
    text = json.dumps(catalog)
    assert "application/mcp-server-card+json" in text
    assert f"{API}/mcp/server-card" in text
    assert not re.search(r"\d+\+", text)


def test_server_json_version_is_the_servers() -> None:
    server = json.loads((REPO / "server.json").read_text(encoding="utf-8"))
    assert server["version"] == mcp_pkg.descriptor()["version"]


def test_single_service_mode_serves_pages_markdown_and_404s(tmp_path: Path) -> None:
    """The SPA fallback, run as production runs it (OPENCHECK_FRONTEND_DIST
    set at import). The home page went out as index.html as built until
    this was pinned: the fallback answered "" with the file itself."""
    import os
    import subprocess
    import sys

    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "index.html").write_text(
        (REPO / "frontend" / "index.html").read_text(encoding="utf-8"), encoding="utf-8"
    )
    script = r'''
from fastapi.testclient import TestClient
from opencheck.app import app
c = TestClient(app)
home = c.get("/", headers={"accept": "text/html"})
assert home.status_code == 200, home.status_code
assert 'class="oc-static"' in home.text and "application/ld+json" in home.text
assert c.get("/index.html").status_code == 200
assert c.get("/about", headers={"accept": "text/html"}).status_code == 200
md = c.get("/about", headers={"accept": "text/markdown"})
assert md.headers["content-type"].startswith("text/markdown"), md.headers
missing = c.get("/no-such-page", headers={"accept": "text/html"})
assert missing.status_code == 404 and 'content="noindex"' in missing.text
assert c.get("/report/abcdefghijklmnopqrstuv").status_code == 200
# /knowability is the page without ``jurisdictions`` and the API with it.
html = {"accept": "text/html,application/xhtml+xml,*/*;q=0.8"}
page = c.get("/knowability", headers=html)
assert page.status_code == 200 and "What can be known about owners, by country" in page.text
api = c.get("/knowability?jurisdictions=CY", headers=html)
assert api.json()["statements"][0]["code"] == "CY"
assert c.get("/knowability", headers={"accept": "application/json"}).status_code == 422
moved = c.get("/knowability/cy", headers=html, follow_redirects=False)
assert (moved.status_code, moved.headers["location"]) == (301, "/knowability/cyprus")
assert "Cyprus Register of Beneficial Owners" in c.get("/knowability/cyprus", headers=html).text
assert c.get("/knowability/atlantis", headers=html).status_code == 404
md = c.get("/knowability/cyprus", headers={"accept": "text/markdown"})
assert md.text.startswith("# What can be known about owners in Cyprus")
print("ok")
'''
    env = {
        **os.environ,
        "OPENCHECK_FRONTEND_DIST": str(dist),
        "OPENCHECK_WARM_CACHES_ON_START": "0",
    }
    out = subprocess.run(
        [sys.executable, "-c", script],
        cwd=REPO / "backend",
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert out.returncode == 0 and out.stdout.strip().endswith("ok"), out.stderr[-2000:]
