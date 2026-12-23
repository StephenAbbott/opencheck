"""The public Knowability pages (opencheck/knowability_pages.py): what they
may show, what they must hold back, and where they are served."""

from __future__ import annotations

import csv
import io
import json
import re
from datetime import date
from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient

from opencheck import knowability as kn
from opencheck import knowability_pages as kp
from opencheck import site_markdown, site_pages
from opencheck.app import app

REPO = Path(__file__).resolve().parents[2]
SITE = "https://opencheck.world"
TODAY = date(2026, 12, 23)


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def _published(code: str) -> str:
    """Every form of one country's page, as one text."""
    page = kp.country_page(code, TODAY)
    assert page is not None
    return "\n".join([page.model_dump_json(), kp.country_markdown(code, SITE, TODAY) or ""])


# --- What is held back --------------------------------------------------------


def test_every_column_is_either_shown_or_named_as_withheld() -> None:
    """A column added to the table cannot reach, or miss, a page by accident."""
    shown = {
        "jurisdiction": {"code", "name", "bo_register", "trust_register", "fatf", "sources", "last_verified"},
        "bo_register": {"name", "url", "access", "access_since", "next_change_expected", "amld6_lia"},
        "trust_register": {"name", "url", "held_by", "access"},
        "fatf": {"body", "onsite"},
    }
    gb = kn.JURISDICTIONS["GB"]
    models = {
        "jurisdiction": type(gb),
        "bo_register": type(gb.bo_register),
        "trust_register": type(gb.trust_register),
        "fatf": type(gb.fatf),
    }
    for part, model in models.items():
        assert not shown[part] & kp.WITHHELD_FIELDS[part], part
        assert set(model.model_fields) == shown[part] | kp.WITHHELD_FIELDS[part], part


def _withheld_texts(j: kn.Jurisdiction) -> list[str]:
    out: list[str] = []
    for part, fields in kp.WITHHELD_FIELDS.items():
        row = j if part == "jurisdiction" else getattr(j, part)
        for field in fields:
            value = getattr(row, field)
            if isinstance(value, str) and len(value) > 25:
                out.append(value)
    return out


def test_no_working_note_reaches_a_page() -> None:
    checked = 0
    for code, j in kn.JURISDICTIONS.items():
        text = _published(code)
        for note in _withheld_texts(j):
            # A note may open with a register's name; its own words must not show.
            for piece in (note[:60], note[-60:]):
                if piece in (j.bo_register.name or "") or any(piece in s.url for s in j.sources):
                    continue
                checked += 1
                assert piece not in text, (code, piece)
    assert checked > 200


def test_an_unrecorded_country_says_so_and_names_no_register() -> None:
    codes = [c for c, j in kn.JURISDICTIONS.items() if j.bo_register.access is None]
    assert codes
    for code in codes:
        page = kp.country_page(code, TODAY)
        assert page is not None and not page.recorded
        assert "is not recorded here yet" in page.summary
        assert page.bo_register is None and page.trust_register is None
        assert page.sources == [] and page.last_checked is None and page.next_change is None


# --- The words ----------------------------------------------------------------


def test_the_words_describe_and_never_judge() -> None:
    for code in kn.JURISDICTIONS:
        page = kp.country_page(code, TODAY)
        assert page is not None
        words = " ".join([page.summary, page.reading, page.who, page.reads, page.legitimate_interest or ""]).lower()
        for banned in kn.BANNED_VOCABULARY:
            assert not re.search(rf"\b{re.escape(banned)}\b", words), (code, banned)
        assert "beneficial-owner" not in words
        assert "_" not in words and not re.search(r"\d{4}-\d{2}-\d{2}", words)
        assert "  " not in words and "None" not in page.summary


@pytest.mark.parametrize(
    ("code", "reads", "said"),
    [
        ("CY", "Officers", "for officers, not beneficial owners"),
        ("CO", "Officers", "for officers, not beneficial owners"),
        ("FR", "Officers", "for officers, not beneficial owners"),
        ("NO", "Officers", "for officers, not beneficial owners"),
        ("RO", "Officers", "for officers, not beneficial owners"),
        ("CL", "Shareholders", "for registered holdings, not beneficial owners"),
        ("MD", "Officers and shareholders", "for officers and registered holdings, not beneficial owners"),
    ],
)
def test_only_what_is_read_is_claimed(code: str, reads: str, said: str) -> None:
    """The report sentence said "officers and registered holdings" of
    countries where only one of the two is read."""
    page = kp.country_page(code, TODAY)
    assert page is not None and page.reads == reads
    assert said in kn.statement_for(code, TODAY).sentence


def test_us_beneficial_owners_are_read_in_washington_only() -> None:
    page = kp.country_page("US", TODAY)
    assert page is not None
    assert page.summary.endswith("OpenCheck reads beneficial owners only in Washington, DC.")
    assert page.reading.startswith("Outside Washington, DC,")
    assert "beneficial owners only in Washington, DC" in kn.statement_for("US", TODAY).sentence


def test_a_change_is_shown_while_it_is_ahead_only() -> None:
    j = next(j for j in kn.JURISDICTIONS.values() if j.bo_register.access and j.bo_register.next_change_expected)
    due = j.bo_register.next_change_expected
    assert due is not None
    before = kp.country_page(j.code, date(due.year - 1, 1, 1))
    after = kp.country_page(j.code, due)
    assert before is not None and before.next_change == due
    assert after is not None and after.next_change is None


def test_the_lead_is_true_of_the_table() -> None:
    """The page opens "In most countries listed here…"."""
    rows = [r for r in kp.country_rows(TODAY) if r.recorded]
    assert sum(r.group != "anyone" for r in rows) * 2 > len(rows)
    page = (REPO / "frontend/src/components/KnowabilityPage.tsx").read_text(encoding="utf-8")
    flat = " ".join(page.split())
    assert kp.TITLE in flat and kp.LEAD in flat and kp.KEPT in flat


# --- Addresses ----------------------------------------------------------------


def test_every_country_has_one_address_and_its_code_leads_there() -> None:
    slugs = [r.slug for r in kp.country_rows(TODAY)]
    assert len(set(slugs)) == len(slugs) == len(kn.JURISDICTIONS)
    for code, j in kn.JURISDICTIONS.items():
        path = kp.country_path(j)
        assert re.fullmatch(r"/knowability/[a-z][a-z-]+", path), path
        assert kp.canonical_path(f"/knowability/{code.lower()}") == path == kp.canonical_path(path)
    for other in ("/knowability", "/knowability/atlantis", "/knowability/zz", "/sources/cyprus"):
        assert kp.canonical_path(other) is None


def test_the_api_answers_list_country_and_csv(client: TestClient) -> None:
    body = client.get("/jurisdictions").json()
    assert len(body["jurisdictions"]) == len(kn.JURISDICTIONS)
    by_code = client.get("/jurisdictions/CY").json()
    assert by_code == client.get("/jurisdictions/cyprus").json()
    assert by_code["bo_register"]["title"] == "Cyprus Register of Beneficial Owners"
    assert client.get("/jurisdictions/atlantis").status_code == 404
    r = client.get("/jurisdictions", params={"format": "csv"})
    assert r.headers["content-type"].startswith("text/csv")
    rows = list(csv.DictReader(io.StringIO(r.text)))
    assert len(rows) == len(kn.JURISDICTIONS)
    assert {row["status"] for row in rows} == {"checked", "draft", "not recorded"}


def test_the_pages_are_served_as_markdown(client: TestClient) -> None:
    assert "| [Cyprus](" in client.get("/knowability.md").text
    r = client.get("/knowability/cyprus.md")
    assert r.status_code == 200 and r.text.startswith("# What can be known about owners in Cyprus")
    assert client.get("/knowability/atlantis.md").status_code == 404


def test_a_country_page_has_its_own_head_and_text() -> None:
    shell = (REPO / "frontend" / "index.html").read_text(encoding="utf-8")
    out = site_pages.render_shell(shell, "/knowability/cyprus", SITE)
    assert out is not None
    assert "<title>What can be known: Cyprus — OpenCheck</title>" in out
    assert f'<link rel="canonical" href="{SITE}/knowability/cyprus"' in out
    assert "Cyprus Register of Beneficial Owners" in out and "noindex" not in out
    doc = site_markdown.json_ld("/knowability/cyprus", SITE, SITE)
    assert "What can be known: Cyprus" in json.dumps(doc, ensure_ascii=False)
    unrecorded = next(r for r in kp.country_rows(TODAY) if not r.recorded)
    quiet = site_pages.render_shell(shell, f"/knowability/{unrecorded.slug}", SITE)
    assert quiet is not None and '<meta name="robots" content="noindex" />' in quiet
    assert f"/knowability/{unrecorded.slug}" not in kp.recorded_paths()
    assert site_pages.render_shell(shell, "/knowability/atlantis", SITE) is None


# --- No page sends a reader to the GitHub file --------------------------------


def test_the_site_links_its_own_page_not_the_github_file() -> None:
    pattern = "docs/knowability.md"
    src = REPO / "frontend" / "src"
    hits = [
        p.name
        for p in src.rglob("*")
        if p.suffix in {".ts", ".tsx", ".json"} and p.name != "statusMarkdown.json" and pattern in p.read_text(encoding="utf-8")
    ]
    assert hits == []
    for path in site_markdown.known_paths():
        assert pattern not in (site_markdown.page_markdown(path, SITE, SITE) or ""), path
    doc = (REPO / "docs" / "knowability.md").read_text(encoding="utf-8")
    assert f"{SITE}/knowability" in doc[:1500]


def test_the_submission_form_asks_in_the_pages_own_words() -> None:
    """The GitHub form the pages link to: the country can be filled in from
    the link, a source is required, and "who can see" offers the page's words."""
    form = yaml.safe_load((REPO / ".github/ISSUE_TEMPLATE/country-details.yml").read_text(encoding="utf-8"))
    fields = {f["id"]: f for f in form["body"] if "id" in f}
    assert {i for i, f in fields.items() if f.get("validations", {}).get("required")} == {"country", "details", "source"}
    words = {who for status, (_, who) in kp.ACCESS_WORDS.items() if status is not None}
    assert set(fields["who"]["attributes"]["options"]) == words | {"Not sure"}
    lib = (REPO / "frontend/src/lib/countries.ts").read_text(encoding="utf-8")
    assert '"country-details.yml"' in lib
