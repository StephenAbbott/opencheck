"""The firm's half of the Article 77 ticket: the blank review page (item 8)
and the beneficial ownership discrepancy worksheet (item 9)."""

from __future__ import annotations

from fastapi.testclient import TestClient

from opencheck import ownership_worksheet as ws
from opencheck import review_page
from opencheck.app import app
from opencheck.bods import make_entity_statement, make_person_statement, make_relationship_statement
from opencheck.discrepancy_note import wording_issues
from opencheck.reporting.html_report import build_report_html
from opencheck.reporting.markdown_report import build_report_markdown

LEI = "529900QRMWAKKR3L9W75"


def _report(jurisdiction: str = "EE", *, reads: bool = True, source: str = "ariregister") -> dict:
    subject = make_entity_statement(
        source_id=source, local_id="1", name="Test AS", jurisdiction=(jurisdiction, jurisdiction),
        identifiers=[{"id": LEI, "scheme": "XI-LEI"}],
    )
    person = make_person_statement(source_id=source, local_id="p", full_name="Mari Maasikas")
    gone = make_person_statement(source_id=source, local_id="g", full_name="Former Owner")
    holder = make_entity_statement(source_id=source, local_id="2", name="Holder OÜ", jurisdiction=("Estonia", "EE"))

    def rel(local: str, party: dict, interest: dict) -> dict:
        return make_relationship_statement(
            source_id=source, local_id=local, subject_statement_id=subject["statementId"],
            interested_party_statement_id=party["statementId"],
            interested_party_type=party["recordType"], interests=[interest],
        )

    share = {"type": "shareholding", "share": {"exact": 60, "minimum": 60, "maximum": 60}}
    return {
        "lei": LEI, "legal_name": "Test AS", "jurisdiction": jurisdiction,
        "run_completed_at": "2027-01-02T11:00:00Z",
        "bods": [
            subject, person, gone, holder,
            rel("r1", person, {"type": "otherInfluenceOrControl", "details": "Control", "beneficialOwnershipOrControl": True}),
            rel("r2", holder, share),
            rel("r3", gone, {"type": "otherInfluenceOrControl", "beneficialOwnershipOrControl": True, "endDate": "2024-01-01"}),
        ],
        "hits": [{"source_id": source, "hit_id": "1", "is_stub": False, "identifiers": {}, "raw": {}}],
        "sources_applicable": [source],
        "integrated_ownership": {"subject_ids": [subject["statementId"]], "as_of": "2027-01-02"},
        "knowability": {
            "code": jurisdiction, "sentences": ["The register is open.", "OpenCheck reads it."],
            "opencheck_reads": [{"source_id": source, "reads_beneficial_owners": reads}],
        },
        "disclosure_status": {"sources": {}},
        "risk_signals": [],
    }


def _between(text: str, start: str, end: str) -> str:
    return text.split(start, 1)[1].split(end, 1)[0]


REGISTER, OTHERS, FIRM = "## What the beneficial ownership register says", "## What other sources say", "## For your firm"


def test_the_register_side_names_current_owners_and_how_each_is_recorded() -> None:
    md = ws.build(_report())
    register = _between(md, REGISTER, OTHERS)
    owner = next(line for line in register.splitlines() if "Mari Maasikas" in line)
    holder = next(line for line in register.splitlines() if "Holder OÜ" in line)
    assert "| Beneficial owner |" in owner
    assert "60% of shares" in holder and "not marked as a beneficial owner" in holder
    assert "Former Owner" not in md
    assert ws.NOBODY in _between(md, OTHERS, FIRM)


def test_a_register_opencheck_does_not_read_leaves_room_for_the_firms_reading() -> None:
    md = ws.build(_report("DE", reads=False))
    register = _between(md, REGISTER, OTHERS)
    assert ws.NOT_READ in register and "The entry your firm read" in register
    assert "Mari Maasikas" in _between(md, OTHERS, FIRM)


def test_a_register_source_that_was_not_asked_is_said_to_be_so() -> None:
    report = _report() | {"sources_applicable": [], "hits": [], "bods": []}
    md = ws.build(report)
    assert "was not asked in this check" in md and ws.NOT_READ not in md


def test_the_firms_view_is_blank_and_no_discrepancy_is_claimed() -> None:
    md = ws.build(_report())
    firm = md.split(FIRM, 1)[1]
    assert "Mari Maasikas" not in firm and "Holder" not in firm
    assert "|  |  |  |" in firm
    assert "It does not say that there is a discrepancy" in md


def test_the_time_limit_is_article_24s_only_in_the_eu() -> None:
    assert ws.ARTICLE_24 in ws.build(_report("EE"))
    uk = ws.build(_report("GB", source="companies_house"))
    assert ws.ARTICLE_24 not in uk and "registered in the United Kingdom" in uk
    assert "under Article 24" not in uk.split(FIRM, 1)[1]
    assert ws.NO_COUNTRY in ws.build(_report() | {"jurisdiction": None})


def test_the_route_comes_from_the_table_and_hides_how_the_table_was_written(monkeypatch) -> None:
    from opencheck import knowability

    def table(note: str | None, route: str | None):
        j = knowability.Jurisdiction(code="EE", name="Estonia")
        j.bo_register.discrepancy_note, j.bo_register.discrepancy_route = note, route
        monkeypatch.setattr(knowability, "get_jurisdiction", lambda code: j)
        return ws.build(_report())

    md = table("Use the form. Drafted by Claude 3 Nov 2026 from abiinfo.rik.ee, unverified.", "https://example.org/form")
    assert "Use the form." in md and "https://example.org/form" in md
    assert "Claude" not in md and ws.UNCHECKED_ROUTE in md
    assert ws.UNCHECKED_ROUTE not in table("Use the form.", None)
    assert ws.NO_ROUTE in table(None, None)


def test_fixed_text_describes_and_never_judges() -> None:
    assert [i for t in ws.FIXED_TEXT for i in wording_issues(t)] == []
    said = review_page.sentences(narrative={"summary": "x"}, saved={"report_id": "x"})
    assert [i for t in [*said, *(f"{a} {b}" for a, b, _ in review_page.FIELDS)] for i in wording_issues(t)] == []
    assert "complian" not in " ".join([*said, *ws.FIXED_TEXT]).lower()


def test_html_carries_the_same_blocks_escaped() -> None:
    page = ws.render_html(ws.blocks(_report() | {"legal_name": "<b>Test</b>"}))
    assert "&lt;b&gt;Test" in page and "<b>Test" not in page
    for text in ("Mari Maasikas", ws.TITLE, "Nominee shareholders and nominee directors"):
        assert text in page


def test_a_saved_worksheet_names_the_record_and_reads_no_clock() -> None:
    saved = {"report_url": "https://x.test/report/abc", "content_hash": "f" * 64}
    md = ws.build(_report(), saved=saved)
    assert "f" * 64 in md and "Made by OpenCheck on" not in md


def test_the_route_serves_both_formats(monkeypatch) -> None:
    from opencheck.routers import export

    class Payload:
        legal_name, lei = "Test AS", LEI

        def model_dump(self) -> dict:
            return _report()

    async def payload(req):
        return Payload(), None

    monkeypatch.setattr(export, "_discrepancy_note_payload", payload)
    monkeypatch.setattr("opencheck.reporting.pdf.render_html_to_pdf", lambda html: b"%PDF" + html.encode())
    client = TestClient(app)
    md = client.post("/export/ownership-worksheet", json={"lei": LEI})
    assert md.status_code == 200 and "opencheck-ownership-worksheet-test-as-" in md.headers["content-disposition"]
    assert md.text.startswith(f"# {ws.TITLE}")
    pdf = client.post("/export/ownership-worksheet", json={"lei": LEI, "format": "pdf"})
    assert pdf.headers["content-type"] == "application/pdf" and pdf.content.startswith(b"%PDF")


def test_the_review_page_is_off_unless_asked_for_and_always_last() -> None:
    report = _report()
    for build in (build_report_html, build_report_markdown):
        assert review_page.HEADING.replace("'", "&#x27;") not in build(report) and review_page.HEADING not in build(report)
        text = build(report, review=True)
        tail = text[max(text.rfind(review_page.HEADING), text.rfind(review_page.HEADING.replace("'", "&#x27;"))):]
        for label, hint, _ in review_page.FIELDS:
            assert label in tail and hint in tail
        assert "Licensing" not in tail
        assert "written by AI" not in tail and review_page.NOT_SAVED not in tail


def test_the_review_page_mentions_ai_only_beside_a_summary() -> None:
    assert review_page.AI in review_page.sentences(narrative={"summary": "x"}, saved=None)
    assert review_page.AI not in review_page.sentences(narrative={"summary": ""}, saved=None)
    assert review_page.NOT_SAVED in review_page.sentences(narrative=None, saved={"report_id": "x"})
