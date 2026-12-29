"""The Article 77 ticket, items 5 and 6: the reports print each source's owners
side by side, and name the related parties a screen did not read."""

from __future__ import annotations

from typing import Any

from opencheck import owner_comparison, unread_parties
from opencheck.reporting import build_report_html, build_report_markdown
from tests.test_ownership_answer import ent, rel, shares
from tests.test_owner_comparison import table

LEI = "549300IVCS91O4IUFA35"


def _comparison(**kw: Any):
    return table(
        ent("g1", "Alpha | Beta <SE>", "climatetrace", code="DE"), ent("g2", "Gulf Holding LLC", "climatetrace", code="QA"),
        ent("w1", "Alpha | Beta <SE>", "wikidata", code="DE"), ent("w2", "Gulf Holding", "wikidata"),
        rel("r1", "g1", shares(31.9), s="climatetrace"), rel("r2", "g2", shares(10.4), s="climatetrace"),
        rel("q1", "w1", shares(31.9), s="wikidata"), rel("q2", "w2", shares(17.0), s="wikidata"), **kw)


def _both(report: dict[str, Any]) -> tuple[str, str]:
    report = {"lei": LEI, "legal_name": "Subject", "bods": [], "hits": [], **report}
    return build_report_html(report), build_report_markdown(report)


def test_the_reports_print_the_owner_comparison_and_mark_a_differing_figure() -> None:
    html, md = _both({"ownership_answer": {"sentence": "Alpha owns 31.9% of it.", "comparison": _comparison()}})
    for text in (html, md):
        assert owner_comparison.REPORT_HEADING in text
        assert "10.4% †" in text and "17% †" in text
        assert "31.9% †" not in text
        assert "Gulf Holding owns 17% of it." in text
    assert "Alpha | Beta &lt;SE&gt;" in html and "<SE>" not in html
    assert "Alpha \\| Beta" in md


def test_one_source_naming_owners_is_no_comparison() -> None:
    one = table(ent("g", "Alpha SE", "climatetrace"), rel("r1", "g", shares(60.0), s="climatetrace"))
    for comparison in (one, None):
        for text in _both({"ownership_answer": {"sentence": "x", "comparison": comparison}}):
            assert owner_comparison.REPORT_HEADING not in text


def _party(*ids: str, former: bool = False) -> dict[str, Any]:
    return {"statement_ids": list(ids), "former": former}


def _row(check: str, *parties: dict[str, Any], source_id: str = "opencheck") -> dict[str, Any]:
    return {"check": check, "source_id": source_id, "parties": list(parties)}


BODS = [ent("a", "Ann | <Hill>", "wikidata"), ent("b", "Bo Ltd", "wikidata"), ent("c", "Cy Ltd", "wikidata")]


def test_a_party_two_screens_missed_is_printed_once() -> None:
    degraded = {"source_id": "opencheck", "check": "cross_source_names", "reason": "truncated",
                "affected_signals": ["RELATED_PEP"], "detail": "3 were not screened."}
    report = {"bods": BODS, "degraded_sources": [degraded], "parties_not_screened": [
        _row("cross_source_names", _party("a"), _party("b", former=True), _party("c")),
        _row("icij_offshore_leaks", _party("a"), _party("b", former=True)),
    ]}
    both, alone = unread_parties.report_section(report)
    assert both["text"] == "Ann | <Hill>; Bo Ltd (former)" and both["label"].endswith("(2)")
    assert alone["text"] == "Cy Ltd" and alone["label"].endswith(" only (1)")
    html, md = _both(report)
    assert unread_parties.HEADING in html and unread_parties.HEADING in md
    assert "Ann | &lt;Hill&gt;; Bo Ltd (former)" in html and "<Hill>" not in html
    assert "Bo Ltd (former)" in md


def test_a_source_that_failed_is_named_and_a_party_with_no_record_is_counted() -> None:
    [named, counted] = unread_parties.report_section({"bods": BODS, "parties_not_screened": [
        _row("cross_source_names", _party("b"), _party(), _party("gone"), source_id="everypolitician"),
    ]})
    assert "EveryPolitician" in named["label"] and named["text"] == "Bo Ltd"
    assert counted["label"].endswith("(2)") and counted["text"].startswith("not named")


def test_a_report_saved_before_the_list_says_nothing_new() -> None:
    for report in ({}, {"parties_not_screened": []}):
        for text in _both(report):
            assert unread_parties.HEADING not in text
