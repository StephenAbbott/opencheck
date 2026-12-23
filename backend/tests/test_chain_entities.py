"""The entities in the ownership chain (the T-Rank AMLR ticket, item 3):
what is listed, where each field comes from, and that an empty one is said."""

from __future__ import annotations

import pytest

from opencheck import chain_entities as ce
from opencheck import integrated_ownership as io
from opencheck import owners as O
from opencheck.bods.mapper import _gleif_exception_statements
from opencheck.reporting import build_report_html
from opencheck.reporting.diagram import _row_interest, interest_words
from opencheck.reporting.markdown_report import build_report_markdown

from .test_owners_phase340 import AS_OF, BAND, X, ent, net_for, per, rel

CH = "companies_house"


def company(i, name, s=CH, *, number=None, scheme="GB-COH", form=None, place=("United Kingdom", "GB"),
            lei=None, etype="registeredEntity"):
    e = ent(i, name, s, lei=lei, etype=etype)
    rd = e["recordDetails"]
    if form:
        rd["entityType"]["details"] = form
    if place:
        rd["jurisdiction"] = {"name": place[0], "code": place[1]}
    if number:
        rd.setdefault("identifiers", []).append(
            {"scheme": scheme, "id": number, "schemeName": "Companies House"})
    return e


def chain():
    """T <- A (75–100% shares, 80% votes) <- B (60% shares, dated) <- a person."""
    first = rel("r1", "T", "A", BAND(75, 100), CH,
                extra=[{"type": "votingRights", "share": X(80)},
                       {"type": "appointmentOfBoard", "details": "Right to appoint or remove directors"}])
    first["statementDate"] = "2016-04-06"
    second = rel("r2", "A", "B", X(60), CH)
    second["recordDetails"]["interests"][0]["startDate"] = "2020-02-01"
    return [
        company("T", "Target Ltd", number="1"),
        company("A", "Holding Ltd", number="2", form="Legal form: Private limited company; Governed by: Companies Act"),
        company("B", "Top SA", place=None),
        per("P", "Ann Owner", CH),
        first, second, rel("r3", "B", "P", X(100), CH),
    ]


def rows(bods, **kw):
    return ce.compute(bods, ["T"], AS_OF, **kw)


def test_each_company_above_the_subject_once_nearest_first():
    got = rows(chain())
    assert [(r["name"], r["layer"]) for r in got] == [("Holding Ltd", 1), ("Top SA", 2)]
    a = got[0]
    assert a["legal_form"] == "Private limited company"
    assert (a["jurisdiction"], a["jurisdiction_code"]) == ("United Kingdom", "GB")
    assert a["register_numbers"] == [{"id": "2", "scheme": "GB-COH", "register": "UK Companies House"}]
    (h,) = a["holdings"]
    assert (h["in"], h["shares"], h["votes"]) == ("Target Ltd", "75–100%", "80%")
    assert h["other"] == ["Right to appoint or remove directors"]
    assert (h["since"], h["record_date"]) == (None, "2016-04-06")


def test_an_empty_field_is_null_in_the_answer_and_said_in_a_report():
    top = rows(chain())[1]
    assert (top["legal_form"], top["jurisdiction"], top["register_numbers"]) == (None, None, [])
    assert top["holdings"][0]["votes"] is None
    (cells, holdings) = ce.report_groups([top])[0]
    assert cells == ["Top SA\nRegister number: not published by this source",
                     "Not published by this source", "Not published by this source"]
    assert holdings[0][2] == "Not published by this source"
    assert holdings[0][3].endswith("since 1 Feb 2020")


def test_a_holding_with_no_size_is_not_an_absent_one():
    bods = [company("T", "T"), company("A", "A"), rel("r", "T", "A", None, CH)]
    assert rows(bods)[0]["holdings"][0]["shares"] == ce.SIZE_NOT_PUBLISHED
    assert ce.report_groups(rows(bods))[0][1][0][3].endswith(ce.NO_DATE)


def test_two_sources_are_one_entity_and_two_holdings_never_merged():
    lei = "5493000KDG6VT6TTLW80"
    bods = [
        company("T", "T"),
        company("A", "Holding Ltd", lei=lei, number="2", form="Private limited company"),
        company("A2", "HOLDING LIMITED", "opensanctions", lei=lei, form="LTD"),
        rel("r1", "T", "A", X(60), CH), rel("r2", "T", "A2", X(55), "opensanctions"),
    ]
    (row,) = rows(bods)
    assert row["legal_form"] == "Private limited company"  # the register's, not the aggregator's
    assert sorted(h["shares"] for h in row["holdings"]) == ["55%", "60%"]
    assert [h["shares"] for h in rows(bods, source=CH)[0]["holdings"]] == ["60%"]
    # Two sources describe it, so an empty field is both sources'.
    row["jurisdiction"] = None
    assert ce.report_groups([row])[0][0][2] == ce.NOT_PUBLISHED_PLURAL


def test_what_is_left_out():
    bods = [
        company("T", "T"), company("S", "Ministry", etype="stateBody"),
        company("U", "Unnamed holder", etype="unknownEntity"), company("D", "Director Ltd"),
        company("E", "Former Ltd"),
        rel("r1", "T", "S", X(100), CH), rel("r2", "T", "U", X(10), CH),
        rel("r3", "T", "D", None, CH, t="boardMember"),
        rel("r4", "T", "E", X(30), CH, end="2020-01-01"),
        *_gleif_exception_statements("5493000KDG6VT6TTLW80", "T", "direct", {
            "reason": "NON_PUBLIC", "category": "DIRECT_ACCOUNTING_CONSOLIDATION_PARENT"}),
    ]
    assert rows(bods) == []


def test_a_cross_holding_ends_and_the_subject_is_never_its_own_intermediate():
    bods = [company("T", "T"), company("A", "A"), company("B", "B"),
            rel("r1", "T", "A", X(60), CH), rel("r2", "A", "B", X(60), CH),
            rel("r3", "B", "A", X(10), CH), rel("r4", "A", "T", X(5), CH)]
    got = rows(bods)
    assert [r["name"] for r in got] == ["A", "B"]
    assert {h["in"] for h in got[0]["holdings"]} == {"T", "B"}


def test_what_a_company_did_is_never_its_legal_form():
    a = company("A", "A", "opensanctions", form="Supplier to UK public bodies")
    a["source"]["opencheckSourceId"] = "find_tender_uk"
    (row,) = rows([company("T", "T"), a, rel("r", "T", "A", X(60), CH)])
    assert row["legal_form"] is None


def test_the_law_a_company_is_under_is_not_its_legal_form():
    a = company("A", "A", form="Governed by the Canada Business Corporations Act")
    assert rows([company("T", "T"), a, rel("r", "T", "A", X(60), CH)])[0]["legal_form"] is None


def _report(bods):
    payload = io.compute(bods, ["T"], AS_OF, io.lookup_canon(bods))
    return {"lei": "2138000000000000A001", "legal_name": "Target Ltd", "jurisdiction": "GB",
            "derived_identifiers": {}, "hits": [], "risk_signals": [], "license_notices": [],
            "bods": bods, "integrated_ownership": {**payload, "subject_ids": ["T"]}}


def test_both_reports_print_the_table_from_the_frozen_run():
    report = _report(chain())
    html, md = build_report_html(report), build_report_markdown(report)
    for text in (html, md):
        assert ce.REPORT_HEADING in text
        assert "Private limited company" in text and "Not published by this source" in text
        assert "record dated 6 Apr 2016" in text
    row = next(line for line in md.splitlines() if line.startswith("| Holding Ltd"))
    assert row.count("|") == len(ce.REPORT_COLUMNS) + 1
    # A run with no frozen subject or date has no table, rather than today's.
    del report["integrated_ownership"]
    assert ce.REPORT_HEADING not in build_report_html(report) + build_report_markdown(report)


def test_an_entity_with_several_holdings_spans_its_rows():
    bods = [*chain(), company("C", "Other Ltd"), rel("r5", "T", "C", X(5), CH), rel("r6", "C", "B", X(9), CH)]
    html = build_report_html(_report(bods))
    assert 'rowspan="2"' in html


def test_the_map_carries_the_entities_and_counts_what_it_cuts(monkeypatch):
    monkeypatch.setattr(ce, "LIMIT", 1)
    answer, _svg = O.ownership_map(lei=None, legal_name="Target Ltd", net=net_for(chain()), as_of=AS_OF)
    got = answer["chain_entities"]
    assert [e["name"] for e in got["entities"]] == ["Holding Ltd"]
    assert (got["total"], got["omitted"]) == (2, 1)
    assert "not published" in got["note"]
    assert "1 further entity" in " ".join(ce.report_footer(rows(chain()), AS_OF))


def test_what_a_foreign_company_filed_of_itself_gives_way_to_gleif():
    """Banco Santander on Companies House: "Legal form: Corporate", and a
    country written as text ("United Kingdom (England & Wales)")."""
    lei = "5493006QMFDDMYWIAM13"
    gleif = company("G", "BANCO SANTANDER S.A.", "gleif", lei=lei, place=("Spain", "ES"))
    gleif["recordDetails"]["legalFormLabel"] = "Sociedad Anonima"
    filed = company("A", "Banco Santander, S.A", lei=lei, form="Legal form: Corporate", place=("Spain (Madrid)", ""))
    bods = [company("T", "T"), filed, gleif, rel("r", "T", "A", X(60), CH)]
    (row,) = rows(bods)
    assert (row["legal_form"], row["jurisdiction"]) == ("Sociedad Anonima", "Spain")
    # With nothing better, what was filed is still what is known.
    (row,) = rows([bods[0], filed, bods[3]])
    assert (row["legal_form"], row["jurisdiction"]) == ("Corporate", "Spain (Madrid)")


def test_a_report_says_a_register_code_and_a_long_source_in_short():
    bods = [company("T", "T"), company("A", "A", number="A39000013", scheme="RA000535"),
            rel("r", "T", "A", X(60), CH)]
    bods[1]["recordDetails"]["identifiers"][0]["schemeName"] = "GLEIF Registration Authorities List — RA000535"
    bods[2]["source"]["description"] = (
        "OECD-UNSD Multinational Enterprise Information Platform (MEIP), 'Group Register' sheet.")
    ((cells, holdings),) = ce.report_groups(rows(bods))
    assert "A39000013 (GLEIF register code RA000535)" in cells[0]
    assert holdings[0][3].startswith("OECD-UNSD MEIP, ")


@pytest.mark.parametrize("details,words", [
    ("Controlling owner declared on Wikidata (P749)", "Parent organisation on Wikidata"),
    ("Controlling owner declared on Wikidata (P127); source: https://example.org/a",
     "Owner on Wikidata"),
    ("Controlling owner declared on Wikidata (P127/P749)", "Owner and parent organisation on Wikidata"),
    ("Parent organisation declared on Wikidata (P749/P127)", "Owner or parent organisation on Wikidata"),
    ("OECD-UNSD MEIP Hierarchy classification: Known.", "Head of its multinational group"),
    ("FtM property 'parent'", "Other influence or control"),
    ("Right to appoint or remove directors", "Right to appoint or remove directors"),
])
def test_a_link_is_said_in_words_not_a_sources_field_names(details, words):
    link = rel("r1", "T", "A", None, CH)
    link["recordDetails"]["interests"] = [{"type": "otherInfluenceOrControl", "details": details}]
    (row,) = rows([company("T", "Target Ltd"), company("A", "Holding Ltd"), link])
    assert row["holdings"][0]["other"] == [words]
    # The other table in the same report says it the same way.
    assert _row_interest(link["recordDetails"]["interests"]).startswith(words)
    assert link["recordDetails"]["interests"][0]["details"] == details


def test_the_wikidata_mappers_wording_is_the_wording_the_table_rewrites():
    from opencheck.bods import map_wikidata

    for via in (["P127"], ["P749"], ["P127", "P749"]):
        out = list(map_wikidata({"qid": "Q1", "summary": {
            "qid": "Q1", "label": "Target", "is_entity": True,
            "controlling_owners": [{"qid": "Q2", "label": "Parent", "bods_kind": "entity",
                                    "entity_type": "registeredEntity", "via": via}],
        }}).statements)
        (link,) = [s for s in out if s["recordType"] == "relationship"]
        words = interest_words(link["recordDetails"]["interests"][0])
        assert words.endswith("on Wikidata") and "P" not in words.replace("Parent", "")


def test_one_register_and_one_country_have_one_name():
    bods = chain()
    a = next(s for s in bods if s["statementId"] == "A")["recordDetails"]
    for filed_register, filed_country in (("Companies House", "England"),
                                          ("UK Companies House", "United Kingdom (England & Wales)")):
        a["identifiers"][0]["schemeName"] = filed_register
        a["jurisdiction"] = {"name": filed_country, "code": "GB"}
        got = rows(bods)[0]
        assert got["register_numbers"][0]["register"] == "UK Companies House"
        assert got["jurisdiction"] == "United Kingdom"
    # A country with no code, and a subdivision, stay as filed.
    a["jurisdiction"] = {"name": "Kosovo"}
    assert rows(bods)[0]["jurisdiction"] == "Kosovo"
    a["jurisdiction"] = {"name": "Delaware", "code": "US-DE"}
    assert rows(bods)[0]["jurisdiction"] == "Delaware"


@pytest.mark.parametrize("label,said", [
    ("UR — Latvian Register of Enterprises (data.gov.lv)", "Latvian Register of Enterprises"),
    ("ACRA — Accounting and Corporate Regulatory Authority (Singapore)",
     "Accounting and Corporate Regulatory Authority (Singapore)"),
    ("SEC EDGAR — U.S. Securities and Exchange Commission", "SEC EDGAR"),
    ("GLEIF — Global LEI Foundation (BODS bulk dataset)", "GLEIF"),
    ("Mongolia — General Authority for State Registration", "Mongolia"),
    ("UK Companies House", "UK Companies House"),
])
def test_a_source_is_named_not_abbreviated_in_the_table(label, said):
    assert ce._source_words(label) == said
