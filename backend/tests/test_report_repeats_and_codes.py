"""The Markdown report repeated dates and percentages and labelled identifiers
with raw codes; the entity page printed region codes (production explorer,
28 Dec 2026). The cases are the ones seen on opencheck.world that day."""

from __future__ import annotations

import pytest

from opencheck.entity_pages import EntityRow, region_name, render_entity_page
from opencheck.identifier_labels import published_identifier_label
from opencheck.reporting.diagram import _row_interest
from opencheck.reporting.html_report import build_report_html
from opencheck.reporting.markdown_report import build_report_markdown
from opencheck.sources import REGISTRY


@pytest.mark.parametrize("interest,text", [
    # MACPAC LIMITED, as Companies House's mapper writes them.
    ({"details": "Director, from 2010-03-25", "startDate": "2010-03-25"},
     "Director, from 25 Mar 2010"),
    ({"details": "Ownership of shares – 75% or more",
      "share": {"minimum": 75, "maximum": 100}, "startDate": "2016-04-06"},
     "Ownership of shares – 75% or more, from 6 Apr 2016"),
    ({"details": "Ownership of shares – More than 25% but not more than 50%",
      "share": {"exclusiveMinimum": 25, "maximum": 50}, "endDate": "2022-11-25"},
     "Ownership of shares – More than 25% but not more than 50%, to 25 Nov 2022"),
    ({"details": "Director from 2010-03-25 to 2012-01-02",
      "startDate": "2010-03-25", "endDate": "2012-01-02"},
     "Director from 25 Mar 2010 to 2 Jan 2012"),
    ({"details": "Stake: 40%", "share": {"minimum": 40, "maximum": 40}}, "Stake: 40%"),
])
def test_what_the_details_state_is_not_said_again(interest, text):
    assert _row_interest([interest]) == text


@pytest.mark.parametrize("interest,text", [
    # A date that is not the start, a different start, a different share.
    ({"details": "Entry source: Electronic submission, 2020-12-18", "startDate": "2020-12-18"},
     "Entry source: Electronic submission, 18 Dec 2020, from 18 Dec 2020"),
    ({"details": "Director, from 2010-03-25", "startDate": "2011-03-25"},
     "Director, from 25 Mar 2010, from 25 Mar 2011"),
    ({"details": "Holds more than 25%", "share": {"minimum": 25, "maximum": 50}},
     "Holds more than 25%, 25–50%"),
    ({"details": "Shareholder", "share": {"minimum": 100, "maximum": 100}}, "Shareholder, 100%"),
    ({"type": "shareholding", "share": {"minimum": 75, "maximum": 100}}, "Shareholding, 75% or more"),
])
def test_what_the_details_do_not_state_is_still_said(interest, text):
    assert _row_interest([interest]) == text


@pytest.mark.parametrize("identifier,label", [
    ({"scheme": "RA000900", "schemeName": "GLEIF Registration Authorities List — RA000900"},
     "Udyam Registration"),
    # One of many "Commercial Register"s, so its keeper is named.
    ({"scheme": "RA000258", "schemeName": "GLEIF Registration Authorities List — RA000258"},
     "Commercial Register, Local Court Hagen"),
    ({"scheme": "US-DE", "schemeName": "Delaware Division of Corporations"},
     "Delaware Division of Corporations"),
    ({"scheme": "RA009999", "schemeName": "GLEIF Registration Authorities List — RA009999"},
     "GLEIF register code RA009999"),
    ({"scheme": "GB-COH"}, "GB-COH"),
    ({}, "Identifier"),
])
def test_an_identifier_is_labelled_by_its_registers_name(identifier, label):
    assert published_identifier_label(identifier) == label


LEI = "6488001BZFQOHLYIMW89"


@pytest.mark.parametrize("build", [build_report_markdown, build_report_html])
def test_both_reports_name_the_register_and_word_the_document_date(build):
    out = build({
        "lei": LEI, "legal_name": "ACME", "derived_identifiers": {"lei": LEI},
        "hits": [{"source_id": "companies_house", "hit_id": "1", "name": "ACME", "summary": "s",
                  "documents": [{"title": "Accounts made up to 2026-03-31 (AA)",
                                 "url": "https://example.org/d", "date": "2026-04-02"}]}],
        "risk_signals": [], "license_notices": [],
        "bods": [{"statementId": "s1", "recordId": "s1", "recordType": "entity", "recordDetails": {
            "name": "ACME", "identifiers": [
                {"scheme": "XI-LEI", "id": LEI},
                {"scheme": "RA000900", "id": "UDYAM-TS-18-0003260",
                 "schemeName": "GLEIF Registration Authorities List — RA000900"}]}}],
    })
    assert "Udyam Registration" in out and "RA000900" not in out
    assert "Accounts made up to 31 Mar 2026 (AA)" in out and "2026-03-31" not in out


@pytest.mark.parametrize("code,city,name", [
    ("EE-37", "TALLINN", "Harjumaa"),
    ("US-DE", "WILMINGTON", "Delaware"),
    ("ES-B", "Barcelona", None),
    ("ES-B", "Sabadell", "Barcelona"),
    ("GB-LND", "London", "City of London"),
    ("XX-1", "Nowhere", None),
    (None, "Nowhere", None),
])
def test_a_region_is_named_or_left_out(code, city, name):
    assert region_name(code, city) == name


def test_the_entity_page_names_the_region_and_counts_the_registry():
    row = EntityRow(
        lei=LEI, name="Example", slug="example", entity_status="ACTIVE",
        registration_status="ISSUED", jurisdiction="EE", legal_form=None, city="TALLINN",
        region="EE-37", country="EE", first_registered=None, last_updated=None,
        successor_lei=None, direct_parent_lei=None, ultimate_parent_lei=None,
    )
    page = render_entity_page(row, frontend="https://opencheck.world", related={}, children=[],
                              api_base="https://api.opencheck.world", children_total=0, built=None)
    assert "TALLINN, Harjumaa, Estonia" in page
    assert f"live checks across {len(REGISTRY)} open data" in page
