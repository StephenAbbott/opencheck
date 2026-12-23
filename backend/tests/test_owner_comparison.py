"""What each source says about a company's owners, side by side
(``opencheck.owner_comparison``; option A, 23 Dec 2026)."""

from __future__ import annotations

import json

from opencheck import owner_comparison as C
from tests.test_ownership_answer import answer, ent, per, rel, shares

NO_OWNER = [{"value": "none_filed", "covers": "shareholders"}]


def table(*bods, **kw):
    return answer(*bods, **kw)["comparison"]


def cells(c):
    """{row label: [each column's text]}"""
    return {r["label"]: [x["text"] for x in r["cells"]] for r in c["rows"]}


def test_one_row_per_owner_and_one_column_per_source():
    """Volkswagen: one figure agrees, one differs, and each source names an
    owner the other does not."""
    c = table(
        ent("g1", "Alpha SE", "climatetrace", code="DE"), ent("g2", "Gulf Holding LLC", "climatetrace", code="QA"),
        ent("g3", "State of Lowland", "climatetrace", code="DE"),
        ent("w1", "Alpha SE", "wikidata", code="DE"), ent("w2", "Gulf Holding", "wikidata"),
        ent("w3", "Lowland Beteiligungsgesellschaft", "wikidata", code="DE"),
        rel("r1", "g1", shares(31.9), s="climatetrace"), rel("r2", "g2", shares(10.4), s="climatetrace"),
        rel("r3", "g3", shares(11.8), s="climatetrace"),
        rel("q1", "w1", shares(31.9), s="wikidata"), rel("q2", "w2", shares(17.0), s="wikidata"),
        rel("q3", "w3", shares(11.8), s="wikidata"), home="DE")
    assert [x["short"] for x in c["columns"]] == ["Global Energy Monitor", "Wikidata"]
    assert cells(c) == {
        "Alpha SE": ["31.9%", "31.9%"],
        "State of Lowland": ["11.8%", "not named"],
        "Gulf Holding LLC": ["10.4%", "17%"],
        "Lowland Beteiligungsgesellschaft": ["not named", "11.8%"],
    }
    assert [r["label"] for r in c["rows"] if r["differs"]] == ["Gulf Holding LLC"]
    assert c["summary"] == "Wikidata differs on one figure"
    assert c["difference"]["text"] == "The figures for Gulf Holding LLC differ."
    assert c["difference"]["cells"] == [["g2", "climatetrace"], ["g2", "wikidata"]]
    assert c["why"] == C.WHY_THEY_DIFFER


def test_every_named_cell_has_its_own_sources_statement():
    c = table(ent("g", "Alpha SE", "climatetrace"), ent("w", "Alpha SE", "wikidata"),
              rel("r1", "g", shares(60.0), s="climatetrace"), rel("q1", "w", shares(40.0), s="wikidata"))
    for cell in c["rows"][0]["cells"]:
        [sid] = cell["statement_ids"]
        assert c["statements"][sid]["source"]["opencheckSourceId"] == cell["source_id"]


def test_a_cell_says_its_claim_in_the_answers_own_words():
    c = table(ent("g", "Gulf Holding LLC", "climatetrace", code="QA"), ent("w", "Gulf Holding", "wikidata"),
              rel("r1", "g", shares(10.4), s="climatetrace"),
              rel("q1", "w", {"type": "otherInfluenceOrControl"}, s="wikidata"))
    assert [x["sentence"] for x in c["rows"][0]["cells"]] == [
        "Gulf Holding LLC owns 10.4% of it.",
        "Wikidata names Gulf Holding as its owner or parent. It gives no share."]


def test_a_match_on_a_name_alone_says_so_and_an_identifier_does_not():
    c = table(ent("g", "Alpha SE", "climatetrace"), ent("w", "Alpha SE", "wikidata"),
              rel("r1", "g", shares(60.0), s="climatetrace"), rel("q1", "w", shares(60.0), s="wikidata"))
    assert c["rows"][0]["matched_by"] == "name"
    lei = {"scheme": "XI-LEI", "id": "529900NNUPAGGOMPXZ31"}
    a, b = ent("g", "Alpha SE", "climatetrace"), ent("w", "Alpha Holding", "wikidata")
    for s in (a, b):
        s["recordDetails"]["identifiers"] = [lei]
    c = table(a, b, rel("r1", "g", shares(60.0), s="climatetrace"), rel("q1", "w", shares(60.0), s="wikidata"))
    assert len(c["rows"]) == 1 and c["rows"][0]["matched_by"] is None


def test_names_that_are_only_alike_stay_on_two_rows():
    for one, two in (("Bank of Northland Trust", "Bank of Northland Pensions"),
                     ("Fund One Ltd", "Fund One AG"), ("Alpha Holding SE", "Alpha SE")):
        c = table(ent("g", one, "climatetrace"), ent("w", two, "wikidata"),
                  rel("r1", "g", shares(60.0), s="climatetrace"), rel("q1", "w", shares(40.0), s="wikidata"))
        assert len(c["rows"]) == 2, (one, two)
        assert not any(r["differs"] for r in c["rows"])


def test_one_name_in_two_countries_or_birth_years_is_two_parties():
    c = table(ent("g", "Alpha SE", "climatetrace", code="DE"), ent("w", "Alpha SE", "wikidata", code="FR"),
              rel("r1", "g", shares(60.0), s="climatetrace"), rel("q1", "w", shares(40.0), s="wikidata"))
    assert len(c["rows"]) == 2
    a, b = per("p", "Ann Alder"), per("w", "Ann Alder", "wikidata")
    a["recordDetails"]["birthDate"], b["recordDetails"]["birthDate"] = "1960-01", "1985-02-03"
    c = table(a, b, rel("r1", "p", shares(60.0)), rel("q1", "w", shares(60.0), s="wikidata"))
    assert len(c["rows"]) == 2


def test_two_bodies_of_one_state_are_one_row():
    c = table(ent("g", "Government of Norway", "climatetrace", code="NO", etype="state"),
              ent("w", "Ministry of Trade", "wikidata", code="NO", etype="stateBody"),
              rel("r1", "g", shares(67.0), s="climatetrace"), rel("q1", "w", shares(67.0), s="wikidata"), home="NO")
    assert cells(c) == {"Government of Norway": ["67%", "67%"]}
    assert c["rows"][0]["matched_by"] == "state"
    assert c["summary"] == "Wikidata names the same owner"


def test_a_region_is_not_the_country_it_is_in():
    c = table(ent("g", "State of Niedersachsen", "climatetrace", code="DE", etype="state"),
              ent("w", "Government of Germany", "wikidata", code="DE", etype="state"),
              rel("r1", "g", shares(11.8), s="climatetrace"), rel("q1", "w", shares(20.0), s="wikidata"), home="DE")
    assert len(c["rows"]) == 2
    assert c["rows"][0]["cells"][0]["sentence"] == "State of Niedersachsen owns 11.8% of it."


def test_different_owners_are_said_to_be_different_and_never_a_differing_figure():
    c = table(ent("g", "Fund One", "climatetrace"), ent("w", "Fund Two", "wikidata"),
              rel("r1", "g", shares(81.48), s="climatetrace"), rel("q1", "w", shares(98.27), s="wikidata"))
    assert c["summary"] == "Wikidata names a different owner"
    assert c["difference"] == {"text": "The two sources name different owners.",
                               "cells": [["g", "climatetrace"], ["w", "wikidata"]]}
    assert c["why"] is None


def test_what_counts_as_a_differing_figure():
    def differs(a, b):
        c = table(ent("g", "Alpha SE"), ent("w", "Alpha SE", "wikidata"),
                  rel("r1", "g", a), rel("q1", "w", b, s="wikidata"))
        return c["rows"][0]["differs"]

    votes = {"type": "votingRights", "share": {"exact": 90.0}}
    assert not differs(shares(50, 75), shares(60.0))  # inside the range filed
    assert differs(shares(50, 75), shares(80.0))
    assert not differs(shares(66.7), shares(67.0))  # one of them rounded
    assert not differs(shares(20.0), votes)  # different measures
    assert not differs(shares(20.0), shares())  # no figure to compare


def test_a_source_that_names_nobody_is_a_line_not_a_column():
    c = table(ent("g", "Fund One", "climatetrace"), rel("r1", "g", shares(9.0), s="climatetrace"),
              disclosure={"wikidata": NO_OWNER,
                          "sec_edgar": [{"value": "unreachable", "covers": "shareholders"}],
                          "companies_house": [{"value": "exempt", "covers": "beneficial_owners"}],
                          "gleif": [{"value": "exempt", "covers": "parent"}],
                          "ted_eu": [{"value": "not_covered", "covers": None}]})
    assert [x["id"] for x in c["columns"]] == ["climatetrace"]
    assert {(o["source_id"], o["text"]) for o in c["others"]} == {
        ("companies_house", "exempt from naming owners"),
        ("sec_edgar", "did not answer"), ("wikidata", "names no owner")}
    assert c["summary"] is None


def test_a_copy_of_a_register_is_not_a_second_opinion():
    c = table(ent("m", "Alpha Bank", code="IR"), ent("o", "Alpha Bank", "opensanctions", code="IR"),
              rel("r1", "m", shares(50, 75)), rel("q1", "o", shares(), s="opensanctions"))
    assert [x["id"] for x in c["columns"]] == ["companies_house"]
    assert c["others"][0]["text"] == "names the same owner, and republishes UK Companies House data"
    c = table(ent("m", "Alpha Bank", code="IR"), ent("o", "Omega Fund", "opensanctions", code="IR"),
              rel("r1", "m", shares(50, 75)), rel("q1", "o", shares(), s="opensanctions"))
    assert [x["id"] for x in c["columns"]] == ["companies_house", "opensanctions"]


def test_an_owner_a_source_puts_further_up_is_not_called_unnamed():
    c = table(ent("h", "Middle Ltd"), ent("t", "Top Group"), ent("w", "Top Group", "wikidata"),
              rel("r1", "h", shares(75, 100)), rel("r2", "t", shares(75, 100), subj="h"),
              rel("q1", "w", shares(100.0), s="wikidata"))
    assert cells(c)["Top Group"] == ["named higher up the chain", "100%"]


def test_unnamed_shareholders_are_a_row_of_their_own():
    small = {"statementId": "u", "recordId": "u", "recordType": "relationship", "statementDate": "2026-01-01",
             "source": {"description": "Global Energy Monitor / Climate TRACE", "opencheckSourceId": "climatetrace"},
             "recordDetails": {"isComponent": False, "subject": "T", "interests": [shares(40.0)],
                               "interestedParty": {"reason": "informationUnknownToPublisher",
                                                   "description": "Small shareholders, not individually identified"}}}
    c = table(ent("g", "Fund One", "climatetrace"), ent("w", "Fund One", "wikidata"),
              rel("r1", "g", shares(60.0), s="climatetrace"), rel("q1", "w", shares(60.0), s="wikidata"), small)
    assert c["rows"][-1]["kind"] == "unnamed"
    assert [x["text"] for x in c["rows"][-1]["cells"]] == ["40%", "not stated"]


def test_a_long_list_is_cut_and_the_rest_counted():
    many = [x for i in range(20) for x in (
        ent(f"e{i}", f"Fund Number{i} {'abcdefghijklmnopqrst'[i] * 6}", "wikidata"),
        rel(f"q{i}", f"e{i}", shares(4.0 - i / 10), s="wikidata"))]
    c = table(ent("g", "Alpha SE", "climatetrace"), rel("r1", "g", shares(60.0), s="climatetrace"), *many)
    assert len(c["rows"]) == 1 + C.MORE_MAX and c["more_rows"] == 10


def test_nobody_named_has_no_table():
    assert answer()["comparison"] is None


def test_the_mcp_owners_answer_gives_the_same_rows_without_the_statements():
    c = table(ent("g", "Alpha SE", "climatetrace"), rel("r1", "g", shares(60.0), s="climatetrace"))
    out = C.without_statements(c)
    assert out["rows"] == c["rows"] and "statements" not in out
    json.dumps(out)
    assert C.without_statements(None) is None
