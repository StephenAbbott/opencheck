"""Wikidata's share of the votes is not a share of the company.

Robert Bosch Industrietreuhand KG holds 93.2% of the votes in Robert Bosch GmbH
and 0.01% of its capital; it was shown with a 93.2% shareholding beside Robert
Bosch Stiftung's 92%. Rows are as Wikidata gave them on 30 December 2026.
"""

from __future__ import annotations

import pytest

from opencheck import integrated_ownership as io
from opencheck import ownership_answer
from opencheck.bods import map_wikidata
from opencheck.bods.validator import validate_shape
from opencheck.findings import finding_wikidata
from opencheck.sources.wikidata import (
    OVER_WHOLE_NOTE,
    SHARE_CLASS_NOTE,
    SHARES_OR_VOTES_NOTE,
    _OWNERSHIP_QUERY,
    _parse_ownership,
)

_ENT = "http://www.wikidata.org/entity/"
AS_OF = "2026-12-30"
VOTES, CAPITAL, AUTHORISED, B_SHARE = "Q2350092", "Q330601", "Q144368", "Q4073859"


def _row(st, owner, label, prop=None, basis=None, *, rank="Normal", as_of=None, end=None, cls=None):
    row = {
        "st": {"value": f"{_ENT}statement/{st}"},
        "rank": {"value": f"http://wikiba.se/ontology#{rank}Rank"},
        "owner": {"value": _ENT + owner},
        "ownerLabel": {"value": label},
        "via": {"value": "P127"},
    }
    for key, value in (("proportion", prop), ("asOf", as_of), ("end", end)):
        if value is not None:
            row[key] = {"value": value}
    if basis:
        row["basis"] = {"value": _ENT + basis}
    if cls:
        row["ownerClass"] = {"value": _ENT + cls}
    return row


def _bosch():
    return [
        _row("a", "Q319347", "Robert Bosch Stiftung", "0.92", CAPITAL),
        _row("b", "Q41638066", "Robert Bosch Industrietreuhand", "0.932", VOTES),
        _row("c", "Q91906999", "RB Familiengesellschaft bürgerlichen Rechts", "0.074", CAPITAL),
        _row("d", "Q91908053", "Robert Bosch Familientreuhand", "0.0683", VOTES),
    ]


def _owners(rows):
    return {o["name"]: o for o in _parse_ownership(rows, today=AS_OF)}


def _bods(rows):
    summary = {"qid": "Q234021", "label": "Robert Bosch", "is_entity": True,
               "controlling_owners": _parse_ownership(rows, today=AS_OF)}
    return list(map_wikidata({"qid": "Q234021", "summary": summary}))


def _answer(rows, home="DE"):
    bods = _bods(rows)
    subject = [bods[0]["statementId"], bods[0]["recordId"]]
    return ownership_answer.compute(
        bods, subject, jurisdiction=home, integrated=io.compute(bods, subject, AS_OF),
        disclosure=None, as_of=AS_OF)


def test_the_query_asks_what_the_figure_measures():
    assert "pq:P1013|pq:P518|pq:P5102 ?basis" in _OWNERSHIP_QUERY


def test_bosch_votes_are_voting_rights_in_the_bods():
    bods = _bods(_bosch())
    assert validate_shape(bods) == []
    held = [
        [(i["type"], i["share"]["exact"]) for i in s["recordDetails"]["interests"]]
        for s in bods if s["recordType"] == "relationship"
    ]
    assert held == [
        [("shareholding", 92.0)], [("votingRights", 93.2)],
        [("shareholding", 7.4)], [("votingRights", 6.83)],
    ]


def test_bosch_card_and_report_say_votes():
    assert finding_wikidata({"controlling_owners": _parse_ownership(_bosch())}) == (
        "Robert Bosch Industrietreuhand holds 93.2% of the votes."
    )
    answer = _answer(_bosch())
    assert answer["sentence"] == (
        "Two organisations own it or hold votes in it, according to Wikidata: "
        "Robert Bosch Industrietreuhand (93.2% of the votes) and Robert Bosch Stiftung (92%). "
        "Two smaller holders are also named."
    )
    assert "Robert Bosch Industrietreuhand" not in [b["label"] for b in answer["bar"]]


def test_bosch_eu_section_says_votes_for_a_trust_reached_by_votes():
    # The section was dropped whole: a trust reached only by its votes had no
    # position, and the error was swallowed.
    section = _answer(_bosch())["amlr"]
    assert section is not None
    chain = next(g for g in section["groups"] if g["key"] == "through_unnamed")
    assert {p["name"]: p["detail"] for p in chain["people"]} == {
        "Robert Bosch Stiftung": "92%, Wikidata",
        "Robert Bosch Industrietreuhand": "93.2% of the voting rights, Wikidata",
    }


def test_one_owner_with_shares_and_votes_has_both():
    rows = [
        _row("a", "Q1", "Porsche SE", "0.314", VOTES, as_of="2021-12-31T00:00:00Z"),
        _row("a", "Q1", "Porsche SE", "0.314", AUTHORISED, as_of="2021-12-31T00:00:00Z"),
        _row("b", "Q1", "Porsche SE", "0.319", CAPITAL, as_of="2025-12-31T00:00:00Z"),
        _row("c", "Q1", "Porsche SE", "0.533", VOTES, as_of="2025-12-31T00:00:00Z"),
        _row("d", "Q2", "Qatar Investment Authority", "0.146", VOTES),
        _row("d", "Q2", "Qatar Investment Authority", "0.146", AUTHORISED),
    ]
    owners = _owners(rows)
    assert (owners["Porsche SE"]["share_percent"], owners["Porsche SE"]["voting_percent"]) == (31.9, 53.3)
    both = owners["Qatar Investment Authority"]
    assert (both["share_percent"], both["voting_percent"]) == (None, None)
    assert both["share_note"] == SHARES_OR_VOTES_NOTE
    assert finding_wikidata({"controlling_owners": list(owners.values())}).startswith(
        "Porsche SE holds 31.9% of the shares and 53.3% of the votes")


def test_an_unmarked_figure_beside_a_marked_one_is_not_a_share():
    owner = _owners([
        _row("a", "Q36215", "Mark Zuckerberg", "0.529", VOTES, rank="Preferred"),
        _row("b", "Q36215", "Mark Zuckerberg", "0.539"),
    ])["Mark Zuckerberg"]
    assert (owner["share_percent"], owner["voting_percent"]) == (None, 52.9)


def test_the_latest_of_several_dated_figures_is_read():
    owner = _owners([
        _row("a", "Q1", "Larry Page", "0.266", VOTES, as_of="2016-04-11T00:00:00Z"),
        _row("b", "Q1", "Larry Page", "0.261", VOTES, as_of="2019-04-22T00:00:00Z"),
    ])["Larry Page"]
    assert owner["voting_percent"] == 26.1


def test_a_share_of_one_class_is_not_a_share_of_the_company():
    rows = [_row("a", "Q1", "Robert Greenberg", "0.752", B_SHARE)]
    owner = _owners(rows)["Robert Greenberg"]
    assert (owner["share_percent"], owner["share_note"]) == (None, SHARE_CLASS_NOTE)
    assert _answer(rows, "US")["sentence"] == (
        "Wikidata names Robert Greenberg as its owner or parent. "
        "Its figure cannot be read as a share of the company."
    )


def test_an_unmarked_figure_stays_a_share_and_says_what_is_not_known():
    bods = _bods([_row("a", "Q1", "Acme Holdings", "0.67")])
    interest = bods[-1]["recordDetails"]["interests"][0]
    assert (interest["type"], interest["share"]) == ("shareholding", {"exact": 67.0})
    assert "does not say whether of the shares or the votes" in interest["details"]


@pytest.mark.parametrize("rows, kept", [
    # Eurofima: nothing says which of the figures is wrong.
    ([_row("a", "Q1", "České dráhy", "1"), _row("b", "Q2", "SNCF", "0.226")], set()),
    # Uniper: Wikidata prefers the current owner's statement.
    ([_row("a", "Q1", "Germany", "0.9912", rank="Preferred"), _row("b", "Q2", "Fortum", "0.78")],
     {"Germany"}),
    # U.S. Steel: every figure is dated, and one is the latest.
    ([_row("a", "Q1", "Nippon Steel", "1", as_of="2025-01-01T00:00:00Z"),
      _row("b", "Q2", "BlackRock", "0.0889", as_of="2020-02-10T00:00:00Z")], {"Nippon Steel"}),
    # Share capital is what the figure has to be a share of.
    ([_row("a", "Q1", "Parent", "0.92", CAPITAL), _row("b", "Q2", "Unmarked", "0.6")], {"Parent"}),
    # One figure that is impossible by itself.
    ([_row("a", "Q1", "Zhang Lidong", "1186")], set()),
    # An ended holding and a rounding error are not a contradiction.
    ([_row("a", "Q1", "Now", "1"), _row("b", "Q2", "Then", "1", end="2020-01-01T00:00:00Z")],
     {"Now", "Then"}),
    ([_row("a", "Q1", "One", "0.505"), _row("b", "Q2", "Two", "0.5")], {"One", "Two"}),
])
def test_shares_that_add_up_to_more_than_the_company(rows, kept):
    owners = _owners(rows)
    assert {n for n, o in owners.items() if o["share_percent"] is not None} == kept
    assert all(o["share_note"] == OVER_WHOLE_NOTE for n, o in owners.items() if n not in kept)


def test_a_deprecated_statement_is_not_read():
    assert _owners([_row("a", "Q1", "Wrong", "0.5", rank="Deprecated")]) == {}
