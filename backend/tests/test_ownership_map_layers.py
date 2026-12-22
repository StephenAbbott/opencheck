"""The ownership map's layers and its GLEIF wording (the two ownership-map
tickets from the MCP agent-user test, 22 Dec 2026).

JAGUAR LAND ROVER LIMITED: Companies House puts Holdings above the company
and Automotive PLC above Holdings; GLEIF names Automotive PLC as the direct
parent and Tata Motors Passenger Vehicles as the ultimate one. The map put
all three on one row, called Automotive's hold on Holdings a cross-holding by
the company, and worded both GLEIF edges "Controls".
"""

from __future__ import annotations

import asyncio
import re

from opencheck import owners as O
from opencheck.bods.mapper import gleif_consolidation_levels

AS_OF = "2026-12-22"
NAMES = {
    "gleif": "GLEIF",
    "companies_house": "UK Companies House",
    "opensanctions": "OpenSanctions",
}


def src(s):
    return {"description": NAMES[s], "opencheckSourceId": s}


def ent(i, name):
    return {"statementId": i, "recordId": i, "recordType": "entity",
            "recordDetails": {"entityType": {"type": "registeredEntity"}, "name": name},
            "source": src("companies_house")}


def rel(owned, holder, *interests, s="companies_house"):
    rid = f"{holder}-{owned}-{s}-{len(interests)}-{interests[0].get('details', '')}"
    return {"statementId": rid, "recordId": rid, "recordType": "relationship",
            "recordDetails": {"isComponent": False, "subject": owned, "interestedParty": holder,
                              "interests": list(interests)},
            "source": src(s)}


def shares(pct=100.0, **extra):
    return {"type": "shareholding", "share": {"exact": pct}, **extra}


def consolidates(level, side="parent", start="2017-01-01"):
    return {"type": "otherInfluenceOrControl",
            "directOrIndirect": "direct" if level == "direct" else "indirect",
            "startDate": start,
            "details": f"GLEIF Level 2 {level}-{side} (accounting consolidation)"}


CONTROL = {"type": "otherInfluenceOrControl", "details": "Has significant influence or control"}


def the_map(bods):
    async def no_hop(lei, anchor):
        raise AssertionError

    net = asyncio.run(O.grow(list(bods), ["T"], None, O.resolve_rule("GB"), 1, no_hop, AS_OF, None))
    return O.ownership_map(lei="LEI", legal_name="Target", net=net, as_of=AS_OF)


def jaguar():
    return [
        ent("T", "Target"), ent("A", "Automotive"), ent("H", "Holdings"), ent("U", "Tata Motors"),
        rel("T", "A", consolidates("direct"), s="gleif"),
        rel("T", "U", consolidates("ultimate"), s="gleif"),
        rel("T", "H", shares()),
        rel("H", "A", CONTROL),
    ]


def x_of(svg, name):
    """The centre of a node, from its name's first line."""
    m = re.search(rf'<tspan x="([\d.]+)" y="[\d.]+">{re.escape(name)}</tspan>', svg)
    assert m, name
    return float(m.group(1))


def test_a_second_layer_named_by_gleif_as_direct_parent_is_not_a_cross_holding():
    answer, svg = the_map(jaguar())
    assert "cross-holding" not in answer["summary"]
    assert " Q" not in svg  # no return curve
    # Ultimate parent, direct parent, the company between, the company.
    xs = [x_of(svg, n) for n in ("Tata Motors", "Automotive", "Holdings", "Target")]
    assert xs == sorted(xs) and len(set(xs)) == 4


def test_an_edge_that_skips_a_column_is_routed_round_the_party_between():
    _answer, svg = the_map(jaguar())
    routed = re.findall(r'<path d="M\d+ \d+( C[^"]+)" fill="none"', svg)
    assert sorted(len(r.split(" C")) - 1 for r in routed) == [2, 3]
    holdings_y = float(re.search(r'y="([\d.]+)">Holdings<', svg).group(1)) - 42
    for r in routed:
        first_stop = r.split(" C")[-2].split()
        assert float(first_stop[-1]) > holdings_y + 60


def test_gleif_consolidation_is_never_worded_as_control():
    answer, svg = the_map(jaguar())
    gleif = {r["owner"]: r["interest"] for r in answer["edges"] if r["source"] == "GLEIF"}
    assert gleif == {
        "Automotive": "Consolidates (accounting) · direct parent · from 2017",
        "Tata Motors": "Consolidates (accounting) · ultimate parent · from 2017",
    }
    # The register's own control edge keeps its word.
    assert any(r["interest"].startswith("Controls") and r["owned"] == "Holdings" for r in answer["edges"])
    assert answer["summary"].startswith("2 current ownership or control edges above Target.")
    assert "2 current GLEIF accounting consolidation edges" in answer["summary"]
    assert "Accounting consolidation (not ownership)" in svg
    assert "consolidated by" in answer["note"]


def test_only_consolidation_names_no_owner():
    answer, _svg = the_map([ent("T", "Target"), ent("A", "A"), rel("T", "A", consolidates("direct"), s="gleif")])
    assert answer["summary"].startswith("No source names a current owner or controller of Target.")
    assert "1 current GLEIF accounting consolidation edge:" in answer["summary"]


def test_one_parent_at_both_levels_is_one_edge_that_says_both():
    answer, svg = the_map([
        ent("T", "Target"), ent("A", "Automotive"),
        rel("T", "A", consolidates("direct"), s="gleif"),
        rel("T", "A", consolidates("ultimate"), s="gleif"),
    ])
    assert len(answer["edges"]) == 2 and answer["current_edges"] == 1
    assert "direct and ultimate" in svg


def test_the_company_holding_a_second_layer_owner_is_a_cross_holding():
    answer, svg = the_map([
        ent("T", "Target"), ent("H", "Holdings"), ent("A", "Automotive"),
        rel("T", "H", shares()), rel("H", "A", shares()), rel("A", "T", shares(5.0)),
    ])
    assert "1 edge where a company holds part of one of its own owners" in answer["summary"]
    assert len(re.findall(r'<path d="M\d+ \d+ Q', svg)) == 1


def test_two_owners_holding_each_other_are_one_cross_holding():
    layer, cross = O._map_layers(
        [("A", "T"), ("B", "T"), ("B", "A"), ("A", "B")], {"T"}, {"T": 0, "A": 1, "B": 1}
    )
    assert cross == {("A", "B")}
    assert layer == {"T": 0, "A": 1, "B": 2}


def test_an_owner_whose_hold_has_ended_makes_no_cross_holding():
    answer, _svg = the_map([
        ent("T", "Target"), ent("A", "Former parent"),
        rel("T", "A", shares(endDate="2020-01-01")), rel("A", "T", shares(5.0)),
    ])
    assert "cross-holding" not in answer["summary"]


def test_the_ultimate_parent_hint_never_contradicts_a_drawn_edge():
    # The direct parent is filed as holding the ultimate one: the filing wins.
    layer, cross = O._map_layers(
        [("D", "T"), ("U", "T"), ("D", "U")], {"T"}, {"T": 0, "D": 1, "U": 1}, [("U", "D")]
    )
    assert cross == set()
    assert layer == {"T": 0, "U": 1, "D": 2}


def test_which_relationships_are_read_as_consolidation():
    child = consolidates("direct", "child")
    child["details"] += "; also its ultimate consolidating parent"
    assert gleif_consolidation_levels(rel("T", "A", child, s="gleif")) == ["direct", "ultimate"]
    quoted = {"type": "otherInfluenceOrControl",
              "details": "LEI RelationshipType: IS_ULTIMATELY_CONSOLIDATED_BY"}
    assert gleif_consolidation_levels(rel("T", "A", quoted, s="gleif")) == ["ultimate"]
    # The same words from another publisher, or a branch's head office, are not.
    assert gleif_consolidation_levels(rel("T", "A", child, s="opensanctions")) == []
    head = {"type": "otherInfluenceOrControl", "details": "GLEIF head office: the subject is a branch"}
    assert gleif_consolidation_levels(rel("T", "A", head, s="gleif")) == []
