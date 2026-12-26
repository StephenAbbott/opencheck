"""One owner, one row (the listed-several-times ticket, 26 Dec 2026).

Volkswagen's list showed Porsche Automobil Holding SE twice at 31.9%, once per
source. The shared cases (``sameOwnerCases.json``) also run in vitest.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest

from opencheck import amlr_control, owners
from opencheck import integrated_ownership as io
from opencheck.mcp.shaping import _integrated_ownership

CASES = json.loads(
    (Path(__file__).resolve().parents[2] / "frontend/src/lib/sameOwnerCases.json").read_text()
)["cases"]
AS_OF = "2026-12-26"


def _bods(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = [{
        "statementId": "subject", "recordId": "subject", "recordType": "entity",
        "recordDetails": {"name": "The company", "entityType": {"type": "registeredEntity"}},
    }]
    for o in rows:
        person = o.get("kind") == "person"
        source = {"opencheckSourceId": o["source"], "description": o["source"],
                  "type": ["officialRegister" if o.get("official") else "thirdParty"]}
        out += [{
            "statementId": o["id"], "recordId": o["id"],
            "recordType": "person" if person else "entity", "source": source,
            "recordDetails": {
                **({"personType": "knownPerson", "names": [{"fullName": o["name"]}]} if person
                   else {"name": o["name"], "entityType": {"type": o.get("type", "registeredEntity")}}),
                **({"birthDate": o["birth"]} if o.get("birth") else {}),
                **({"jurisdiction": {"code": o["country"]}} if o.get("country") else {}),
                "identifiers": [{"scheme": "XI-LEI", "id": o["lei"]}] if o.get("lei") else [],
            },
        }, {
            "statementId": f"r-{o['id']}", "recordId": f"r-{o['id']}",
            "recordType": "relationship", "source": source,
            "recordDetails": {
                "subject": o.get("of", "subject"), "interestedParty": o["id"],
                "interests": [{"type": "shareholding", "share": {"exact": o["share"]}}],
            },
        }]
    return out


def _answer(rows: list[dict[str, Any]], jurisdiction: str = "DE") -> dict[str, Any]:
    bods = _bods(rows)
    net = owners.Network(bods, ["subject"], io.listed(bods, ["subject"], AS_OF), set(), {}, 0, False, 1)
    return owners.owners_answer(
        lei=None, legal_name="The company", jurisdiction=jurisdiction, net=net,
        rule=owners.resolve_rule(jurisdiction, on=AS_OF), depth=1, as_of=AS_OF)


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_the_cases_the_frontend_also_runs(case: dict[str, Any]) -> None:
    bods = _bods(case["owners"])
    before = copy.deepcopy(bods)
    got = io.listed(bods, ["subject"], AS_OF)["holders"]
    assert [
        {"party": h["party"],
         "figures": [[f["source_id"], f["text"], f.get("party")] for f in h["figures"]],
         **({"other_records": h["other_records"]} if h.get("other_records") else {})}
        for h in got
    ] == case["expect"]
    assert all((h.get("matched_by") == "name") == bool(h.get("other_records")) for h in got)
    assert bods == before, "the statements are never merged"


def test_a_missing_legal_form_is_the_same_owner_and_two_forms_are_not() -> None:
    def names(a: str, b: str) -> list[str]:
        rows = [{"id": "a", "name": a, "source": "wikidata", "share": 17},
                {"id": "b", "name": b, "source": "climatetrace", "share": 10.4}]
        return [h["name"] for h in io.listed(_bods(rows), ["subject"], AS_OF)["holders"]]

    assert names("Qatar Holding", "Qatar Holding LLC") == ["Qatar Holding"]
    assert names("Alpha Holding AG", "Alpha Holding GmbH") == ["Alpha Holding AG", "Alpha Holding GmbH"]


VW = CASES[0]["owners"]


def test_the_owners_answer_names_porsche_once_everywhere() -> None:
    answer = _answer(VW)
    assert [(o["name"], [f["text"] for f in o["figures"]]) for o in answer["calculated_owners"]] == [
        ("Porsche  Automobil Holding SE", ["31.9%", "31.9%"])]
    assert answer["calculated_owners"][0]["matched_by"] == "name"
    assert len(answer["chain_stops"]) == 1
    assert "1 chain(s) stop" in answer["summary"]
    assert answer["summary"].count("Porsche") == 1


def test_a_source_below_the_threshold_is_still_quoted_beside_one_above() -> None:
    rows = [{"id": "a", "name": "Alpha Holding", "source": "wikidata", "share": 30},
            {"id": "b", "name": "Alpha Holding", "source": "climatetrace", "share": 20}]
    answer = _answer(rows)
    assert [(f["text"], f["position"]) for f in answer["calculated_owners"][0]["figures"]] == [
        ("30%", "above"), ("20%", "below")]
    assert "20%" not in answer["summary"], "only the figure above it is said to be"
    assert answer["largest_below_threshold"] == []


def test_a_chain_goes_on_when_either_record_has_an_owner() -> None:
    above = {"id": "x", "name": "Family Trust", "source": "wikidata", "share": 60, "of": "w-por"}
    assert _answer([*VW, above])["chain_stops"] == []


async def test_depth_follows_the_record_that_has_the_lei() -> None:
    rows = [{**VW[0], "lei": "529900XXXXXXXXXXXX12"}, *VW[1:]]
    bods = _bods(rows)
    asked: list[tuple[str, str]] = []

    async def hop(lei: str, anchor: str) -> list[dict[str, Any]]:
        asked.append((lei, anchor))
        return []

    await owners.grow(bods, ["subject"], None, owners.resolve_rule("DE", on=AS_OF), 2, hop, AS_OF)
    assert asked == [("529900XXXXXXXXXXXX12", "w-por")]


def test_the_control_list_knows_every_record_of_a_listed_owner() -> None:
    rows = [{"id": "a", "name": "Ann Lee", "kind": "person", "source": "wikidata", "share": 60},
            {"id": "b", "name": "Ann Lee", "kind": "person", "source": "climatetrace", "share": 60}]
    bods = _bods(rows)
    payload = io.listed(bods, ["subject"], AS_OF)
    rule = owners.resolve_rule("DE", rule="amlr")
    calculated, _ = owners.calculated_owners(payload, rule)
    canon = owners.party_canon(bods, AS_OF)
    routes = amlr_control.routes(bods, ["subject"], AS_OF, canon)
    assert {r["party"] for r in routes} == {"a", "b"}
    assert amlr_control.block(rule, routes, calculated, [], payload, canon)["people"] == []


def test_one_state_under_one_name_keeps_each_bodys_figure() -> None:
    rows = [{"id": "a", "name": "Government of Norway", "type": "state", "country": "NO", "source": "wikidata", "share": 67},
            {"id": "b", "name": "Government of Norway", "type": "state", "country": "NO", "source": "climatetrace", "share": 66}]
    [row] = _answer(rows, "NO")["calculated_owners"]
    assert row["kind"] == "state"
    assert [(f["text"], f["as"]) for f in row["figures"]] == [
        ("67%", "Government of Norway"), ("66%", "Government of Norway")]


def test_an_agent_and_the_reports_get_one_row_with_both_sources() -> None:
    from types import SimpleNamespace

    bods = _bods(VW)
    payload = io.listed(bods, ["subject"], AS_OF)
    shaped = _integrated_ownership(SimpleNamespace(integrated_ownership=payload, bods=bods, lei=None))
    assert shaped and shaped["holders_total"] == 2
    assert shaped["holders"][0]["matched_by"] == "name"
    assert [r[2] for r in io.report_rows(payload)][:2] == ["climatetrace", "wikidata"]
    assert io.holder_line(payload["holders"][0]).count("Porsche") == 1
