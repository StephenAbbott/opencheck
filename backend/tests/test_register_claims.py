"""Nigeria's register is quoted, not repeated as fact (``register_claims``).

The MTN Nigeria ticket, 28 Dec 2026: the register lists the MTN group's chief
executive for the 73.39% the accounts give its parent."""

from __future__ import annotations

import json
from typing import Any

import pytest

from opencheck import accuracy
from opencheck import integrated_ownership as io
from opencheck import ownership_answer as oa
from opencheck import sanctions_ownership as so
from opencheck.bods import map_cac_nigeria, map_eiti_bo
from opencheck.bods.statements import make_entity_statement, make_relationship_statement
from opencheck.register_claims import claiming_register

AS_OF = "2026-12-28"
ALL = ["us_ofac_sdn", "eu_fsf", "gb_hmt_sanctions", "ca_dfatd_sema_sanctions"]
WHY = (
    " Nigeria's register asks for the people in control, so a company may file a person, "
    "such as an executive, for shares its parent holds."
)


def _psc(name: str, share: float | None = 73.39, kind: str = "person", **over: Any) -> dict[str, Any]:
    return {
        "psc_id": name, "owner_name": name, "owner_kind": kind, "psc_status": "ACTIVE",
        "notified": "2024-10-11", "shares": True, "share_pct_direct": share, "voting": True,
        "voting_pct_direct": share, **over,
    }


def _cac(*pscs: dict[str, Any], source: str = "cac_nigeria") -> list[dict[str, Any]]:
    record = {"rc": "395010", "company": "MTN NIGERIA COMMUNICATIONS PLC", "pscs": list(pscs)}
    if source == "eiti_bo":
        return list(map_eiti_bo({"record": {"register_id": "nigeria_cac", "nigeria": record}}))
    return list(map_cac_nigeria({"record": record}))


def _above(subject: dict[str, Any], source: str, name: str, interest: dict[str, Any]) -> list[dict[str, Any]]:
    party = make_entity_statement(source_id=source, local_id=name, name=name)
    return [party, make_relationship_statement(
        source_id=source, local_id=f"r:{name}", subject_statement_id=subject["recordId"],
        interested_party_statement_id=party["recordId"], interested_party_type="entity",
        interests=[interest])]


def _answer(stmts: list[dict[str, Any]]) -> dict[str, Any]:
    ids = [stmts[0]["statementId"]]
    return oa.compute(stmts, ids, jurisdiction="NG", integrated=io.compute(stmts, ids, AS_OF),
                      disclosure=None, as_of=AS_OF)


def _mtn() -> dict[str, Any]:
    stmts = _cac(_psc("Ralph Mupita"))
    return _answer(stmts + _above(stmts[0], "wikidata", "MTN Group", {"type": "otherInfluenceOrControl"}))


# --- the words -------------------------------------------------------------------


def test_the_panel_quotes_the_register_and_names_the_parent():
    a = _mtn()
    assert a["sentence"] == "Nigeria's register lists Ralph Mupita as holding 73.39% of it."
    assert [n["text"] for n in a["notes"]] == ["Wikidata names MTN Group as its owner or parent." + WHY]
    # The lead's own note, so the page keeps it beside a column for Wikidata.
    assert a["notes"][0]["source_id"] == a["source"]["id"] == "cac_nigeria"


def test_nothing_in_the_answer_says_the_person_owns_the_shares():
    said = json.dumps({k: v for k, v in _mtn().items() if k != "comparison"})
    assert " owns " not in said and '"owns' not in said
    assert "is listed as holding 73.39% of" in said
    cells = [c["sentence"] for r in _mtn()["comparison"]["rows"] for c in r["cells"] if c["named"]]
    assert cells[0] == "Nigeria's register lists Ralph Mupita as holding 73.39% of it."


def test_the_pooled_copy_of_the_register_is_quoted_too():
    stmts = _cac(_psc("Matthieu Bouyer", 99.99), source="eiti_bo")
    assert _answer(stmts)["sentence"] == "Nigeria's register lists Matthieu Bouyer as holding 99.99% of it."


def test_another_pooled_register_is_not():
    assert claiming_register({"source": {"opencheckSourceId": "eiti_bo", "url": "https://old.e-register.am"}}) is None
    assert claiming_register({"source": {"opencheckSourceId": "companies_house"}}) is None


@pytest.mark.parametrize("pscs, sentence", [
    ([_psc("A One", 50), _psc("B Two", 40)],
     "Nigeria's register lists two people as holding shares in it: A One (50%) and B Two (40%)."),
    ([_psc("A One", None)], "Nigeria's register lists A One as holding shares in it. It does not say how many."),
    ([_psc("A One", 60, shares=False)], "Nigeria's register lists A One as holding 60% of the votes in it."),
    ([_psc("A One", shares=False, voting=False, appoint_board=True)],
     "Nigeria's register lists A One as controlling it. It gives no share."),
])
def test_every_kind_of_entry_is_quoted(pscs, sentence):
    assert _answer(_cac(*pscs))["sentence"] == sentence


def test_gleifs_parent_is_named_when_no_other_source_names_one():
    stmts = _cac(_psc("Ralph Mupita"))
    stmts += _above(stmts[0], "gleif", "MTN Group Limited", {
        "type": "otherInfluenceOrControl", "directOrIndirect": "indirect",
        "details": "IS_ULTIMATELY_CONSOLIDATED_BY"})
    notes = _answer(stmts)["notes"]
    assert [n["text"] for n in notes] == ["GLEIF names MTN Group Limited as its ultimate parent." + WHY]


def test_no_parent_is_named_for_a_small_holding_or_one_the_register_lists_itself():
    small = _cac(_psc("A One", 5.3))
    small += _above(small[0], "wikidata", "Big Group", {"type": "otherInfluenceOrControl"})
    assert not any(WHY in n["text"] for n in _answer(small)["notes"])
    both = _cac(_psc("A One", 40), _psc("Big Group", 60, kind="entity"))
    both += _above(both[0], "wikidata", "Big Group", {"type": "otherInfluenceOrControl"})
    assert not any(WHY in n["text"] for n in _answer(both)["notes"])


# --- the accuracy test -------------------------------------------------------------


def test_the_mtn_facts_in_the_accuracy_set_are_right():
    payload = {"ownership_answer": _mtn()}
    parent = {"fact": "holds", "name": "MTN International (Mauritius) Limited", "also": ["MTN Group"]}
    person = {"fact": "not_holder", "name": "Ralph Mupita"}
    assert accuracy._judge_owner(parent, payload)[0]
    assert accuracy._judge_owner(person, payload)[0]
    # Said as fact, the same person is still wrong.
    for h in payload["ownership_answer"]["holders"]:
        h["listed_by"] = None
    assert not accuracy._judge_owner(person, payload)[0]
    assert not accuracy._judge_owner(parent, payload)[0]


# --- the sanctions 50% test ----------------------------------------------------------


def _test(stmts: list[dict[str, Any]], name: str) -> dict[str, Any] | None:
    party = next(s for s in stmts if name in json.dumps(s["recordDetails"]) and s["recordType"] != "relationship")
    signal = {
        "code": "RELATED_SANCTIONED", "source_id": "opensanctions", "hit_id": "NK-1", "kind": "risk",
        "confidence": "high", "evidence": {
            "subject_statement_id": party["statementId"], "search_name": name, "identifier_match": True,
            "corroboration": [], "datasets": ALL}}
    return so.build_signal([signal], stmts, [stmts[0]["statementId"]], subject="LEI", as_of=AS_OF)


@pytest.mark.parametrize("source", ["cac_nigeria", "eiti_bo"])
def test_a_listed_person_may_meet_and_never_meets(source):
    sig = _test(_cac(_psc("Ralph Mupita"), source=source), "Ralph Mupita")
    assert sig is not None
    assert (sig["code"], sig["kind"]) == ("SANCTIONS_OWNERSHIP_TEST_POSSIBLE", "context")
    assert {r["result"] for r in sig["evidence"]["regimes"]} == {"may_meet"}
    row = sig["evidence"]["regimes"][0]["sources"][0]
    assert row["claimed_by"] == "Nigeria's register"
    assert row["holders"][0]["stake"] == "73.39% as filed"
    assert "does not show that the person owns the shares" in sig["summary"]
    assert "a range that reaches" not in sig["summary"]


def test_a_company_the_register_lists_still_meets():
    sig = _test(_cac(_psc("Parent Ltd", 60, kind="entity")), "Parent Ltd")
    assert sig is not None and sig["code"] == "SANCTIONS_OWNERSHIP_TEST"


def test_a_listed_person_under_the_threshold_raises_nothing():
    assert _test(_cac(_psc("A One", 20)), "A One") is None
