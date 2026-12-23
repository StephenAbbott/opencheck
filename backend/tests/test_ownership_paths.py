"""The path to the top (``opencheck.ownership_paths``): one route from the
company up to each last known owner. Shapes of real companies, invented names."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from opencheck import owners
from opencheck import ownership_paths as P
from tests.test_owners_phase340 import net_for
from tests.test_ownership_answer import AS_OF, NAMES, answer, ent, per, rel, shares

VOTES = {"type": "votingRights", "share": {"minimum": 25, "maximum": 50}}
CONTROL = {"type": "otherInfluenceOrControl"}


@pytest.fixture(autouse=True)
def _names(monkeypatch):
    monkeypatch.setitem(NAMES, "opensanctions", "OpenSanctions")


def paths(*bods, looked_up=()):
    return P.compute([ent("T", "Target Ltd", code="GB"), *bods], ["T"], looked_up=looked_up, as_of=AS_OF)


def names(path):
    return [[p["name"] for p in level["parties"]] for level in path["levels"]]


def lei_ent(i, name, lei, **kw):
    e = ent(i, name, **kw)
    e["recordDetails"]["identifiers"] = [{"scheme": "XI-LEI", "schemeName": "LEI", "id": lei}]
    return e


def test_a_chain_is_read_from_the_owner_down_to_the_company():
    out = paths(ent("a", "Alpha Ltd", code="GB"), ent("b", "Beta Ltd", code="GB"), per("p", "Ann Alder"),
                rel("r1", "a", shares(75, 100)), rel("r2", "b", shares(75, 100), subj="a"),
                rel("r3", "p", shares(50, 75), subj="b"))
    assert out["heading"] == "One path, three steps, ending at a person"
    [path] = out["paths"]
    assert names(path) == [["Ann Alder"], ["Beta Ltd"], ["Alpha Ltd"], ["Target Ltd"]]
    assert path["levels"][0]["link"]["text"] == "owns 50–75% of"
    assert path["levels"][0]["link"]["source"] == "UK Companies House, record dated 16 May 2016"
    assert path["levels"][-1]["parties"][0]["id"] == "subject"
    assert path["levels"][-1]["link"] is None
    assert path["end"] == {"kind": "person", "label": "Ends at a person", "text": None}


def test_owners_who_share_a_path_are_drawn_together():
    people = [per(f"p{n}", f"Person {n}") for n in range(3)]
    out = paths(ent("a", "Alpha LLP", code="GB"), *people, rel("r1", "a", shares(75, 100)),
                *(rel(f"v{n}", f"p{n}", VOTES, subj="a") for n in range(3)))
    assert out["heading"] == "One path, two steps, ending at three people"
    assert names(out["paths"][0])[0] == ["Person 0", "Person 1", "Person 2"]
    assert out["paths"][0]["levels"][0]["link"]["text"] == "each holds 25–50% of the votes in"


def test_the_official_register_comes_first_whatever_another_source_says():
    """TAQA Bratani: the register's controller, then another list's 100%, then
    GLEIF's parent, which is accounting and never a holding."""
    out = paths(
        ent("g", "The Government", code="AE"), rel("r1", "g", CONTROL),
        ent("e", "The Emirate", "opensanctions", code="AE", etype="stateBody"),
        rel("r2", "e", shares(100.0), s="opensanctions"),
        lei_ent("c", "Energy PJSC", "213800E11LI1SCETU492", s="gleif", code="AE"),
        rel("r3", "c", {"type": "otherInfluenceOrControl", "details": "GLEIF Level 2 direct-parent"}, s="gleif"))
    tops = [(p["top"], p["kind"]) for p in out["paths"]]
    assert tops[:2] == [("The Government", "control"), ("The Emirate", "own")]
    assert tops[2] == ("Energy PJSC", "accounts")
    assert out["paths"][2]["levels"][0]["link"]["note"] == P.ACCOUNTS_NOTE
    assert out["paths"][1]["end"]["label"] == "Ends at a state"
    assert out["note"] == P.SEPARATE_NOTE


def test_a_person_flagged_directly_is_drawn_through_the_companies_between():
    bo = shares(bo=True, directOrIndirect="indirect")
    out = paths(ent("a", "Alpha Ltd", code="GB"), per("p", "Ann Alder"), rel("r1", "a", shares(75, 100)),
                rel("r2", "p", shares(100.0), subj="a"), rel("r3", "p", bo))
    [path] = out["paths"]
    assert names(path) == [["Ann Alder"], ["Alpha Ltd"], ["Target Ltd"]]
    assert path["notes"][0] == "Ann Alder is also indirectly linked to this company by UK Companies House."


def test_a_company_not_looked_up_yet_says_so_until_it_has_been():
    # The frontend adds how to: "Run FullCheck to look further up."
    bods = [lei_ent("a", "Alpha Ltd", "213800E11LI1SCETU492", code="GB"), rel("r1", "a", shares(75, 100))]
    assert paths(*bods)["paths"][0]["end"]["kind"] == "not_looked_up"
    after = paths(*bods, looked_up=["a"])["paths"][0]["end"]
    assert after["kind"] == "stops"
    assert after["text"].startswith(P.NOBODY_ABOVE)


def test_a_register_statement_that_there_is_no_one_to_name_is_the_reason():
    """Thames Water: the stop is the register's, not OpenCheck's."""
    none = rel("n", {"reason": "noBeneficialOwners"}, subj="a", date="2017-06-01")
    out = paths(ent("a", "Alpha Ltd", code="GB"), rel("r1", "a", shares(75, 100)), none)
    assert out["paths"][0]["end"] == {
        "kind": "register", "label": "Stops here",
        "text": "The company told UK Companies House it knows of no person or company it has to name (1 June 2017).",
    }


def test_a_loop_of_holdings_ends_and_says_why():
    out = paths(ent("a", "Alpha Ltd", code="GB"), ent("b", "Beta Ltd", code="GB"),
                rel("r1", "a", shares(75, 100)), rel("r2", "b", shares(100.0), subj="a"),
                rel("r3", "a", shares(100.0), subj="b"))
    [path] = out["paths"]
    assert path["end"]["kind"] == "circular"
    assert path["end"]["text"] == P.CIRCULAR


def test_a_step_cut_to_one_party_is_described_as_one():
    """Two holders side by side, each owned differently by the top and each
    holding a different company below: one sentence cannot say it."""
    out = paths(*(ent(x, f"{x.upper()} Ltd", code="GB") for x in ("a", "b", "c", "d")), per("p", "Ann Alder"),
                rel("r1", "a", shares(50, 75)), rel("r2", "b", shares(25, 50)),
                rel("r3", "c", shares(75, 100), subj="a"), rel("r4", "d", shares(75, 100), subj="b"),
                rel("r5", "p", shares(75, 100), subj="c"), rel("r6", "p", CONTROL, subj="d"))
    [path] = out["paths"]
    assert names(path) == [["Ann Alder"], ["C Ltd"], ["A Ltd"], ["Target Ltd"]]
    assert path["levels"][0]["link"]["text"] == "owns 75–100% of"
    assert path["notes"] == [P.OTHER_ROUTES_NOTE]


def test_an_ended_holding_is_not_a_step():
    old = shares(75, 100, endDate="2020-01-01")
    out = paths(ent("a", "Alpha Ltd", code="GB"), rel("r1", "a", old))
    assert out["paths"] == []
    assert out["heading"] == "No owner found"
    assert out["end"]["label"] == "Stops here"


def test_a_long_list_is_counted_past_the_limits():
    crowd = [x for n in range(P.STEP_MAX + 5)
             for x in (ent(f"h{n}", f"Holder {n:03}", "wikidata"), rel(f"r{n}", f"h{n}", shares(1.0), s="wikidata"))]
    step = paths(*crowd)["paths"][0]["levels"][0]
    assert (len(step["parties"]), step["more"]) == (P.STEP_MAX, 5)


def test_the_answer_carries_the_paths_and_the_reports_print_them():
    from opencheck.reporting.html_report import _ownership_paths as html
    from opencheck.reporting.markdown_report import _ownership_paths as markdown

    a = answer(ent("a", "Alpha & Co", code="GB"), rel("r1", "a", shares(75, 100)))
    report = {"ownership_answer": a}
    page = html(report)
    assert "<h2 id=\"topath\">Path to the top</h2>" in page
    assert "Alpha &amp; Co" in page and "↓ owns 75–100% of (UK Companies House, record dated 16 May 2016)" in page
    text = "\n".join(markdown(report))
    assert "## Path to the top" in text and "One path, one step, then it stops." in text
    # Saved before the paths existed: nothing is printed.
    old = {"ownership_answer": {k: v for k, v in a.items() if k != "paths"}}
    assert html(old) == "" and markdown(old) == [] and html({}) == ""


def test_the_map_lists_the_paths_and_draws_no_party_owning_itself():
    """The Emirate and the country fold into one state, and the source's link
    between them became "the UAE owns 100% of itself"."""
    bods = [ent("T", "Target Ltd", code="GB"),
            ent("e", "United Arab Emirates", "opensanctions", code="AE", etype="state"),
            rel("r1", "e", shares(100.0), s="opensanctions"),
            rel("r2", "e", shares(100.0), s="opensanctions", subj="e")]
    net = net_for(bods)
    out, _svg = owners.ownership_map(lei=None, legal_name="Target Ltd", net=net, as_of=AS_OF)
    assert out["current_edges"] == 1
    assert out["paths_to_the_top"]["summary"] == "One path, one step, ending at a state"
    assert out["paths_to_the_top"]["paths"][0]["lines"][0] == "Ends at a state"
    one, _svg = owners.ownership_map(lei=None, legal_name="Target Ltd", net=net, as_of=AS_OF, source="opensanctions")
    assert "paths_to_the_top" not in one


def test_the_endpoint_answers_for_a_posted_network():
    from opencheck.app import app

    bods = [ent("T", "Target Ltd", code="GB"), ent("a", "Alpha Ltd", code="GB"), rel("r1", "a", shares(75, 100))]
    client = TestClient(app)
    r = client.post("/ownership-paths", json={"bods": bods, "subject_ids": ["T"]})
    assert r.status_code == 200
    assert r.json()["paths"][0]["top"] == "Alpha Ltd"
    assert client.post("/ownership-paths", json={"bods": bods, "subject_ids": []}).status_code == 422
    odd = client.post("/ownership-paths", json={"bods": [{"recordType": "relationship", "recordDetails": 7}],
                                                "subject_ids": ["T"]})
    assert odd.status_code in (200, 422)


def test_the_paths_stay_out_of_the_risk_engine():
    pkg = Path(P.__file__).parent
    for file in [pkg / n for n in ("risk.py", "verdict.py", "signalstats.py")] + sorted((pkg / "narrative").glob("*.py")):
        for node in ast.walk(ast.parse(file.read_text())):
            if isinstance(node, ast.ImportFrom | ast.Import):
                assert "ownership_paths" not in ast.dump(node), file
