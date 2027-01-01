"""The answer to "Who owns and controls it?" in fixed words
(``opencheck.ownership_answer``). Each case is the shape of a real company the
draft was run on, with invented parties."""

from __future__ import annotations

import pytest

from opencheck import integrated_ownership as io
from opencheck import ownership_answer as A
from tests.test_lei_registration import AFPC, afpc_client  # noqa: F401

AS_OF = "2026-12-23"
NAMES = {
    "companies_house": "UK Companies House", "gleif": "GLEIF", "wikidata": "Wikidata",
    "climatetrace": "Global Energy Monitor / Climate TRACE",
    "ariregister": "Estonian e-Business Register (e-Äriregister)", "opensanctions": "OpenSanctions",
    "sec_edgar": "SEC EDGAR — U.S. Securities and Exchange Commission",
}


def src(s):
    return {"description": NAMES[s], "opencheckSourceId": s}


def ent(i, name, s="companies_house", *, code=None, etype="registeredEntity", other=None):
    rd = {"entityType": {"type": etype}, "name": name}
    if code:
        rd["jurisdiction"] = {"name": code, "code": code}
    if other:
        rd["alternateNames"] = other
    return {"statementId": i, "recordId": i, "recordType": "entity", "recordDetails": rd, "source": src(s)}


def per(i, name, s="companies_house"):
    return {"statementId": i, "recordId": i, "recordType": "person", "source": src(s),
            "recordDetails": {"personType": "knownPerson", "names": [{"type": "legal", "fullName": name}]}}


def rel(i, party, *interests, s="companies_house", subj="T", date="2016-05-16"):
    return {"statementId": i, "recordId": i, "recordType": "relationship", "statementDate": date,
            "recordDetails": {"isComponent": False, "subject": subj, "interestedParty": party,
                              "interests": list(interests)}, "source": src(s)}


def shares(lo=None, hi=None, bo=False, **kw):
    out = {"type": "shareholding", "beneficialOwnershipOrControl": bo, **kw}
    if lo is not None:
        out["share"] = {"exact": lo} if hi is None else {"minimum": lo, "maximum": hi}
    return out


def answer(*bods, home="GB", disclosure=None):
    stmts = [ent("T", "Target Ltd", code=home), *bods]
    payload = io.compute(stmts, ["T"], AS_OF)
    sources = {sid: {"entries": entries} for sid, entries in (disclosure or {}).items()}
    return A.compute(stmts, ["T"], jurisdiction=home, integrated=payload,
                     disclosure={"sources": sources}, as_of=AS_OF)


def test_two_companies_from_one_other_country():
    a = answer(ent("m", "Alpha Bank", code="IR"), ent("t", "Beta Bank", code="IR"),
               rel("r1", "m", shares(50, 75)), rel("r2", "t", shares(25, 50)))
    assert a["sentence"] == (
        "Two companies registered in Iran own it: Alpha Bank (50–75%) and Beta Bank (25–50%).")
    assert a["reach"]["text"] == "Stops at Alpha Bank and Beta Bank: no source read names their owners."
    assert a["source"]["dated"] == "record dated 16 May 2016"
    assert a["people"] == "No source read names a beneficial owner."


def test_people_lead_with_the_companies_they_hold_through_as_the_route():
    bo = {"type": "shareholding", "beneficialOwnershipOrControl": True, "directOrIndirect": "indirect"}
    a = answer(
        per("p1", "Ann Alder", "ariregister"), per("p2", "Ben Birch", "ariregister"),
        *(ent(x, n, "ariregister", code="EE") for x, n in (("c1", "Esimene OÜ"), ("c2", "Teine OÜ"), ("c3", "Kolmas OÜ"))),
        *(rel(f"h{c}", c, shares(33.33), s="ariregister") for c in ("c1", "c2", "c3")),
        rel("o1", "p1", shares(100.0), s="ariregister", subj="c1"),
        rel("o2", "p1", shares(100.0), s="ariregister", subj="c2"),
        rel("o3", "p2", shares(100.0), s="ariregister", subj="c3"),
        rel("b1", "p1", bo, s="ariregister"), rel("b2", "p2", bo, s="ariregister"), home="EE")
    assert a["sentence"] == (
        "Two people own it, through three companies: Ann Alder (66.66%) and Ben Birch (33.33%).")
    assert a["people"] == "The register declares both as beneficial owners."
    assert a["reach"] == {**a["reach"], "complete": True, "text": "Every branch ends at a person."}


def test_a_flagged_person_with_no_size_does_not_displace_the_company_that_holds():
    """John Lewis: the chair of the trust company is flagged, indirectly."""
    a = answer(ent("c", "Parent Plc", code="GB"), per("p", "Chris Cole"),
               rel("r1", "c", shares(75, 100)),
               rel("r2", "p", shares(bo=True, directOrIndirect="indirect"), date="2024-09-12"))
    assert a["sentence"] == "Parent Plc owns 75–100% of it."
    assert a["people"] == "The register declares Chris Cole as its beneficial owner."
    assert a["source"]["dated"] == "record dated 16 May 2016"


def test_the_state_owns_and_the_minister_is_the_line_below():
    a = answer(ent("m", "Rahandusministeerium", "ariregister", code="EE", etype="stateBody"),
               per("p", "Dana Dale", "ariregister"),
               rel("r1", "m", shares(100.0, startDate="2025-07-14"), s="ariregister"),
               rel("r2", "p", {"type": "appointmentOfBoard", "beneficialOwnershipOrControl": True},
                   s="ariregister"), home="EE")
    assert a["sentence"] == "The state of Estonia owns 100% of it, through Rahandusministeerium."
    assert a["people"] == (
        "The register declares Dana Dale as its beneficial owner, for control rather than shares.")
    assert a["reach"]["text"] == "The chain ends at a state."


def test_a_listed_company_is_exempt_whatever_another_source_lists():
    a = answer(ent("n", "Harbour Nominees Ltd", "climatetrace", code="GB"),
               rel("r1", "n", shares(26.19), s="climatetrace"),
               disclosure={"companies_house": [{"value": "exempt", "covers": "beneficial_owners",
                                                "reasons": ["psc-exempt-as-trading-on-uk-regulated-market"]}]})
    assert a["case"] == "exempt"
    assert a["sentence"] == (
        "No register names an owner. Its shares are listed, so UK law exempts it from naming its controllers.")
    assert a["holders"][0]["nominee"] == A.NOMINEE_NAME_NOTE


def test_an_official_register_writes_the_sentence_and_the_other_source_is_a_note():
    a = answer(ent("c", "Parent Plc"), ent("w", "Quite Different AG", "wikidata"),
               rel("r1", "c", shares(25, 50)), rel("r2", "w", shares(90.0), s="wikidata"))
    assert a["sentence"] == "Parent Plc owns 25–50% of it."
    assert [n["text"] for n in a["notes"]] == ["Wikidata names Quite Different AG (90%)."]


def test_a_source_that_is_not_a_register_is_named_and_a_dotted_name_stays_whole():
    a = answer(ent("c", "A.P. HOLDING A/S", "wikidata"), ent("d", "Family Fund", "wikidata"),
               rel("r1", "c", shares(45.3), s="wikidata"), rel("r2", "d", shares(9.9), s="wikidata"))
    assert a["sentence"] == (
        "A.P. HOLDING A/S owns 45.3% of it, according to Wikidata. One smaller holder is also named.")


def test_a_researched_dataset_comes_before_wikidata_even_when_wikidata_says_more():
    a = answer(ent("g", "Fund One", "climatetrace"), ent("w", "Fund Two", "wikidata"),
               rel("r1", "g", shares(81.48), s="climatetrace"), rel("r2", "w", shares(98.27), s="wikidata"))
    assert a["said_by"] == "climatetrace"


def test_small_holders_are_never_called_the_owner():
    a = answer(ent("g", "Fund One", "climatetrace"), rel("r1", "g", shares(5.6), s="climatetrace"))
    assert a["case"] == "small_holders"
    assert a["sentence"].startswith("No one is recorded as holding 25% or more of it.")


def _filers(*sizes, **kw):
    """Shareholders in SEC filings made before the company was sold."""
    return [x for i, n in enumerate(sizes) for x in (
        ent(f"f{i}", f"Filer {i} Inc", "sec_edgar", code="US"),
        rel(f"fr{i}", f"f{i}", shares(n), s="sec_edgar", date="2025-05-07"))]


NEW_OWNER = (ent("g", "New Parent Inc", "climatetrace", code="US"), rel("rg", "g", shares(100.0), s="climatetrace"))


def test_small_holders_in_a_filing_do_not_hide_the_owner_another_source_names():
    """U.S. Steel: the last SEC filings are from before Nippon Steel bought it."""
    a = answer(*_filers(8.8, 4.6), *NEW_OWNER,
               ent("w", "Parent of Parent KK", "wikidata", code="JP"), rel("rw", "w", shares(100.0), s="wikidata"),
               home="US")
    assert a["sentence"] == (
        "New Parent Inc owns 100% of it, according to Global Energy Monitor. "
        "SEC EDGAR names no holder of 25% or more; its latest record is dated 7 May 2025.")
    assert a["said_by"] == "climatetrace" and a["case"] == "holders"
    assert a["reach"]["text"] == "Stops at New Parent Inc: no source read names its owners."
    assert [n["text"] for n in a["notes"]] == ["Wikidata names Parent of Parent KK (100%)."]
    assert [(r["label"], r["large"]) for r in a["comparison"]["rows"]] == [
        ("New Parent Inc", True), ("Parent of Parent KK", True), ("Filer 0 Inc", False), ("Filer 1 Inc", False)]


def test_filings_that_add_up_to_most_of_it_are_still_only_filings():
    a = answer(*_filers(20.0, 20.0, 15.0), *NEW_OWNER, home="US")
    assert a["said_by"] == "climatetrace"


def test_partners_in_a_register_stay_the_answer_whatever_another_source_says():
    a = answer(*(per(f"p{i}", f"Person {i}") for i in range(5)),
               *(rel(f"r{i}", f"p{i}", shares(20.0, bo=True)) for i in range(5)), *NEW_OWNER)
    assert a["said_by"] == "companies_house"


def test_filings_keep_the_sentence_when_no_source_names_a_large_holder():
    a = answer(*_filers(8.8), ent("w", "Fund Two", "wikidata"), rel("rw", "w", shares(9.5), s="wikidata"), home="US")
    assert a["said_by"] == "sec_edgar" and a["case"] == "small_holders"
    assert a["sentence"] == (
        "No one is recorded as holding 25% or more of it. The largest named holder is Filer 0 Inc (8.8%).")


def test_a_small_filers_beneficial_ownership_is_not_denied():
    """An SEC filer with 5.4% is a "beneficial owner" in the SEC's sense."""
    a = answer(per("l", "Lee Loe", "sec_edgar"), rel("rl", "l", shares(5.4, bo=True), s="sec_edgar"),
               *NEW_OWNER, home="US")
    assert a["people"] == "No source read names a beneficial owner with 25% or more."


def test_partners_who_each_hold_a_little_are_named_together():
    a = answer(*(per(f"p{i}", f"Person {i}") for i in range(5)),
               *(rel(f"r{i}", f"p{i}", shares(20.0, bo=True)) for i in range(5)))
    assert a["sentence"] == "Five people own it: Person 0 (20%), Person 1 (20%) and 3 more."


def test_control_without_a_share_says_so():
    a = answer(per("p", "Eve Elm"), rel("r", "p", {"type": "otherInfluenceOrControl",
                                                  "beneficialOwnershipOrControl": True}))
    assert a["sentence"] == "Eve Elm controls it. The source gives no share."


def test_votes_are_not_called_ownership():
    a = answer(per("p", "Eve Elm"), rel("r", "p", {"type": "votingRights", "share": {"minimum": 50, "maximum": 75},
                                                  "beneficialOwnershipOrControl": True}))
    assert a["sentence"] == "Eve Elm holds 50–75% of the votes in it."


def test_an_ended_holding_is_not_an_owner():
    a = answer(ent("c", "Former Plc"), rel("r", "c", shares(75, 100, endDate="2020-01-01")))
    assert a["case"] == "none"


@pytest.mark.parametrize(("value", "case", "sentence"), [
    ("none_exist", "none_exist",
     "The company has told UK Companies House that no one has significant control of it."),
    ("unreachable", "unreachable", "No owner found, but a source that may name one did not answer."),
    ("restricted", "restricted", "No source read names an owner."),
    ("none_filed", "none", "No source read names an owner."),
])
def test_nobody_named_says_why(value, case, sentence):
    a = answer(disclosure={"companies_house": [{"value": value, "covers": "beneficial_owners"}]})
    assert (a["case"], a["sentence"]) == (case, sentence)


def test_a_restricted_register_is_said_once():
    a = answer(disclosure={"ares": [{"value": "restricted", "covers": "beneficial_owners"}]}, home="CZ")
    assert a["people"] == "Beneficial owners in Czechia are not public."


def test_a_government_filed_as_a_company_is_not_registered_anywhere():
    a = answer(ent("g", "The Harbour Government", code="AE"),
               rel("r", "g", {"type": "otherInfluenceOrControl", "beneficialOwnershipOrControl": False}))
    assert a["sentence"] == "The Harbour Government controls it. The source gives no share."


def test_a_latin_name_a_source_gives_is_shown_beside_the_filed_one():
    a = answer(ent("c", "شركة", other=["Harbour Energy PJSC"]), rel("r", "c", shares(100.0)))
    assert a["sentence"] == "شركة (Harbour Energy PJSC) owns 100% of it."


def test_a_multiplied_range_is_whole_numbers():
    assert A._text((21.09, 75.0)) == "21–75%"
    assert A._text((66.66, 66.66)) == "66.66%"


def test_the_module_stays_out_of_the_risk_engine():
    import ast
    from pathlib import Path

    pkg = Path(A.__file__).parent
    for name in ("risk.py", "verdict.py", "signalstats.py"):
        tree = ast.parse((pkg / name).read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom | ast.Import):
                assert "ownership_answer" not in ast.dump(node)


def test_an_unsized_wikidata_owner_is_not_called_a_controller():
    loose = {"type": "otherInfluenceOrControl"}
    a = answer(ent("w", "Oak Group", "wikidata"), rel("r", "w", loose, s="wikidata"))
    assert a["sentence"] == "Wikidata names Oak Group as its owner or parent. It gives no share."


def test_figures_over_a_hundred_per_cent_say_they_overlap():
    a = answer(ent("c", "Oak Holdings", "wikidata"), ent("d", "Elm Fund", "wikidata"),
               rel("r1", "c", shares(77.1), s="wikidata"), rel("r2", "d", shares(28.1), s="wikidata"))
    assert a["notes"][0]["text"] == "These figures add up to more than 100%, so some of them overlap."


def _persia():
    return answer(ent("m", "Alpha Bank", code="IR"), ent("t", "Beta Bank", code="IR"),
                  rel("r1", "m", shares(50, 75)), rel("r2", "t", shares(25, 50)))


def test_the_bar_is_the_holders_and_what_the_ranges_leave_open():
    a = _persia()
    assert [(s["kind"], s["label"], s["text"], s["width"]) for s in a["bar"]] == [
        ("holder", "Alpha Bank", "50–75%", 50.0),
        ("holder", "Beta Bank", "25–50%", 25.0),
        ("range", A.RANGE_LABEL, "25%", 25.0),
    ]


def test_the_bar_adds_up_and_names_what_the_source_does_not():
    a = answer(ent("c", "Oak Holdings", "climatetrace"), rel("r", "c", shares(60.0), s="climatetrace"))
    assert sum(s["width"] for s in a["bar"]) == 100
    assert a["bar"][-1] == {"kind": "rest", "label": A.REST_LABEL, "party": None, "text": "40%", "width": 40.0}


def test_the_diagram_draws_the_companies_between():
    declared = {"type": "otherInfluenceOrControl", "beneficialOwnershipOrControl": True}
    a = answer(ent("h", "Holding OÜ"), per("p", "Ann Example"), rel("r1", "h", shares(100.0)),
               rel("r2", "p", shares(100.0), subj="h"), rel("r3", "p", declared))
    assert a["sentence"] == "Ann Example owns 100% of it, through Holding OÜ."
    d = a["diagram"]
    assert [(n["id"], n["layer"], n["kind"]) for n in d["nodes"]] == [
        ("subject", 0, "subject"), ("h", 1, "entity"), ("p", 2, "person"),
    ]
    assert [(e["owner"], e["owned"], e["text"]) for e in d["edges"]] == [
        ("h", "subject", "100%"), ("p", "h", "100%"),
    ]


def test_no_diagram_when_nobody_is_named_or_a_line_would_pass_a_box():
    assert answer()["diagram"] is None
    # Ann holds part of the target herself and the rest through a company: a
    # line past that company's box would read as a holding in it.
    a = answer(ent("h", "Holding OÜ"), per("p", "Ann Example"),
               rel("r1", "h", shares(50.0)), rel("r2", "p", shares(100.0), subj="h"), rel("r3", "p", shares(50.0)))
    assert a["diagram"] is None or all(
        {n["id"]: n["layer"] for n in a["diagram"]["nodes"]}[e["owner"]]
        - {n["id"]: n["layer"] for n in a["diagram"]["nodes"]}[e["owned"]] == 1
        for e in a["diagram"]["edges"]
    )


def test_a_holder_carries_every_record_id_a_signal_could_name():
    a = _persia()
    assert a["holders"][0]["ids"] == ["m"]


def test_an_answer_that_cannot_be_worked_out_is_none_not_an_error(monkeypatch):
    def broken(*_a, **_k):
        raise RuntimeError("no")

    monkeypatch.setattr(A, "compute", broken)
    assert A.for_lookup([], jurisdiction=None, integrated=None, disclosure=None) is None


def test_the_reports_print_the_runs_own_answer():
    from opencheck.reporting import html_report, markdown_report

    report = {"ownership_answer": _persia()}
    html = html_report._ownership_answer(report)
    text = "\n".join(markdown_report._ownership_answer(report))
    for out in (html, text):
        assert "Who owns and controls it?" in out
        assert "Alpha Bank" in out and "50–75%" in out and "Iran" in out
        assert "UK Companies House" in out
    # A report saved before the answer existed gets no section worked out later.
    assert html_report._ownership_answer({"bods": []}) == ""
    assert markdown_report._ownership_answer({}) == []


def test_a_lookup_carries_the_answer_its_own_statements_give(afpc_client) -> None:  # noqa: F811
    body = afpc_client.get("/lookup", params={"lei": AFPC}).json()
    assert body["ownership_answer"]["sentence"]
    assert body["ownership_answer"] == A.for_report(body)
    stream = afpc_client.get("/lookup-stream", params={"lei": AFPC}).text
    assert stream.count("event: ownership_answer") == 1
