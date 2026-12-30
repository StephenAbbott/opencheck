"""The EU AML Regulation section on the website and in the reports, and the
Article 67 note (items 7 and 9 of the AMLR Chapter IV ticket)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from opencheck import amlr_answer as A
from opencheck import ownership_answer as OA
from opencheck.reporting import html_report, markdown_report
from opencheck.sector_exposure import eu_contract_note
from tests.test_amlr_people import _boards, _foundation, _role
from tests.test_owners_phase340 import AS_OF, BAND, X, ent, per, rel

EE = "ariregister"


def _section(bods, jurisdiction="EE", as_of=AS_OF):
    return OA.compute(bods, ["T"], jurisdiction=jurisdiction, integrated=None, disclosure=None, as_of=as_of)["amlr"]


def _groups(s):
    return {g["key"]: g for g in s["groups"]}


def _owned(*more, share=X(60)):
    return [ent("T", "Target", EE), per("P", "Pat", EE), rel("r", "T", "P", share, s=EE), *more]


@pytest.mark.parametrize("jurisdiction,shown", [("EE", True), ("DE", True), ("GB", False), ("NO", False), (None, False)])
def test_only_a_company_in_a_member_state_has_the_section(jurisdiction, shown):
    assert (_section(_owned(), jurisdiction) is not None) is shown


def test_an_owner_by_shares_is_one_group_under_article_52():
    s = _section(_owned())
    assert s["sentence"] == (
        "The Regulation's tests, which apply from 10 July 2027, reach one person in the records read.")
    (g,) = s["groups"]
    assert (g["key"], g["article"]) == ("shares", "52")
    assert g["people"][0]["detail"] == "60%, Estonian e-Business Register (e-Äriregister)"
    assert _section(_owned(), as_of="2027-07-10")["sentence"] == (
        "The Regulation's tests reach one person in the records read.")


def test_a_band_across_the_threshold_is_possible_never_certain():
    s = _section(_owned(share=BAND(20, 30)))
    assert s["sentence"].endswith("may reach one person in the records read. Their exact holding is not stated.")
    assert s["groups"][0]["people"][0]["uncertain"] is True


def test_votes_control_and_a_foundation_each_have_their_group():
    bods = [ent("T", "Target", EE), ent("H", "HoldCo", EE), per("C", "Cat", EE), per("V", "Vic", EE), _foundation("F"),
            rel("1", "T", "H", X(30), s=EE), rel("2", "H", "C", X(60), s=EE),
            rel("3", "T", "V", X(30), s=EE, t="votingRights"), rel("4", "T", "F", X(40), s=EE), *_boards("F")]
    g = _groups(_section(bods))
    assert set(g) == {"control", "rights", "through"}
    assert g["control"]["people"][0]["name"] == "Cat"
    assert g["rights"]["people"][0]["detail"].startswith("30% of votes, ")
    assert g["through"]["title"] == "Through Hea Sihtasutus"
    assert [p["name"] for p in g["through"]["people"]] == ["Fred Fond", "Mari Mets", "Siim Saar"]
    assert g["through"]["note"].endswith("No source read gives the beneficiaries.")


def test_a_foundation_nobody_is_named_for_is_said_not_dropped():
    s = _section([ent("T", "Target", EE), _foundation("F"), rel("4", "T", "F", X(40), s=EE)])
    g = _groups(s)["through_unnamed"]
    assert [p["name"] for p in g["people"]] == ["Hea Sihtasutus"] and "No source read names them" in g["note"]
    # The foundation is not a person, so nobody is reached.
    assert "reach nobody" in s["sentence"]


def test_the_sentence_counts_everyone_in_a_position_not_only_those_shown():
    """Nadace nemocnice v Jablonci nad Nisou read "nobody": the eight rows shown
    were companies that founded it, and its eight board members came after."""
    said = []
    for n in range(10):
        said += [ent(f"C{n}", f"Company {n}", EE), _role(f"c{n}", "T", f"C{n}", "Founder (asutaja)", t="shareholding")]
    s = _section([_foundation(), *said, *_boards()])
    assert s["sentence"].endswith("The sources record three people and ten organisations in these positions.")
    (g,) = s["groups"]
    assert len(g["people"]) == 13 and g["more"] == 0
    # The page folds a long group; the reports cut it and count the rest.
    rows = A.report_section({"amlr": s})["groups"][0]["rows"]
    assert len(rows) == 9 and rows[-1] == "and 5 more"


def test_a_foundation_itself_is_read_by_its_positions():
    s = _section([_foundation(), *_boards()])
    assert s["sentence"].startswith("This is a foundation, so Article 57 counts the founders")
    assert s["sentence"].endswith("The sources record three people in these positions.")
    assert list(_groups(s)) == ["positions"]


def test_senior_managers_are_headed_as_not_owners():
    s = _section([ent("T", "Target", EE), per("M", "Mari Mets", EE),
                  _role("1", "T", "M", "Board member (juhatuse liige)")])
    (g,) = s["groups"]
    assert g["title"] == "Senior managers, not beneficial owners" and g["article"] == "63(4)"
    assert "reach nobody" in s["sentence"]


def test_a_company_the_chain_stops_at_is_named():
    s = _section([ent("T", "Target", EE), ent("H", "HoldCo", EE), rel("1", "T", "H", X(80), s=EE)])
    assert s["sentence"].endswith("The chain stops at HoldCo, whose owners are not in the records read.")


def test_a_declared_owner_the_tests_do_not_reach_is_kept_apart():
    s = _section([ent("T", "Target", EE), per("D", "Dan", EE),
                  rel("1", "T", "D", s=EE, t="otherInfluenceOrControl", bo=True)])
    assert [p["name"] for p in _groups(s)["declared"]["people"]] == ["Dan"]


def test_a_very_long_group_is_cut_and_counted(monkeypatch):
    monkeypatch.setattr(A, "GROUP_MAX", 9)
    seats = [x for n in range(11) for x in (
        per(f"p{n}", f"Person {n:02}", EE), _role(f"r{n}", "T", f"p{n}", "Board member (juhatuse liige)"))]
    (g,) = _section([ent("T", "Target", EE), *seats])["groups"]
    assert (len(g["people"]), g["more"]) == (9, 2)
    # Cut twice, counted once: 11 people, 8 printed.
    assert A.report_section({"amlr": {"heading": "h", "sentence": "s", "groups": [g]}})["groups"][0]["rows"][-1] == "and 3 more"


def test_the_reports_print_what_the_page_shows():
    report = {"ownership_answer": {"amlr": _section(_owned())}}
    html, md = html_report._amlr_answer(report), "\n".join(markdown_report._amlr_answer(report))
    for text in ("Under the EU AML Regulation", "Holds 25% or more of the shares (Article 52)", "Pat: 60%"):
        assert text in html and text in md
    # A report saved before the section existed has none.
    assert html_report._amlr_answer({}) == "" and markdown_report._amlr_answer({}) == []


def test_a_failure_never_costs_the_answer_above_it(monkeypatch):
    monkeypatch.setattr(A, "compute", lambda *a, **k: 1 / 0)
    out = OA.compute(_owned(), ["T"], jurisdiction="EE", integrated=None, disclosure=None, as_of=AS_OF)
    assert out["amlr"] is None and out["sentence"]


# --- Article 67 ------------------------------------------------------------------


def _ted(wins, **raw):
    return SimpleNamespace(source_id="ted_eu", finding="x", is_stub=False, raw={"confirmed_wins": wins, **raw})


def test_a_company_outside_the_eu_with_ted_wins_gets_the_note():
    note = eu_contract_note("GB", [_ted(3)])
    assert note["text"].startswith("3 EU public contract notices name this company as a winner")
    assert "before it signs" in note["text"] and "cannot see whether it has registered" in note["text"]
    assert eu_contract_note("US-DE", [_ted(1)])["text"].startswith("1 EU public contract notice names")


@pytest.mark.parametrize("jurisdiction,hit", [
    ("DE", _ted(3)), ("NO", _ted(3)), (None, _ted(3)), ("GB", _ted(0)), ("GB", _ted(3, is_stub=True)),
])
def test_no_note_in_the_eea_without_a_country_or_without_a_win(jurisdiction, hit):
    assert eu_contract_note(jurisdiction, [hit]) is None


def test_the_reports_carry_the_note():
    report = {"subject_profile": {"eu_contract_note": eu_contract_note("GB", [_ted(3)])}}
    assert "Article 67" in html_report._amlr_answer(report)
    assert "Article 67" in "\n".join(markdown_report._amlr_answer(report))
