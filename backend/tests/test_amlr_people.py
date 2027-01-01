"""The people the EU AML Regulation counts by role: foundations and trusts
(Articles 55, 57 and 58) and senior managers (Article 63(4))."""

from __future__ import annotations

import pytest

from opencheck import amlr_people as P
from opencheck import ownership_answer as OA
from tests.test_owners_phase340 import AS_OF, X, answer, ent, per, rel
from tests.test_owners_phase340 import _before_the_amlr_applies  # noqa: F401 — autouse

EE = "ariregister"
CH = "companies_house"


def _seat(details, t="boardMember"):
    return P.seat({"type": t, "details": details})


@pytest.mark.parametrize("details,t,where", [
    ("Board member (juhatuse liige)", "boardMember", P.MANAGEMENT),
    ("Supervisory board member (nõukogu liige)", "boardMember", P.SUPERVISORY),
    ("Chair of the supervisory board (nõukogu esimees)", "boardChair", P.SUPERVISORY),
    ("Supervisory board member (haldusnõukogu liige)", "boardMember", P.SUPERVISORY),
    ("Board member(s), no owner identified", "seniorManagingOfficial", P.MANAGEMENT),
    ("Member of the highest governing body (board or council member), no owner identified",
     "seniorManagingOfficial", P.BOARD),
    ("Member, Executive Board", "boardMember", P.MANAGEMENT),
    ("Member, Council", "boardMember", P.SUPERVISORY),
    ("Director, from 2020-01-01", "seniorManagingOfficial", P.BOARD),
    ("Board member / Styremedlem", "boardMember", P.BOARD),
    ("CEO / Daglig leder", "seniorManagingOfficial", P.MANAGEMENT),
    ("Gérant", "seniorManagingOfficial", P.MANAGEMENT),
    ("Membre du directoire", "seniorManagingOfficial", P.MANAGEMENT),
    ("Membre du conseil de surveillance", "seniorManagingOfficial", P.SUPERVISORY),
    # A French board director is not an executive by that word.
    ("Administrateur", "seniorManagingOfficial", P.BOARD),
    ("Président du conseil d'administration", "seniorManagingOfficial", P.BOARD),
    ("Sole administrator (administrador único): appointed per BORME", "seniorManagingOfficial", P.MANAGEMENT),
    # Not seats on a board.
    ("Procurist (prokurist)", "seniorManagingOfficial", None),
    ("Liquidator (board member)", "boardMember", None),
    ("Bankruptcy trustee (pankrotihaldur)", "seniorManagingOfficial", None),
    ("Deputy member / Varamedlem", "boardMember", None),
    ("LLP Designated Member, from 2020-01-01", "seniorManagingOfficial", None),
    ("Commissaire aux comptes titulaire", "seniorManagingOfficial", None),
    ("Branch manager (filiaali juhataja)", "seniorManagingOfficial", None),
    ("", "seniorManagingOfficial", None),
])
def test_a_registers_own_words_say_which_board(details, t, where):
    assert _seat(details, t) == where


def test_the_mappers_role_words_all_get_the_reading_meant():
    """Every Estonian role word, since the ticket starts with Estonia."""
    from opencheck.bods.mappers.estonia import _EE_OFF_CARD_ROLE_MAP, _EE_OFFICER_ROLE_MAP

    read = {code: P.seat({"type": t, "details": d})
            for code, (t, d) in {**_EE_OFFICER_ROLE_MAP, **_EE_OFF_CARD_ROLE_MAP}.items()}
    assert {c for c, r in read.items() if r == P.MANAGEMENT} == {"JUHL", "JUHJ", "JUHA", "JUHE", "FV", "VALIT"}
    assert {c for c, r in read.items() if r == P.SUPERVISORY} == {"HNKL", "N", "E"}
    assert not [c for c, r in read.items() if r == P.BOARD]


def _role(i, subj, party, details, t="boardMember", s=EE, **kw):
    r = rel(i, subj, party, s=s, t=t, **kw)
    r["recordDetails"]["interests"][0]["details"] = details
    return r


def _foundation(i="T", name="Hea Sihtasutus"):
    f = ent(i, name, EE)
    f["recordDetails"]["legalFormLabel"] = "Sihtasutus"
    return f


def _boards(subj="T"):
    return [
        per("M", "Mari Mets", EE), per("S", "Siim Saar", EE), per("F", "Fred Fond", EE), per("O", "Olev Old", EE),
        _role("1", subj, "M", "Board member (juhatuse liige)"),
        _role("2", subj, "S", "Supervisory board member (nõukogu liige)"),
        # As the Estonian mapper closes a founding shareholding: with no end date.
        {**_role("3", subj, "F", "Founder (asutaja), founding contribution 100 EUR", t="shareholding"),
         "recordStatus": "closed"},
        _role("4", subj, "O", "Board member (juhatuse liige)", end="2020-01-01"),
    ]


def _roles(rows):
    return {p["name"]: [r["role"] for r in p["roles"]] for p in rows}


def test_a_foundation_lists_its_people_by_role_and_says_what_is_missing():
    a = answer([_foundation(), *_boards()], "EE", rule="amlr")
    rule = a["entity_rule"]
    # A founder's act does not end; a board seat does.
    assert _roles(rule["people"]) == {"Fred Fond": ["founder"], "Mari Mets": ["management_board"],
                                      "Siim Saar": ["supervisory_board"]}
    assert rule["roles_not_given"] == ["the beneficiaries"]
    assert "Founder: Fred Fond; Management board: Mari Mets; Supervisory board: Siim Saar." in a["summary"]
    assert "No source read gives the beneficiaries." in a["summary"]
    assert "OpenCheck does not work that out" not in a["summary"]
    assert a["senior_managers"] is None


def test_a_founder_or_settlor_with_an_end_date_is_listed_last_with_it():
    trust = ent("T", "The Pat Trust", etype="arrangement")
    bods = [trust, per("A", "Ann", EE), per("B", "Bo", EE), per("C", "Cy", EE),
            rel("1", "T", "A", s=EE, t="settlor", end="2010-12-07"), rel("2", "T", "B", s=EE, t="trustee"),
            # Ended and entered again: a settlor now.
            rel("3", "T", "C", s=EE, t="settlor", end="2011-01-01"), rel("4", "T", "C", s=EE, t="settlor")]
    a = answer(bods, "IE", rule="amlr")
    people = a["entity_rule"]["people"]
    assert [(p["name"], [r["ended"] for r in p["roles"]]) for p in people] == [
        ("Cy", [None]), ("Bo", [None]), ("Ann", ["2010-12-07"])]
    assert "Settlor: Cy; Trustee: Bo; Settlor, removed from the register: Ann." in a["summary"]
    assert P.role_words(people[-1]["roles"][0]) == "Settlor, removed from the register on 7 Dec 2010"
    assert P.removed_sentence(people, True) == "One more settlor has been removed from the register."
    # Only a register's entry can be removed from the register.
    wiki = {"role": "founder", "label": "Founder", "since": None, "ended": "2010", "source_id": "wikidata"}
    assert P.role_words(wiki) == "Founder until 2010"
    assert P.removed_sentence([{"party": "x", "roles": [wiki]}], False) == "One founder is recorded with an end date."


def test_a_removed_founder_of_a_foundation_in_the_chain_says_so():
    bods = [ent("T", "Target", EE), _foundation("H"), rel("0", "T", "H", X(40), s=EE), per("F", "Fred Fond", EE),
            _role("1", "H", "F", "Founder (asutaja)", t="shareholding", end="2001-01-01")]
    (person,) = answer(bods, "EE", rule="amlr")["owners_through_arrangements"]["people"]
    assert person["through"][0]["roles"] == ["Founder, removed from the register on 1 Jan 2001"]
    section = OA.compute(bods, ["T"], jurisdiction="EE", integrated=None, disclosure=None, as_of=AS_OF)["amlr"]
    assert "reach nobody in the records read. One founder in the chain has been removed from the register." in section["sentence"]


def test_a_board_only_counts_from_an_official_register():
    bods = [_foundation(), per("M", "Mari Mets", "wikidata"), _role("1", "T", "M", "board member", s="wikidata")]
    a = answer(bods, "EE", rule="amlr")
    assert a["entity_rule"]["people"] == []
    assert "No source read names anyone in these roles." in a["summary"]


def test_a_declared_owner_of_a_foundation_with_no_role_is_kept():
    bods = [_foundation(), per("Z", "Zoe Z", EE), rel("1", "T", "Z", s=EE, t="otherInfluenceOrControl", bo=True)]
    assert _roles(answer(bods, "EE", rule="amlr")["entity_rule"]["people"]) == {"Zoe Z": ["declared"]}


def test_a_foundation_in_the_chain_carries_its_people_to_the_company():
    bods = [ent("T", "Target", EE), _foundation("H"), rel("0", "T", "H", X(40), s=EE), *_boards("H")]
    a = answer(bods, "EE", rule="amlr")
    through = a["owners_through_arrangements"]
    assert [p["name"] for p in through["people"]] == ["Fred Fond", "Mari Mets", "Siim Saar"]
    assert through["people"][1]["through"] == [{"party": "H", "name": "Hea Sihtasutus", "roles": ["Management board"]}]
    (body,) = through["bodies"]
    assert (body["article"], body["holding"]) == ("57", ["40%, Estonian e-Business Register (e-Äriregister)"])
    assert body["roles_not_given"] == ["the beneficiaries"]
    assert "Hea Sihtasutus: The sources record:" in a["summary"]
    # Someone is named, so no senior managers are offered in their place.
    assert a["senior_managers"] is None


def test_a_small_holding_or_another_rule_carries_nobody():
    small = [ent("T", "Target", EE), _foundation("H"), rel("0", "T", "H", X(20), s=EE), *_boards("H")]
    assert answer(small, "EE", rule="amlr")["owners_through_arrangements"]["people"] == []
    big = [ent("T", "Target", EE), _foundation("H"), rel("0", "T", "H", X(40), s=EE), *_boards("H")]
    national = answer(big, "EE")["owners_through_arrangements"]
    assert (national["applied"], national["people"]) == (False, [])


def test_a_trusts_people_are_its_settlors_trustees_protectors_and_beneficiaries():
    trust = ent("T", "The Pat Trust", etype="arrangement")
    bods = [trust, per("A", "Ann"), per("B", "Bo"), rel("1", "T", "A", t="settlor"), rel("2", "T", "B", t="trustee")]
    rule = answer(bods, "IE", rule="amlr")["entity_rule"]
    assert _roles(rule["people"]) == {"Ann": ["settlor"], "Bo": ["trustee"]}
    assert rule["roles_not_given"] == ["any protectors", "the beneficiaries"]


# --- senior managers -------------------------------------------------------------


def test_executives_are_offered_only_when_nobody_is_found():
    board = [per("M", "Mari Mets", EE), per("S", "Siim Saar", EE), per("Q", "Priit Prok", EE),
             _role("1", "T", "M", "Board member (juhatuse liige)"),
             _role("2", "T", "S", "Supervisory board member (nõukogu liige)"),
             _role("3", "T", "Q", "Procurist (prokurist)", t="seniorManagingOfficial")]
    a = answer([ent("T", "Target", EE), *board], "EE", rule="amlr")
    m = a["senior_managers"]
    assert [(p["name"], p["executive"]) for p in m["people"]] == [("Mari Mets", True)]
    assert m["supervisory_left_out"] == 1
    assert "Senior managers, not beneficial owners: Mari Mets." in a["summary"]
    owned = [ent("T", "Target", EE), *board, per("O", "Olga", EE), rel("9", "T", "O", X(60), s=EE)]
    assert answer(owned, "EE", rule="amlr")["senior_managers"] is None
    # A share that only may reach the threshold is still somebody.
    maybe = [ent("T", "Target", EE), *board, per("O", "Olga", EE), rel("9", "T", "O", s=EE)]
    assert answer(maybe, "EE", rule="amlr")["senior_managers"] is None


def test_a_register_with_one_word_for_every_director_is_not_guessed():
    bods = [ent("T", "Target", CH), per("D", "Dee", CH), per("E", "Eve", CH), ent("C", "Corp Director Ltd", CH),
            _role("1", "T", "D", "Director, from 2020-01-01", t="seniorManagingOfficial", s=CH),
            _role("2", "T", "E", "Director, from 2019-01-01", t="seniorManagingOfficial", s=CH, end="2021-01-01"),
            _role("3", "T", "C", "Corporate Director", t="seniorManagingOfficial", s=CH)]
    a = answer(bods, "GB")
    m = a["senior_managers"]
    # Current people only: no resigned director, no company.
    assert [(p["name"], p["executive"]) for p in m["people"]] == [("Dee", None)]
    assert m["people"][0]["roles"][0]["said_as"] == "Director"
    assert m["executive_not_stated"] and "does not say which of them are executive" in a["summary"]


def test_named_executives_leave_the_other_board_members_out_and_say_so():
    bods = [ent("T", "Target", "brreg"), per("C", "Cee", "brreg"), per("B", "Bee", "brreg"),
            _role("1", "T", "C", "CEO / Daglig leder", t="seniorManagingOfficial", s="brreg"),
            _role("2", "T", "B", "Board member / Styremedlem", s="brreg")]
    m = answer(bods, "NO")["senior_managers"]
    assert [p["name"] for p in m["people"]] == ["Cee"]
    assert m["unclear_left_out"] == 1 and "1 other board member is left out" in m["note"]


def test_the_same_person_from_two_registers_is_one_row():
    bods = [ent("T", "Target", EE), per("A", "Mari Mets", EE), per("B", "METS, Mari", "ur_latvia"),
            _role("1", "T", "A", "Board member (juhatuse liige)"),
            _role("2", "T", "B", "Member, Executive Board", s="ur_latvia")]
    (p,) = answer(bods, "EE")["senior_managers"]["people"]
    assert {r["source_id"] for r in p["roles"]} == {EE, "ur_latvia"}
