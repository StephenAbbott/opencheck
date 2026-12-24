"""A direct and an indirect share in one filing are a range (24 Dec 2026).

Ukraine's ЄДР and Nigeria's CAC can file both percentages for one owner
without saying whether they overlap. Nigeria's mapper dropped the indirect one
and the arithmetic kept the larger, so 30% and 40% read 40% when they may be
70%. The integrated-ownership side is in ``integratedOwnershipCases.json``, run
by both languages; this file pins the mapper and every other reader.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import opencheck
from opencheck import chain_entities, ownership_answer, ownership_paths, risk
from opencheck import integrated_ownership as io
from opencheck import sanctions_ownership as so
from opencheck.bods.mapper import map_cac_nigeria, map_edr_ukraine
from opencheck.bods.mappers.nigeria import _cac_interests, _cac_merge_interests

AS_OF = "2026-12-24"
SRC = {"opencheckSourceId": "edr_ukraine", "description": "ЄДР", "type": ["officialRegister"]}
ALL = ["us_ofac_sdn", "eu_fsf", "gb_hmt_sanctions", "ca_dfatd_sema_sanctions"]


def _party(sid: str, kind: str = "entity", etype: str = "registeredEntity") -> dict:
    details = (
        {"personType": "knownPerson", "names": [{"type": "legal", "fullName": sid}]}
        if kind == "person" else {"name": sid, "entityType": {"type": etype}}
    )
    return {"statementId": sid, "recordId": sid, "recordType": kind, "source": SRC,
            "recordDetails": details}


def _own(sid: str, owner: str, owned: str, *filed: tuple, itype: str = "shareholding") -> dict:
    """``filed``: (direction, share), the share a number or a BODS object."""
    return {"statementId": sid, "recordId": sid, "recordType": "relationship", "source": SRC,
            "recordDetails": {"subject": owned, "interestedParty": owner, "interests": [
                {"type": itype, "directOrIndirect": how,
                 "share": share if isinstance(share, dict) else {"exact": share}}
                for how, share in filed
            ]}}


def _sanctions(bods: list[dict]) -> dict[str, tuple[str, str]]:
    signal = {
        "code": "RELATED_SANCTIONED", "source_id": "opensanctions", "hit_id": "NK-1",
        "confidence": "high", "kind": "risk",
        "evidence": {"subject_statement_id": "Pat", "subject_statement_ids": ["Pat"],
                     "matched_name": "Pat", "search_name": "Pat", "datasets": ALL,
                     "identifier_match": True},
    }
    payload = so.assess(bods, ["T"], [signal], AS_OF)
    assert payload is not None
    return {r["regime"]: (r["result"], r["sources"][0]["figure"]["text"])
            for r in payload["regimes"] if r["sources"]}


def _pat(*filed: tuple, itype: str = "shareholding") -> list[dict]:
    return [_party("T"), _party("Pat", "person"), _own("r1", "Pat", "T", *filed, itype=itype)]


# --- Nigeria's mapper ------------------------------------------------------


def _filed(**row) -> list[tuple]:
    return [(i["type"], i["directOrIndirect"], i.get("share", {}).get("exact"))
            for i in _cac_interests(row, "psc_natural_person")]


def test_nigeria_publishes_both_percentages():
    assert _filed(shares=True, share_pct_direct=30, share_pct_indirect=40,
                  voting=True, voting_pct_direct=30, voting_pct_indirect=40) == [
        ("shareholding", "direct", 30), ("shareholding", "indirect", 40),
        ("votingRights", "direct", 30), ("votingRights", "indirect", 40),
    ]


@pytest.mark.parametrize(("direct", "indirect", "want"), [
    (30, None, [("shareholding", "direct", 30)]),
    (0, 40, [("shareholding", "indirect", 40)]),
    (30, 120, [("shareholding", "direct", 30)]),
    (120, 120, [("shareholding", "unknown", None)]),
])
def test_a_column_without_a_usable_percentage_adds_no_interest(direct, indirect, want):
    assert _filed(shares=True, share_pct_direct=direct, share_pct_indirect=indirect) == want


def test_rows_merge_by_direction_and_a_row_with_no_share_gives_way():
    def row(d, i):
        return _cac_interests(
            {"shares": True, "share_pct_direct": d, "share_pct_indirect": i}, "psc_natural_person")

    merged = _cac_merge_interests([row(None, None), row(10, 40), row(30, 20)])
    assert [(i["directOrIndirect"], i["share"]["exact"]) for i in merged] == [
        ("direct", 30), ("indirect", 40)]
    assert len(_cac_merge_interests([row(None, None), row(None, None)])) == 1


def test_the_real_nigerian_owner_reads_as_a_range():
    lei = "2549003SWUXG6GFAMT35"
    path = Path(opencheck.__file__).parent / "data" / "cac_nigeria_psc.json"
    record = json.loads(path.read_text(encoding="utf-8"))["index"][lei]
    bods = list(map_cac_nigeria({"lei": lei, "record": record}))
    holders = io.compute(bods, [bods[0]["statementId"]], AS_OF)["holders"]
    [isa] = [h for h in holders if h["name"] == "Abdulrazaq Isa"]
    assert [f["text"] for f in isa["figures"]] == ["40.2–51.16%"]


# --- the sanctions 50% rule ------------------------------------------------


@pytest.mark.parametrize(("direct", "indirect", "result", "text"), [
    (30, 40, "may_meet", "at least 40% up to 70%"),   # may pass 50% together
    (10, 20, "not_met", "at least 20% up to 30%"),    # cannot, either way
    (60, 20, "meets", "at least 60% up to 80%"),      # does on the larger alone
    (80, 80, "meets", "at least 80% up to 100%"),
])
def test_the_added_share_makes_may_meet_and_never_meets(direct, indirect, result, text):
    got = _sanctions(_pat(("direct", direct), ("indirect", indirect)))
    assert got == dict.fromkeys(("OFAC", "EU", "UK", "CA"), (result, text))


def test_two_filings_are_one_holding():
    bods = [_party("T"), _party("Pat", "person"),
            _own("r1", "Pat", "T", ("direct", 30)), _own("r2", "Pat", "T", ("indirect", 40))]
    assert _sanctions(bods)["OFAC"] == ("not_met", "40%")


def test_bands_carry_both_ends_and_an_open_end_stays_open():
    band = {"exclusiveMinimum": 20, "exclusiveMaximum": 30}
    assert _sanctions(_pat(("direct", band), ("indirect", band)))["OFAC"] == (
        "may_meet", "more than 20% less than 60%")
    assert _sanctions(_pat(("direct", 10), ("indirect", {"minimum": 20})))["OFAC"] == (
        "may_meet", "at least 20%")


def _chain(share_of_t: float) -> list[dict]:
    """Pat files 30% direct and 40% indirect; the chain runs through A."""
    return [*_pat(("direct", 30), ("indirect", 40)), _party("A"),
            _own("r2", "Pat", "A", ("direct", 100)), _own("r3", "A", "T", ("direct", share_of_t))]


def test_a_stated_chain_is_taken_off_the_indirect_share_first():
    assert _sanctions(_chain(40))["OFAC"] == ("meets", "70%")
    assert _sanctions(_chain(10))["OFAC"] == ("may_meet", "at least 40% up to 70%")


def test_votes_are_read_the_same_way_for_canada():
    got = _sanctions(_pat(("direct", 30), ("indirect", 40), itype="votingRights"))
    assert got["CA"] == ("may_meet", "at least 40% up to 70% of the voting rights")


# --- the other readers -----------------------------------------------------


def test_the_answer_the_path_and_the_chain_table_give_the_range():
    bods = [_party("T"), _party("Hold"),
            _own("r1", "Hold", "T", ("direct", 30), ("indirect", 40))]
    integrated = io.compute(bods, ["T"], AS_OF)
    answer = ownership_answer.compute(
        bods, ["T"], jurisdiction=None, integrated=integrated, disclosure=None, as_of=AS_OF)
    assert "40–70%" in answer["sentence"]
    run = ownership_answer._Run(bods, ["T"], AS_OF)
    assert [e["figure"] for e in ownership_paths._edges(run).values()] == ["40–70%"]
    assert chain_entities._link(bods[-1], AS_OF)["shares"] == "40–70%"
    assert io.current_share(bods[-1], AS_OF)["text"] == "40–70%"


def test_two_filings_are_not_a_range_in_the_path_either():
    bods = [_party("T"), _party("Hold"),
            _own("r1", "Hold", "T", ("direct", 30)), _own("r2", "Hold", "T", ("indirect", 40))]
    run = ownership_answer._Run(bods, ["T"], AS_OF)
    assert [e["figure"] for e in ownership_paths._edges(run).values()] == ["40%"]


def test_a_state_s_two_shares_are_a_range():
    rel = _own("r1", "Ministry", "T", ("direct", 30), ("indirect", 40))
    assert risk._share_of(rel) == {"minimum": 40.0, "maximum": 70.0}
    [figure] = risk._state_accumulated(
        [rel], source_id="edr_ukraine", subject="T", ended=set(), resolve=str,
        by_party={"Ministry": {"statement_id": "Ministry", "current": True}})
    assert (figure["minimum"], figure["maximum"]) == (40.0, 70.0)


def test_ukraine_from_the_register_row_to_the_figure():
    bods = list(map_edr_ukraine({
        "edrpou": "12345678",
        "entity": {"name": "ТОВ ПРИКЛАД", "stan": "зареєстровано", "capital": 1000.0},
        "beneficiaries": [{"seq": 0, "kind": "named", "name": "Приклад Іван Петрович",
                           "influence": "both", "pct_direct": 30.0, "pct_indirect": 40.0}],
        # The same person as founder of the 30%: one holder, one range.
        "founders": [{"seq": 0, "name": "Приклад Іван Петрович", "amount_uah": 300.0},
                     {"seq": 1, "name": "Інший Петро Іванович", "amount_uah": 700.0}],
    }))
    holders = io.compute(bods, [bods[0]["statementId"]], AS_OF)["holders"]
    assert [(h["name"], h["figures"][0]["text"]) for h in holders] == [
        ("Інший Петро Іванович", "70%"), ("Приклад Іван Петрович", "40–70%")]
