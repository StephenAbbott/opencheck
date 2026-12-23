"""One holding filed twice counts once (the double-count ticket, 23 Dec 2026).

Two shapes doubled an owner's share, and could make OpenCheck say that a
company meets a sanctions ownership test it does not meet:

* one person a source files as beneficial owner and as founder, in two person
  records with nothing to join them but the name (LEI ``9845005CF3891FC4AA51``,
  Ukraine: 100% twice);
* a stake the source calls indirect beside the chain it is held through.

The integrated-ownership side of both is in ``integratedOwnershipCases.json``,
run by both languages. This file pins the sanctions test, the owners answer
and the state figure.
"""

from __future__ import annotations

import pytest

from opencheck import amlr_control, owners, risk
from opencheck import integrated_ownership as io
from opencheck import sanctions_ownership as so
from opencheck.bods.mapper import map_edr_ukraine

AS_OF = "2026-12-23"
SRC = {"opencheckSourceId": "edr_ukraine", "description": "ЄДР"}
ALL = ["us_ofac_sdn", "eu_fsf", "gb_hmt_sanctions", "ca_dfatd_sema_sanctions"]


def _party(sid: str, name: str | None = None, kind: str = "entity", **rd) -> dict:
    return {"statementId": sid, "recordId": sid, "recordType": kind, "source": SRC,
            "recordDetails": {"name": name or sid, **rd}}


def _person(sid: str, name: str, **rd) -> dict:
    return _party(sid, None, "person", names=[{"fullName": name}], **rd)


def _pat(sid: str, name: str = "Pat Example", **rd) -> dict:
    st = _person(sid, name, **rd)
    del st["recordDetails"]["name"]
    return st


def _own(sid: str, owner: str, owned: str, pct: float | None, how: str = "direct",
         bo: bool = False, itype: str = "shareholding") -> dict:
    interest = {"type": itype, "directOrIndirect": how, "beneficialOwnershipOrControl": bo}
    if pct is not None:
        interest["share"] = {"exact": pct}
    return {"statementId": sid, "recordId": sid, "recordType": "relationship", "source": SRC,
            "recordDetails": {"subject": owned, "interestedParty": owner, "interests": [interest]}}


def _designated(*sids: str) -> list[dict]:
    return [{
        "code": "RELATED_SANCTIONED", "source_id": "opensanctions", "hit_id": "NK-1",
        "confidence": "high", "kind": "risk",
        "evidence": {"subject_statement_id": sids[0], "subject_statement_ids": list(sids),
                     "matched_name": "Pat Example", "search_name": "Pat Example",
                     "datasets": ALL, "identifier_match": True},
    }]


def _results(bods: list[dict], *sids: str) -> dict[str, tuple[str, str]]:
    payload = so.assess(bods, ["T"], _designated(*sids), AS_OF)
    assert payload is not None
    return {
        r["regime"]: (r["result"], r["sources"][0]["figure"]["text"]) for r in payload["regimes"]
    }


REGIMES = ("OFAC", "EU", "UK", "CA")


def _every(result: str, text: str) -> dict[str, tuple[str, str]]:
    return {r: (result, text) for r in REGIMES}


# --- one person, two roles -------------------------------------------------


def _twice(pct: float) -> list[dict]:
    return [_party("T"), _pat("P1"), _pat("P2"),
            _own("r1", "P1", "T", pct, bo=True), _own("r2", "P2", "T", pct)]


def test_thirty_percent_filed_in_two_roles_does_not_meet_any_regime():
    assert _results(_twice(30), "P1", "P2") == _every(so.RESULT_NOT_MET, "30%")


def test_a_real_majority_filed_in_two_roles_still_meets():
    assert _results(_twice(60), "P1", "P2") == _every(so.RESULT_MEETS, "60%")


def test_a_designation_on_either_record_is_the_holder_s():
    assert _results(_twice(60), "P2") == _every(so.RESULT_MEETS, "60%")


def test_two_records_in_one_role_are_not_merged():
    """Two founders of one name may be two people: both count, as before."""
    bods = [_party("T"), _pat("P1"), _pat("P2"),
            _own("r1", "P1", "T", 30), _own("r2", "P2", "T", 30)]
    assert _results(bods, "P1", "P2")["OFAC"] == (so.RESULT_MEETS, "60%")


def test_a_birth_date_or_an_identifier_that_disagrees_keeps_them_apart():
    rels = [_own("r1", "P1", "T", 30, bo=True), _own("r2", "P2", "T", 30)]
    for a, b in (
        ({"birthDate": "1950-01-02"}, {"birthDate": "1981"}),
        ({"identifiers": [{"scheme": "X", "id": "1"}]}, {"identifiers": [{"scheme": "X", "id": "2"}]}),
    ):
        assert io.same_holder_canon([_party("T"), _pat("P1", **a), _pat("P2", **b), *rels], AS_OF) == {}
    # A year and a full date in that year agree.
    ok = [_party("T"), _pat("P1", birthDate="1950"), _pat("P2", birthDate="1950-01-02"), *rels]
    assert io.same_holder_canon(ok, AS_OF) == {"P2": "P1"}


def test_the_rule_never_crosses_sources_or_companies():
    other = {"opencheckSourceId": "opensanctions", "description": "OpenSanctions"}
    rels = [_own("r1", "P1", "T", 30, bo=True), {**_own("r2", "P2", "T", 30), "source": other}]
    assert io.same_holder_canon([_party("T"), _pat("P1"), _pat("P2"), *rels], AS_OF) == {}
    rels = [_own("r1", "P1", "T", 30, bo=True), _own("r2", "P2", "A", 30)]
    assert io.same_holder_canon([_party("T"), _party("A"), _pat("P1"), _pat("P2"), *rels], AS_OF) == {}


def test_a_founder_is_paired_with_the_direct_reading_not_the_indirect_one():
    """The register files 30% direct and 25% indirect as two owners' rows
    beside the 30% founder: 55% in all, not 85% and not 30%."""
    bods = [_party("T"), _pat("P1"), _pat("P2"), _pat("P3"),
            _own("r1", "P1", "T", 25, "indirect", bo=True),
            _own("r2", "P2", "T", 30, bo=True), _own("r3", "P3", "T", 30)]
    assert io.same_holder_canon(bods, AS_OF) == {"P3": "P2"}
    assert _results(bods, "P1", "P2", "P3")["OFAC"] == (so.RESULT_MEETS, "55%")


# --- an indirect stake beside its chain ------------------------------------


def _chain(up: float | None, down: float | None, stated: float | None) -> list[dict]:
    return [_party("T"), _party("A"), _pat("P"),
            _own("r1", "A", "T", down), _own("r2", "P", "A", up),
            _own("r3", "P", "T", stated, "indirect", bo=True)]


@pytest.mark.parametrize(("up", "down", "stated", "result", "text"), [
    (100, 30, 30, so.RESULT_NOT_MET, "30%"),   # the ticket's case
    (100, 60, 60, so.RESULT_MEETS, "60%"),
    (60, 30, 18, so.RESULT_NOT_MET, "30%"),    # stated as multiplied; A counts in full
    (60, 30, 30, so.RESULT_NOT_MET, "30%"),    # stated in full
    (100, 10, 60, so.RESULT_MEETS, "60%"),     # more than the chain explains is kept
    (None, 60, 60, so.RESULT_MEETS, "60%"),    # a chain with no share explains nothing
])
def test_an_indirect_stake_is_not_added_to_its_chain(up, down, stated, result, text):
    assert _results(_chain(up, down, stated), "P")["OFAC"] == (result, text)


def test_a_stake_through_a_company_that_is_not_caught_does_not_count():
    """OFAC FAQ 401, example 4: 40% of A gives nothing of what A holds,
    whether or not the source also writes the multiplied figure down."""
    got = so.assess(_chain(40, 100, 40), ["T"], _designated("P"), AS_OF)
    ofac = got["regimes"][0]
    assert (ofac["result"], ofac["sources"][0]["figure"]["minimum"]) == (so.RESULT_NOT_MET, 0)


def test_the_holders_listed_add_up_to_the_figure():
    got = so.assess(_chain(100, 60, 60), ["T"], _designated("P"), AS_OF)
    holders = got["regimes"][0]["sources"][0]["holders"]
    assert [(h["name"], h["stake"]) for h in holders] == [("A", "60%")]
    assert holders[0]["held_by"] == [{"name": "Pat Example", "stake": "100%"}]


def test_votes_held_indirectly_are_not_added_to_their_chain_either():
    """Canada's second limb."""
    bods = [_party("T"), _party("A"), _pat("P"),
            _own("r1", "A", "T", 30, itype="votingRights"),
            _own("r2", "P", "A", 100, itype="votingRights"),
            _own("r3", "P", "T", 30, "indirect", bo=True, itype="votingRights")]
    assert _results_ca(bods) == (so.RESULT_NOT_MET, "30% of the voting rights")


def _results_ca(bods: list[dict]) -> tuple[str, str]:
    payload = so.assess(bods, ["T"], _designated("P"), AS_OF)
    row = next(r for r in payload["regimes"] if r["regime"] == "CA")
    return row["result"], row["sources"][0]["figure"]["text"]


# --- the other readers of the same arithmetic ------------------------------


def _ukraine(pct: float = 100.0) -> list[dict]:
    capital = 47000.0
    return list(map_edr_ukraine({
        "edrpou": "12345678",
        "entity": {"name": "ШАРП ПРАЙМ", "capital": capital, "stan": "зареєстровано"},
        "beneficiaries": [{"seq": 1, "kind": "named", "name": "Поночевна Олена Вікторівна",
                           "influence": "direct", "pct_direct": pct}],
        "founders": [{"seq": 1, "name": "ПОНОЧЕВНА ОЛЕНА ВІКТОРІВНА", "amount_uah": capital}],
    }))


def test_the_ukrainian_company_lists_one_holder_at_100_percent():
    bods = _ukraine()
    subject = next(s["statementId"] for s in bods if s["recordType"] == "entity")
    payload = io.compute(bods, [subject], AS_OF, io.lookup_canon(bods))
    assert [(h["kind"], [f["text"] for f in h["figures"]]) for h in payload["holders"]] == [
        ("person", ["100%"])
    ]
    assert len(payload["holders"][0]["other_records"]) == 1
    # The register's declared owner is the calculated one, whichever record.
    canon = owners.party_canon(bods, AS_OF)
    calculated, _ = owners.calculated_owners(payload, owners.resolve_rule("UA", None, None))
    declared = owners.declared_owners(bods, [subject], AS_OF)
    assert len(owners.in_both(calculated, declared, canon)) == 1


def test_the_amlr_control_test_reads_the_same_holdings():
    """30% in two roles is not control of the company."""
    rows = amlr_control.routes(_twice(30), ["T"], AS_OF, {})
    assert not [r for r in rows if r["result"] == "meets" and r["routes"][0]["article"] == "53"]


def test_a_state_s_indirect_stake_beside_its_chain_is_not_doubled():
    state = _party("S", "Ministry", entityType={"type": "stateBody"},
                   jurisdiction={"code": "NO", "name": "Norway"})
    bods = [_party("T"), _party("A"), state, _own("r1", "A", "T", 30),
            _own("r2", "S", "A", 100), _own("r3", "S", "T", 30, "indirect")]
    acc = risk._state_accumulated(
        bods, source_id="opensanctions", subject="T",
        by_party={"S": {"current": True, "state": "NO", "statement_id": "S"}},
        ended=set(), resolve=lambda x: x or "",
    )
    assert acc[0]["exact"] == 30.0
