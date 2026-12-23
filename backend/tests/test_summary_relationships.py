"""A UK chain's summary relationship is not a second holding.

``map_companies_house`` adds one relationship from the person at the top of a
chain to the company, listing the filings it is assembled from. The ownership
figures and the sanctions 50% test read the filings. The integrated-ownership rules are in
``integratedOwnershipCases.json``, run by both sides; here is the real mapper,
the sanctions 50% test, the AMLR control test, and what must not change: the
summary stays in the BODS, and still names the declared beneficial owner.
"""

from __future__ import annotations

import copy

import pytest

from opencheck import amlr_control, integrated_ownership as io, owners
from opencheck import sanctions_ownership as so
from opencheck.bods.components import without_summaries
from opencheck.bods.mapper import map_companies_house

from tests.test_bods_correctness_matrix import _chain_bundle

AS_OF = "2026-12-23"
SHARES_25 = ["ownership-of-shares-25-to-50-percent"]
SHARES_75 = ["ownership-of-shares-75-to-100-percent"]
VOTES_75 = ["voting-rights-75-to-100-percent"]
APPOINT = ["right-to-appoint-and-remove-directors"]
LISTS = ["us_ofac_sdn", "eu_fsf", "gb_hmt_sanctions", "ca_dfatd_sema_sanctions"]


def _chain(company: list[str], person: list[str]) -> tuple[list[dict], str, str]:
    bods = list(map_companies_house(_chain_bundle(rle_natures=company, person_natures=person)))
    subject = next(s for s in bods if s["recordDetails"].get("name") == "SUBSIDIARY LTD")
    owner = next(s for s in bods if s["recordType"] == "person")
    return bods, subject["statementId"], owner["statementId"]


def _summary(bods: list[dict]) -> dict:
    return next(s for s in bods if "componentRecords" in s["recordDetails"])


def _holder(bods: list[dict], subject: str, party: str) -> dict | None:
    holders = io.compute(bods, [subject], AS_OF)["holders"]
    return next((h for h in holders if h["party"] == party), None)


def _sanctions(bods: list[dict], subject: str, party: str) -> dict[str, dict]:
    signal = {
        "code": "RELATED_SANCTIONED", "source_id": "opensanctions",
        "evidence": {"datasets": LISTS, "identifier_match": True, "subject_statement_id": party},
    }
    result = so.assess(bods, [subject], [signal], AS_OF)
    return {r["regime"]: r for r in (result or {"regimes": []})["regimes"]}


def test_a_chain_states_its_range_and_its_route() -> None:
    bods, subject, party = _chain(SHARES_25, SHARES_75)
    holder = _holder(bods, subject, party)
    assert holder is not None
    [figure] = holder["figures"]
    assert figure["text"] == "18.75–50%"
    assert io.route_words(figure) == "through HOLDING COMPANY LTD"


def test_the_uk_test_is_not_met_by_a_25_to_50_holding() -> None:
    result = _sanctions(*_chain(SHARES_25, SHARES_75))
    assert result["UK"]["result"] == so.RESULT_NOT_MET
    assert result["OFAC"]["result"] == so.RESULT_MAY_MEET  # 50% itself is enough
    [row] = result["OFAC"]["sources"]
    assert [h["name"] for h in row["holders"]] == ["HOLDING COMPANY LTD"]


def test_votes_and_board_rights_at_the_top_are_not_read_as_shares() -> None:
    bods, subject, party = _chain(SHARES_75, VOTES_75)
    holder = _holder(bods, subject, party)
    assert holder is not None and holder["status"] == io.STATUS_VOTING
    bods, subject, party = _chain(SHARES_75, APPOINT)
    assert _holder(bods, subject, party) is None


@pytest.mark.parametrize("top", [VOTES_75, APPOINT])
def test_the_sanctions_test_does_not_go_quiet_about_a_designated_controller(top: list[str]) -> None:
    """More than 50% of the votes, or the right to appoint most of the board,
    is control under the UK's regulation 7 and the EU's best practices. It is
    read from the chain's filings; OFAC's rule is ownership only."""
    result = _sanctions(*_chain(SHARES_75, top))
    for regime in ("EU", "UK"):
        assert result[regime]["result"] == so.RESULT_MAY_MEET, regime
        [row] = result[regime]["sources"]
        assert row["test"] == so.TEST_CONTROL
        [holder] = row["holders"]
        assert holder["name"] == "HOLDING COMPANY LTD" and holder["held_by"]
        assert "no share is stated" not in so.regime_sentence(result[regime])
    assert result["OFAC"]["result"] == so.RESULT_NONE


def test_control_is_through_the_company_between() -> None:
    bods, subject, party = _chain(SHARES_75, VOTES_75)
    row = next(r for r in amlr_control.routes(bods, [subject], AS_OF, {}) if r["party"] == party)
    assert "through HOLDING COMPANY LTD" in str(row)
    assert "not stated" not in str(row)


def test_the_summary_still_names_the_beneficial_owner() -> None:
    bods, subject, party = _chain(SHARES_75, APPOINT)
    before = copy.deepcopy(bods)
    without_summaries(bods)
    assert bods == before and _summary(bods)
    assert [d["party"] for d in owners.declared_owners(bods, [subject], AS_OF)] == [party]


def test_a_summary_without_all_its_records_is_kept() -> None:
    bods, _, _ = _chain(SHARES_25, SHARES_75)
    summary = _summary(bods)
    for ref in summary["recordDetails"]["componentRecords"]:
        rest = [s for s in bods if s["recordId"] != ref]
        assert summary in without_summaries(rest)
    assert summary not in without_summaries(bods)
