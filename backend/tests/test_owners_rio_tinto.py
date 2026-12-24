"""What ``opencheck_owners`` says of a widely held company (the Rio Tinto
tickets, 22 Dec 2026).

RIO TINTO PLC's answer said "No party is calculated at or above the
threshold" and "Shareholders: Declared (3)", where the third was 77.6% held by
small shareholders GEM does not name; it did not say that the screen behind
its sanctions sentence had been cut short; and at ``threshold=1`` it put 1%
beside the Companies Act.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from opencheck import cross_check, disclosure
from opencheck import integrated_ownership as io
from opencheck import owners as O

AS_OF = "2026-12-22"
GEM = {"description": "Global Energy Monitor / Climate TRACE", "opencheckSourceId": "climatetrace"}
SMALL = "Small shareholders, not individually identified by Global Energy Monitor"
CAPPED = {"source_id": "opencheck", "check": "cross_source_names", "reason": "truncated",
          "affected_signals": ["RELATED_SANCTIONED"], "detail": "…"}
FAILED = {**CAPPED, "source_id": "opensanctions", "reason": "timeout"}


def ent(sid: str, name: str) -> dict[str, Any]:
    return {"statementId": sid, "recordId": sid, "recordType": "entity", "source": GEM,
            "recordDetails": {"name": name, "entityType": {"type": "registeredEntity"}}}


def own(sid: str, party: Any, share: dict[str, Any] | None, **interest: Any) -> dict[str, Any]:
    it = {"type": "shareholding", **({"share": share} if share else {}), **interest}
    return {"statementId": sid, "recordId": sid, "recordType": "relationship", "source": GEM,
            "declarationSubject": "T",
            "recordDetails": {"isComponent": False, "subject": "T", "interestedParty": party,
                              "interests": [it]}}


def unnamed(description: str | None = SMALL, reason: str = "informationUnknownToPublisher") -> dict[str, Any]:
    return {"reason": reason, **({"description": description} if description else {})}


RIO = [ent("T", "RIO TINTO PLC"), ent("A", "Shining Prospect Pte Ltd"), ent("B", "BlackRock Inc"),
       own("r1", "A", {"exact": 14.02}), own("r2", "B", {"exact": 8.38}),
       own("r3", unnamed(), {"exact": 77.6})]


def answer(bods=RIO, threshold=None, *, degraded=(), screened: set[str] | None = frozenset({"A", "B"}), **kw):
    rule = O.resolve_rule("GB", threshold)

    async def hop(lei, anchor):
        raise AssertionError("depth 1 must not hop")

    net = asyncio.run(O.grow(list(bods), ["T"], None, rule, 1, hop, AS_OF))
    net.degraded = list(degraded)
    net.screened = None if screened is None else set(screened)
    return O.owners_answer(lei="LEI", legal_name="RIO TINTO PLC", jurisdiction="GB", net=net,
                           rule=rule, depth=1, as_of=AS_OF, **kw)


# --- the holders below the threshold, and the ones with no name ---------------


def test_nobody_above_names_the_largest_below_and_the_unnamed_rest():
    a = answer()
    assert a["calculated_owners"] == []
    assert [(o["name"], o["figures"][0]["text"]) for o in a["largest_below_threshold"]] == [
        ("Shining Prospect Pte Ltd", "14.02%"), ("BlackRock Inc", "8.38%")]
    (u,) = a["unnamed_holdings"]
    assert (u["text"], u["minimum"], u["maximum"], u["described_as"]) == ("77.6%", 77.6, 77.6, SMALL)
    assert "Largest holders below it: Shining Prospect Pte Ltd (14.02%" in a["summary"]
    assert "77.6% is held by parties Global Energy Monitor / Climate TRACE does not name" in a["summary"]


def test_a_source_whose_holders_are_named_is_not_quoted_again():
    said = {"by_source": [
        {"source": "climatetrace", "source_name": "GEM", "values": ["declared"], "line": "Shareholders: Declared (2)",
         "entries": [{"value": "declared", "covers": "shareholders", "count": 2}]},
        {"source": "sec_edgar", "source_name": "SEC EDGAR", "values": ["declared"], "line": "Shareholders: Declared (1)",
         "entries": [{"value": "declared", "covers": "shareholders", "count": 1}]}]}
    s = answer(disclosure=said)["summary"]
    assert "SEC EDGAR — Shareholders: Declared (1)" in s and "GEM — " not in s


def test_holders_above_the_threshold_leave_the_ones_below_out_of_the_summary():
    a = answer(threshold=10)
    assert [o["name"] for o in a["calculated_owners"]] == ["Shining Prospect Pte Ltd"]
    assert [o["name"] for o in a["largest_below_threshold"]] == ["BlackRock Inc"]
    assert "Largest holders below" not in a["summary"] and "77.6%" in a["summary"]


def test_more_than_five_below_says_how_many_are_left_out():
    bods = [ent("T", "T")] + [x for i in range(7) for x in (ent(f"H{i}", f"H{i}"), own(f"r{i}", f"H{i}", {"exact": 2 + i}))]
    a = answer(bods)
    assert [o["name"] for o in a["largest_below_threshold"]] == ["H6", "H5", "H4", "H3", "H2"]
    assert "and 2 more, which a lower threshold lists" in a["summary"]


@pytest.mark.parametrize("rel", [
    own("r", unnamed(), {"exact": 5}, endDate="2020-01-01"),
    own("r", unnamed(reason="interestedPartyExemptFromDisclosure"), {"exact": 5}),
    own("r", unnamed(), {"exact": 5}, type="votingRights"),
])
def test_ended_exempt_and_voting_only_are_not_unnamed_holdings(rel):
    assert O.unnamed_holdings([ent("T", "T"), rel], ["T"], AS_OF) == []


def test_an_unnamed_holding_of_unstated_size_has_no_figure():
    (u,) = O.unnamed_holdings([ent("T", "T"), own("r", unnamed(None), None)], ["T"], AS_OF)
    assert u["text"] is None and u["minimum"] is None and u["described_as"] is None


def test_the_disclosure_status_counts_named_holders_only():
    line = disclosure.source_line(disclosure._merge(
        disclosure.entries_from_statements("climatetrace", RIO, AS_OF, ["T"])))
    assert line == f"Shareholders: Declared (2) — 77.6% held by parties the source does not name: {SMALL}"
    alone = disclosure._merge(disclosure.entries_from_statements(
        "climatetrace", [RIO[0], own("r", unnamed(), None)], AS_OF, ["T"]))
    assert disclosure.source_line(alone) == (
        f"Shareholders: Declared — includes parties the source does not name: {SMALL}")


# --- the caller's threshold ---------------------------------------------------


@pytest.mark.parametrize("jur,rule,own_words", [
    ("GB", None, "own rule is more than 25% (Companies Act 2006"),
    ("GB", "amlr", "the EU AML Regulation's own rule is 25% or more"),
    ("NO", None, "Norway's own rule is more than 25% (Hvitvaskingsloven"),
    ("BR", None, "no national rule recorded for this jurisdiction"),
])
def test_a_caller_threshold_is_never_the_laws(jur, rule, own_words):
    r = O.resolve_rule(jur, 1, rule)
    assert r.basis == "caller" and r.threshold == 1.0
    assert "1%" in r.text.split(",")[0] and "a threshold you set" in r.text
    assert own_words in r.text
    assert O.resolve_rule("GB").basis == "national"


# --- whether the screen was complete ------------------------------------------


def test_a_capped_screen_is_said_and_the_holders_were_all_read():
    a = answer(degraded=[CAPPED])
    assert a["degraded_sources"] == [CAPPED]
    assert "CAUTION: 1 screening check(s) did not fully run" in a["summary"]
    test = a["sanctions_ownership_test"]
    assert test["holders_screened"]["all"] is True and test["holders_screened"]["named_holders"] == 2
    assert "Every named holder (2) was screened" in test["summary"]
    assert "cannot be screened" in test["summary"]  # the 77.6%


def test_a_holder_the_screen_did_not_read_is_named():
    a = answer(degraded=[CAPPED], screened={"A"})
    s = a["sanctions_ownership_test"]["holders_screened"]
    assert s["all"] is False and s["not_screened"] == ["BlackRock Inc"]
    assert "1 of 2 named holder(s) not screened for sanctions: BlackRock Inc." in a["summary"]


@pytest.mark.parametrize("degraded,screened", [([FAILED], {"A", "B"}), ([], None)])
def test_a_failed_or_missing_screen_never_says_everyone_was_read(degraded, screened):
    s = answer(degraded=degraded, screened=screened)["sanctions_ownership_test"]["holders_screened"]
    assert s["all"] is None and "Every named holder" not in s["summary"]


def test_a_complete_run_has_no_caution():
    a = answer()
    assert a["degraded_sources"] == [] and "CAUTION" not in a["summary"]


def test_screened_ids_are_the_screens_own_selection(monkeypatch):
    live = SimpleNamespace(allow_live=True, opensanctions_api_key="k")
    monkeypatch.setattr(cross_check, "get_settings", lambda: live)
    assert len(cross_check.screened_statement_ids(RIO, None, max_targets=2) or ()) == 2
    assert {"A", "B"} <= (cross_check.screened_statement_ids(RIO, None) or set())
    monkeypatch.setattr(cross_check, "get_settings", lambda: SimpleNamespace(allow_live=False, opensanctions_api_key="k"))
    assert cross_check.screened_statement_ids(RIO, None) is None


def test_the_tool_carries_the_lookups_gaps_and_each_hops(monkeypatch):
    pytest.importorskip("mcp")
    from opencheck.mcp import server
    from opencheck.routers import expand, lookup

    target, holder = "TTTTTTTTTTTTTTTTTT00", "AAAAAAAAAAAAAAAAAA00"
    bods = [ent("T", "T"), ent("A", "Holdco"), own("r", "A", {"exact": 60})]
    for s, lei in ((bods[0], target), (bods[1], holder)):
        s["recordDetails"]["identifiers"] = [{"scheme": "XI-LEI", "id": lei}]

    async def fake(lei, deepen_top=5, **_):
        return SimpleNamespace(lei=lei, legal_name="T", jurisdiction="GB", bods=bods, license_notices=[],
                               integrated_ownership=io.for_lookup(lei, bods, AS_OF), degraded_sources=[CAPPED])

    async def layer(lei, anchor):
        parent = ent("P", "Topco")
        rel = own("r2", "P", {"exact": 100})
        rel["recordDetails"]["subject"] = anchor
        return [parent, rel], [], [FAILED]

    monkeypatch.setattr(lookup, "_lookup_impl", fake)
    monkeypatch.setattr(expand, "_expand_one_layer", layer)
    monkeypatch.setattr(cross_check, "get_settings", lambda: SimpleNamespace(allow_live=True, opensanctions_api_key="k"))
    a = asyncio.run(server.opencheck_owners(target, depth=2))
    assert a["degraded_sources"] == [CAPPED, {**FAILED, "lei": holder}]
    # Topco was found by the extra lookup, after the screen.
    assert a["sanctions_ownership_test"]["holders_screened"]["not_screened"] == ["Topco"]
