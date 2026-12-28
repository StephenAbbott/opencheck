"""A chief executive or chair Wikidata itself shows to be out of date is not
listed. The rows are the shapes read from Wikidata on 28 Dec 2026.
"""

from __future__ import annotations

from typing import Any

from opencheck.sources.wikidata import _ROLEHOLDER_QUERY, _parse_roleholders

CEO, CHAIR, BOARD = "chief executive officer", "chairperson", "board member"


def _row(name: str, role: str, start: str | None = None, rank: str = "Normal", **more: str) -> dict[str, Any]:
    row = {
        "person": f"http://www.wikidata.org/entity/Q{sum(map(ord, name))}",
        "personLabel": name,
        "roleLabel": role,
        "rank": f"http://wikiba.se/ontology#{rank}Rank",
        **({"start": f"{start}T00:00:00Z"} if start else {}),
        **more,
    }
    return {k: {"value": v} for k, v in row.items()}


def _names(*rows: dict[str, Any]) -> list[str]:
    return [p["name"] for p in _parse_roleholders(list(rows))]


def test_the_preferred_chief_executive_is_the_one_listed() -> None:
    assert _names(
        _row("Søren Skou", CEO, "2016-01-01"),
        _row("Vincent Clerc", CEO, "2023-01-01", "Preferred"),
    ) == ["Vincent Clerc"]


def test_a_preferred_chief_executive_does_not_remove_the_chair() -> None:
    assert _names(
        _row("Oliver Blume", CEO, "2022-09-01", "Preferred"),
        _row("Hans Dieter Pötsch", CHAIR, "2015-01-01"),
    ) == ["Oliver Blume", "Hans Dieter Pötsch"]


def test_a_person_keeps_the_roles_the_rank_does_not_settle() -> None:
    [_, skou] = _parse_roleholders([
        _row("Vincent Clerc", CEO, "2023-01-01", "Preferred"),
        _row("Søren Skou", CEO, "2016-01-01"),
        _row("Søren Skou", BOARD),
    ])
    assert [r["label"] for r in skou["roles"]] == [BOARD]


def test_board_members_are_never_dropped_on_rank() -> None:
    """Shell gives some board members preferred rank and others normal."""
    assert len(_names(
        _row("Andrew Mackenzie", BOARD, "2020-01-01", "Preferred"),
        _row("Jane Holl Lute", BOARD, "2021-05-19"),
    )) == 2


def test_a_successor_added_without_a_rank_is_kept() -> None:
    assert _names(
        _row("Alison Rose", CEO, "2019-11-01", "Preferred"),
        _row("Paul Thwaite", CEO, "2023-07-25"),
    ) == ["Alison Rose", "Paul Thwaite"]


def test_two_preferred_holders_are_both_kept() -> None:
    assert len(_names(_row("A One", CEO, None, "Preferred"), _row("B Two", CEO, None, "Preferred"))) == 2


def test_no_preferred_rank_changes_nothing() -> None:
    assert _names(_row("Andy Penn", CEO, "2015-05-01")) == ["Andy Penn"]


def test_a_person_who_has_died_holds_no_role() -> None:
    assert _names(_row("Heinrich Nordhoff", BOARD, dod="1968-04-12T00:00:00Z")) == []


def test_the_query_asks_for_rank_and_death() -> None:
    assert _ROLEHOLDER_QUERY.count("wikibase:rank ?rank") == 5
    assert "FILTER(?rank != wikibase:DeprecatedRank)" in _ROLEHOLDER_QUERY
    assert "wdt:P570 ?dod" in _ROLEHOLDER_QUERY
