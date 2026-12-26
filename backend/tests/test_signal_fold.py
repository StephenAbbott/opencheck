"""One record against one party is one signal (the listed-several-times
ticket, 26 Dec 2026). Shell reported one director twice as a PEP."""

from __future__ import annotations

import copy
from typing import Any

import pytest

from opencheck import proprietary
from opencheck.names import person_name_key, strip_person_prefixes
from opencheck.signal_fold import fold_same_record, members


def _sig(name: str, party: str, *, source: str = "opensanctions", record: str = "Q56279561",
         code: str = "RELATED_PEP", confidence: str = "high", kind: str = "person",
         **evidence: Any) -> dict[str, Any]:
    return {
        "code": code, "kind": "risk", "confidence": confidence, "source_id": source,
        "hit_id": record, "summary": f"Related party {name!r} matches a record.",
        "evidence": {"subject_statement_id": party, "search_name": name, "kind": kind, **evidence},
    }


BORN = {"corroboration": ["birth_year"]}
SHELL = [
    _sig("ROXBURGH, Charles Fergusson, Sir", "p2", confidence="medium", name_match_only=True),
    _sig("CHARLES FERGUSSON ROXBURGH", "p1", **BORN),
]


@pytest.mark.parametrize(("filed", "read"), [
    ("ROXBURGH, Charles Fergusson, Sir", "ROXBURGH, Charles Fergusson"),
    ("SMITH, Dr. John", "SMITH, John"),
    ("LORD, James", "LORD, James"),
    ("SMITH, Sir", "SMITH, Sir"),
])
def test_a_title_after_a_comma_is_not_a_name(filed: str, read: str) -> None:
    assert strip_person_prefixes(filed) == read


def test_the_two_spellings_of_one_director_have_one_key() -> None:
    assert person_name_key("ROXBURGH, Charles Fergusson, Sir") == person_name_key("CHARLES FERGUSSON ROXBURGH")


def test_shell_reports_roxburgh_once() -> None:
    before = copy.deepcopy(SHELL)
    [got] = fold_same_record(SHELL)
    assert SHELL == before
    assert (got["confidence"], got["evidence"]["search_name"]) == ("high", "CHARLES FERGUSSON ROXBURGH")
    assert got["evidence"]["subject_statement_ids"] == ["p1", "p2"]
    assert [(m["search_name"], m["source_id"], m["confidence"]) for m in got["evidence"]["reached_through"]] == [
        ("CHARLES FERGUSSON ROXBURGH", "opensanctions", "high"),
        ("ROXBURGH, Charles Fergusson, Sir", "opensanctions", "medium")]


def test_another_sources_copy_and_another_name_are_said() -> None:
    [got] = fold_same_record([
        _sig("Rosneftegaz JSC", "e1", kind="entity", code="RELATED_SANCTIONED", record="NK-1", identifier_match=True),
        _sig("Rosneftegaz", "e2", kind="entity", code="RELATED_SANCTIONED", record="NK-1", confidence="medium"),
        _sig("Rosneftegaz", "e2", kind="entity", code="RELATED_SANCTIONED", record="NK-1", source="openaleph",
             confidence="medium"),
    ])
    assert "also reached through the name 'Rosneftegaz'." in got["summary"]
    assert "also reported by OpenAleph." in got["summary"]


@pytest.mark.parametrize("pair", [
    # Two records of one name may be two people.
    [_sig("Ivan Petrov", "p1", record="Q1"), _sig("Ivan Petrov", "p2", record="Q2")],
    # Two findings about one record.
    [_sig("Ivan Petrov", "p1"), _sig("Ivan Petrov", "p1", code="RELATED_SANCTIONED")],
    # The record matches two people, so one match is wrong.
    [_sig("Ivan Petrov", "p1", record_also_matches=["Petr Petrov"]),
     _sig("Ivan Petrov", "p2", record_also_matches=["Petr Petrov"])],
    # A confirmed match must not vouch for a name that only looks like it.
    [_sig("Karl Ahrens", "p1", **BORN), _sig("Karl Åhrén", "p2", confidence="low", name_match_only=True)],
    # A former director is a different sentence.
    [_sig("Ivan Petrov", "p1"), _sig("Ivan Petrov", "p2", former=True)],
    # A person and a company.
    [_sig("Hugo Boss", "p1"), _sig("Hugo Boss", "e1", kind="entity")],
])
def test_what_stays_apart(pair: list[dict[str, Any]]) -> None:
    assert len(fold_same_record(pair)) == 2


def test_a_withheld_source_never_takes_a_public_match_with_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(proprietary, "withheld", lambda: frozenset({"opencorporates"}))
    bods = [{"statementId": "p1", "source": {"opencheckSourceId": "opencorporates"}},
            {"statementId": "p2", "source": {"opencheckSourceId": "companies_house"}}]
    assert len(fold_same_record(SHELL, bods)) == 2


def test_the_sanctions_test_still_reads_each_match_on_its_own() -> None:
    [folded] = fold_same_record(SHELL)
    apart = members(folded)
    assert [(m["confidence"], m["evidence"]["subject_statement_id"], m["evidence"].get("name_match_only"))
            for m in apart] == [("high", "p1", None), ("medium", "p2", True)]
    assert members(SHELL[0]) == [SHELL[0]]


def test_folding_twice_changes_nothing() -> None:
    once = fold_same_record(SHELL)
    assert fold_same_record(once) == once


def test_the_lookup_folds() -> None:
    from opencheck.routers.lookup import _merge_signals

    assert len(_merge_signals(SHELL[:1], SHELL[1:])) == 1
