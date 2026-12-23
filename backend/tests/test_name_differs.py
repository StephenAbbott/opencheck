"""A shared birth year confirms a name; it never rescues a different one.

Found on 22 Dec 2026. DZ Bank's "Thomas Ahrens" (0.96, high) and "Thomas
Arendt" (0.88, medium) were both matched to Thomas Åhrén of the Sami
Parliament of Norway, and BPCE's "Benoit Pellerin" (0.968, high) to Benoît
Pellegrin, mayor of Terminiers, each time because the birth year agreed. Both
headlines then said the records show a politically exposed person.
"""

from __future__ import annotations

from typing import Any

import pytest

from opencheck import names
from opencheck.cross_check import (
    RELATED_PEP,
    RELATED_SANCTIONED,
    _signal_from_ep,
    _signals_from_os,
)
from opencheck.openaleph_check import _signals_from_percolate
from opencheck.pep_merge import merge_derived_pep
from opencheck.shared_records import mark_contested
from opencheck.signal_tally import tally
from opencheck.sources import SearchKind, SourceHit
from opencheck.verdict import is_name_only_lead

DIFFERENT = [
    ("Thomas Ahrens", "Thomas Åhrén"),
    ("Thomas Arendt", "Thomas Åhrén"),
    ("Benoit Pellerin", "Benoît Pellegrin"),
    ("Pellerin Benoit", "Benoît Pellegrin"),
    ("Lars Hansen", "Lars Hanson"),
    ("Marco Rossi", "Marco Rosso"),
    ("Vincent Clerc", "Vincent Clech"),
    ("Juan Garcia Perez", "Juan Garcia Lopez"),
    ("Mark Berg", "Mark Berger"),
    # A different given name is a different name too.
    ("Glyn Jones", "Gwyn Jones"),
    ("Елица Петрова Рускова", "НЕЛИ РУСКОВА ПЕТРОВА"),
]

SAME = [
    ("Thomas Müller", "Thomas Mueller"),
    ("Jan Schroeder", "Jan Schröder"),
    ("Lars Aakesson", "Lars Åkesson"),
    ("Søren Kjær", "Soren Kjaer"),
    ("Hans Maier", "Hans Meyer"),
    ("Peter Hoffmann", "Peter Hofmann"),
    ("Karl Schultz", "Carl Schulz"),
    ("Jose Lopez Garcia", "José Lopes García"),
    ("Patrick O'Brien", "Patrick Obrien"),
    ("Abdel Aziz Said", "Abdelaziz Said"),
    # Order, initials and a missing middle name.
    ("Pellegrin Benoit", "Benoît Pellegrin"),
    ("Benoit Marie Pellegrin", "Benoît Pellegrin"),
    ("Michael R. Gordon", "Michael Gordon"),
    # Transliteration: a sanctioned person must not turn into a lead over it.
    ("Dmitry Medvedyev", "Дмитрий Медведев"),
    ("Evgeny Prigozhin", "Евгений Пригожин"),
    ("Alisher Usmanov", "Алишер Усманов"),
    ("Sergey Alekseev", "Sergei Alexeyev"),
    ("Mikhail Khodorkovsky", "Mikhail Khodorkovskiy"),
    ("Radoslaw Sikorski", "Radosław Sikorsky"),
    ("Olena Hryhorenko", "Elena Grigorenko"),
    ("ШЕВЧЕНКО ОЛЕКСАНДР ВОЛОДИМИРОВИЧ", "Shevchenko Aleksandr Vladimirovich"),
    ("Hassan Mohammed", "Hasan Muhammad"),
    ("Khaled Youssef", "Khalid Yusuf"),
    ("Hussein Ahmad", "Hossein Ahmed"),
    # A given name spelt two ways, or shortened.
    ("Mohammed Ali Hassan", "Muhammad Ali Hassan"),
    ("Alex Ivanov", "Alexander Ivanov"),
]


@pytest.mark.parametrize(("ours", "theirs"), DIFFERENT)
def test_a_different_name_differs_both_ways(ours: str, theirs: str) -> None:
    assert names.person_name_differs(ours, [theirs])
    assert names.person_name_differs(theirs, [ours])


@pytest.mark.parametrize(("ours", "theirs"), SAME)
def test_a_spelling_of_one_name_does_not_differ(ours: str, theirs: str) -> None:
    assert not names.person_name_differs(ours, [theirs])
    assert not names.person_name_differs(theirs, [ours])


def test_any_name_on_the_record_can_agree() -> None:
    assert not names.person_name_differs("Thomas Ahrens", ["Thomas Åhrén", "Thomas AHRENS"])


def test_the_records_own_given_names_say_which_token_is_the_family_name() -> None:
    # A record captioned family name first: its last token is the given name.
    assert not names.person_name_differs(
        "Petrov Alexandr", ["Petrov Aleksander"], given_names=["Aleksander"]
    )
    assert names.person_name_differs(
        "Pellerin Benoit", ["Pellegrin Benoît"], given_names=["Benoît"]
    )


# ── the screens ───────────────────────────────────────────────────────


def _target(name: str, sid: str = "p1", **extra: Any) -> dict[str, Any]:
    return {
        "kind": "person",
        "statement_id": sid,
        "name": name,
        "birth_year": 1967,
        "nationalities": (),
        "former": False,
        **extra,
    }


def _hit(
    name: str,
    hit_id: str = "Q17114181",
    source_id: str = "opensanctions",
    birth: str | None = "1966-10-11",
    topics: tuple[str, ...] = ("role.pep",),
) -> SourceHit:
    props: dict[str, Any] = {"name": [name], "topics": list(topics)}
    if birth:
        props["birthDate"] = [birth]
    return SourceHit(
        source_id=source_id,
        hit_id=hit_id,
        kind=SearchKind.PERSON,
        name=name,
        summary="",
        identifiers={},
        raw={"id": hit_id, "caption": name, "properties": props},
        is_stub=False,
    )


def _pep(ours: str, theirs: str, sid: str = "p1", **kw: Any) -> dict[str, Any]:
    (signal,) = _signals_from_os(_hit(theirs, **kw), _target(ours, sid), min_score=0.88)
    return signal.to_dict()


@pytest.mark.parametrize(("ours", "theirs"), DIFFERENT[:3])
def test_a_shared_birth_year_leaves_a_different_name_a_lead(ours: str, theirs: str) -> None:
    signal = _pep(ours, theirs)
    assert signal["code"] == RELATED_PEP
    assert signal["confidence"] == "low"
    evidence = signal["evidence"]
    assert evidence["name_differs"] is True
    assert evidence["name_match_only"] is True
    assert evidence["corroboration"] == []
    assert evidence["agrees_on"] == ["birth_year"]
    assert is_name_only_lead(signal)
    # Both names are printed, and the birth year is said to confirm nothing.
    assert f"'{ours}'" in signal["summary"] and f"'{theirs}'" in signal["summary"]
    assert "a shared birth year does not confirm" in signal["summary"]


def test_a_different_name_with_nothing_shared_is_a_lead_at_any_score() -> None:
    signal = _pep("Thomas Ahrens", "Thomas Åhrén", birth=None)
    assert signal["evidence"]["score"] >= 0.95
    assert signal["confidence"] == "low"
    assert "no birth date or nationality in common" in signal["summary"]


def test_a_spelling_variant_with_the_birth_year_is_still_confirmed() -> None:
    signal = _pep("Thomas Mueller", "Thomas Müller")
    assert signal["evidence"]["corroboration"] == ["birth_year"]
    assert "name_differs" not in signal["evidence"]
    assert not is_name_only_lead(signal)
    assert "under the name 'Thomas Müller' (birth year also agrees)" in signal["summary"]


def test_the_records_name_is_left_out_when_it_reads_the_same() -> None:
    assert "under the name" not in _pep("AHREN, Thomas", "Thomas Ahren")["summary"]


def test_an_identifier_outranks_a_name_spelt_differently() -> None:
    (signal,) = _signals_from_os(
        _hit("Thomas Åhrén"),
        _target("Thomas Ahrens", identifier_keys=["Q17114181"]),
        min_score=0.88,
    )
    assert signal.confidence == "high"
    assert "name_differs" not in signal.evidence


def test_everypolitician_and_openaleph_follow_the_same_rule() -> None:
    ep = _signal_from_ep(
        _hit("Thomas Åhrén", source_id="everypolitician"),
        _target("Thomas Ahrens"),
        min_score=0.88,
    )
    assert ep is not None and ep.confidence == "low" and ep.evidence["name_differs"]
    (oa,) = _signals_from_percolate(
        _hit("Thomas Åhrén").raw, _target("Thomas Ahrens"), "Thomas Åhrén", "Thomas", 0.96
    )
    assert oa.confidence == "low" and oa.evidence["name_differs"]
    assert "'Thomas Åhrén'" in oa.summary


# ── one record, two people ────────────────────────────────────────────


def test_dz_bank_two_directors_one_record() -> None:
    signals = mark_contested(
        [_pep("Thomas Ahrens", "Thomas Åhrén", "p1"), _pep("Thomas Arendt", "Thomas Åhrén", "p2")]
    )
    assert [s["evidence"]["record_also_matches"] for s in signals] == [
        ["Thomas Arendt"],
        ["Thomas Ahrens"],
    ]
    assert all("it can be only one of them" in s["summary"] for s in signals)
    counts = tally(signals).as_dict()
    assert counts["risk"] == 0
    assert counts["name_only_leads"] == 2


def test_two_people_whose_names_both_agree_are_both_leads() -> None:
    signals = mark_contested(
        [
            _pep("Michael R. Gordon", "Michael Gordon", "p1"),
            _pep("Michael E. Gordon", "Michael Gordon", "p2"),
        ]
    )
    for s in signals:
        assert is_name_only_lead(s)
        assert s["evidence"]["agrees_on"] == ["birth_year"]
        assert s["evidence"]["corroboration"] == []
        assert s["summary"].startswith("Possible name match only: related party")


def test_the_one_confirmed_person_keeps_the_match() -> None:
    confirmed = _pep("Michael R. Gordon", "Michael Gordon", "p1")
    other = dict(_pep("Michael E. Gordon", "Michael Gordon", "p2", birth=None))
    out = mark_contested([confirmed, other])
    assert out[0] == confirmed
    assert is_name_only_lead(out[1])


def test_a_near_miss_does_not_weaken_an_exact_match() -> None:
    """A colleague with a similar name must not take a sanctions match on the
    exact name out of the verdict."""
    exact = _pep("Thomas Åhrén", "Thomas Åhrén", "p1", birth=None, topics=("sanction",))
    near = _pep("Thomas Arendt", "Thomas Åhrén", "p2", topics=("sanction",))
    out = mark_contested([exact, near])
    assert exact["code"] == RELATED_SANCTIONED and exact["confidence"] == "medium"
    assert out[0] == exact
    assert is_name_only_lead(out[1])
    assert out[1]["evidence"]["record_also_matches"] == ["Thomas Åhrén"]


def test_one_person_spelt_two_ways_does_not_contest_the_record() -> None:
    signals = [
        _pep("Benoit Pellegrin", "Benoît Pellegrin", "p1"),
        _pep("PELLEGRIN, Benoit", "Benoît Pellegrin", "p2"),
    ]
    assert mark_contested(signals) == signals


def test_a_mirror_of_the_record_is_the_same_record() -> None:
    os_signal = _pep("Michael R. Gordon", "Michael Gordon", "p1", hit_id="Q1")
    ep = _signal_from_ep(
        _hit("Michael Gordon", hit_id="Q1", source_id="everypolitician"),
        _target("Michael E. Gordon", "p2"),
        min_score=0.88,
    )
    assert ep is not None
    out = merge_derived_pep(mark_contested([os_signal, ep.to_dict()]))
    assert len(out) == 2 and all(is_name_only_lead(s) for s in out)


# ── BackgroundCheck ───────────────────────────────────────────────────


async def test_background_check_does_not_confirm_a_different_name(monkeypatch) -> None:
    from opencheck.routers import person_check

    async def _adapters(*_a: Any, **_k: Any) -> Any:
        return {"opensanctions": [_hit("Benoît Pellegrin")]}, {}

    monkeypatch.setattr(person_check, "_run_adapters", _adapters)
    result = await person_check._person_check_impl("Benoit Pellerin", 1967)
    pep = [s for s in result.risk_signals if s["code"] == "PEP"]
    assert pep and all(s["confidence"] == "low" for s in pep)
    assert pep[0]["evidence"]["match"]["name_differs"] is True
    assert "'Benoît Pellegrin', which differs from 'Benoit Pellerin'" in pep[0]["summary"]
