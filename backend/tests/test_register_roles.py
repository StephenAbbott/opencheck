"""Roles a register has ended, or does not confirm (``register_roles``).

The shapes are the ones read from production on 23 Dec 2026: NatWest's Howard
Davies and Alison Rose, Shell's Gerrit Zalm, on Wikidata with no end date and
on Companies House with a resignation date.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest

from opencheck import register_roles as rr
from opencheck.bods import map_wikidata
from opencheck.bods.declaration import stamp_bundle
from opencheck.bods.statements import (
    make_entity_statement,
    make_person_statement,
    make_relationship_statement,
    stale_statement_id,
)
from opencheck.cross_check import RELATED_PEP, RELATED_PEP_NOT_CURRENT
from opencheck.risk import former_party_ids
from opencheck.signal_tally import tally
from opencheck.sources.companies_house import _LIST_CAPPED
from opencheck.verdict import build_verdict

QID = "Q13218598"


def _officer(name: str, start: str, end: str | None = None, dob: tuple[int, int] | None = None) -> dict[str, Any]:
    item: dict[str, Any] = {"name": name, "officer_role": "director", "appointed_on": start}
    if end:
        item["resigned_on"] = end
    if dob:
        item["date_of_birth"] = {"year": dob[0], "month": dob[1]}
    return item


NATWEST = [
    _officer("DAVIES, Howard John, Sir", "2015-07-14", "2024-04-15", (1951, 2)),
    _officer("ROSE-SLADE, Alison Marie", "2019-11-01", "2023-07-25", (1969, 11)),
    _officer("HAYTHORNTHWAITE, Richard Neil", "2024-01-08", None, (1956, 12)),
    _officer("ZALM, Gerrit, Member Of The Board Of Directors", "2013-01-01", "2022-05-24", (1952, 5)),
    _officer("DUDLEY, Robert Warren", "2009-04-06", "2020-02-04", (1955, 9)),
]


def _register(items: list[dict[str, Any]] = NATWEST, **envelope: Any) -> rr.OfficerList:
    payload = {"items": items, "total_results": len(items), **envelope}
    found = rr.officer_list("companies_house", {"officers": payload})
    assert found is not None
    return found


def _bundle(*holders: tuple[str, str | None, str, str | None]) -> list[dict[str, Any]]:
    raw = {
        "qid": QID,
        "summary": {
            "qid": QID, "label": "NatWest Group", "is_entity": True,
            "roleholders": [
                {
                    "qid": f"Q{100 + i}", "name": name, "birth_date": born,
                    "roles": [{"label": role, "start": start}],
                }
                for i, (name, born, role, start) in enumerate(holders)
            ],
        },
    }
    return stamp_bundle(list(map_wikidata(raw)), source_id="wikidata", hit_id=QID)


def _role(bods: list[dict[str, Any]]) -> dict[str, Any]:
    return next(s for s in bods if s["recordType"] == "relationship")


def _read(*holder: Any, register: rr.OfficerList | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    before = _bundle(tuple(holder))  # type: ignore[arg-type]
    after = rr.reconcile_roles(before, source_id="wikidata", register=register or _register())
    return _role(before), _role(after)


@pytest.mark.parametrize(
    ("name", "born", "role", "start", "ended_on"),
    [
        ("Sir Howard Davies", "1951-02-12", "chairperson", "2015-09-01", "2024-04-15"),
        # No birth date on Wikidata, and a double-barrelled name on the register.
        ("Alison Rose", None, "chief executive officer", "2019-11-01", "2023-07-25"),
        ("Gerrit Zalm", "1952-05-06", "board member", "2013-01-01", "2022-05-24"),
        # A different given name, the same family name and birth month.
        ("Bob Dudley", "1955-09-14", "chief executive officer", None, "2020-02-04"),
    ],
)
def test_a_resignation_on_the_register_closes_the_role(name, born, role, start, ended_on) -> None:
    before, after = _read(name, born, role, start)
    assert after["recordStatus"] == "closed"
    assert after["recordDetails"]["interests"][0]["endDate"] == ended_on
    assert after["recordId"] == before["recordId"]
    assert after["statementId"] != before["statementId"]
    assert not stale_statement_id(after)
    note = after["annotations"][-1]
    assert note["statementPointerTarget"] == "/recordDetails/interests/0/endDate"
    assert "UK Companies House" in note["description"] and ended_on in note["description"]
    # The source's own statement is copied, never edited.
    assert "endDate" not in before["recordDetails"]["interests"][0]


@pytest.mark.parametrize(
    "holder",
    [
        # Current on the register.
        ("Richard Haythornthwaite", "1956-12-17", "chairperson", "2024-04-15"),
        # The role began after the resignation: a later one.
        ("Howard Davies", "1951-02-12", "chairperson", "2025-01-01"),
        # Family name only, nothing to settle it.
        ("Peter Davies", None, "board member", None),
        # Not on the list, and not a board seat: the register's silence says nothing.
        ("Jane Example", "1970-01-01", "chief executive officer", None),
    ],
)
def test_roles_left_as_the_source_gave_them(holder) -> None:
    before, after = _read(*holder)
    assert after is before


def test_a_different_birth_date_is_a_different_person() -> None:
    _, after = _read("Howard Davies", "1980-06-01", "chairperson", None)
    assert after["recordStatus"] != "closed"
    assert rr.is_unconfirmed(after)


def test_a_reappointed_director_is_current() -> None:
    items = [*NATWEST, _officer("DAVIES, Howard John", "2025-02-01", None, (1951, 2))]
    before, after = _read("Howard Davies", "1951-02-12", "chairperson", None, register=_register(items))
    assert after is before


def test_a_board_member_the_register_does_not_name_is_marked() -> None:
    _, after = _read("Jane Example", "1970-01-01", "board member", None)
    assert after["recordStatus"] != "closed"
    assert "endDate" not in after["recordDetails"]["interests"][0]
    assert rr.is_unconfirmed(after)


def test_a_partial_list_confirms_no_absence() -> None:
    for register in (_register(total_results=300), _register(**{_LIST_CAPPED: True})):
        assert not register.whole
        before, after = _read("Jane Example", None, "board member", None, register=register)
        assert after is before


def test_no_register_answer_changes_nothing() -> None:
    bods = _bundle(("Howard Davies", "1951-02-12", "chairperson", None))
    assert rr.reconcile_roles(bods, source_id="wikidata", register=None) is bods
    # A register's own statements, and a source matched by name, are not read.
    assert rr.reconcile_roles(bods, source_id="companies_house", register=_register()) is bods
    assert rr.reconcile_roles(bods, source_id="openaleph", register=_register()) is bods
    assert rr.officer_list("companies_house", {"is_stub": True}) is None


def _signal(code: str, statement_id: str) -> dict[str, Any]:
    return {
        "code": code, "kind": "risk", "confidence": "high", "source_id": "opensanctions",
        "hit_id": "x", "summary": "Former related party 'X' matches a record.",
        "evidence": {"subject_statement_id": statement_id},
    }


def _person(bods: list[dict[str, Any]]) -> str:
    return next(s["statementId"] for s in bods if s["recordType"] == "person")


@pytest.mark.parametrize(
    ("holder", "status", "words"),
    [
        (("Howard Davies", "1951-02-12", "chairperson", None), rr.ENDED, "resigned on 15 Apr 2024"),
        (("Jane Example", None, "board member", None), rr.UNCONFIRMED, "not confirmed as current"),
    ],
)
def test_a_pep_who_has_left_does_not_write_the_headline(holder, status, words) -> None:
    bods = rr.reconcile_roles(_bundle(holder), source_id="wikidata", register=_register())
    signals = rr.label_departed_signals([_signal(RELATED_PEP, _person(bods))], bods)
    assert signals[0]["code"] == RELATED_PEP_NOT_CURRENT
    assert signals[0]["kind"] == "context"
    assert words in signals[0]["summary"]
    assert signals[0]["evidence"]["register_role"]["status"] == status
    assert tally(signals).risk == 0
    assert "politically exposed" not in (build_verdict(signals) or "")


def test_a_sanctions_match_on_a_former_director_stays_a_finding() -> None:
    bods = rr.reconcile_roles(
        _bundle(("Howard Davies", "1951-02-12", "chairperson", None)),
        source_id="wikidata", register=_register(),
    )
    assert _person(bods) in former_party_ids(bods)
    [signal] = rr.label_departed_signals([_signal("RELATED_SANCTIONED", _person(bods))], bods)
    assert (signal["code"], signal["kind"]) == ("RELATED_SANCTIONED", "risk")
    assert "resigned on 15 Apr 2024" in signal["summary"]


def test_a_current_pep_is_untouched() -> None:
    bods = _bundle(("Richard Haythornthwaite", "1956-12-17", "chairperson", None))
    signals = [_signal(RELATED_PEP, _person(bods))]
    assert rr.label_departed_signals(signals, bods) is signals


def _officers(
    *people: tuple[str, str | None, dict[str, Any]], source_id: str = "brreg"
) -> tuple[str, list[dict[str, Any]]]:
    """A register's mapped bundle: each person with one interest."""
    company = make_entity_statement(source_id=source_id, local_id="1", name="X", identifiers=[])
    bods = [company]
    for i, (name, born, interest) in enumerate(people):
        person = make_person_statement(
            source_id=source_id, local_id=f"p{i}", full_name=name, birth_date=born
        )
        bods += [person, make_relationship_statement(
            source_id=source_id, local_id=f"r{i}",
            subject_statement_id=company["recordId"],
            interested_party_statement_id=person["recordId"],
            interested_party_type="person", interests=[interest],
        )]
    return source_id, stamp_bundle(bods, source_id=source_id, hit_id="1")


OFFICER = {"type": "seniorManagingOfficial", "details": "Director"}


def _unmarked(holder: tuple[Any, ...], *others: Any) -> bool:
    before = _bundle(holder)  # type: ignore[arg-type]
    after = rr.mark_no_end_date(before, source_id="wikidata", others=others)
    assert rr.has_no_end_date(_role(after)) is (after is not before)
    return after is before


def test_a_role_only_wikidata_gives_says_it_has_no_end_date() -> None:
    """Telstra's Andy Penn: no end date, and no register in the check."""
    before = _bundle(("Andy Penn", None, "chief executive officer", "2015-05-01"))
    after = rr.mark_no_end_date(before, source_id="wikidata", others=[])
    role = _role(after)
    assert rr.has_no_end_date(role) and not rr.is_unconfirmed(role)
    assert role["recordStatus"] != "closed"
    assert "endDate" not in role["recordDetails"]["interests"][0]
    assert not stale_statement_id(role)
    assert not _role(before).get("annotations")
    # Not a register's word, so a PEP match stays what it was.
    signals = [_signal(RELATED_PEP, _person(after))]
    assert rr.label_departed_signals(signals, after) is signals


@pytest.mark.parametrize(
    ("name", "born", "officer", "officer_born"),
    [
        ("Anders Opedal", None, "Anders Opedal", "1968-05-04"),
        ("Vincent Clerc", None, "CLERC, Vincent Pierre", None),
        ("C. C. Wei", None, "Che-Chia Wei", None),
        ("Bob Dudley", "1955-09-14", "Robert Warren Dudley", "1955-09"),
    ],
)
def test_a_register_that_names_the_person_now_confirms_the_role(
    name, born, officer, officer_born
) -> None:
    holder = (name, born, "chief executive officer", None)
    assert _unmarked(holder, _officers((officer, officer_born, OFFICER)))
    assert _unmarked(holder, _officers((officer, officer_born, OFFICER), source_id="opencorporates"))


@pytest.mark.parametrize(
    "others",
    [
        # A relative who serves, not the person who left (Maersk).
        _officers(("Robert Mærsk Uggla", None, OFFICER)),
        # Named by the register, but gone.
        _officers(("Ane Mærsk Mc-Kinney Uggla", None, {**OFFICER, "endDate": "2022-03-15"})),
        # Holds shares: that does not say who chairs the board.
        _officers(("Ane Mærsk Mc-Kinney Uggla", None, {"type": "shareholding"})),
        # Another person of that name.
        _officers(("Ane Mærsk Mc-Kinney Uggla", "1980-01-01", OFFICER)),
        # Not a register: it may be repeating Wikidata.
        _officers(("Ane Mærsk Mc-Kinney Uggla", None, OFFICER), source_id="opensanctions"),
    ],
)
def test_what_does_not_confirm_a_role(others) -> None:
    assert not _unmarked(("Ane Mærsk Mc-Kinney Uggla", "1948-06-03", "board member", None), others)


def test_what_the_register_settled_is_left_alone() -> None:
    for holder in (
        ("Gerrit Zalm", "1952-05-06", "board member", None),  # ended
        ("Jane Example", None, "board member", None),  # not on the list
    ):
        bods = rr.reconcile_roles(_bundle(holder), source_id="wikidata", register=_register())
        assert rr.mark_no_end_date(bods, source_id="wikidata", others=[]) is bods


def test_only_wikidata_roles_are_marked() -> None:
    source_id, bods = _officers(("Jane Example", None, OFFICER))
    assert rr.mark_no_end_date(bods, source_id=source_id, others=[]) is bods


def test_the_frontend_reads_the_same_words() -> None:
    ts = (Path(__file__).parents[2] / "frontend/src/lib/unconfirmedRole.ts").read_text("utf-8")
    pairs = dict(re.findall(r'export const ((?:UNCONFIRMED|NO_END_DATE)_\w+) = "([^"]+)"', ts))
    assert pairs == {
        "UNCONFIRMED_PREFIX": rr.UNCONFIRMED_PREFIX,
        "UNCONFIRMED_LABEL": rr.UNCONFIRMED_LABEL,
        "NO_END_DATE_PREFIX": rr.NO_END_DATE_PREFIX,
        "NO_END_DATE_LABEL": rr.NO_END_DATE_LABEL,
    }


def test_the_lookup_and_the_drawer_both_read_the_register(monkeypatch, tmp_path) -> None:
    """The wiring: ``/lookup``'s bundle closes the role, and ``/deepen`` with
    the company's number gives the drawer the same statement."""
    from fastapi.testclient import TestClient

    from opencheck.app import app
    from opencheck.config import get_settings
    from opencheck.sources import REGISTRY, climatetrace
    from tests.test_lookup_pipeline import _seed_bundle

    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("OPENCHECK_ALLOW_LIVE", raising=False)
    monkeypatch.setattr(climatetrace, "_lei_index", {})
    monkeypatch.setattr(climatetrace, "_entity_index", {})
    get_settings.cache_clear()
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    async def qid(_lei: str) -> str:
        return QID

    async def wikidata(_hit: str, **_: Any) -> dict[str, Any]:
        return {
            "source_id": "wikidata", "hit_id": QID, "qid": QID, "is_stub": False,
            "summary": {
                "qid": QID, "label": "Bundle Co", "is_entity": True,
                "roleholders": [{
                    "qid": "Q1", "name": "Howard Davies", "birth_date": "1951-02-12",
                    "roles": [{"label": "chairperson", "start": None}],
                }, {
                    "qid": "Q2", "name": "Jane Example",
                    "roles": [{"label": "chief executive officer", "start": None}],
                }],
            },
        }

    async def register(number: str, **_: Any) -> dict[str, Any]:
        return {
            "source_id": "companies_house", "hit_id": number, "company_number": number,
            "is_stub": False,
            "profile": {
                "company_number": number, "company_name": "BUNDLE CO P.L.C.",
                "company_status": "active",
            },
            "officers": {"items": NATWEST, "total_results": len(NATWEST)},
            "pscs": {"items": []},
        }

    monkeypatch.setattr(REGISTRY["wikidata"], "find_qid_by_lei", qid)
    monkeypatch.setattr(REGISTRY["wikidata"], "fetch", wikidata)
    monkeypatch.setattr(REGISTRY["companies_house"], "fetch", register)

    def davies(body: dict[str, Any], name: str = "Howard Davies") -> dict[str, Any]:
        [person] = [
            s["recordId"] for s in body["bods"]
            if s["recordType"] == "person"
            and s["recordDetails"]["names"][0]["fullName"] == name
        ]
        [role] = [
            s for s in body["bods"]
            if s["recordType"] == "relationship"
            and s["recordDetails"]["interestedParty"] == person
        ]
        return role

    client = TestClient(app)
    try:
        body = client.get("/lookup", params={"lei": lei}).json()
        looked_up = davies(body)
        assert rr.has_no_end_date(davies(body, "Jane Example"))
        params = {"source": "wikidata", "hit_id": QID}
        drawer = davies(client.get("/deepen", params={**params, "gb_coh": "12345678"}).json())
        alone = davies(client.get("/deepen", params=params).json())
    finally:
        get_settings.cache_clear()
    for role in (looked_up, drawer):
        assert role["recordStatus"] == "closed"
        assert role["recordDetails"]["interests"][0]["endDate"] == "2024-04-15"
    # Without the number the drawer has no register to read.
    assert "endDate" not in alone["recordDetails"]["interests"][0]
