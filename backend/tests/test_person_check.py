"""Tests for the BackgroundCheck /person-check endpoint (spike)."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from opencheck.app import app
from opencheck.cross_check import corroborating_attributes
from opencheck.routers.person_check import (
    STRONG_MATCH_THRESHOLD,
    _score_hit,
)
from opencheck.sources import REGISTRY, SearchKind, SourceHit


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def _hit(
    source_id: str,
    name: str,
    *,
    hit_id: str = "h1",
    raw: dict | None = None,
    is_stub: bool = False,
) -> SourceHit:
    return SourceHit(
        source_id=source_id,
        hit_id=hit_id,
        kind=SearchKind.PERSON,
        name=name,
        summary="",
        identifiers={},
        raw=raw or {},
        is_stub=is_stub,
    )


# ---------------------------------------------------------------------
# Endpoint shape (stub mode — no live keys in tests)
# ---------------------------------------------------------------------


def test_person_check_returns_expected_shape(client: TestClient) -> None:
    r = client.get("/person-check", params={"name": "Jane Example"})
    assert r.status_code == 200
    body = r.json()
    assert body["query"] == "Jane Example"
    assert body["birth_year"] is None
    assert isinstance(body["matches"], list)
    assert isinstance(body["risk_signals"], list)
    assert len(body["caveats"]) == 3

    source_ids = {s["source_id"] for s in body["sources"]}
    # Every person-capable registry adapter must be accounted for.
    expected = {
        sid
        for sid, adapter in REGISTRY.items()
        if SearchKind.PERSON in adapter.info.supports
    }
    assert source_ids == expected
    # Attribution/licence must ride along for every checked source.
    for s in body["sources"]:
        assert s["license"]
        assert s["attribution"]


def test_person_check_requires_name(client: TestClient) -> None:
    assert client.get("/person-check").status_code == 422
    assert client.get("/person-check", params={"name": "x"}).status_code == 422


def test_stub_hits_never_produce_risk_signals(client: TestClient) -> None:
    # In test/offline mode adapters return stub hits; assess_hit skips
    # stubs, so no signal may claim a real person is a PEP off fictional
    # stub data.
    r = client.get("/person-check", params={"name": "Vladimir Putin"})
    assert r.status_code == 200
    assert r.json()["risk_signals"] == []


# ---------------------------------------------------------------------
# Match scoring
# ---------------------------------------------------------------------


def test_an_exact_name_alone_is_the_same_name_not_a_strong_match() -> None:
    m = _score_hit(_hit("opensanctions", "Jane Example"), "Jane Example", None)
    assert m.name_score == 1.0
    assert m.match_level == "same_name"
    assert not m.strong


def test_a_near_name_alone_is_a_similar_name() -> None:
    m = _score_hit(_hit("openaleph", "KAREN T PIERCE"), "Karen Pierce", None)
    assert STRONG_MATCH_THRESHOLD <= m.name_score < 0.95
    assert m.match_level == "similar_name"
    assert not m.strong


@pytest.mark.parametrize(("asked", "stated"), [(None, "1959-09-23"), (1959, None), (None, None)])
def test_birth_years_that_were_not_compared_are_null(asked: int | None, stated: str | None) -> None:
    raw = {"properties": {"birthDate": [stated]}} if stated else {}
    m = _score_hit(_hit("opensanctions", "Karen Pierce", raw=raw), "Karen Pierce", asked)
    assert m.birth_year_checked is False
    assert m.birth_year_compatible is None
    assert m.match_level == "same_name"


def test_dissimilar_name_is_weak_match() -> None:
    m = _score_hit(
        _hit("opensanctions", "John Entirely Different"), "Jane Example", None
    )
    assert m.name_score < STRONG_MATCH_THRESHOLD
    assert not m.strong


def test_birth_year_mismatch_blocks_strong_match() -> None:
    raw = {"properties": {"birthDate": ["1950-01-01"]}}
    m = _score_hit(_hit("opensanctions", "Jane Example", raw=raw), "Jane Example", 1980)
    assert m.name_score == 1.0
    assert m.birth_year_checked is True
    assert m.birth_year_compatible is False
    assert m.match_level == "weak"
    assert not m.strong


def test_companies_house_officer_birth_year_is_read() -> None:
    """Companies House states ``date_of_birth: {year, month}``, not FtM's
    ``birthDate``; it went unread, so any birth year passed."""
    raw = {"title": "Jane Example", "date_of_birth": {"year": 1956, "month": 12}}
    officer = _hit("companies_house", "Jane Example", raw=raw)

    wrong = _score_hit(officer, "Jane Example", 1980)
    assert wrong.name_score == 1.0
    assert not wrong.birth_year_compatible
    assert not wrong.strong

    for year in (1956, 1957):
        assert _score_hit(officer, "Jane Example", year).strong
    assert _score_hit(officer, "Jane Example", None).match_level == "same_name"
    assert corroborating_attributes({"birth_year": 1956}, raw) == ("birth_year",)


def test_birth_year_match_corroborates() -> None:
    raw = {"properties": {"birthDate": ["1980-06-01"]}}
    m = _score_hit(_hit("opensanctions", "Jane Example", raw=raw), "Jane Example", 1980)
    assert m.birth_year_compatible
    assert m.strong


# ---------------------------------------------------------------------
# Signal gating + evidence (patched adapters)
# ---------------------------------------------------------------------


def test_signals_never_come_from_weak_matches_and_carry_match_evidence(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    strong = _hit(
        "everypolitician",
        "Jane Example",
        hit_id="ep-strong",
        raw={"properties": {"position": ["Member of Parliament"]}},
    )
    weak = _hit(
        "everypolitician",
        "Janet Exampleton-Smythe of Somewhere",
        hit_id="ep-weak",
    )

    async def fake_run_adapters(q, kind):
        return {"everypolitician": [strong, weak]}, {}

    monkeypatch.setattr(
        "opencheck.routers.person_check._run_adapters", fake_run_adapters
    )

    r = client.get(
        "/person-check", params={"name": "Jane Example", "birth_year": 1980}
    )
    assert r.status_code == 200
    body = r.json()

    # Both hits returned, the better match first. The record states no birth
    # year, so 1980 was compared with nothing.
    assert [m["hit"]["hit_id"] for m in body["matches"]] == ["ep-strong", "ep-weak"]
    assert [m["match_level"] for m in body["matches"]] == ["same_name", "weak"]
    assert [m["strong"] for m in body["matches"]] == [False, False]
    assert body["weak_match_count"] == 1

    # Exactly one PEP signal — from the hit that is not weak — with the
    # match block in its evidence.
    assert len(body["risk_signals"]) == 1
    sig = body["risk_signals"][0]
    assert sig["code"] == "PEP"
    assert sig["hit_id"] == "ep-strong"
    match_ev = sig["evidence"]["match"]
    assert match_ev["query_name"] == "Jane Example"
    assert match_ev["name_score"] == 1.0
    assert match_ev["birth_year_checked"] is False
    assert match_ev["birth_year_compatible"] is None
    assert match_ev["match_level"] == "same_name"


def _karen_pierce_hits() -> dict[str, list[SourceHit]]:
    """The records the live check returned on 23 Dec 2026, cut down."""

    def hit(source_id: str, hit_id: str, topics: list[str] = [], **ids: str) -> SourceHit:
        h = _hit(source_id, "Karen Pierce", hit_id=hit_id, raw={"properties": {"topics": topics}, "topics": topics})
        return h.model_copy(update={"identifiers": ids})

    ids = {"opensanctions_id": "Q6369958", "wikidata_qid": "Q6369958"}
    return {
        "opensanctions": [
            hit("opensanctions", "Q6369958", ["role.pep"], **ids),
            hit("opensanctions", "NK-bxC5iiacnSfwWdXqvxu5LS", ["debarment"]),
        ],
        "everypolitician": [hit("everypolitician", "Q6369958", ["role.pep"], **ids)],
        "wikidata": [
            hit("wikidata", "Q6369958", wikidata_qid="Q6369958"),
            hit("wikidata", "Q123171276", wikidata_qid="Q123171276"),
        ],
    }


def test_one_politician_is_one_pep_signal_naming_both_sources(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_run_adapters(q, kind):
        return _karen_pierce_hits(), {}

    monkeypatch.setattr("opencheck.routers.person_check._run_adapters", fake_run_adapters)
    body = client.get("/person-check", params={"name": "Karen Pierce"}).json()

    (pep,) = [s for s in body["risk_signals"] if s["code"] == "PEP"]
    assert pep["source_id"] == "opensanctions"
    assert "OpenSanctions" in pep["summary"] and "EveryPolitician" in pep["summary"]
    assert [o["source_id"] for o in pep["evidence"]["also_reported_by"]] == ["everypolitician"]
    # Another person's record keeps its own signal.
    assert [s["hit_id"] for s in body["risk_signals"] if s["code"] == "DEBARMENT"] == [
        "NK-bxC5iiacnSfwWdXqvxu5LS"
    ]
    # Every link joins two sources; the American scientist's item is not one.
    assert body["cross_source_links"]
    for link in body["cross_source_links"]:
        assert len({h["source_id"] for h in link["hits"]}) >= 2
    assert "Q123171276" not in {link["key_value"] for link in body["cross_source_links"]}
    assert {m["match_level"] for m in body["matches"]} == {"same_name"}


def test_two_politicians_of_one_name_stay_two_signals(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = {"properties": {"topics": ["role.pep"]}, "topics": ["role.pep"]}

    async def fake_run_adapters(q, kind):
        return {
            "opensanctions": [_hit("opensanctions", "Karen Pierce", hit_id="Q1", raw=raw)],
            "everypolitician": [_hit("everypolitician", "Karen Pierce", hit_id="Q2", raw=raw)],
        }, {}

    monkeypatch.setattr("opencheck.routers.person_check._run_adapters", fake_run_adapters)
    body = client.get("/person-check", params={"name": "Karen Pierce"}).json()
    assert sorted(s["hit_id"] for s in body["risk_signals"] if s["code"] == "PEP") == ["Q1", "Q2"]


def test_source_errors_are_reported_not_silent(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_run_adapters(q, kind):
        return {"opensanctions": []}, {"opensanctions": "TimeoutError: boom"}

    monkeypatch.setattr(
        "opencheck.routers.person_check._run_adapters", fake_run_adapters
    )

    r = client.get("/person-check", params={"name": "Jane Example"})
    assert r.status_code == 200
    by_id = {s["source_id"]: s for s in r.json()["sources"]}
    assert by_id["opensanctions"]["error"] == "TimeoutError: boom"


# ---------------------------------------------------------------------
# Phase C — cross-source links (Q-ID bridging among strong matches)
# ---------------------------------------------------------------------


def test_cross_source_links_bridge_strong_matches_only(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    strong_os = SourceHit(
        source_id="opensanctions",
        hit_id="os-1",
        kind=SearchKind.PERSON,
        name="Jane Example",
        summary="",
        identifiers={"opensanctions_id": "os-1", "wikidata_qid": "Q100"},
        raw={},
        is_stub=False,
    )
    strong_wd = SourceHit(
        source_id="wikidata",
        hit_id="Q100",
        kind=SearchKind.PERSON,
        name="Jane Example",
        summary="",
        identifiers={"wikidata_qid": "Q100"},
        raw={},
        is_stub=False,
    )
    weak_wd = SourceHit(
        source_id="wikidata",
        hit_id="Q999",
        kind=SearchKind.PERSON,
        name="A Completely Different Name",
        summary="",
        identifiers={"wikidata_qid": "Q999"},
        raw={},
        is_stub=False,
    )

    async def fake_run_adapters(q, kind):
        return {"opensanctions": [strong_os], "wikidata": [strong_wd, weak_wd]}, {}

    monkeypatch.setattr(
        "opencheck.routers.person_check._run_adapters", fake_run_adapters
    )

    r = client.get("/person-check", params={"name": "Jane Example"})
    assert r.status_code == 200
    links = r.json()["cross_source_links"]
    assert len(links) >= 1
    qid_link = next(l for l in links if l["key"] == "wikidata_qid")
    assert qid_link["key_value"] == "Q100"
    linked_ids = {h["hit_id"] for h in qid_link["hits"]}
    assert linked_ids == {"os-1", "Q100"}
    # The weak Q999 hit must not appear in any link.
    for link in links:
        assert all(h["hit_id"] != "Q999" for h in link["hits"])


# ---------------------------------------------------------------------
# Phase C — /person-appointments
# ---------------------------------------------------------------------


_OFFICER_BUNDLE = {
    "source_id": "companies_house",
    "officer_id": "zS_RY9pRYlJ9XwGJEOFtkJgrf8s",
    "appointments": {
        "name": "Jane EXAMPLE",
        "date_of_birth": {"year": 1980, "month": 6},
        "total_results": 2,
        "items": [
            {
                "officer_role": "director",
                "appointed_on": "2015-01-01",
                "appointed_to": {
                    "company_name": "ACME LTD",
                    "company_number": "01234567",
                    "company_status": "active",
                },
            },
            {
                "officer_role": "director",
                "appointed_on": "2010-01-01",
                "resigned_on": "2014-12-31",
                "appointed_to": {
                    "company_name": "OLD CO LTD",
                    "company_number": "07654321",
                    "company_status": "dissolved",
                },
            },
        ],
    },
}


def test_person_appointments_maps_officer_bundle(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_fetch(hit_id):
        assert hit_id == "zS_RY9pRYlJ9XwGJEOFtkJgrf8s"
        return _OFFICER_BUNDLE

    # Patch the registry INSTANCE, not the class — other test modules may
    # leave instance-level attributes on the shared adapter, which would
    # shadow a class-level patch when the whole suite runs.
    monkeypatch.setattr(REGISTRY["companies_house"], "fetch", fake_fetch)
    r = client.get(
        "/person-appointments",
        params={"officer_id": "zS_RY9pRYlJ9XwGJEOFtkJgrf8s"},
    )
    assert r.status_code == 200
    body = r.json()
    assert body["name"] == "Jane EXAMPLE"
    assert body["birth_date"] == "1980-06"
    assert body["total_results"] == 2
    assert body["active_count"] == 1
    assert body["appointments"][0]["company_name"] == "ACME LTD"
    assert body["appointments"][1]["resigned_on"] == "2014-12-31"
    assert body["caveat"]
    # BODS evidence: the personStatement must carry the officer id. Phase 193
    # moved it out of recordDetails.identifiers — BODS reserves those for
    # identity documents — into an `identifying` annotation and source.url.
    persons = [
        s
        for s in body["bods"]
        if s.get("recordType") in ("person", "personStatement")
    ]
    assert persons, "expected a personStatement in the BODS output"
    notes = [
        a
        for a in persons[0].get("annotations", [])
        if a.get("motivation") == "identifying"
    ]
    assert any("zS_RY9pRYlJ9XwGJEOFtkJgrf8s" in a.get("description", "") for a in notes)
    assert "zS_RY9pRYlJ9XwGJEOFtkJgrf8s" in persons[0]["source"]["url"]


def test_person_appointments_stub_mode(client: TestClient) -> None:
    r = client.get(
        "/person-appointments", params={"officer_id": "zS_RY9pRYlJ9XwGJEOFtkX"}
    )
    assert r.status_code == 200
    assert r.json()["is_stub"] is True


def test_person_appointments_rejects_company_bundle(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_fetch(hit_id):
        return {"source_id": "companies_house", "company_number": "01234567"}

    monkeypatch.setattr(REGISTRY["companies_house"], "fetch", fake_fetch)
    r = client.get(
        "/person-appointments", params={"officer_id": "notanofficer"}
    )
    assert r.status_code == 404


# ---------------------------------------------------------------------
# Phase D — /person-positions (EveryPolitician first-class PEP source)
# ---------------------------------------------------------------------


_EP_ENTITY_BUNDLE = {
    "source_id": "everypolitician",
    "entity_id": "Q9545-peps",
    "entity": {
        "id": "Q9545-peps",
        "schema": "Person",
        "caption": "Tony Blair",
        "properties": {
            "wikidataId": ["Q9545"],
            "country": ["gb"],
            "position": ["Prime Minister of the United Kingdom"],
            "positionOccupancies": [
                {
                    "schema": "Occupancy",
                    "properties": {
                        "post": [
                            {
                                "caption": "Prime Minister of the United Kingdom",
                                "properties": {"country": ["gb"]},
                            }
                        ],
                        "startDate": ["1997-05-02"],
                        "endDate": ["2007-06-27"],
                    },
                },
                {
                    "schema": "Occupancy",
                    "properties": {
                        "post": [
                            {
                                "caption": "Member of Parliament",
                                "properties": {"country": ["gb"]},
                            }
                        ],
                        "startDate": ["2001-06-07"],
                        "endDate": ["2005-04-11"],
                    },
                },
                {
                    "schema": "Occupancy",
                    "properties": {
                        "post": [{"caption": "Middle East envoy", "properties": {}}],
                        "startDate": ["2007-06-27"],
                    },
                },
            ],
        },
    },
}


def test_person_positions_parses_occupancies(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_fetch(hit_id):
        assert hit_id == "Q9545-peps"
        return _EP_ENTITY_BUNDLE

    monkeypatch.setattr(REGISTRY["everypolitician"], "fetch", fake_fetch)
    r = client.get("/person-positions", params={"entity_id": "Q9545-peps"})
    assert r.status_code == 200
    body = r.json()
    assert body["name"] == "Tony Blair"
    assert body["wikidata_qid"] == "Q9545"
    assert body["countries"] == ["GB"]
    assert body["source_url"].endswith("/entities/Q9545-peps/")
    assert body["maintenance_note"]
    assert "non-PEP" in body["caveat"]

    labels = [p["label"] for p in body["positions"]]
    # Most recent start first.
    assert labels == [
        "Middle East envoy",
        "Member of Parliament",
        "Prime Minister of the United Kingdom",
    ]
    envoy = body["positions"][0]
    assert envoy["current"] is True
    assert envoy["end_date"] is None
    pm = body["positions"][2]
    assert pm["country"] == "GB"
    assert pm["start_date"] == "1997-05-02"
    assert pm["current"] is False


def test_person_positions_falls_back_to_position_strings(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    bundle = {
        "source_id": "everypolitician",
        "entity_id": "x-1",
        "entity": {
            "caption": "Jane Example",
            "properties": {"position": ["Senator", "Mayor"]},
        },
    }

    async def fake_fetch(hit_id):
        return bundle

    monkeypatch.setattr(REGISTRY["everypolitician"], "fetch", fake_fetch)
    r = client.get("/person-positions", params={"entity_id": "x-1234"})
    assert r.status_code == 200
    labels = [p["label"] for p in r.json()["positions"]]
    assert labels == ["Senator", "Mayor"]


def test_person_positions_stub_mode(client: TestClient) -> None:
    r = client.get("/person-positions", params={"entity_id": "Q9545-peps"})
    assert r.status_code == 200
    body = r.json()
    assert body["is_stub"] is True
    assert body["positions"] == []


def test_person_check_carries_pep_coverage_caveat(client: TestClient) -> None:
    r = client.get("/person-check", params={"name": "Jane Example"})
    assert any("non-PEP" in c for c in r.json()["caveats"])
