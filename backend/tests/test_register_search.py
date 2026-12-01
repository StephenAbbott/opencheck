"""The register name search (the "Find companies with no LEI by name"
ticket, Step 1): rows, tiers, the LEI bridge and the routes."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from opencheck import gleif_local_ids, register_search
from opencheck.config import get_settings
from opencheck.entity_pages import SCHEMA, reset_store_for_tests
from opencheck.sources import REGISTRY, SearchKind, SourceHit


def _hit(source_id: str, name: str, identifiers: dict[str, str], summary: str = "", **kw: Any) -> SourceHit:
    return SourceHit(
        source_id=source_id,
        hit_id=next(iter(identifiers.values()), name),
        kind=SearchKind.ENTITY,
        name=name,
        summary=summary,
        identifiers=identifiers,
        is_stub=kw.pop("is_stub", False),
        liveness=kw.pop("liveness", "live"),
        **kw,
    )


# ---------------------------------------------------------------------------
# Rows
# ---------------------------------------------------------------------------


def test_a_row_carries_what_lookup_register_takes() -> None:
    rows = register_search.shape_rows(
        "Acme Capital LLP",
        [_hit("companies_house", "ACME CAPITAL LLP", {"gb_coh": "oc346224"}, "OC346224 · dissolved")],
    )
    assert rows == [
        {
            "name": "ACME CAPITAL LLP",
            "register": {
                "scheme": "GB-COH",
                "id": "OC346224",
                "source_id": "companies_house",
                "register_name": REGISTRY["companies_house"].info.name,
            },
            "status": "dissolved",
            "status_rank": 2,
            "jurisdiction": "GB",
            "match": "exact",
            "match_rank": 0,
            "summary": "OC346224 · dissolved",
            "lei": None,
            "lei_source": None,
        }
    ]


def test_placeholders_fuzzy_matches_and_unfollowable_hits_are_dropped() -> None:
    rows = register_search.shape_rows(
        "Acme Capital",
        [
            _hit("companies_house", "ACME CAPITAL LTD", {"gb_coh": "01234567"}, is_stub=True),
            _hit("companies_house", "Zenith Holdings", {"gb_coh": "07654321"}),
            _hit("companies_house", "ACME CAPITAL LTD", {"wikidata_qid": "Q1"}),
        ],
    )
    assert rows == []


def test_two_rows_naming_one_number_are_folded() -> None:
    rows = register_search.shape_rows(
        "Acme Capital",
        [
            _hit("companies_house", "ACME CAPITAL LTD", {"gb_coh": "01234567"}),
            _hit("companies_house", "ACME CAPITAL LIMITED", {"gb_coh": "1234567"}),
        ],
    )
    assert [r["register"]["id"] for r in rows] == ["01234567"]


def test_a_source_asserted_lei_is_kept_and_said_to_be_the_sources() -> None:
    [row] = register_search.shape_rows(
        "Acme Capital",
        [_hit("companies_house", "ACME CAPITAL LTD", {"gb_coh": "01234567", "lei": "5493001KJTIIGC8Y1R12"})],
    )
    assert row["lei"] == "5493001KJTIIGC8Y1R12"
    assert row["lei_source"] == "source"


def test_a_us_state_register_row_is_the_state() -> None:
    [row] = register_search.shape_rows(
        "Acme Capital",
        [_hit("dlcp_dc", "ACME CAPITAL LLC", {"us_dc_file_number": "L00005029230"})],
    )
    assert row["register"]["scheme"] == "US-DC"
    assert row["jurisdiction"] == "US-DC"


def test_every_listed_source_is_a_register_with_a_hop() -> None:
    from opencheck.register_hops import hop_schemes

    hop_sources = {h.source_id for h in hop_schemes().values()}
    for source_id in (*register_search.INDEX_SOURCES, *register_search.LIVE_SOURCES):
        assert source_id in REGISTRY, source_id
        assert source_id in hop_sources, source_id
    assert "kvk" not in register_search.LIVE_SOURCES
    assert "opencorporates" not in register_search.LIVE_SOURCES
    assert not set(register_search.INDEX_SOURCES) & set(register_search.LIVE_SOURCES)


# ---------------------------------------------------------------------------
# Tiers
# ---------------------------------------------------------------------------


class _Fake:
    def __init__(self, source_id: str, hits: list[SourceHit], *, delay: float = 0.0, fail: bool = False):
        self.id = source_id
        self.info = REGISTRY[source_id].info
        self.hits = hits
        self.delay = delay
        self.fail = fail
        self.calls = 0

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        self.calls += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail:
            raise RuntimeError("register answered 503")
        return self.hits


@pytest.fixture
def fakes(monkeypatch: pytest.MonkeyPatch) -> dict[str, _Fake]:
    made = {
        "jar_lithuania": _Fake("jar_lithuania", [_hit("jar_lithuania", "UAB Acme Capital", {"lt_code": "304123456"})]),
        "bg_tr": _Fake("bg_tr", [], delay=5),
        "companies_house": _Fake("companies_house", [_hit("companies_house", "ACME CAPITAL LLP", {"gb_coh": "OC346224"}, "OC346224 · active")]),
        "brreg": _Fake("brreg", [], fail=True),
    }
    monkeypatch.setattr(register_search, "INDEX_SOURCES", ("jar_lithuania", "bg_tr"))
    monkeypatch.setattr(register_search, "LIVE_SOURCES", ("companies_house", "brreg"))
    monkeypatch.setattr(register_search, "INDEX_BUDGET_S", 0.2)
    for source_id, fake in made.items():
        monkeypatch.setitem(REGISTRY, source_id, fake)
    monkeypatch.setattr(gleif_local_ids, "leis_for", lambda pairs: None)
    return made


def test_both_tiers_answer_and_every_outcome_is_said(fakes: dict[str, _Fake]) -> None:
    result = asyncio.run(register_search.search("Acme Capital"))
    assert {r["register"]["scheme"] for r in result["rows"]} == {"GB-COH", "LT-JAR"}
    outcomes = {s["source_id"]: s["outcome"] for s in result["sources"]}
    assert outcomes == {
        "jar_lithuania": "answered",
        "bg_tr": "timeout",
        "companies_house": "answered",
        "brreg": "error",
    }
    assert result["live"] == "asked"
    assert result["lei_checked"] is False
    assert all(r["lei"] is None for r in result["rows"])


def test_a_short_query_asks_no_live_register(fakes: dict[str, _Fake]) -> None:
    result = asyncio.run(register_search.search("Ac"))
    assert result["live"] == "short_query"
    assert fakes["companies_house"].calls == 0
    assert fakes["jar_lithuania"].calls == 1


def test_a_spent_live_quota_keeps_the_index_tier(fakes: dict[str, _Fake], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(register_search.LIVE_QUOTA, "retry_after", lambda client=None: 30.0)
    result = asyncio.run(register_search.search("Acme Capital"))
    assert result["live"] == "rate_limited"
    assert fakes["companies_house"].calls == 0
    assert [r["register"]["scheme"] for r in result["rows"]] == ["LT-JAR"]


def test_the_cut_is_said(fakes: dict[str, _Fake]) -> None:
    result = asyncio.run(register_search.search("Acme Capital", limit=1))
    assert result["total"] == 2
    assert result["truncated"] is True
    assert len(result["rows"]) == 1


# ---------------------------------------------------------------------------
# The LEI bridge
# ---------------------------------------------------------------------------


def _mirror(path: Path, records: list[tuple[str, str, str, str]], built_at: str = "2026-12-01T00:00:00Z") -> None:
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    for lei, ra, number, jurisdiction in records:
        detail = {"registeredAt": {"id": ra, "other": None}, "registeredAs": number}
        conn.execute(
            "INSERT OR REPLACE INTO entities (lei, name, registration_status, jurisdiction, detail_json) "
            "VALUES (?, ?, 'ISSUED', ?, ?)",
            (lei, lei, jurisdiction, json.dumps(detail)),
        )
    conn.execute("INSERT OR REPLACE INTO meta VALUES ('built_at', ?)", (built_at,))
    conn.commit()
    conn.close()


@pytest.fixture
def mirror(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db = tmp_path / "entity_pages.sqlite"
    _mirror(
        db,
        [
            ("LEI00000000000000001", "RA000585", "OC346224", "GB"),
            ("LEI00000000000000002", "RA000472", "923 609 016", "NO"),
            ("LEI00000000000000003", "RA000190", "FUND-1", "FR"),  # a fund code: no hop
        ],
    )
    monkeypatch.setenv("OPENCHECK_ENTITY_PAGES_DB_FILE", str(db))
    get_settings.cache_clear()
    reset_store_for_tests()
    yield db
    get_settings.cache_clear()
    reset_store_for_tests()


def test_the_table_is_built_on_the_hops_own_keys(mirror: Path) -> None:
    assert gleif_local_ids.needs_build(mirror)
    out = gleif_local_ids.table_path(mirror)
    assert gleif_local_ids.build(mirror, out) == 2
    assert not gleif_local_ids.needs_build(mirror)
    found = gleif_local_ids.leis_for([("GB-COH", "OC346224"), ("NO-BRC", "923609016"), ("GB-COH", "00000001")])
    assert found == {
        ("GB-COH", "OC346224"): [{"lei": "LEI00000000000000001", "registration_status": "ISSUED"}],
        ("NO-BRC", "923609016"): [{"lei": "LEI00000000000000002", "registration_status": "ISSUED"}],
        ("GB-COH", "00000001"): [],
    }


def test_no_table_means_not_checked_never_no_lei(mirror: Path) -> None:
    assert gleif_local_ids.leis_for([("GB-COH", "OC346224")]) is None


def test_a_new_full_build_of_the_mirror_asks_for_a_rebuild(mirror: Path) -> None:
    gleif_local_ids.build(mirror, gleif_local_ids.table_path(mirror))
    conn = sqlite3.connect(mirror)
    conn.execute("UPDATE meta SET value = '2027-01-01T00:00:00Z' WHERE key = 'built_at'")
    conn.commit()
    conn.close()
    assert gleif_local_ids.needs_build(mirror)


def test_a_delta_rewrites_its_leis_rows(mirror: Path) -> None:
    gleif_local_ids.build(mirror, gleif_local_ids.table_path(mirror))
    _mirror(mirror, [("LEI00000000000000001", "RA000585", "SC651281", "GB")])
    assert gleif_local_ids.on_delta(mirror, {"LEI00000000000000001"}) == 1
    found = gleif_local_ids.leis_for([("GB-COH", "OC346224"), ("GB-COH", "SC651281")])
    assert found[("GB-COH", "OC346224")] == []
    assert [m["lei"] for m in found[("GB-COH", "SC651281")]] == ["LEI00000000000000001"]


def test_the_subprocess_builds_the_table(mirror: Path) -> None:
    assert gleif_local_ids.ensure_built()["status"] == "built"
    assert gleif_local_ids.ensure_built()["status"] == "current"


def test_a_row_takes_its_lei_from_the_table(mirror: Path) -> None:
    gleif_local_ids.build(mirror, gleif_local_ids.table_path(mirror))
    rows = register_search.shape_rows(
        "Acme Capital LLP", [_hit("companies_house", "ACME CAPITAL LLP", {"gb_coh": "OC346224"})]
    )
    assert register_search._attach_leis_sync(rows) is True
    assert rows[0]["lei"] == "LEI00000000000000001"
    assert rows[0]["lei_source"] == "gleif"
    assert rows[0]["lei_registration_status"] == "ISSUED"


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


def test_the_routes_answer(fakes: dict[str, _Fake]) -> None:
    from opencheck.app import app

    with TestClient(app) as client:
        body = client.get("/search/registers", params={"q": "Acme Capital"}).json()
        assert {r["register"]["scheme"] for r in body["rows"]} == {"GB-COH", "LT-JAR"}
        with client.stream("GET", "/search/registers/stream", params={"q": "Acme Capital"}) as resp:
            text = "".join(resp.iter_text())
    events = [line.split(":", 1)[1].strip() for line in text.splitlines() if line.startswith("event:")]
    assert events[0] == "started"
    assert events[-1] == "done"
    assert events.count("rows") == 4
