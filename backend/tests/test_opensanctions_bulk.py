"""The OpenSanctions bulk-files ticket (29 Nov 2026): options 0, 1 and 2.

* the request counter (``opensanctionsstats``) and the persistent cache
  (``opensanctions_cache``);
* the lookup's LEI subject screen read from the bulk table
  (``daily_changes.os_leis`` → ``OpenSanctionsAdapter.screen_lei``);
* cached entity reads expired by the bulk deltas.

Nothing here touches the network: the API through pytest-httpx, the bulk
files through ``test_daily_changes``' fake client.
"""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from pytest_httpx import HTTPXMock

from opencheck import daily_changes as dc
from opencheck import opensanctions_cache as osc
from opencheck import opensanctionsstats as oss
from opencheck.config import get_settings
from opencheck.sources import SearchKind
from opencheck.sources.everypolitician import EveryPoliticianAdapter
from opencheck.sources.opensanctions import (
    _TOPIC_PARAMS,
    OpenSanctionsAdapter,
    flatten_entity,
)
from tests.test_daily_changes import V1, V2, _Client, _os
from tests.test_daily_changes import env as env  # noqa: F401 — the fixture
from tests.test_gleif_mirror_store import EASY

_API = "https://api.opensanctions.org"


@pytest.fixture
def live(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENSANCTIONS_API_KEY", "test-key")
    monkeypatch.setenv("OPENCHECK_OPENSANCTIONS_CACHE_DIR", str(tmp_path / "os-cache"))
    monkeypatch.setenv("OPENCHECK_OPENSANCTIONS_LOCAL_SCREEN_MAX_LAG_HOURS", "24")
    get_settings.cache_clear()
    yield tmp_path / "os-cache"
    get_settings.cache_clear()


def _entity(entity_id: str, *, topics: list[str], lei: str = EASY) -> dict[str, Any]:
    return {
        "id": entity_id,
        "schema": "Company",
        "caption": "ACME LTD",
        "datasets": ["us_ofac_sdn"],
        "properties": {
            "name": ["ACME LTD"],
            "leiCode": [lei],
            "topics": topics,
            "sanctions": [{"id": "ofac-s-1", "schema": "Sanction", "properties": {"entity": [entity_id]}}],
        },
    }


# ---------------------------------------------------------------------------
# Option 0: the counter
# ---------------------------------------------------------------------------


def test_the_counter_names_purpose_route_and_endpoint_and_nothing_else() -> None:
    with oss.purpose("subject_screen"):
        with oss.purpose("search"):  # the outer scope wins
            oss.record("search_default", "answered", queries=1)
    oss.record("match_default", "answered", queries=40, purpose_default="related_person")
    oss.record("search_peps", "cache_hit", purpose_default="ACME LTD")  # not a purpose
    oss.record("search_default", "http_429", queries=1)
    stats = oss.stats()
    assert stats["by_purpose"]["subject_screen"]["queries"] == 1
    assert stats["by_purpose"]["related_person"]["queries"] == 40
    assert stats["by_purpose"]["other"]["cache_hit"] == 1
    assert stats["by_purpose"]["other"]["sent"] == 1  # the 429; a cache hit sends nothing
    assert stats["month_queries"] == 42
    assert stats["last_refused_outcome"] == "http_429"
    assert set(stats["by_purpose"]) <= oss.PURPOSES
    assert set(stats["by_endpoint"]) <= oss.ENDPOINTS
    assert "ACME" not in json.dumps(stats)


def test_the_counts_survive_a_restart(tmp_path: Path) -> None:
    path = tmp_path / "opensanctionsstats.sqlite"
    assert oss.configure(path)
    oss.record("search_default", "answered", queries=1)
    oss.reset()
    assert oss.configure(path)
    stats = oss.stats()
    assert stats["persisted"] is True and stats["boots"] == 2
    assert stats["month_queries"] == 1


def test_an_unusable_path_keeps_the_counts_in_process(tmp_path: Path) -> None:
    (tmp_path / "file").write_text("x")
    assert oss.configure(tmp_path / "file" / "stats.sqlite") is False
    oss.record("entities", "answered")
    assert oss.stats()["persisted"] is False
    assert oss.stats()["by_endpoint"]["entities"]["answered"] == 1


async def test_the_adapter_counts_what_it_sends_and_what_it_serves_from_the_cache(
    live: Path, httpx_mock: HTTPXMock
) -> None:
    httpx_mock.add_response(
        url=f"{_API}/search/default?q=rosneft&schema=LegalEntity&limit=10&{_TOPIC_PARAMS}",
        json={"results": []},
    )
    adapter = OpenSanctionsAdapter()
    await adapter.search("rosneft", SearchKind.ENTITY)
    await adapter.search("rosneft", SearchKind.ENTITY)
    row = oss.stats()["by_endpoint"]["search_default"]
    assert (row["sent"], row["answered"], row["queries"], row["cache_hit"]) == (1, 1, 1, 1)
    # The answer is in the configured directory, not the data root.
    assert list((live / "cache" / "live" / "opensanctions" / "search").rglob("*.json"))


async def test_a_failed_request_is_counted_and_still_raised(
    live: Path, httpx_mock: HTTPXMock
) -> None:
    httpx_mock.add_response(
        url=f"{_API}/search/default?q=rosneft&schema=LegalEntity&limit=10&{_TOPIC_PARAMS}",
        status_code=429,
    )
    with pytest.raises(httpx.HTTPStatusError):
        await OpenSanctionsAdapter().search("rosneft", SearchKind.ENTITY)
    row = oss.stats()["by_endpoint"]["search_default"]
    assert row["http_429"] == 1 and row["sent"] == 1


async def test_everypolitician_now_expires_its_searches(
    live: Path, httpx_mock: HTTPXMock
) -> None:
    """Until the ticket EveryPolitician read its cache with no age at all."""
    key = "everypolitician/search/" + osc.slug("jane doe")
    path = live / "cache" / "live" / f"{key}.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"_cached_at": time.time() - 3 * 86400, "payload": {"results": []}}))
    httpx_mock.add_response(
        url=f"{_API}/search/peps?q=jane%20doe&schema=Person&limit=10",
        json={"results": [{"id": "Q1", "caption": "Jane Doe", "properties": {}}]},
    )
    hits = await EveryPoliticianAdapter().search("jane doe", SearchKind.PERSON)
    assert [h.hit_id for h in hits] == ["Q1"]
    assert oss.stats()["by_endpoint"]["search_peps"]["queries"] == 1


def test_the_prune_deletes_only_what_nothing_would_serve(live: Path) -> None:
    root = live / "cache" / "live"
    old = root / "opensanctions" / "search" / "x" / "old.json"
    new = root / "everypolitician" / "entity" / "new.json"
    other = root / "kvk" / "old.json"
    for p in (old, new, other):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("{}")
    past = time.time() - 40 * 86400
    import os

    os.utime(old, (past, past))
    os.utime(other, (past, past))
    assert osc.prune() == 1
    assert not old.exists() and new.exists() and other.exists()


# ---------------------------------------------------------------------------
# Option 2: entity reads expired by the deltas
# ---------------------------------------------------------------------------


def _cached_entity(root: Path, entity_id: str, ns: str = "opensanctions") -> Path:
    path = root / "cache" / "live" / f"{osc.entity_key(ns, entity_id)}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"_cached_at": time.time(), "payload": {"id": entity_id}}))
    return path


def test_an_entity_read_is_kept_longer_only_while_the_deltas_are_watched(live: Path) -> None:
    assert osc.entity_max_age_days() == osc.ENTITY_MAX_AGE_UNWATCHED_DAYS
    osc.restart_watch(V1)
    assert osc.entity_max_age_days() == osc.ENTITY_MAX_AGE_UNWATCHED_DAYS
    osc.mark_current()
    assert osc.entity_max_age_days() == osc.ENTITY_MAX_AGE_DAYS
    stale = time.time() + osc.INVALIDATION_STALE_AFTER_S + 60
    assert osc.invalidation_current(now=stale) is False


def test_a_delta_expires_the_changed_record_and_every_record_naming_it(
    env: Path, live: Path  # noqa: F811
) -> None:
    client = _Client()
    client.versions = [V1]
    client.full[V1] = [_os("os-easy")]
    dc.opensanctions_tick(client)  # the baseline starts the watch
    assert osc.watching()

    company = _cached_entity(live, "os-easy")
    holder = _cached_entity(live, "os-holder", ns="everypolitician")
    untouched = _cached_entity(live, "os-elsewhere")
    client.versions = [V1, V2]
    client.deltas[V2] = [
        # A new sanction on the company: its record (which nests the
        # sanction) is stale, and so is a record that names the company.
        {"op": "ADD", "entity": {"id": "ofac-s-2", "schema": "Sanction",
                                 "properties": {"entity": ["os-easy"]}}},
        {"op": "MOD", "entity": {"id": "os-holder", "schema": "Person",
                                 "properties": {"name": ["Jane Doe"]}}},
    ]
    result = dc.opensanctions_tick(client)
    assert result["versions"] == 1
    assert not company.exists() and not holder.exists() and untouched.exists()
    assert osc.status()["invalidated_entries"] == 2
    assert osc.invalidation_current() is True


def test_a_baseline_clears_every_cached_entity_read(env: Path, live: Path) -> None:  # noqa: F811
    stale = _cached_entity(live, "os-easy")
    client = _Client()
    client.versions = [V1]
    client.full[V1] = [_os("os-easy")]
    dc.opensanctions_tick(client)
    assert not stale.exists()
    assert osc.invalidation_current() is False  # current only after a read tick


def test_a_store_seeded_before_the_watch_starts_one(env: Path, live: Path) -> None:  # noqa: F811
    client = _Client()
    client.versions = [V1]
    client.full[V1] = [_os("os-easy")]
    dc.opensanctions_tick(client)
    osc._marker_path().unlink()  # noqa: SLF001 — an older deploy had none
    cached = _cached_entity(live, "os-easy")
    dc.opensanctions_tick(client)
    assert osc.watching() and osc.invalidation_current()
    assert not cached.exists()


def test_referenced_ids_reads_nested_entities_and_skips_prose() -> None:
    ids = osc.referenced_ids(_entity("os-easy", topics=["sanction"]))
    assert {"ofac-s-1", "os-easy", EASY} <= ids
    assert "ACME LTD" not in ids


# ---------------------------------------------------------------------------
# Option 1: the LEI subject screen from the bulk table
# ---------------------------------------------------------------------------


def test_migration_two_indexes_a_store_built_before_it(tmp_path: Path) -> None:
    path = tmp_path / "daily_changes.sqlite"
    conn = sqlite3.connect(path)
    for stmt in dc.MIGRATIONS[0].steps:
        conn.execute(stmt)
    conn.execute(
        "INSERT INTO os_entities (id, state) VALUES (?, ?)",
        ("os-easy", json.dumps({"leis": [EASY], "topics": ["sanction"], "datasets": ["x"]})),
    )
    conn.execute("PRAGMA user_version = 1")
    conn.commit()
    conn.close()
    store = dc.DailyChangesStore(path)
    assert store.os_for_lei(EASY.lower()) == {
        "os-easy": {"leis": [EASY], "topics": ["sanction"], "datasets": ["x"]}
    }
    store.os_put("os-easy", None)
    assert store.os_for_lei(EASY) == {}


def _seed_store(topics: list[str]) -> dc.DailyChangesStore:
    client = _Client()
    client.versions = [V1]
    client.full[V1] = [_os("os-easy", topics=topics), _os("os-clean", topics=[])]
    dc.opensanctions_tick(client)
    store = dc.get_store()
    assert store is not None
    return store


async def test_the_subject_screen_reads_the_bulk_table_and_sends_no_search(
    env: Path, live: Path, httpx_mock: HTTPXMock  # noqa: F811
) -> None:
    _seed_store(["sanction"])
    httpx_mock.add_response(
        url=f"{_API}/entities/os-easy", json=_entity("os-easy", topics=["sanction"])
    )
    httpx_mock.add_response(
        url=f"{_API}/entities/os-clean", json=_entity("os-clean", topics=[])
    )
    from opencheck.routers.lookup import _os_subject_screen

    adapter = OpenSanctionsAdapter()
    hits = await _os_subject_screen(adapter, EASY)
    # Every record carrying the LEI, the risk-topic one first: /search on an
    # LEI returns the subject's own record whatever its topics.
    assert [h.hit_id for h in hits] == ["os-easy", "os-clean"]
    assert hits[0].identifiers["lei"] == EASY
    assert hits[0].raw["properties"]["sanctions"] == ["ofac-s-1"]
    assert [r.url.path for r in httpx_mock.get_requests()] == [
        "/entities/os-easy", "/entities/os-clean",
    ]
    stats = oss.stats()["by_purpose"]["subject_screen"]
    assert stats["local"] == 1 and stats["queries"] == 0
    # The deepen pass's fetch of the same record is a cache hit.
    await adapter.fetch("os-easy")
    assert len(httpx_mock.get_requests()) == 2


async def test_a_record_with_no_risk_topic_is_still_the_subjects_record(
    env: Path, live: Path, httpx_mock: HTTPXMock  # noqa: F811
) -> None:
    """The findings regression of 1 Dec 2026: Shell plc's OpenSanctions record
    carries only ``corp.public``, and the screen read nothing for it."""
    client = _Client()
    client.versions = [V1]
    client.full[V1] = [_os("os-shell", topics=["corp.public"])]
    dc.opensanctions_tick(client)
    httpx_mock.add_response(
        url=f"{_API}/entities/os-shell", json=_entity("os-shell", topics=["corp.public"])
    )
    hits = await OpenSanctionsAdapter().screen_lei(EASY)
    assert [h.hit_id for h in hits] == ["os-shell"]


async def test_an_lei_no_record_carries_is_a_dated_snapshot_with_no_request(
    env: Path, live: Path, httpx_mock: HTTPXMock  # noqa: F811
) -> None:
    """Not a stub: the bulk table answered, as of its version."""
    from opencheck import provenance

    _seed_store([])
    other = "5493001KJTIIGC8Y1R12"
    with provenance.recording() as rec:
        assert await OpenSanctionsAdapter().screen_lei(other) == []
    # The pipeline resolves a list result with ``is_stub=False``.
    resolved = rec.resolve(is_stub=False)
    assert resolved.liveness == "snapshot"
    assert resolved.retrieved_at is not None
    assert resolved.source_as_of is not None
    assert resolved.source_as_of.date().isoformat() == dc.version_day(V1)
    assert httpx_mock.get_requests() == []


async def test_a_table_not_brought_up_to_date_falls_back_to_search(
    env: Path, live: Path, httpx_mock: HTTPXMock  # noqa: F811
) -> None:
    store = _seed_store(["sanction"])
    store.set_meta(dc.OS_CURRENT_META, "2026-01-01T00:00:00Z")
    httpx_mock.add_response(
        url=f"{_API}/search/default?q={EASY}&schema=LegalEntity&limit=10&{_TOPIC_PARAMS}",
        json={"results": []},
    )
    assert await OpenSanctionsAdapter().screen_lei(EASY) == []
    assert oss.stats()["by_purpose"]["subject_screen"]["queries"] == 1
    status = oss.local_screen_status()
    assert status["available"] is False and status["reason"] == "stale"


async def test_without_the_daily_changes_store_the_screen_is_the_search(
    live: Path, httpx_mock: HTTPXMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("OPENCHECK_DAILY_CHANGES_DB_FILE", raising=False)
    get_settings.cache_clear()
    dc.reset_for_tests()
    httpx_mock.add_response(
        url=f"{_API}/search/default?q={EASY}&schema=LegalEntity&limit=10&{_TOPIC_PARAMS}",
        json={"results": []},
    )
    assert await OpenSanctionsAdapter().screen_lei(EASY) == []
    assert len(httpx_mock.get_requests()) == 1


def test_flatten_entity_replaces_nested_records_by_their_ids() -> None:
    flat = flatten_entity(_entity("os-easy", topics=["sanction"]))
    assert flat["properties"]["sanctions"] == ["ofac-s-1"]
    assert flat["properties"]["name"] == ["ACME LTD"]


def test_signalstats_serves_the_section() -> None:
    from fastapi.testclient import TestClient

    from opencheck.app import app

    with TestClient(app) as client:
        body = client.get("/signalstats").json()
    section = body["opensanctions"]
    assert {"by_purpose", "cache", "local_screen", "month_queries"} <= set(section)
