"""Name search never holds the event loop (the search-speed ticket, 1 Dec 2026).

``/search`` starts every adapter's search together, and each ran to its first
``await`` before the loop could do anything else — so the synchronous index
reads of twenty adapters were added end to end. Production on 1 Dec 2026:
the first source answered after ~18 s, then nearly all of them within one
second. These tests pin the fix: index searches run in a worker thread
(``sources.base.index_search``), each source has a search budget, the
Companies House → GLEIF bridge runs its lookups together, and the timing is
counted on ``/signalstats`` (``searchstats``).
"""

from __future__ import annotations

import ast
import asyncio
import json
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from opencheck import searchstats
from opencheck.routers import search as search_router
from opencheck.sources import REGISTRY, SearchKind, SourceHit
from opencheck.sources.base import SourceAdapter, index_search

SOURCES_DIR = Path(__file__).resolve().parent.parent / "opencheck" / "sources"

#: Calls that read a local index synchronously. An ``async def search`` that
#: makes one runs it on the event loop.
_BLOCKING_CALLS = {"_shared_conn", "search_index", "execute", "fetchall", "fetchone"}


def _call_name(node: ast.Call) -> str | None:
    if isinstance(node.func, ast.Name):
        return node.func.id
    if isinstance(node.func, ast.Attribute):
        return node.func.attr
    return None


def test_no_async_search_reads_an_index_on_the_event_loop():
    offenders = []
    for path in sorted(SOURCES_DIR.glob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.AsyncFunctionDef) and node.name in (
                "search",
                "search_filtered",
            ):
                for call in ast.walk(node):
                    if isinstance(call, ast.Call) and _call_name(call) in _BLOCKING_CALLS:
                        offenders.append(f"{path.name}:{call.lineno} {_call_name(call)}()")
    assert not offenders, (
        "Read the index in a worker thread: decorate a plain `def search` with "
        "`@index_search`, or `await asyncio.to_thread(...)`. " + ", ".join(offenders)
    )


def test_every_index_adapter_search_is_a_coroutine_function():
    """``@index_search`` turns a plain method into the async one the
    pipeline awaits; a plain method left undecorated would return a list."""
    for source_id, adapter in REGISTRY.items():
        assert asyncio.iscoroutinefunction(adapter.search), source_id


# --- the fan-out -----------------------------------------------------------


class _Blocking(SourceAdapter):
    """An index search that holds its thread for ``delay`` seconds."""

    id = "blocking_index"
    delay = 0.6

    @property
    def info(self):  # type: ignore[override]
        return SimpleNamespace(
            supports=[SearchKind.ENTITY], name="Blocking index", live_available=True
        )

    @index_search
    def search(self, query, kind):  # type: ignore[override]
        time.sleep(self.delay)
        return [
            SourceHit(
                source_id=self.id,
                hit_id="1",
                kind=SearchKind.ENTITY,
                name="Blocking Ltd",
                summary="",
                identifiers={},
                is_stub=False,
            )
        ]

    async def fetch(self, hit_id):  # pragma: no cover - not used
        return {}


class _Fast(_Blocking):
    id = "fast_live"

    async def search(self, query, kind):  # type: ignore[override]
        await asyncio.sleep(0.01)
        return []


class _Slow(_Blocking):
    id = "slow_live"
    search_timeout_s = 0.2

    async def search(self, query, kind):  # type: ignore[override]
        await asyncio.sleep(5)
        return []


@pytest.fixture
def registry(monkeypatch):
    def install(*adapters):
        monkeypatch.setattr(
            search_router, "REGISTRY", {a.id: a for a in adapters}
        )

    searchstats.reset()
    yield install
    searchstats.reset()


@pytest.mark.asyncio
async def test_a_blocking_index_search_does_not_hold_the_others(registry):
    # Two adapters with one id would collide; give the second its own.
    second = _Blocking()
    second.id = "blocking_index_2"
    registry(_Blocking(), second, _Fast())

    started = time.perf_counter()
    results, errors, _ = await search_router._run_filtered_adapters(
        "Blocking", SearchKind.ENTITY, None
    )
    elapsed = time.perf_counter() - started

    assert not errors
    assert [h.name for h in results["blocking_index"]] == ["Blocking Ltd"]
    # Two 0.6 s reads ran side by side, not end to end.
    assert elapsed < 1.1
    stats = searchstats.stats()
    assert stats["runs"] == 1
    # The fast source answered while the index reads were still running,
    # and the loop was never held for anything like their length.
    assert stats["first_answer"]["max_ms"] < 300
    assert stats["loop_lag"]["max_ms"] < 300
    assert stats["sources"]["fast_live"]["answered"] == 1
    assert stats["sources"]["blocking_index"]["p50_ms"] >= 550
    # Run in a thread, the 0.6 s read never held the loop.
    assert stats["sources"]["blocking_index"]["held_loop_max_ms"] < 100
    assert stats["sources_holding_the_loop"] == []


@pytest.mark.asyncio
async def test_a_search_past_its_budget_is_a_timeout_not_an_empty_answer(registry):
    registry(_Slow(), _Fast())
    started = time.perf_counter()
    response = await search_router._search_impl("Slow", SearchKind.ENTITY)
    assert time.perf_counter() - started < 1.0
    assert response.errors["slow_live"] == "SearchTimeoutError: No answer within 0.2 s"
    stats = searchstats.stats()["sources"]
    assert stats["slow_live"]["timeout"] == 1 and stats["slow_live"]["answered"] == 0
    assert stats["fast_live"]["answered"] == 1


@pytest.mark.asyncio
async def test_the_stream_names_a_timeout(registry):
    registry(_Slow(), _Fast())
    events = [e async for e in search_router._stream_events("Slow", SearchKind.ENTITY)]
    errors = [json.loads(e["data"]) for e in events if e["event"] == "source_error"]
    assert errors == [
        {
            "source_id": "slow_live",
            "error": "SearchTimeoutError: No answer within 0.2 s",
            "error_type": "timeout",
        }
    ]
    assert events[-1]["event"] == "done"
    assert searchstats.stats()["runs"] == 1


class _OnTheLoop(_Blocking):
    """A search that reads synchronously on the loop, between two awaits."""

    id = "on_the_loop"

    async def search(self, query, kind):  # type: ignore[override]
        await asyncio.sleep(0)
        time.sleep(0.2)
        await asyncio.sleep(0)
        return []


@pytest.mark.asyncio
async def test_a_search_that_holds_the_loop_is_named(registry):
    registry(_OnTheLoop(), _Fast())
    await search_router._run_filtered_adapters("x", SearchKind.ENTITY, None)
    stats = searchstats.stats()
    held = stats["sources"]["on_the_loop"]["held_loop_max_ms"]
    assert 190 <= held < 400
    assert stats["sources"]["fast_live"]["held_loop_max_ms"] < 50
    assert [row["source_id"] for row in stats["sources_holding_the_loop"]] == ["on_the_loop"]


@pytest.mark.asyncio
async def test_the_held_loop_timer_passes_values_exceptions_and_cancellation():
    async def answer():
        await asyncio.sleep(0)
        return 42

    async def fails():
        await asyncio.sleep(0)
        raise ValueError("boom")

    async def forever():
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            raise

    assert await searchstats.HeldLoopTimer(answer()) == 42
    with pytest.raises(ValueError):
        await searchstats.HeldLoopTimer(fails())
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(searchstats.HeldLoopTimer(forever()), timeout=0.05)


def test_every_registered_search_budget_is_sane():
    for source_id, adapter in REGISTRY.items():
        assert 0 < adapter.search_timeout_s <= 30, source_id


# --- the Companies House → GLEIF bridge ------------------------------------


def _ch_hit(number: str) -> SourceHit:
    return SourceHit(
        source_id="companies_house",
        hit_id=number,
        kind=SearchKind.ENTITY,
        name=f"Company {number}",
        summary="",
        identifiers={"gb_coh": number},
        is_stub=False,
    )


class _Gleif:
    info = SimpleNamespace(live_available=True)

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    async def search_by_local_id(self, number, ra_code):
        self.calls.append((number, ra_code))
        await asyncio.sleep(0.3)
        if number == "00000004":
            raise RuntimeError("GLEIF down")
        lei = "LEI" + number.rjust(17, "0")
        if number in ("00000002", "00000003"):
            lei = "LEI" + "0" * 17  # one LEI for both: kept once, first wins
        return [
            SourceHit(
                source_id="gleif",
                hit_id=lei,
                kind=SearchKind.ENTITY,
                name=f"GLEIF {number}",
                summary="",
                identifiers={"lei": lei},
                is_stub=False,
            )
        ]


@pytest.mark.asyncio
async def test_the_bridge_asks_gleif_for_every_company_together(monkeypatch):
    gleif = _Gleif()
    monkeypatch.setattr(search_router, "REGISTRY", {"gleif": gleif})
    hits = [_ch_hit(f"0000000{i}") for i in range(1, 6)] + [_ch_hit("SC123456")]

    started = time.perf_counter()
    bridged = await search_router._ch_gleif_bridge(hits)
    # Six lookups of 0.3 s each, together rather than one after another.
    assert time.perf_counter() - started < 0.9

    assert ("SC123456", "RA000587") in gleif.calls
    assert [b.identifiers["gb_coh"] for b in bridged] == [
        "00000001",
        "00000002",
        "00000005",
        "SC123456",
    ]
    assert all(b.source_id == "gleif" for b in bridged)


@pytest.mark.asyncio
async def test_the_bridge_skips_an_lei_already_found(monkeypatch):
    gleif = _Gleif()
    monkeypatch.setattr(search_router, "REGISTRY", {"gleif": gleif})
    existing = SourceHit(
        source_id="gleif",
        hit_id="x",
        kind=SearchKind.ENTITY,
        name="Already",
        summary="",
        identifiers={"lei": "LEI" + "00000001".rjust(17, "0")},
        is_stub=False,
    )
    bridged = await search_router._ch_gleif_bridge(
        [existing, _ch_hit("00000001"), _ch_hit("00000005")]
    )
    assert [b.identifiers["gb_coh"] for b in bridged] == ["00000005"]


# --- one connection per thread (index_conn) --------------------------------


def _make_index(path: Path, rows: int = 2000) -> None:
    import sqlite3

    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE t (name TEXT)")
    conn.executemany("INSERT INTO t VALUES (?)", [(f"ACME {i}",) for i in range(rows)])
    conn.commit()
    conn.close()


def test_concurrent_index_searches_each_read_their_own_connection(tmp_path):
    """One connection shared by threads returned 13 rows for ``LIMIT 10``
    and ``InterfaceError`` in testing; one per thread answers exactly."""
    import sqlite3
    import threading

    from opencheck.sources.index_conn import PerThreadConnections, ephemeral_connections

    path = tmp_path / "index.sqlite"
    _make_index(path)
    shared = PerThreadConnections()
    opened: list[sqlite3.Connection] = []

    def conn() -> sqlite3.Connection:
        if shared.get("conn") is None:
            c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
            opened.append(c)
            shared["conn"] = c
        return shared["conn"]

    counts: list[int] = []
    errors: list[str] = []

    def worker() -> None:
        try:
            for _ in range(30):
                with ephemeral_connections():
                    rows = conn().execute(
                        "SELECT name FROM t WHERE name LIKE ? LIMIT 10", ("%ACME%",)
                    ).fetchall()
                    counts.append(len(rows))
        except Exception as exc:  # noqa: BLE001
            errors.append(repr(exc))

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert set(counts) == {10} and len(counts) == 180
    # Every worker connection was closed when its search ended.
    for c in opened:
        with pytest.raises(sqlite3.ProgrammingError):
            c.execute("SELECT 1")


def test_the_loop_thread_keeps_its_connection_and_pop_retires_the_others():
    from opencheck.sources.index_conn import PerThreadConnections

    shared = PerThreadConnections()
    shared["conn"] = "main"
    seen: dict[str, object] = {}

    def other() -> None:
        seen["before"] = shared.get("conn")
        shared["conn"] = "worker"

    import threading

    t = threading.Thread(target=other)
    t.start()
    t.join()
    assert seen["before"] is None
    assert shared.get("conn") == "main"
    assert shared.pop("conn", None) == "main"
    assert shared.get("conn") is None
