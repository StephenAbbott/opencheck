"""MCP events for the watchlist (``mcp/events.py``, SEP-3415).

Over HTTP, behind the rate guard, as ``app.py`` assembles it: the extension
is advertised, ``events/list`` describes ``watchlist.changed``, and
``events/poll`` starts from now, replays from a cursor, stays inside its
token, filters by materiality, pages, and refuses what it should.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.testclient import TestClient

from opencheck import lookup_budget
from opencheck import watchlist as wl
from opencheck.config import get_settings
from opencheck.mcp import events
from opencheck.mcp.events import EVENT_NAME, EXTENSION_ID, NEXT_POLL_MS

EASY = "213800LBQA1Y9L22JB70"
OTHER = "529900T8BM49AURSDO55"
IP = "198.51.100.61"


def _meta() -> dict[str, Any]:
    return {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {"extensions": {EXTENSION_ID: {}}},
        "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
    }


@pytest.fixture
def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("OPENCHECK_WATCHLIST_DB_FILE", str(tmp_path / "watchlist.sqlite"))
    get_settings.cache_clear()
    wl.reset_for_tests()
    s = wl.get_store()
    assert s is not None
    yield s
    wl.reset_for_tests()
    get_settings.cache_clear()


@pytest.fixture
def client(store, monkeypatch):
    from opencheck.mcp import asgi_app, server
    from opencheck.mcp.guard import guard_routes

    monkeypatch.setattr(server.mcp._lowlevel_server, "_session_manager", None)
    mcp_app = asgi_app()
    manager = server.mcp.session_manager

    @asynccontextmanager
    async def _lifespan(_app):
        async with manager.run():
            yield

    app = Starlette(
        routes=guard_routes(list(mcp_app.routes)),
        middleware=[Middleware(lookup_budget.ClientScopeMiddleware)],
        lifespan=_lifespan,
    )
    with TestClient(app) as c:
        yield c


def _post(client: TestClient, method: str, params: dict[str, Any], name: str | None = None) -> dict[str, Any]:
    headers = {
        "accept": "application/json, text/event-stream",
        "content-type": "application/json",
        "mcp-protocol-version": "2026-07-28",
        "mcp-method": method,
        "x-forwarded-for": IP,
    }
    if name:
        headers["mcp-name"] = name
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": {"_meta": _meta(), **params}}
    return client.post("/mcp", headers=headers, json=body).json()


def _poll(client: TestClient, args: dict[str, Any], cursor: str | None, **extra: Any) -> dict[str, Any]:
    return _post(
        client, "events/poll", {"name": EVENT_NAME, "arguments": args, "cursor": cursor, **extra}, EVENT_NAME
    )


def _entry(store: wl.WatchlistStore, th: str, lei: str = EASY, change: dict[str, Any] | None = None) -> int:
    changes = [change] if change else []
    return store.add_entry(
        th, lei, tier=wl.TIER_MANUAL, trigger={"tier": "manual"}, changes=changes,
        checked=[], degraded=[], legal_name="EASY POWER" if lei == EASY else "OTHER CO",
    )


def test_the_extension_is_advertised(client) -> None:
    found = _post(client, "server/discover", {})["result"]
    assert EXTENSION_ID in found["capabilities"]["extensions"]


def test_events_list_describes_watchlist_changed(client) -> None:
    out = _post(client, "events/list", {})["result"]
    [etype] = out["events"]
    assert etype["name"] == EVENT_NAME
    assert etype["delivery"] == ["poll"]
    assert etype["inputSchema"]["required"] == ["token"]
    # The token is a capability: never declared as a header, which proxies log.
    assert "x-mcp-header" not in etype["inputSchema"]["properties"]["token"]


def test_a_null_cursor_starts_from_now_and_a_cursor_replays(client, store) -> None:
    token = store.create_list()
    th = wl.token_hash(token)
    _entry(store, th)  # before the subscription: not delivered
    start = _poll(client, {"token": token}, None)["result"]
    assert start["events"] == [] and start["nextPollMs"] == NEXT_POLL_MS
    assert start["hasMore"] is False and start["truncated"] is False

    eid = _entry(store, th, change={"kind": "signal_new", "code": "SANCTIONED"})
    got = _poll(client, {"token": token}, start["cursor"])["result"]
    [ev] = got["events"]
    assert ev["name"] == EVENT_NAME and ev["eventId"] == f"opencheck-watch-entry-{eid}"
    data = ev["data"]
    assert data["entry_id"] == eid and data["lei"] == EASY and data["legal_name"] == "EASY POWER"
    assert data["title"].startswith(("EASY POWER", "Escalate", "Recheck"))
    assert data["summary"] and data["url"].endswith(f"/?lei={EASY}")
    assert got["cursor"] == str(eid)

    # The same cursor again replays the same event (at least once).
    again = _poll(client, {"token": token}, start["cursor"])["result"]
    assert [e["eventId"] for e in again["events"]] == [ev["eventId"]]
    # The new cursor has nothing after it.
    assert _poll(client, {"token": token}, got["cursor"])["result"]["events"] == []


def test_a_poll_sees_only_its_own_list(client, store) -> None:
    mine, theirs = store.create_list(), store.create_list()
    cursor = _poll(client, {"token": mine}, None)["result"]["cursor"]
    _entry(store, wl.token_hash(theirs), lei=OTHER)
    assert _poll(client, {"token": mine}, cursor)["result"]["events"] == []


def test_min_materiality_filters_and_the_cursor_still_moves(client, store) -> None:
    token = store.create_list()
    th = wl.token_hash(token)
    quiet = _entry(store, th)  # no difference: graded note
    assert store.entry(th, quiet)["materiality"] == "note"
    got = _poll(client, {"token": token, "min_materiality": "recheck"}, "0")["result"]
    assert got["events"] == [] and got["cursor"] == str(quiet)


def test_a_long_backlog_pages(client, store, monkeypatch) -> None:
    monkeypatch.setattr(events, "MAX_EVENTS", 2)
    token = store.create_list()
    th = wl.token_hash(token)
    ids = [_entry(store, th) for _ in range(3)]
    first = _poll(client, {"token": token}, "0")["result"]
    assert [e["data"]["entry_id"] for e in first["events"]] == ids[:2]
    assert first["hasMore"] is True and first["nextPollMs"] == 0
    rest = _poll(client, {"token": token}, first["cursor"])["result"]
    assert [e["data"]["entry_id"] for e in rest["events"]] == ids[2:]
    assert rest["hasMore"] is False


def test_a_poll_keeps_the_list_alive(client, store) -> None:
    token = store.create_list()
    th = wl.token_hash(token)
    with store._conn() as conn:
        conn.execute("UPDATE lists SET last_seen_at = '2026-01-01T00:00:00Z' WHERE token_hash = ?", (th,))
    _poll(client, {"token": token}, None)
    with store._conn() as conn:
        seen = conn.execute("SELECT last_seen_at FROM lists WHERE token_hash = ?", (th,)).fetchone()[0]
    assert seen > "2026-12"


@pytest.mark.parametrize(
    ("name", "args", "cursor", "code"),
    [
        ("watchlist.changed", {"token": "no-such-token"}, None, events.NOT_FOUND),
        ("build.finished", {"token": "x"}, None, events.NOT_FOUND),
        ("watchlist.changed", {}, None, -32602),
        ("watchlist.changed", {"token": "x", "lei": EASY}, None, -32602),
        ("watchlist.changed", {"token": "x", "min_materiality": "loud"}, None, -32602),
    ],
)
def test_refusals(client, name, args, cursor, code) -> None:
    out = _post(client, "events/poll", {"name": name, "arguments": args, "cursor": cursor}, name)
    assert out["error"]["code"] == code


def test_an_unreadable_cursor_is_invalid_params(client, store) -> None:
    token = store.create_list()
    assert _poll(client, {"token": token}, "not-a-number")["error"]["code"] == -32602


def test_no_watchlist_on_the_instance_is_unsupported(client, monkeypatch) -> None:
    monkeypatch.setattr(wl, "get_store", lambda: None)
    assert _poll(client, {"token": "x"}, None)["error"]["code"] == events.UNSUPPORTED


def test_event_polls_spend_the_poll_tier(client, store, monkeypatch) -> None:
    """A default tier of one request a minute still lets events be polled."""
    monkeypatch.setenv("OPENCHECK_RATE_LIMIT_ENABLED", "1")
    monkeypatch.setenv("OPENCHECK_RATE_LIMIT_DEFAULT", "1/minute")
    get_settings.cache_clear()
    lookup_budget.reset_for_tests()
    try:
        token = store.create_list()
        for _ in range(3):
            assert "result" in _poll(client, {"token": token}, None)
        # … while ordinary requests are held to the default tier.
        _post(client, "server/discover", {})
        headers = {
            "accept": "application/json, text/event-stream",
            "content-type": "application/json",
            "mcp-protocol-version": "2026-07-28",
            "mcp-method": "server/discover",
            "x-forwarded-for": IP,
        }
        body = {"jsonrpc": "2.0", "id": 2, "method": "server/discover", "params": {"_meta": _meta()}}
        assert client.post("/mcp", headers=headers, json=body).status_code == 429
    finally:
        get_settings.cache_clear()
        lookup_budget.reset_for_tests()
