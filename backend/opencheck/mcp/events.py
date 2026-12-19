"""MCP events for the watchlist (``io.modelcontextprotocol/events``, SEP-3415).

The "Inspect using MCP events in Claude Code via OpenCheck MCP" ticket
(19 Dec 2026). A client that holds a watchlist token can subscribe to
``watchlist.changed`` and be told when the watcher writes a new entry to that
list. Claude Code (2.1.345+, ``CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1``) reads
events by poll or push and wakes when one arrives.

How it works here:

- **Poll only.** ``events/list`` and ``events/poll`` are plain request
  methods, so they fit the stateless streamable-HTTP transport and the one
  Render instance: no connection is held per subscriber. Push
  (``events/stream``) would need a streaming handler the SDK's Extension API
  does not offer, and webhook needs authenticated principals OpenCheck does
  not have. Claude Code reads poll; ChatGPT reads only webhook and so cannot
  subscribe.
- **An event is a watchlist entry, nothing more.** The watcher already writes
  an entry when a GLEIF, OpenSanctions, register or PSC delta re-runs a
  watched company (and for a re-check by hand, a catch-up, or the list's own
  expiry notice). The poll reads those rows; it never runs a lookup and never
  changes what the watcher does.
- **The cursor is the entry id.** ``entries.id`` is AUTOINCREMENT and indexed
  by ``(token_hash, id)``, so a cursor survives restarts and deploys and a
  subscriber that comes back replays what it missed. Entries are only ever
  deleted with their list, so nothing is skipped: a deleted list answers
  NotFound and the subscription ends.
- **The words are the Atom feed's.** ``title`` and ``summary`` are
  ``routers.watch``'s ``_entry_title`` / ``_entry_content``, so an agent reads
  exactly what a feed reader does — counts for register and PSC changes,
  organisations only for OpenSanctions — and never the raw ``changes`` JSON.
- **The token is the scope.** It is the subscription's one required argument,
  a capability like the Atom feed URL that carries it. It is never declared
  ``x-mcp-header``: headers end up in proxy logs. A poll ``touch``es the
  list, as opening the feed does, so a list an agent follows is not reaped as
  unopened.
- **Polls are cheap and on the poll tier** (``guard._POLL_METHODS``); the
  answer asks for the next poll in five minutes, since entries arrive at most
  a few times a day.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

from mcp.server.context import ServerRequestContext
from mcp.server.extension import Extension, MethodBinding
from mcp.shared.exceptions import MCPError
from mcp_types import INVALID_PARAMS
from mcp_types._types import RequestParams
from pydantic import ConfigDict, Field

from .. import watchlist as wl
from .. import watchlist_materiality as materiality
from ..sqlite_schema import SchemaTooNewError

EXTENSION_ID = "io.modelcontextprotocol/events"
PROTOCOL_VERSIONS = frozenset({"2026-07-28"})

EVENT_NAME = "watchlist.changed"
#: The server's hint for the next poll. Entries arrive a few times a day.
NEXT_POLL_MS = 5 * 60 * 1000
#: The most events one poll returns; ``hasMore`` says when there are more.
MAX_EVENTS = 50

# SEP-3415 error codes (provisional in the SEP).
NOT_FOUND = -32023
UNSUPPORTED = -32026

EVENT_TYPE: dict[str, Any] = {
    "name": EVENT_NAME,
    "description": (
        "A new entry on an OpenCheck watchlist: a watched company was re-run because GLEIF, "
        "OpenSanctions, a national register or Companies House published a change naming it "
        "(or it was re-checked by hand, or the list is about to expire unopened). The summary "
        "says what changed, in the watchlist feed's words. Check the company again with "
        "opencheck_lookup before acting on it."
    ),
    "delivery": ["poll"],
    "inputSchema": {
        "type": "object",
        "properties": {
            "token": {
                "type": "string",
                "description": "The watchlist's token, from opencheck.world/watchlist.",
            },
            "min_materiality": {
                "type": "string",
                "enum": list(materiality.TIERS),
                "description": (
                    "Only entries graded at least this: note < recheck < escalate. "
                    "Leave it out for every entry, as the feed shows them."
                ),
            },
        },
        "required": ["token"],
        "additionalProperties": False,
    },
    "payloadSchema": {
        "type": "object",
        "properties": {
            "entry_id": {"type": "integer"},
            "lei": {"type": ["string", "null"]},
            "legal_name": {"type": ["string", "null"]},
            "tier": {"type": "string", "description": "What triggered the re-run."},
            "materiality": {"type": ["string", "null"], "enum": [*materiality.TIERS, None]},
            "title": {"type": "string"},
            "summary": {"type": "string"},
            "created_at": {"type": "string"},
            "url": {"type": "string"},
        },
        "required": ["entry_id", "tier", "title", "summary", "created_at", "url"],
    },
}


class ListParams(RequestParams):
    model_config = ConfigDict(extra="allow")
    cursor: str | None = None


class PollParams(RequestParams):
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    cursor: str | None = None
    max_age_ms: int | None = Field(default=None, alias="maxAgeMs")
    max_events: int | None = Field(default=None, alias="maxEvents")


def _store() -> wl.WatchlistStore:
    try:
        store = wl.get_store()
    except SchemaTooNewError as exc:
        raise MCPError(code=UNSUPPORTED, message="The watchlist file was written by a newer OpenCheck.") from exc
    if store is None:
        raise MCPError(code=UNSUPPORTED, message="The watchlist is not enabled on this instance.")
    return store


def _rank(tier: str | None) -> int:
    return materiality.TIERS.index(tier) if tier in materiality.TIERS else 0


def _occurrence(entry: dict[str, Any]) -> dict[str, Any]:
    from ..routers import watch as watch_router

    if entry.get("lei"):
        url = f"{watch_router._frontend_origin()}/?lei={entry['lei']}"
    else:
        url = f"{watch_router._frontend_origin()}/watchlist"
    return {
        "eventId": f"opencheck-watch-entry-{entry['id']}",
        "name": EVENT_NAME,
        "timestamp": entry["created_at"],
        "data": {
            "entry_id": entry["id"],
            "lei": entry.get("lei") or None,
            "legal_name": entry.get("legal_name"),
            "tier": entry["tier"],
            "materiality": entry.get("materiality"),
            "title": watch_router._entry_title(entry),
            "summary": watch_router._entry_content(entry),
            "created_at": entry["created_at"],
            "url": url,
        },
    }


def _parse_time(iso: str) -> datetime | None:
    try:
        when = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    except ValueError:
        return None
    return when if when.tzinfo else when.replace(tzinfo=UTC)


def poll(params: PollParams) -> dict[str, Any]:
    """Answer one ``events/poll`` (blocking: SQLite)."""
    if params.name != EVENT_NAME:
        raise MCPError(code=NOT_FOUND, message=f"No event type {params.name!r}; this server offers {EVENT_NAME}.")
    args = params.arguments or {}
    extra = set(args) - {"token", "min_materiality"}
    token = args.get("token")
    floor = args.get("min_materiality")
    if extra or not isinstance(token, str) or not token.strip() or (
        floor is not None and floor not in materiality.TIERS
    ):
        raise MCPError(code=INVALID_PARAMS, message="arguments must be {token, min_materiality?}; see inputSchema.")
    store = _store()
    th = wl.token_hash(token)
    if not store.list_exists(th):
        raise MCPError(code=NOT_FOUND, message="No watchlist with that token.")
    store.touch(th)
    head = store.last_entry_id(th)
    if params.cursor is None:  # start from now
        return _answer([], head, more=False)
    try:
        after = int(params.cursor)
    except ValueError as exc:
        raise MCPError(code=INVALID_PARAMS, message="Unreadable cursor.") from exc
    limit = max(1, min(params.max_events or MAX_EVENTS, MAX_EVENTS))
    since = (
        datetime.now(UTC) - timedelta(milliseconds=params.max_age_ms) if params.max_age_ms else None
    )
    rows = store.entries_after(th, after, limit=limit + 1)
    more = len(rows) > limit
    rows = rows[:limit]
    events = []
    for entry in rows:
        if floor is not None and _rank(entry.get("materiality")) < _rank(floor):
            continue
        if since is not None:
            when = _parse_time(entry["created_at"])
            if when is not None and when < since:
                continue
        events.append(_occurrence(entry))
    cursor = rows[-1]["id"] if more else max(head, after)
    return _answer(events, cursor, more=more)


def _answer(events: list[dict[str, Any]], cursor: int, *, more: bool) -> dict[str, Any]:
    return {
        "events": events,
        "cursor": str(cursor),
        "truncated": False,
        "hasMore": more,
        "nextPollMs": 0 if more else NEXT_POLL_MS,
    }


class Events(Extension):
    """Serve ``watchlist.changed`` by poll."""

    identifier = EXTENSION_ID

    def methods(self) -> list[MethodBinding]:
        return [
            MethodBinding("events/list", ListParams, self._list, protocol_versions=PROTOCOL_VERSIONS),
            MethodBinding("events/poll", PollParams, self._poll, protocol_versions=PROTOCOL_VERSIONS),
        ]

    async def _list(self, ctx: ServerRequestContext[Any, Any], params: ListParams) -> dict[str, Any]:
        return {"events": [EVENT_TYPE], "nextCursor": None}

    async def _poll(self, ctx: ServerRequestContext[Any, Any], params: PollParams) -> dict[str, Any]:
        return await asyncio.to_thread(poll, params)
