"""UR Latvia: the optional name-history file never eats the lookup's budget.

On 21 Dec 2026 ``dati.ur.gov.lv`` stopped answering while the CKAN datastore
still did. The adapter waited 60 s for ``register_name_history.csv`` before
falling back to CKAN, which equalled the source-health probe's whole budget,
so the sweep failed ``ur_latvia`` and production lookups degraded with
``timeout`` instead of loading the card without the former names.

A 15 s httpx ``timeout`` did not fix it: it applies per connection attempt and
the shared client makes three, so the wait was about 47 s and the 30 s lookup
budget still ran out. The limit is on the whole read, and the test below
measures it through the real client rather than checking an argument.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import httpx

from opencheck.cache import Cache
from opencheck.http import build_client
from opencheck.sources import ur_latvia as lv


class _Client:
    def __init__(self, exc: Exception | None = None) -> None:
        self.exc = exc
        self.timeouts: list[Any] = []

    async def get(self, url: str, timeout: Any = None, **_: Any) -> httpx.Response:
        self.timeouts.append(timeout)
        if self.exc is not None:
            raise self.exc
        return httpx.Response(200, text="regcode;date_to;name\n40003032949;2001-01-01;Old\n")


def _adapter(tmp_path) -> lv.UrLatviaAdapter:
    adapter = lv.UrLatviaAdapter()
    adapter._cache = Cache(root=tmp_path)
    return adapter


def test_wait_is_short_next_to_the_probe_budget():
    assert lv._NAME_HISTORY_TIMEOUT_S <= 20.0


def test_wait_leaves_most_of_the_lookup_budget_for_the_tables():
    assert lv._NAME_HISTORY_TIMEOUT_S <= lv.UrLatviaAdapter.lookup_timeout_s / 2


async def test_connection_retries_do_not_multiply_the_wait(tmp_path, monkeypatch):
    """A host that accepts the connection and never completes TLS, which is
    how dati.ur.gov.lv failed. Unbounded, three attempts take over 3 s here."""

    async def silent(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await reader.read()  # until the client gives up
        finally:
            writer.close()

    server = await asyncio.start_server(silent, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setattr(lv, "_NAME_HISTORY_URL", f"https://127.0.0.1:{port}/names.csv")
    monkeypatch.setattr(lv, "_NAME_HISTORY_TIMEOUT_S", 1.0)
    try:
        async with build_client() as client:
            started = time.monotonic()
            assert await _adapter(tmp_path)._name_history_file(client) is None
            assert time.monotonic() - started < 2.0
    finally:
        server.close()


async def test_the_file_is_asked_for_with_the_short_timeout(tmp_path):
    client = _Client()
    rows = await _adapter(tmp_path)._name_history_file(client)
    assert client.timeouts == [lv._NAME_HISTORY_TIMEOUT_S]
    assert rows and rows[0]["name"] == "Old"


async def test_a_timeout_falls_back_and_is_not_cached(tmp_path):
    adapter = _adapter(tmp_path)
    assert await adapter._name_history_file(_Client(httpx.ConnectTimeout("x"))) is None
    # The next read asks again rather than serving a remembered failure.
    client = _Client()
    assert await adapter._name_history_file(client) is not None
    assert client.timeouts == [lv._NAME_HISTORY_TIMEOUT_S]
