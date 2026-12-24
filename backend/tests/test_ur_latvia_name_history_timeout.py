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
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from opencheck import degradation
from opencheck.cache import Cache
from opencheck.config import get_settings
from opencheck.http import build_client
from opencheck.routers.hit_builders import _bh_ur_latvia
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


async def test_after_one_failure_the_file_is_left_alone_for_an_hour(tmp_path, monkeypatch):
    now = 1000.0
    monkeypatch.setattr(lv.time, "monotonic", lambda: now)
    adapter = _adapter(tmp_path)
    assert await adapter._name_history_file(_Client(httpx.ConnectTimeout("x"))) is None

    client = _Client()
    now += lv._NAME_HISTORY_PAUSE_S - 1
    assert await adapter._name_history_file(client) is None
    assert client.timeouts == []

    # The failure is not remembered past the hour.
    now += 2
    assert await adapter._name_history_file(client) is not None
    assert client.timeouts == [lv._NAME_HISTORY_TIMEOUT_S]


# --- the whole fetch (the "30-second limit" ticket, 24 Dec 2026) -----------

REG = "40003372643"
_ENTITY = {"regcode": 40003372643, "name": "SIA FUDEKS", "type": "SIA"}


def _portal(httpx_mock, *, names_file_s: float = 0.0, slow: dict[str, float] | None = None) -> list[str]:
    """data.gov.lv with a names file that fails after ``names_file_s`` and
    tables that take ``slow`` seconds. Returns the names-file requests."""
    asked: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url).startswith(lv._NAME_HISTORY_URL):
            asked.append(str(request.url))
            await asyncio.sleep(names_file_s)
            raise httpx.ConnectError("refused", request=request)
        rid = request.url.params["resource_id"]
        await asyncio.sleep((slow or {}).get(rid, 0.0))
        rows = {
            lv._RES_BUSINESS: [_ENTITY],
            lv._RES_HIST_NAMES: [{"regcode": 40003372643, "date_to": "2004-01-01T00:00:00", "name": "Old"}],
            lv._RES_OFFICERS: [{"id": 1, "name": "A B"}],
        }.get(rid, [])
        return httpx.Response(200, json={"success": True, "result": {"records": rows}})

    httpx_mock.add_callback(handler, is_reusable=True)
    return asked


@pytest.fixture
def live(monkeypatch):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


async def test_the_names_file_is_read_beside_the_other_tables(live, httpx_mock, tmp_path):
    """One after another these waits are 1.2 s."""
    _portal(httpx_mock, names_file_s=0.4, slow={lv._RES_OFFICERS: 0.4, lv._RES_BOWNERS: 0.2})
    started = time.monotonic()
    payload = await _adapter(tmp_path).fetch(REG)
    assert time.monotonic() - started < 0.8
    assert payload["officers"] and "unread" not in payload


async def test_the_older_copy_is_read_beside_the_file_not_after_it(live, httpx_mock, tmp_path):
    """One after the other these two waits are 1.0 s."""
    _portal(httpx_mock, names_file_s=0.5, slow={lv._RES_HIST_NAMES: 0.5})
    started = time.monotonic()
    payload = await _adapter(tmp_path).fetch(REG)
    assert time.monotonic() - started < 0.8
    assert [n["name"] for n in payload["historical_names"]] == ["Old"]


async def test_a_request_slow_to_cancel_does_not_extend_the_wait(tmp_path, monkeypatch):
    monkeypatch.setattr(lv, "_NAME_HISTORY_TIMEOUT_S", 0.2)

    class Stubborn:
        async def get(self, url: str, **_: Any) -> httpx.Response:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                await asyncio.sleep(1.0)
            raise httpx.ConnectTimeout("late")

    adapter = _adapter(tmp_path)
    started = time.monotonic()
    assert await adapter._name_history_file(Stubborn()) is None
    assert time.monotonic() - started < 0.6
    assert adapter._names_file_paused_until > time.monotonic()  # and it is paused


async def test_the_older_names_are_dated_on_the_hit_and_not_cached(live, httpx_mock, tmp_path):
    asked = _portal(httpx_mock)
    adapter = _adapter(tmp_path)
    payload = await adapter.fetch(REG)
    assert [n["name"] for n in payload["historical_names"]] == ["Old"]
    assert payload["former_names_as_of"] == lv._CKAN_NAMES_AS_OF
    hit = _bh_ur_latvia(payload, REG, SimpleNamespace(legal_name=""))
    assert hit.raw["former_names_as_of"] == lv._CKAN_NAMES_AS_OF
    assert not adapter._cache.has(f"ur_latvia/entity-v2/{REG}")

    await adapter.fetch(REG)
    assert len(asked) == 1  # the second check did not wait for the file


async def test_history_says_the_later_renames_were_not_read(live, httpx_mock, tmp_path):
    _portal(httpx_mock)
    data = await _adapter(tmp_path).fetch_timeline_data(REG)
    assert data and data["unavailable"] == ["historical_names"]


async def test_a_table_past_the_deadline_is_unread_and_the_card_is_kept(live, httpx_mock, tmp_path, monkeypatch):
    monkeypatch.setattr(lv, "_FETCH_DEADLINE_S", 0.5)
    _portal(httpx_mock, slow={lv._RES_MEMBERS: 30.0})
    with degradation.recording() as recorded:
        payload = await _adapter(tmp_path).fetch(REG)
    assert payload["is_stub"] is False and payload["entity"] == _ENTITY
    assert payload["unread"] == ["members"]
    assert [(d.check, d.reason) for d in recorded] == [("source_read", "timeout")]


def test_the_deadline_is_inside_the_lookup_limit():
    assert lv._NAME_HISTORY_TIMEOUT_S < lv._FETCH_DEADLINE_S < lv.UrLatviaAdapter.lookup_timeout_s
