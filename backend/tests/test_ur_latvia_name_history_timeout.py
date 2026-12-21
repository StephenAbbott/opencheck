"""UR Latvia: the optional name-history file never eats the lookup's budget.

On 21 Dec 2026 ``dati.ur.gov.lv`` stopped answering while the CKAN datastore
still did. The adapter waited 60 s for ``register_name_history.csv`` before
falling back to CKAN, which equalled the source-health probe's whole budget,
so the sweep failed ``ur_latvia`` and production lookups degraded with
``timeout`` instead of loading the card without the former names.
"""

from __future__ import annotations

from typing import Any

import httpx

from opencheck.cache import Cache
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
