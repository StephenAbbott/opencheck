"""One SQLite connection per thread for a source's local index.

The index adapters kept one module-level connection (``_SHARED["conn"]``,
opened with ``check_same_thread=False``) and used it from the event loop.
Once name searches moved to worker threads (``base.index_search``, the
search-speed ticket, 1 Dec 2026), two threads could use that one connection
at once — and Python's ``sqlite3`` does not make that safe: three concurrent
``LIMIT 10`` queries on one connection returned 13 rows and an
``InterfaceError('bad parameter or other API misuse')`` in testing.

:class:`PerThreadConnections` is a drop-in for the ``_SHARED`` dict: the same
``get`` / ``[]`` / ``pop`` calls, answered per thread.

* The thread that runs the event loop keeps its connection, as before.
* A worker thread inside :func:`ephemeral_connections` (every
  ``@index_search`` call) opens its own and closes it when the search ends,
  so a pool of worker threads never holds one page cache per thread per
  index. Opening costs a schema check — about a millisecond.
* Another worker thread (``asyncio.to_thread`` in a fetch) keeps its own for
  the thread's life.
* ``pop`` (``reset_connection``, after a new index is downloaded) returns
  the calling thread's connection, as the dict did, and makes every other
  thread's stale: each opens the new file on its next read. A query running
  on an old connection finishes on it (the ``close=False`` rule).
"""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterator, MutableMapping
from contextlib import contextmanager
from typing import Any

_scope = threading.local()


@contextmanager
def ephemeral_connections() -> Iterator[None]:
    """Close, on exit, every index connection this thread opened inside."""
    opened: list[tuple[PerThreadConnections, str, Any]] = []
    outer = getattr(_scope, "opened", None)
    _scope.opened = opened
    try:
        yield
    finally:
        _scope.opened = outer
        for holder, key, conn in opened:
            holder._forget(key, conn)
            if isinstance(conn, sqlite3.Connection):
                try:
                    conn.close()
                except sqlite3.Error:  # pragma: no cover - best effort
                    pass


class PerThreadConnections(MutableMapping[str, Any]):
    """A ``dict`` of connections whose values are per thread."""

    def __init__(self) -> None:
        self._local = threading.local()
        self._generation = 0

    def _values(self) -> dict[str, Any]:
        local = self._local
        if getattr(local, "generation", None) != self._generation:
            local.values = {}
            local.generation = self._generation
        values: dict[str, Any] = local.values
        return values

    def _forget(self, key: str, value: Any) -> None:
        values = self._values()
        if values.get(key) is value:
            del values[key]

    def __getitem__(self, key: str) -> Any:
        return self._values()[key]

    def __setitem__(self, key: str, value: Any) -> None:
        values = self._values()
        values[key] = value
        opened = getattr(_scope, "opened", None)
        if opened is not None and value is not None:
            opened.append((self, key, value))

    def __delitem__(self, key: str) -> None:
        del self._values()[key]

    def pop(self, key: str, default: Any = None) -> Any:  # type: ignore[override]
        """This thread's value; every other thread's becomes stale."""
        value = self._values().pop(key, default)
        self._generation += 1
        return value

    def __iter__(self) -> Iterator[str]:
        return iter(self._values())

    def __len__(self) -> int:
        return len(self._values())
