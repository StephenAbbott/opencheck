"""How long each source's name search takes — the ``search`` section of
``/signalstats``.

From the "Find companies with no LEI by name in the web search" ticket
(1 Dec 2026). ``/search`` took 24–31 s on production and nothing said which
source cost the time: the first answer came at ~18 s, then almost every
source answered within the same second, which is the shape of an event loop
held by synchronous work rather than of slow registers. This module counts,
per source, how long its search took and how it ended, and per run how long
the event loop was late to wake (``loop_lag_ms``) — so a search that blocks
the loop shows as lag, and a slow register shows as its own figure.

Aggregate only, in process, reset on deploy (the ``pipelinestats`` rules):
the recorders read a source id (bounded by the registry, capped by
:data:`_MAX_SOURCES`), a duration and an outcome from :data:`OUTCOMES` —
never the query.
"""

from __future__ import annotations

import asyncio
import logging
import math
import threading
import time
from collections import Counter, deque
from typing import Any

log = logging.getLogger(__name__)

#: How a source's search ended.
OUTCOMES = ("answered", "timeout", "error")

#: How many recent samples a percentile is taken over.
_WINDOW = 500
_MAX_SOURCES = 200
#: How many sources ``slowest_sources`` names.
_SLOWEST = 8
#: How often the loop-lag probe wakes during a search run.
LAG_TICK_S = 0.05


def _percentiles_ms(values: deque[float] | list[float]) -> dict[str, Any]:
    data = sorted(values)
    if not data:
        return {"n": 0, "p50_ms": None, "p90_ms": None, "max_ms": None}

    def pick(q: float) -> int:
        # Nearest-rank, as in pipelinestats: every figure is an observation.
        idx = max(0, min(len(data) - 1, math.ceil(q * len(data)) - 1))
        return round(data[idx] * 1000)

    return {
        "n": len(data),
        "p50_ms": pick(0.5),
        "p90_ms": pick(0.9),
        "max_ms": round(data[-1] * 1000),
    }


class _State:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.source_seconds: dict[str, deque[float]] = {}
        self.outcomes: dict[str, Counter[str]] = {}
        self.sources_truncated = False
        self.runs = 0
        self.run_seconds: deque[float] = deque(maxlen=_WINDOW)
        self.first_answer_seconds: deque[float] = deque(maxlen=_WINDOW)
        self.loop_lag_seconds: deque[float] = deque(maxlen=_WINDOW)


_state = _State()


def reset() -> None:
    """Clear everything. Tests only."""
    global _state
    _state = _State()


def record_source(source_id: Any, seconds: float, outcome: str) -> None:
    """One source's search ended after ``seconds`` with ``outcome``."""
    try:
        if not isinstance(source_id, str) or not source_id or outcome not in OUTCOMES:
            return
        with _state.lock:
            window = _state.source_seconds.get(source_id)
            if window is None:
                if len(_state.source_seconds) >= _MAX_SOURCES:
                    _state.sources_truncated = True
                    return
                window = _state.source_seconds[source_id] = deque(maxlen=_WINDOW)
                _state.outcomes[source_id] = Counter()
            window.append(max(0.0, seconds))
            _state.outcomes[source_id][outcome] += 1
    except Exception as exc:  # noqa: BLE001
        log.debug("searchstats.record_source failed, ignoring: %s", exc)


def record_run(seconds: float, first_answer_s: float | None, loop_lag_s: float) -> None:
    """A fan-out ended: its length, when the first source answered, and the
    worst lateness of the event loop while it ran."""
    try:
        with _state.lock:
            _state.runs += 1
            _state.run_seconds.append(max(0.0, seconds))
            if first_answer_s is not None:
                _state.first_answer_seconds.append(max(0.0, first_answer_s))
            _state.loop_lag_seconds.append(max(0.0, loop_lag_s))
    except Exception as exc:  # noqa: BLE001
        log.debug("searchstats.record_run failed, ignoring: %s", exc)


class LoopLagProbe:
    """Measure how late the event loop wakes while a search runs.

    A task sleeps :data:`LAG_TICK_S` at a time and keeps the worst
    overshoot. Synchronous work on the loop (an index read not moved to a
    thread) shows here as lag of about its own length.
    """

    def __init__(self) -> None:
        self.max_lag_s = 0.0
        self._task: asyncio.Task[None] | None = None

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            start = loop.time()
            await asyncio.sleep(LAG_TICK_S)
            self.max_lag_s = max(self.max_lag_s, loop.time() - start - LAG_TICK_S)

    def start(self) -> "LoopLagProbe":
        self._task = asyncio.create_task(self._run())
        return self

    def stop(self) -> float:
        if self._task is not None:
            self._task.cancel()
            self._task = None
        return self.max_lag_s


def stats() -> dict[str, Any]:
    """The ``search`` section of ``/signalstats``."""
    with _state.lock:
        sources = {
            sid: {
                **_percentiles_ms(window),
                **{o: _state.outcomes.get(sid, Counter()).get(o, 0) for o in OUTCOMES},
            }
            for sid, window in _state.source_seconds.items()
        }
        out: dict[str, Any] = {
            "runs": _state.runs,
            "run": _percentiles_ms(_state.run_seconds),
            "first_answer": _percentiles_ms(_state.first_answer_seconds),
            "loop_lag": _percentiles_ms(_state.loop_lag_seconds),
            "sources_truncated": _state.sources_truncated,
        }
    slowest = sorted(
        (item for item in sources.items() if item[1]["p90_ms"] is not None),
        key=lambda item: item[1]["p90_ms"],
        reverse=True,
    )[:_SLOWEST]
    out["slowest_sources"] = [{"source_id": sid, **row} for sid, row in slowest]
    out["sources"] = sources
    return out


def now() -> float:
    """The clock the recorders are measured on."""
    return time.perf_counter()
