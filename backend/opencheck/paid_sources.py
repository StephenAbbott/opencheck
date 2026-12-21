"""Sources a provider pays for: fetched on request, counted, and ordered.

Step 6 of the "OpenCheck Out" ticket. A data provider that runs its own
instance (``docs/run-your-own.md``) and adds a source for its own API
(``docs/source-plugins.md``) usually pays, or charges, per call. Three things
the open sources never needed follow from that, and this module holds all
three:

**On-demand dispatch.** An adapter that sets ``on_demand = True``, or whose id
``OPENCHECK_ON_DEMAND`` names, is not asked during a lookup. The run names it
in an ``on_demand_sources`` event instead, the page shows a card with a Fetch
button, and the button calls ``/lookup-source`` for that one source. Every
check of every company would otherwise spend a paid call, whether anyone
looked at the answer or not.

**A call budget.** An adapter that declares ``call_budget = "500/day"`` (or
``"10000/month"``), or that ``OPENCHECK_CALL_BUDGETS`` gives one, may make
that many calls in the period. The adapter calls :func:`charge` just before
each call it makes to the paid API: a cache hit costs nothing and is never
charged. Past the limit :func:`charge` raises :class:`CallBudgetSpent`; the
lookup shows the source as not answering, with the date the budget starts
again, and records a ``budget_spent`` degradation, so no screen reads as
complete. Calls are counted whether a source has a budget or not, so
``GET /instance`` shows what each paid source has used. The counts live in
``call_budgets.sqlite`` under the data root and survive a restart.

**Order and poll.** Some APIs do not answer at once: a UBO report is ordered,
then collected minutes or hours later. The adapter keeps the order here
(:func:`place_order`, :func:`open_order`, :func:`close_order`) and, while the
answer is not ready, raises :class:`OrderPending` with the seconds to wait.
The lookup shows "Ordered" on the source's card instead of an error, the
page asks ``/lookup-source`` again when the wait is over, and the adapter
polls the same order rather than placing a second one. Orders live in
``orders.sqlite`` under the data root, so an order placed before a restart
is still collected after it.

None of this changes anything on opencheck.world, where no source sets
``on_demand`` or ``call_budget``.
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .cache import data_root
from .ui_dates import ui_day

# --- Errors -------------------------------------------------------------


class PaidSourceSettingError(ValueError):
    """``OPENCHECK_ON_DEMAND`` or ``OPENCHECK_CALL_BUDGETS`` names something
    wrong. Raised at start-up, so a typo never quietly runs a paid source on
    every lookup or without its cap."""


class CallBudgetSpent(Exception):
    """The source's call budget for this period is used up.

    ``str()`` is the sentence the source's card shows after "Did not answer —".
    It names a number and a date, never the company being looked up.
    """

    def __init__(self, source_id: str, budget: "Budget", used: int, resets_at: datetime):
        self.source_id = source_id
        self.budget = budget
        self.used = used
        self.resets_at = resets_at
        super().__init__(
            f"this instance's allowance of {budget.limit:,} calls a {budget.period} "
            f"to this source is used up; it starts again on {_long_date(resets_at)} (UTC)"
        )


class OrderPending(Exception):
    """The source has taken an order and its answer is not ready yet.

    ``retry_after_s`` is how long to wait before asking again; ``str()`` is the
    sentence the source's card shows.
    """

    def __init__(self, retry_after_s: float = 60.0, detail: str = ""):
        self.retry_after_s = max(5, int(retry_after_s))
        super().__init__(
            detail
            or "the report has been ordered and is not ready yet; "
            "OpenCheck will ask again shortly"
        )


#: The ``error_type`` and degradation reason each exception becomes.
ERROR_TYPE_BUDGET_SPENT = "budget_spent"
ERROR_TYPE_PENDING = "pending"


def _long_date(when: datetime) -> str:
    return ui_day(when)


def _ids(text: str | None) -> list[str]:
    return [part.strip() for part in (text or "").split(",") if part.strip()]


# --- On-demand dispatch -------------------------------------------------


def select_on_demand(sources: Mapping[str, Any], setting: str | None = "") -> frozenset[str]:
    """The sources among ``sources`` that run only when asked.

    Every adapter that sets ``on_demand = True``, plus the ids
    ``OPENCHECK_ON_DEMAND`` names. A named id this instance does not run
    raises."""
    named = _ids(setting)
    wrong = sorted(n for n in named if n not in sources)
    if wrong:
        raise PaidSourceSettingError(
            "OPENCHECK_ON_DEMAND names "
            + ", ".join(repr(n) for n in wrong)
            + ", which this instance does not run. GET /sources lists the ids."
        )
    own = {sid for sid, adapter in sources.items() if getattr(adapter, "on_demand", False)}
    return frozenset(own | set(named))


def on_demand_sources() -> frozenset[str]:
    """The sources this instance fetches only when a reader asks."""
    from .config import get_settings
    from .sources import REGISTRY

    return select_on_demand(REGISTRY, getattr(get_settings(), "on_demand", ""))


def is_on_demand(source_id: str) -> bool:
    return source_id in on_demand_sources()


# --- Call budgets -------------------------------------------------------

PERIODS = ("day", "month")


@dataclass(frozen=True)
class Budget:
    """At most ``limit`` calls each ``period`` (a UTC day or calendar month)."""

    limit: int
    period: str

    def __str__(self) -> str:
        return f"{self.limit}/{self.period}"


def parse_budget(text: str) -> Budget:
    """``"500/day"`` or ``"10000/month"``."""
    count, sep, period = text.strip().partition("/")
    period = period.strip().lower()
    try:
        limit = int(count.strip().replace("_", ""))
    except ValueError:
        limit = -1
    if not sep or period not in PERIODS or limit < 0:
        raise PaidSourceSettingError(
            f"{text!r} is not a call budget. Write a number of calls and a "
            "period, as 500/day or 10000/month."
        )
    return Budget(limit=limit, period=period)


def select_budgets(sources: Mapping[str, Any], setting: str | None = "") -> dict[str, Budget]:
    """Each source's budget: its adapter's ``call_budget``, overridden by
    ``OPENCHECK_CALL_BUDGETS`` (``id=500/day,other=10000/month``; ``id=none``
    lifts an adapter's own cap). A named id this instance does not run, or a
    budget that does not parse, raises."""
    budgets: dict[str, Budget] = {}
    for sid, adapter in sources.items():
        own = getattr(adapter, "call_budget", None)
        if own:
            try:
                budgets[sid] = parse_budget(own)
            except PaidSourceSettingError as exc:
                raise PaidSourceSettingError(f"{sid}.call_budget: {exc}") from None
    for part in _ids(setting):
        sid, sep, value = part.partition("=")
        sid, value = sid.strip(), value.strip()
        if not sep:
            raise PaidSourceSettingError(
                f"OPENCHECK_CALL_BUDGETS entry {part!r} needs an id and a budget, "
                "as acme=500/day."
            )
        if sid not in sources:
            raise PaidSourceSettingError(
                f"OPENCHECK_CALL_BUDGETS names {sid!r}, which this instance does "
                "not run. GET /sources lists the ids."
            )
        if value.lower() == "none":
            budgets.pop(sid, None)
        else:
            budgets[sid] = parse_budget(value)
    return budgets


def budgets() -> dict[str, Budget]:
    from .config import get_settings
    from .sources import REGISTRY

    return select_budgets(REGISTRY, getattr(get_settings(), "call_budgets", ""))


def period_key(period: str, now: datetime) -> str:
    return now.strftime("%Y-%m-%d") if period == "day" else now.strftime("%Y-%m")


def period_resets_at(period: str, now: datetime) -> datetime:
    start = now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "day":
        return start + timedelta(days=1)
    start = start.replace(day=1)
    return (start + timedelta(days=32)).replace(day=1)


def _now(now: datetime | None) -> datetime:
    return (now or datetime.now(timezone.utc)).astimezone(timezone.utc)


@contextmanager
def _db(filename: str, schema: str) -> Iterator[sqlite3.Connection]:
    path: Path = data_root() / filename
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10, isolation_level=None)
    try:
        conn.execute(schema)
        yield conn
    finally:
        conn.close()


_CALLS_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS calls ("
    "source_id TEXT NOT NULL, period_key TEXT NOT NULL, used INTEGER NOT NULL, "
    "PRIMARY KEY (source_id, period_key))"
)


def _used(conn: sqlite3.Connection, source_id: str, key: str) -> int:
    row = conn.execute(
        "SELECT used FROM calls WHERE source_id = ? AND period_key = ?", (source_id, key)
    ).fetchone()
    return int(row[0]) if row else 0


def charge(source_id: str, calls: int = 1, *, now: datetime | None = None) -> None:
    """Count ``calls`` calls to ``source_id``'s paid API, made now.

    Call it just before the request, after the cache has missed. Raises
    :class:`CallBudgetSpent`, and counts nothing, when the calls would take
    the source past its budget. A source with no budget is counted and never
    refused."""
    moment = _now(now)
    budget = budgets().get(source_id)
    period = budget.period if budget else "month"
    key = period_key(period, moment)
    with _db("call_budgets.sqlite", _CALLS_SCHEMA) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            used = _used(conn, source_id, key)
            if budget is not None and used + calls > budget.limit:
                conn.execute("ROLLBACK")
                raise CallBudgetSpent(source_id, budget, used, period_resets_at(period, moment))
            conn.execute(
                "INSERT INTO calls (source_id, period_key, used) VALUES (?, ?, ?) "
                "ON CONFLICT (source_id, period_key) DO UPDATE SET used = used + excluded.used",
                (source_id, key, calls),
            )
            conn.execute("COMMIT")
        except CallBudgetSpent:
            raise
        except Exception:
            conn.execute("ROLLBACK")
            raise


def usage(*, now: datetime | None = None) -> list[dict[str, Any]]:
    """What each budgeted or counted source has used this period, for
    ``GET /instance``: id, limit (``None`` when uncapped), period, used and
    when the period ends."""
    moment = _now(now)
    caps = budgets()
    with _db("call_budgets.sqlite", _CALLS_SCHEMA) as conn:
        counted = {
            row[0]
            for row in conn.execute(
                "SELECT DISTINCT source_id FROM calls WHERE period_key = ?",
                (period_key("month", moment),),
            )
        }
        rows = []
        for sid in sorted(set(caps) | counted):
            budget = caps.get(sid)
            period = budget.period if budget else "month"
            rows.append({
                "id": sid,
                "limit": budget.limit if budget else None,
                "period": period,
                "used": _used(conn, sid, period_key(period, moment)),
                "resets_at": period_resets_at(period, moment).isoformat(),
            })
    return rows


# --- Order and poll -----------------------------------------------------

#: An order nobody has collected after this long is forgotten, so a lost
#: order is placed again rather than polled for ever.
ORDER_MAX_AGE_S = 7 * 24 * 3600

_ORDERS_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS orders ("
    "source_id TEXT NOT NULL, subject TEXT NOT NULL, order_id TEXT NOT NULL, "
    "placed_at REAL NOT NULL, polls INTEGER NOT NULL DEFAULT 0, "
    "PRIMARY KEY (source_id, subject))"
)


@dataclass(frozen=True)
class Order:
    """An order a source has taken for one subject (the key its fetch was
    called with) and not yet delivered."""

    source_id: str
    subject: str
    order_id: str
    placed_at: float
    polls: int


def open_order(source_id: str, subject: str, *, now: float | None = None) -> Order | None:
    """The order still open for ``subject`` at ``source_id``, counting this
    poll, or ``None`` when there is none (or it is older than
    :data:`ORDER_MAX_AGE_S`, when it is forgotten)."""
    moment = time.time() if now is None else now
    with _db("orders.sqlite", _ORDERS_SCHEMA) as conn:
        row = conn.execute(
            "SELECT order_id, placed_at, polls FROM orders WHERE source_id = ? AND subject = ?",
            (source_id, subject),
        ).fetchone()
        if row is None:
            return None
        if moment - float(row[1]) > ORDER_MAX_AGE_S:
            conn.execute(
                "DELETE FROM orders WHERE source_id = ? AND subject = ?", (source_id, subject)
            )
            return None
        conn.execute(
            "UPDATE orders SET polls = polls + 1 WHERE source_id = ? AND subject = ?",
            (source_id, subject),
        )
        return Order(source_id, subject, str(row[0]), float(row[1]), int(row[2]) + 1)


def place_order(
    source_id: str, subject: str, order_id: str, *, now: float | None = None
) -> Order:
    """Remember an order the source has just accepted."""
    moment = time.time() if now is None else now
    with _db("orders.sqlite", _ORDERS_SCHEMA) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO orders (source_id, subject, order_id, placed_at, polls) "
            "VALUES (?, ?, ?, ?, 0)",
            (source_id, subject, order_id, moment),
        )
    return Order(source_id, subject, order_id, moment, 0)


def close_order(source_id: str, subject: str) -> None:
    """Forget the order once its answer is in hand (or it failed for good)."""
    with _db("orders.sqlite", _ORDERS_SCHEMA) as conn:
        conn.execute(
            "DELETE FROM orders WHERE source_id = ? AND subject = ?", (source_id, subject)
        )


def open_orders() -> list[Order]:
    """Every order still waiting, oldest first."""
    with _db("orders.sqlite", _ORDERS_SCHEMA) as conn:
        return [
            Order(r[0], r[1], r[2], float(r[3]), int(r[4]))
            for r in conn.execute(
                "SELECT source_id, subject, order_id, placed_at, polls FROM orders "
                "ORDER BY placed_at"
            )
        ]


# --- Start-up check -----------------------------------------------------


def check_settings(sources: Mapping[str, Any], *, on_demand: str = "", call_budgets: str = "") -> None:
    """Both settings, read once at start-up (``sources/__init__``)."""
    select_on_demand(sources, on_demand)
    select_budgets(sources, call_budgets)
