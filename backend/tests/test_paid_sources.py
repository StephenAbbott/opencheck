"""Step 6 of the "OpenCheck Out" ticket: sources a provider pays for
(``opencheck/paid_sources.py``).

Pins the three pieces a paid API needs and the open sources never did:
on-demand dispatch (``on_demand`` / ``OPENCHECK_ON_DEMAND``), the call budget
(``call_budget`` / ``OPENCHECK_CALL_BUDGETS`` and ``charge``) and order and
poll (``OrderPending`` and the order book), and where each reaches the
lookup: ``_dispatch``, the source's outcome and degradation, the
``on_demand_sources`` event and field, ``/lookup-source``, ``/instance`` and
the MCP summary. Wikidata stands in for a provider's source: what matters is
that the run would have asked it.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest
from fastapi.testclient import TestClient

from opencheck import degradation
from opencheck import paid_sources as paid
from opencheck import provenance
from opencheck.app import app
from opencheck.config import get_settings
from opencheck.lookup_replay import fold_lookup_events
from opencheck.mcp.shaping import shape_lookup
from opencheck.routers import lookup as L
from opencheck.sources import REGISTRY

LEI = "213800LH1BZH3DI6G760"
SOURCE = "wikidata"
BROWSER_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/128 Safari/537.36"
NOON = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)


class _Adapter:
    def __init__(self, on_demand: bool = False, call_budget: str | None = None) -> None:
        self.on_demand = on_demand
        self.call_budget = call_budget


SOURCES = {"gleif": _Adapter(), "acme": _Adapter(True, "500/day"), "beta": _Adapter()}


@pytest.fixture
def setting(monkeypatch: pytest.MonkeyPatch):
    """Set ``OPENCHECK_ON_DEMAND`` / ``OPENCHECK_CALL_BUDGETS`` for one test."""

    def _set(on_demand: str = "", call_budgets: str = "") -> None:
        monkeypatch.setenv("OPENCHECK_ON_DEMAND", on_demand)
        monkeypatch.setenv("OPENCHECK_CALL_BUDGETS", call_budgets)
        get_settings.cache_clear()

    yield _set
    get_settings.cache_clear()


# ---- the settings -------------------------------------------------------------


def test_on_demand_is_the_adapter_flag_plus_the_named_ids() -> None:
    assert paid.select_on_demand(SOURCES, "") == {"acme"}
    assert paid.select_on_demand(SOURCES, " beta ") == {"acme", "beta"}


def test_a_wrong_on_demand_id_stops_the_app() -> None:
    with pytest.raises(paid.PaidSourceSettingError, match="OPENCHECK_ON_DEMAND"):
        paid.select_on_demand(SOURCES, "nosuch")


def test_budgets_come_from_the_adapter_and_the_setting_overrides() -> None:
    assert paid.select_budgets(SOURCES, "") == {"acme": paid.Budget(500, "day")}
    got = paid.select_budgets(SOURCES, "acme=10_000/month, beta=20/day")
    assert got == {"acme": paid.Budget(10000, "month"), "beta": paid.Budget(20, "day")}
    assert paid.select_budgets(SOURCES, "acme=none") == {}


@pytest.mark.parametrize(
    "value", ["nosuch=5/day", "acme", "acme=5", "acme=5/week", "acme=lots/day", "acme=-1/day"]
)
def test_a_wrong_budget_stops_the_app(value: str) -> None:
    with pytest.raises(paid.PaidSourceSettingError):
        paid.select_budgets(SOURCES, value)


def test_nothing_is_on_demand_or_capped_on_opencheck_world() -> None:
    assert paid.on_demand_sources() == frozenset()
    assert paid.budgets() == {}
    assert not [sid for sid, a in REGISTRY.items() if a.on_demand or a.call_budget]


# ---- the call budget ----------------------------------------------------------


def test_charge_refuses_past_the_budget_and_counts_nothing_then(setting) -> None:
    setting(call_budgets=f"{SOURCE}=2/day")
    paid.charge(SOURCE, now=NOON)
    paid.charge(SOURCE, now=NOON)
    with pytest.raises(paid.CallBudgetSpent) as spent:
        paid.charge(SOURCE, now=NOON)
    assert spent.value.used == 2
    assert spent.value.resets_at == datetime(2026, 12, 12, tzinfo=timezone.utc)
    # The card's sentence: a number and a date, in words.
    assert "2 calls a day" in str(spent.value)
    assert "12 December 2026" in str(spent.value)
    [row] = [r for r in paid.usage(now=NOON) if r["id"] == SOURCE]
    assert (row["limit"], row["used"], row["period"]) == (2, 2, "day")
    # A new day, a new allowance.
    paid.charge(SOURCE, now=datetime(2026, 12, 12, 0, 1, tzinfo=timezone.utc))


def test_a_monthly_budget_resets_on_the_first(setting) -> None:
    setting(call_budgets=f"{SOURCE}=1/month")
    paid.charge(SOURCE, now=NOON)
    with pytest.raises(paid.CallBudgetSpent) as spent:
        paid.charge(SOURCE, now=datetime(2026, 12, 31, 23, 0, tzinfo=timezone.utc))
    assert spent.value.resets_at == datetime(2027, 1, 1, tzinfo=timezone.utc)


def test_an_uncapped_source_is_counted_and_never_refused(setting) -> None:
    setting()
    for _ in range(3):
        paid.charge("opencorporates", now=NOON)
    [row] = [r for r in paid.usage(now=NOON) if r["id"] == "opencorporates"]
    assert row["limit"] is None and row["used"] >= 3


# ---- the order book -----------------------------------------------------------


def test_an_order_is_kept_polled_and_closed() -> None:
    assert paid.open_order("acme", "GB:1") is None
    paid.place_order("acme", "GB:1", "ord-42", now=1000.0)
    first = paid.open_order("acme", "GB:1", now=1060.0)
    second = paid.open_order("acme", "GB:1", now=1120.0)
    assert first is not None and second is not None
    assert (first.order_id, first.polls, second.polls) == ("ord-42", 1, 2)
    assert [o.order_id for o in paid.open_orders()] == ["ord-42"]
    paid.close_order("acme", "GB:1")
    assert paid.open_order("acme", "GB:1") is None


def test_a_lost_order_is_forgotten_so_it_is_placed_again() -> None:
    paid.place_order("acme", "GB:2", "ord-old", now=0.0)
    assert paid.open_order("acme", "GB:2", now=paid.ORDER_MAX_AGE_S + 1.0) is None
    assert paid.open_order("acme", "GB:2", now=paid.ORDER_MAX_AGE_S + 2.0) is None


def test_order_pending_waits_at_least_five_seconds() -> None:
    assert paid.OrderPending(0).retry_after_s == 5
    assert paid.OrderPending(90.4, "ordered").retry_after_s == 90
    assert str(paid.OrderPending(60, "ordered")) == "ordered"


# ---- the lookup ---------------------------------------------------------------


def _ctx() -> L._LookupCtx:
    return L._LookupCtx(lei=LEI, legal_name="Example Holdings", jurisdiction="GB", qid="Q42")


def _close(tasks: dict[str, Any]) -> None:
    for coro in tasks.values():
        getattr(coro, "close", lambda: None)()


def test_an_on_demand_source_is_held_back_and_noted(setting) -> None:
    setting(on_demand=SOURCE)
    ctx = _ctx()
    tasks = dict(L._dispatch(ctx))
    assert SOURCE not in tasks
    assert ctx.on_demand == [SOURCE]
    _close(tasks)
    # The Fetch button: /lookup-source dispatches it alone.
    retry = _ctx()
    tasks = dict(L._dispatch(retry, only=SOURCE))
    assert SOURCE in tasks and retry.on_demand == []
    _close(tasks)


def test_without_the_setting_the_source_is_asked(setting) -> None:
    setting()
    ctx = _ctx()
    tasks = dict(L._dispatch(ctx))
    assert SOURCE in tasks and ctx.on_demand == []
    _close(tasks)


@pytest.mark.parametrize(
    "exc, error_type, reason, retry_after",
    [
        (paid.OrderPending(120, "ordered"), "pending", "pending", 120),
        (
            paid.CallBudgetSpent(SOURCE, paid.Budget(5, "day"), 5, NOON),
            "budget_spent",
            "budget_spent",
            None,
        ),
    ],
)
def test_a_paid_source_outcome_says_why(
    exc: Exception, error_type: str, reason: str, retry_after: int | None
) -> None:
    with degradation.recording() as recorded:
        outcome = L._source_outcome(SOURCE, exc, provenance.STUB_PROVENANCE, _ctx())
    assert outcome.error_type == error_type
    assert outcome.retry_after_s == retry_after
    assert outcome.error == str(exc)
    assert [(d.source_id, d.reason) for d in recorded] == [(SOURCE, reason)]
    # add_source_errors leaves a covered source alone, so the reason stands.
    degraded = list(recorded)
    degradation.add_source_errors(degraded, {SOURCE: outcome.error or ""}, with_data=set())
    assert [d.reason for d in degraded] == [reason]


def test_the_fold_carries_the_on_demand_sources() -> None:
    sources = [{"source_id": SOURCE, "source_name": "Wikidata"}]
    resp = fold_lookup_events(
        LEI,
        [
            ("gleif_done", {"lei": LEI, "legal_name": "Example Holdings",
                            "jurisdiction": "GB", "derived_identifiers": {}}),
            ("on_demand_sources", {"sources": sources}),
            ("done", {"bods_issues": [], "license_notices": []}),
        ],
    )
    assert resp.on_demand_sources == sources
    assert SOURCE not in resp.sources_applicable
    shaped = shape_lookup(resp)
    assert shaped["on_demand_sources"] == sources
    assert "Not asked (fetched only on request on this instance): Wikidata." in shaped["summary"]


def test_a_withheld_copy_drops_a_proprietary_on_demand_source() -> None:
    from opencheck.proprietary import withhold_events

    events: list[Any] = [
        ("on_demand_sources", {"sources": [
            {"source_id": SOURCE, "source_name": "Wikidata"},
            {"source_id": "other", "source_name": "Other"},
        ]}),
    ]
    kept = withhold_events(LEI, events, frozenset({SOURCE}))
    [(name, payload)] = [e for e in kept if e[0] == "on_demand_sources"]
    assert payload["sources"] == [{"source_id": "other", "source_name": "Other"}]


def test_lookup_source_says_when_to_ask_again(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _resolve(lei: str) -> tuple[L._LookupCtx, dict[str, Any]]:
        return _ctx(), {}

    async def _pending(*_a: Any, **_k: Any) -> Any:
        raise paid.OrderPending(45, "the report has been ordered")

    monkeypatch.setattr(L, "_resolve_ctx", _resolve)
    monkeypatch.setattr(REGISTRY[SOURCE], "fetch", _pending)
    client = TestClient(app, headers={"User-Agent": BROWSER_UA})
    body = client.get("/lookup-source", params={"lei": LEI, "source_id": SOURCE}).json()
    assert body["error_type"] == "pending"
    assert body["retry_after_s"] == 45
    assert body["error"] == "the report has been ordered"
    assert body["hits"] == []


def test_instance_lists_on_demand_sources_and_call_budgets(setting) -> None:
    setting(on_demand=SOURCE, call_budgets=f"{SOURCE}=100/month")
    client = TestClient(app, headers={"User-Agent": BROWSER_UA})
    body = client.get("/instance").json()
    assert body["on_demand_sources"] == [{"id": SOURCE, "name": REGISTRY[SOURCE].info.name}]
    [row] = [r for r in body["call_budgets"] if r["id"] == SOURCE]
    assert (row["limit"], row["period"]) == (100, "month")


def test_the_reason_vocabulary_matches_risk() -> None:
    from opencheck import risk

    assert degradation.REASON_BUDGET_SPENT == risk.DEGRADED_BUDGET_SPENT == paid.ERROR_TYPE_BUDGET_SPENT
    assert degradation.REASON_PENDING == risk.DEGRADED_PENDING == paid.ERROR_TYPE_PENDING
    assert risk.DEGRADED_BUDGET_SPENT in risk.DEGRADATION_REASON_LABELS
    assert risk.DEGRADED_PENDING in risk.DEGRADATION_REASON_LABELS
