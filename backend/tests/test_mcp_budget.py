"""The budget block on MCP answers (the "Unhobbling agent harnesses" ticket).

An agent should see what is left of its lookup budget in every answer from a
tool that can spend it, not meet the limit only as a 429. Pins: the numbers
``lookup_budget.status`` gives, that the block reaches a dict answer and the
JSON block of a content-block answer, that it is left out when nothing is
charged, and that exactly the tools the handshake names under "Cost" carry it.
"""

from __future__ import annotations

import asyncio
import json
import re
from typing import Any

import pytest
from mcp.types import TextContent

from opencheck import lookup_budget
from opencheck.config import get_settings
from opencheck.mcp import server

IP = "203.0.113.7"


@pytest.fixture
def budget_on(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("OPENCHECK_RATE_LIMIT_ENABLED", "1")
    monkeypatch.setenv("OPENCHECK_RATE_LIMIT_LOOKUP", "3/minute")
    get_settings.cache_clear()
    lookup_budget.reset_for_tests()
    yield
    get_settings.cache_clear()
    lookup_budget.reset_for_tests()


def test_status_counts_what_is_left_and_when_the_next_frees(budget_on) -> None:
    with lookup_budget.client_scope(IP):
        fresh = lookup_budget.status()
        assert fresh == {
            "fresh_checks_left": 3,
            "fresh_checks_per_window": 3,
            "window_s": 60,
            "next_check_frees_in_s": 0,
            "repeat_free_minutes": 15,
        }
        asyncio.run(lookup_budget.charge())
        asyncio.run(lookup_budget.charge())
        after = lookup_budget.status()
    assert after is not None
    assert after["fresh_checks_left"] == 1
    assert 55 <= after["next_check_frees_in_s"] <= 60


def test_status_is_none_when_nothing_is_charged(budget_on, monkeypatch) -> None:
    assert lookup_budget.status() is None  # no client: server work
    monkeypatch.setenv("OPENCHECK_RATE_LIMIT_ENABLED", "0")
    get_settings.cache_clear()
    with lookup_budget.client_scope(IP):
        assert lookup_budget.status() is None


def test_a_lookup_answer_carries_the_budget(budget_on, monkeypatch) -> None:
    async def _fake(**_kw: Any) -> Any:
        await lookup_budget.charge()
        return {"lei": "x"}

    monkeypatch.setattr(server.shaping, "shape_lookup", lambda resp: dict(resp))
    monkeypatch.setattr("opencheck.routers.lookup._lookup_impl", _fake)
    with lookup_budget.client_scope(IP):
        out = asyncio.run(server.opencheck_lookup(lei="213800LH1BZH3DI6G760"))
    assert out["budget"]["fresh_checks_left"] == 2


def test_an_error_answer_carries_it_too(budget_on) -> None:
    with lookup_budget.client_scope(IP):
        out = asyncio.run(server.opencheck_ownership_map(lei="not-an-lei"))
    payload = json.loads(out[0].text)
    assert payload["status"] == 400
    assert payload["budget"]["fresh_checks_left"] == 3


def test_content_blocks_get_the_block_in_their_json_part(budget_on) -> None:
    blocks = [TextContent(type="text", text=json.dumps({"summary": "s"})), object()]
    with lookup_budget.client_scope(IP):
        out = server._add_budget(blocks)
    assert json.loads(out[0].text)["budget"]["fresh_checks_per_window"] == 3
    assert out[1] is blocks[1]


def test_no_block_without_a_client() -> None:
    assert server._add_budget({"a": 1}) == {"a": 1}


def _cost_tools() -> set[str]:
    text = server._INSTRUCTIONS.split("Cost.", 1)[1].split("The other tools", 1)[0]
    return set(re.findall(r"opencheck_\w+", text))


def test_exactly_the_tools_that_spend_the_budget_carry_it() -> None:
    wrapped = {
        name
        for name, tool in server.mcp._tool_manager._tools.items()
        if getattr(tool.fn, "__wrapped__", None) is not None
    }
    assert wrapped == _cost_tools()
    assert len(wrapped) == 8
