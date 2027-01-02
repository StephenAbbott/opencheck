"""A live smoke test skips when its source refuses, and only then (offline)."""

from __future__ import annotations

import contextlib
import logging

import httpx
import pytest
import respx

from opencheck.config import get_settings
from opencheck.sources.malta_mbr import MaltaMbrAdapter
from tests._live_refusal import is_refusal, malta_failures, skip_if_refused


@pytest.mark.parametrize(
    "failure", ["HTTP 401", "HTTP 403", "HTTP 429", "HTTP 503", "ConnectTimeout", "ConnectError"]
)
def test_refused_or_unanswered(failure):
    assert is_refusal(failure)


@pytest.mark.parametrize(
    "failure",
    ["HTTP 301", "HTTP 400", "HTTP 404", "HTTP 410", "unreadable body", "TooManyRedirects", "get", ""],
)
def test_an_answer_is_not_a_refusal(failure):
    assert not is_refusal(failure)


class _Capture:
    """``capsys`` whose ``disabled()`` keeps capturing: the real one would put
    these tests' annotation on every CI run of the offline suite."""

    disabled = staticmethod(contextlib.nullcontext)


@pytest.fixture
def malta(monkeypatch, tmp_path):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    get_settings.cache_clear()
    with respx.mock:
        yield respx.get(url__startswith="https://openapi.baros.mbr.mt/")
    get_settings.cache_clear()


async def _read_two(caplog):
    """What the live Malta test does after its reads found no company."""
    adapter = MaltaMbrAdapter()
    with caplog.at_level(logging.WARNING):
        for reg in ("C 1", "C 2"):
            await adapter.fetch(reg)
    skip_if_refused("Malta MBR", malta_failures(caplog), 2, _Capture())


async def test_a_blocked_registry_skips_and_warns_on_the_run(malta, caplog, capsys, monkeypatch):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    malta.mock(return_value=httpx.Response(403, text="The request is blocked."))
    with pytest.raises(pytest.skip.Exception, match=r"all 2 requests \(HTTP 403\)"):
        await _read_two(caplog)
    assert "\n::warning title=Live smoke test skipped::Malta MBR" in capsys.readouterr().out


async def test_an_unreachable_registry_skips(malta, caplog):
    malta.mock(side_effect=httpx.ConnectError("no route"))
    with pytest.raises(pytest.skip.Exception, match="ConnectError"):
        await _read_two(caplog)


@pytest.mark.parametrize(
    "answers",
    [
        [httpx.Response(200, text="<html>Request Rejected</html>")] * 2,
        [httpx.Response(200, json={"company": {}})] * 2,
        [httpx.Response(404)] * 2,
        [httpx.Response(403), httpx.Response(200, text="not json")],
    ],
    ids=["html", "new-shape", "gone", "one-refused-one-unreadable"],
)
async def test_an_answer_never_skips(malta, caplog, answers):
    malta.mock(side_effect=answers)
    await _read_two(caplog)  # returns, so the live test goes on to fail
