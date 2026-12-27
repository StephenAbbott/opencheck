"""The drift checks retry a passing upstream failure, and only that."""
from __future__ import annotations

import importlib.util
import io
import urllib.error
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "upstream_text.py"
_spec = importlib.util.spec_from_file_location("_upstream_text", _SCRIPT)
assert _spec and _spec.loader
upstream_text = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(upstream_text)

URL = "https://example.test/constants.yml"


def _status(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(URL, code, "x", None, None)  # type: ignore[arg-type]


@pytest.fixture
def upstream(monkeypatch):
    """Answer each attempt from a list; record the waits between them."""
    answers: list = []
    waits: list[float] = []

    def urlopen(url, timeout):
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return io.BytesIO(answer)

    monkeypatch.setattr(upstream_text.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(upstream_text.time, "sleep", waits.append)
    return answers, waits


@pytest.mark.parametrize(
    "failure", [_status(503), _status(429), urllib.error.URLError("reset"), TimeoutError()]
)
def test_a_passing_failure_is_retried(upstream, failure):
    answers, waits = upstream
    answers += [failure, "clé: x".encode()]
    assert upstream_text.fetch_text(URL) == "clé: x"
    assert waits == [2]


def test_a_definite_answer_is_not_retried(upstream):
    answers, waits = upstream
    answers.append(_status(404))
    with pytest.raises(urllib.error.HTTPError):
        upstream_text.fetch_text(URL)
    assert waits == []


def test_an_outage_still_fails_the_check(upstream):
    answers, waits = upstream
    answers += [_status(503) for _ in range(5)]
    with pytest.raises(urllib.error.HTTPError):
        upstream_text.fetch_text(URL)
    assert waits == list(upstream_text.RETRY_DELAYS)
