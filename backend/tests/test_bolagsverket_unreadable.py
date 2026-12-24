"""Bolagsverket's firewall refuses with HTTP 200 and an HTML page.

Every Swedish check from 22 Dec 2026 lost its register card to
``JSONDecodeError: Expecting value: line 1 column 1 (char 0)``. The body below
is the page the gateway and the token endpoint both sent on 24 Dec 2026.
"""

from __future__ import annotations

import logging

import pytest
import respx
from httpx import Response

from opencheck.config import get_settings
from opencheck.secret_scrub import UnreadableAnswerError, describe_exception
from opencheck.sources import bolagsverket as bv

ORG = "5560160680"
REJECTED = Response(
    200,
    headers={"content-type": "text/html; charset=utf-8"},
    text=(
        "<html><head><title>Request Rejected</title></head><body>The requested URL was "
        "rejected. Please consult with your administrator.<br><br>Your support ID is: "
        "17573080084280560741<br><br></body></html>"
    ),
)
TOKEN = Response(200, json={"access_token": "tok-abcdef123", "expires_in": 3600})
COMPANY = Response(200, json={"organisationer": [{"organisationsidentitet": {"identitetsbeteckning": ORG}}]})


@pytest.fixture
def adapter(monkeypatch, tmp_path):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("BOLAGSVERKET_API_KEY", "client-id-123")
    monkeypatch.setenv("BOLAGSVERKET_CLIENT_SECRET", "client-secret-123")
    monkeypatch.setattr(bv, "_token_cache", None)
    get_settings.cache_clear()
    yield bv.BolagsverketAdapter()
    get_settings.cache_clear()


@pytest.mark.parametrize("refused_at", ["token", "company"])
async def test_a_refusal_is_a_sentence_and_is_not_cached(adapter, caplog, refused_at) -> None:
    with respx.mock, caplog.at_level(logging.WARNING, logger=bv.__name__):
        token = respx.post(bv._TOKEN_URL).mock(return_value=REJECTED if refused_at == "token" else TOKEN)
        company = respx.post(bv._ORGANISATIONER_URL).mock(return_value=REJECTED)
        with pytest.raises(UnreadableAnswerError) as caught:
            await adapter.fetch(ORG)
        assert describe_exception(caught.value) == "Bolagsverket's firewall refused OpenCheck's request"
        assert "HTTP 200, text/html; charset=utf-8" in caplog.text
        assert "17573080084280560741" in caplog.text  # what Bolagsverket needs to trace it
        assert "tok-abcdef123" not in caplog.text and "client-secret-123" not in caplog.text

        # The refusal was not remembered: once lifted, the next check reads the record.
        token.mock(return_value=TOKEN)
        company.mock(return_value=COMPANY)
        bundle = await adapter.fetch(ORG)
    assert bundle["is_stub"] is False and bundle["company"]


@pytest.mark.parametrize("answer", [Response(200), Response(200, json=["x"])], ids=["empty", "not-an-object"])
async def test_any_other_unreadable_answer(adapter, answer) -> None:
    with respx.mock:
        respx.post(bv._TOKEN_URL).mock(return_value=answer)
        with pytest.raises(UnreadableAnswerError, match="did not return a readable answer"):
            await adapter.fetch(ORG)


async def test_a_refused_token_is_replaced_once(adapter) -> None:
    with respx.mock:
        token = respx.post(bv._TOKEN_URL).mock(return_value=TOKEN)
        company = respx.post(bv._ORGANISATIONER_URL).mock(side_effect=[Response(401), COMPANY])
        bundle = await adapter.fetch(ORG)
    assert bundle["company"]
    assert token.call_count == 2 and company.call_count == 2


async def test_a_second_401_is_reported(adapter) -> None:
    with respx.mock:
        respx.post(bv._TOKEN_URL).mock(return_value=TOKEN)
        company = respx.post(bv._ORGANISATIONER_URL).mock(return_value=Response(401))
        with pytest.raises(Exception, match="401"):
            await adapter.fetch(ORG)
    assert company.call_count == 2
