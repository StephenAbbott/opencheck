"""A register number typed without its leading zeros, or without GLEIF's
punctuation, still finds its LEI (``102498`` is BP p.l.c.)."""

from __future__ import annotations

import json
import re
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

import pytest
from fastapi import HTTPException

from opencheck.gleif_throttle import GleifRateLimitedError
from opencheck.national_numbers import canonical_number
from opencheck.ra_codes import RA_BY_COUNTRY, ra_code_for
from opencheck.routers.national_id import _resolve_national_id_impl
from opencheck.sources import REGISTRY
from opencheck.sources.gleif import GleifAdapter, local_id_query

_LIB = Path(__file__).resolve().parents[2] / "frontend/src/lib"
CASES = json.loads((_LIB / "nationalNumberCases.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("case", CASES, ids=lambda c: f"{c['country']}-{c['typed']}")
def test_a_number_is_searched_as_gleif_files_it(case: dict) -> None:
    """The same cases run against the website's copy (``raCodes.test.ts``)."""
    ra = ra_code_for(case["country"], case["typed"])
    values, _ = local_id_query(canonical_number(case["typed"], ra), ra)
    assert list(values) == case["values"]


def test_the_website_pads_the_countries_the_registers_pad() -> None:
    source = (_LIB / "raCodes.ts").read_text(encoding="utf-8")
    entries = re.findall(r"\n  ([A-Z]{2}): \{\n(.*?)\n  \},", source, re.S)
    declared = {
        country: int(m[1])
        for country, body in entries
        if (m := re.search(r"\n    padTo: (\d+),", body))
    }
    # France pads inside its spellings.
    padded = {
        country: len(number)
        for country, ra in RA_BY_COUNTRY.items()
        if country != "FR" and (number := canonical_number("1234", ra)) != "1234"
    }
    assert declared == padded


@pytest.mark.parametrize(
    ("typed", "ra_code"),
    [
        ("LP4147", "RA000402"),  # a limited partnership, not company 4147
        ("1917865", "RA000009"),  # an IGJ number, not "IGJ:1917865"
        ("HE 1234", "RA000463"),  # never "0HE 1234"
        ("102498", ""),
    ],
)
def test_a_number_is_left_as_typed_rather_than_made_into_another(
    typed: str, ra_code: str
) -> None:
    assert canonical_number(typed, ra_code) == typed


def _live(get: AsyncMock):
    """The GLEIF adapter with live mode on and its HTTP read stubbed."""
    adapter = REGISTRY["gleif"]
    return (
        patch.object(
            GleifAdapter, "info", new_callable=PropertyMock,
            return_value=MagicMock(live_available=True),
        ),
        patch.object(adapter, "_get", get),
    )


def _record(lei: str, name: str) -> dict:
    return {
        "id": lei,
        "attributes": {"lei": lei, "entity": {"legalName": {"name": name}, "jurisdiction": "GB"}},
    }


@pytest.mark.parametrize(
    ("typed", "filed"),
    [("102498", "00102498"), ("00102498", "00102498"), ("sc 45551", "SC045551")],
)
async def test_the_resolver_finds_the_company(typed: str, filed: str) -> None:
    async def get(path: str, **_: object) -> dict:
        found = f"registeredAs]={filed}&" in path
        return {"data": [_record("213800LH1BZH3DI6G760", "BP P.L.C.")] if found else []}

    info, read = _live(AsyncMock(side_effect=get))
    with info, read:
        answer = await _resolve_national_id_impl(typed, country="GB")
    assert [m.name for m in answer.matches] == ["BP P.L.C."]
    assert (answer.number, answer.number_searched, answer.note) == (typed, filed, None)


async def test_the_number_as_typed_is_the_second_try() -> None:
    async def get(path: str, **_: object) -> dict:
        found = "registeredAs]=102498&" in path
        return {"data": [_record("213800LH1BZH3DI6G760", "X")] if found else []}

    info, read = _live(AsyncMock(side_effect=get))
    with info, read:
        answer = await _resolve_national_id_impl("102498", country="GB")
    assert answer.number_searched == "102498"
    assert len(answer.matches) == 1


async def test_no_match_says_the_company_may_still_exist() -> None:
    info, read = _live(AsyncMock(return_value={"data": []}))
    with info, read:
        answer = await _resolve_national_id_impl("1", country="GB")
    assert answer.number_searched == "00000001"
    assert answer.note == (
        "No LEI is registered against this number (searched as 00000001). "
        "The company may still exist without an LEI."
    )


@pytest.mark.parametrize(
    ("error", "words"),
    [(GleifRateLimitedError("busy"), "busy"), (OSError("down"), "did not answer")],
)
async def test_a_gleif_failure_is_never_no_lei(error: Exception, words: str) -> None:
    info, read = _live(AsyncMock(side_effect=error))
    with info, read, pytest.raises(HTTPException) as caught:
        await _resolve_national_id_impl("102498", country="GB")
    assert caught.value.status_code == 503
    assert words in caught.value.detail


async def test_offline_does_not_claim_there_is_no_lei() -> None:
    answer = await _resolve_national_id_impl("102498", country="GB")
    assert answer.note is not None and "not asked" in answer.note
