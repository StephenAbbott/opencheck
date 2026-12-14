"""PRH: a Business ID YTJ does not hold is a note card, never a record.

The weekly production explorer (14 Dec 2026) looked up Savukosken kunta
(``743700Y1LDG4UFALVJ84``), a Finnish municipality GLEIF files under PRH's
RA code with Business ID 0210704-7. YTJ answered
``{"totalResults": 0, "companies": []}`` — it holds no record — yet the page
showed a PRH card with GLEIF's name, asserted ``fi_ytunnus`` for PRH, and the
consistency check said "Two sources describe this entity (two independent)".

Three things let it through, each pinned here:

1. ``fetch`` turned an empty ``companies`` list into ``company = {}`` and
   ``is_stub: False`` — a found record with nothing in it.
2. ``map_prh`` fell back to the GLEIF name and emitted an entity statement
   under PRH's source block, which the consistency check counted.
3. ``_bh_prh`` asserted the Business ID the lookup arrived with.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest
import respx

from opencheck.bods.mapper import map_prh
from opencheck.coverage import source_coverage
from opencheck.findings import MAX_FINDING_CHARS, PRH_NOT_IN_YTJ
from opencheck.mcp.shaping import _sources_summary
from opencheck.routers.lookup import _LookupCtx, _build_result_hit
from opencheck.sources.prh import COVERAGE_NOT_FOUND, PrhAdapter

API = "https://avoindata.prh.fi/opendata-ytj-api/v3/companies"
YTUNNUS = "0210704-7"
GLEIF_NAME = "Savukosken kunta"


@pytest.fixture(autouse=True)
def _live(monkeypatch, tmp_path):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    from opencheck.config import get_settings

    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _not_found_bundle() -> dict[str, Any]:
    return {
        "source_id": "prh", "ytunnus": YTUNNUS, "company": None,
        "legal_name": GLEIF_NAME, "is_stub": False, "not_found": True,
        "coverage_note": COVERAGE_NOT_FOUND,
    }


def _ctx(ytunnus: str = YTUNNUS, legal_name: str = GLEIF_NAME) -> _LookupCtx:
    ctx = _LookupCtx(lei="743700Y1LDG4UFALVJ84")
    ctx.jurisdiction = "FI"
    ctx.legal_name = legal_name
    ctx.derived["fi_ytunnus"] = ytunnus
    return ctx


@respx.mock
async def test_an_empty_answer_is_a_not_found_bundle_and_is_cached_as_an_absence() -> None:
    route = respx.get(API).mock(
        return_value=httpx.Response(200, json={"totalResults": 0, "companies": []})
    )
    adapter = PrhAdapter()

    bundle = await adapter.fetch(YTUNNUS, legal_name=GLEIF_NAME)
    assert bundle == _not_found_bundle()

    # Remembered as an absence (which expires), not as a payload: a second
    # fetch reads the cache and still says not found.
    cached = adapter._cache.get_payload(f"prh/company/{YTUNNUS}")
    assert cached is not None and cached[0] is None
    assert await adapter.fetch(YTUNNUS, legal_name=GLEIF_NAME) == _not_found_bundle()
    assert route.call_count == 1


@respx.mock
async def test_a_404_is_a_not_found_bundle_too() -> None:
    respx.get(API).mock(return_value=httpx.Response(404))
    bundle = await PrhAdapter().fetch(YTUNNUS, legal_name=GLEIF_NAME)
    assert bundle["not_found"] is True
    assert bundle["company"] is None


@respx.mock
async def test_a_failure_is_never_a_miss() -> None:
    respx.get(API).mock(return_value=httpx.Response(503))
    adapter = PrhAdapter()
    bundle = await adapter.fetch(YTUNNUS, legal_name=GLEIF_NAME)
    assert bundle["is_stub"] is True
    assert "not_found" not in bundle
    assert adapter._cache.get_payload(f"prh/company/{YTUNNUS}") is None


def test_the_mapper_emits_nothing_for_a_miss() -> None:
    assert list(map_prh(_not_found_bundle())) == []
    # Nor for a bundle with an empty company, whatever its flags say.
    assert list(map_prh({"ytunnus": YTUNNUS, "company": {}, "legal_name": GLEIF_NAME})) == []


def test_the_card_is_a_note_with_no_identifier() -> None:
    hit = _build_result_hit("prh", _not_found_bundle(), _ctx())
    assert hit is not None
    assert hit.name == GLEIF_NAME
    assert hit.identifiers == {}  # PRH published no Business ID
    assert hit.raw == {"coverage_note": COVERAGE_NOT_FOUND, "not_found": True}
    assert hit.finding == PRH_NOT_IN_YTJ
    assert len(PRH_NOT_IN_YTJ) <= MAX_FINDING_CHARS
    assert "not in YTJ" in hit.summary


def test_coverage_and_mcp_count_the_card_as_no_record() -> None:
    hit = _build_result_hit("prh", _not_found_bundle(), _ctx())
    cov = source_coverage([hit], {}, ["prh"])
    assert "prh" not in cov.get("with_data_ids", [])
    rows = {r["id"]: r for r in _sources_summary([hit], {})}
    assert rows["prh"]["found"] is False
    assert rows["prh"]["note"] == COVERAGE_NOT_FOUND


def test_a_found_record_still_asserts_the_business_id() -> None:
    company = {
        "businessId": {"value": "1852302-9", "registrationDate": "2003-09-17"},
        "names": [{"name": "Neste Oyj", "type": "1", "order": 0}],
    }
    bundle = {"source_id": "prh", "ytunnus": "1852302-9", "company": company,
              "legal_name": "NESTE OYJ", "is_stub": False}
    hit = _build_result_hit("prh", bundle, _ctx("1852302-9", "NESTE OYJ"))
    assert hit is not None
    assert hit.name == "Neste Oyj"
    assert hit.identifiers == {"fi_ytunnus": "1852302-9"}
    assert hit.finding is None
    assert list(map_prh(bundle))
