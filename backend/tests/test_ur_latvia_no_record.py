"""UR Latvia: a regcode the Register of Enterprises does not hold is a note
card, never a record.

The PRH fix (14 Dec 2026, Savukosken kunta) asked for ``_bh_ur_latvia`` to be
checked for the same pattern, and it was there. ``_fetch_entity`` returns
``{}`` when the business-register resource has no row for the regcode;
``fetch`` read that as a found record, read four more tables, and
``_bh_ur_latvia`` built a found card with GLEIF's name and asserted the
``lv_regcode`` the lookup arrived with — an identifier UR never published,
which the reconciler reads as corroboration, and a card coverage counted as
"answered with a record".

A sweep of the 2,892 regcodes GLEIF files under RA000423 for ISSUED Latvian
LEIs (14 Dec 2026) found two UR does not hold: Rīgas valstspilsētas
pašvaldība (``2138008594RX6VT9OS63``, 90011524360) and Latvijas Banka
(``H0HWWEVOF2OSX76KYU55``, 90000158236). The tests use Rīga's.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from opencheck.bods.mapper import map_ur_latvia
from opencheck.cache import Cache
from opencheck.config import get_settings
from opencheck.coverage import source_coverage
from opencheck.findings import MAX_FINDING_CHARS, UR_LATVIA_NOT_IN_REGISTER
from opencheck.mcp.shaping import _sources_summary
from opencheck.routers.lookup import _LookupCtx, _build_result_hit
from opencheck.sources import ur_latvia as lv
from opencheck.sources.ur_latvia import COVERAGE_NOT_FOUND

REGCODE = "90011524360"
GLEIF_NAME = "RĪGAS VALSTSPILSĒTAS PAŠVALDĪBA"
LEI = "2138008594RX6VT9OS63"


@pytest.fixture(autouse=True)
def _live(monkeypatch):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _adapter(tmp_path) -> lv.UrLatviaAdapter:
    adapter = lv.UrLatviaAdapter()
    adapter._cache = Cache(root=tmp_path)
    return adapter


def _ckan(records: list[dict[str, Any]]) -> httpx.Response:
    return httpx.Response(
        200, json={"success": True, "result": {"records": records, "total": len(records)}}
    )


def _not_found_bundle() -> dict[str, Any]:
    return {
        "source_id": "ur_latvia", "hit_id": REGCODE, "lv_regcode": REGCODE,
        "legal_name": GLEIF_NAME, "entity": None, "historical_names": [],
        "beneficial_owners": [], "officers": [], "members": [],
        "is_stub": False, "not_found": True, "coverage_note": COVERAGE_NOT_FOUND,
    }


def _ctx(regcode: str = REGCODE, legal_name: str = GLEIF_NAME) -> _LookupCtx:
    ctx = _LookupCtx(lei=LEI)
    ctx.jurisdiction = "LV"
    ctx.legal_name = legal_name
    ctx.derived["lv_regcode"] = regcode
    return ctx


async def test_no_row_is_a_not_found_bundle_cached_as_an_absence(httpx_mock, tmp_path) -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return _ckan([])

    httpx_mock.add_callback(handler, is_reusable=True)
    adapter = _adapter(tmp_path)

    bundle = await adapter.fetch(REGCODE, legal_name=GLEIF_NAME)
    assert bundle == _not_found_bundle()
    # Only the business register was read: the other tables are keyed on a
    # regcode UR does not hold.
    assert len(seen) == 1 and lv._RES_BUSINESS in seen[0]

    cached = adapter._cache.get_payload(f"{lv._CACHE_NS}/entity-v2/{REGCODE}")
    assert cached is not None and cached[0] is None
    assert await adapter.fetch(REGCODE, legal_name=GLEIF_NAME) == _not_found_bundle()
    assert len(seen) == 1


async def test_a_failure_is_never_a_miss(httpx_mock, tmp_path) -> None:
    httpx_mock.add_response(status_code=503, is_reusable=True)
    adapter = _adapter(tmp_path)
    bundle = await adapter.fetch(REGCODE, legal_name=GLEIF_NAME)
    assert bundle["is_stub"] is True
    assert bundle.get("read_failed")
    assert "not_found" not in bundle
    assert adapter._cache.get_payload(f"{lv._CACHE_NS}/entity-v2/{REGCODE}") is None


async def test_the_history_tab_has_nothing_for_a_miss(httpx_mock, tmp_path) -> None:
    httpx_mock.add_callback(lambda _r: _ckan([]), is_reusable=True)
    assert await _adapter(tmp_path).fetch_timeline_data(REGCODE, legal_name=GLEIF_NAME) is None


def test_the_mapper_emits_nothing_for_a_miss() -> None:
    assert list(map_ur_latvia(_not_found_bundle())) == []


def test_the_card_is_a_note_with_no_identifier() -> None:
    hit = _build_result_hit("ur_latvia", _not_found_bundle(), _ctx())
    assert hit is not None
    assert hit.name == GLEIF_NAME
    assert hit.identifiers == {}  # UR published no regcode
    assert hit.raw == {"coverage_note": COVERAGE_NOT_FOUND, "not_found": True}
    assert hit.finding == UR_LATVIA_NOT_IN_REGISTER
    assert len(UR_LATVIA_NOT_IN_REGISTER) <= MAX_FINDING_CHARS
    assert "not in the register" in hit.summary


def test_coverage_and_mcp_count_the_card_as_no_record() -> None:
    hit = _build_result_hit("ur_latvia", _not_found_bundle(), _ctx())
    cov = source_coverage([hit], {}, ["ur_latvia"])
    assert "ur_latvia" not in cov.get("with_data_ids", [])
    rows = {r["id"]: r for r in _sources_summary([hit], {})}
    assert rows["ur_latvia"]["found"] is False
    assert rows["ur_latvia"]["note"] == COVERAGE_NOT_FOUND


def test_a_found_record_still_asserts_the_regcode() -> None:
    entity = {"regcode": 40003032949, "name": 'Akciju sabiedrība "Latvenergo"', "type": "AS"}
    bundle = {
        "source_id": "ur_latvia", "hit_id": "40003032949", "lv_regcode": "40003032949",
        "legal_name": "AS Latvenergo", "entity": entity, "historical_names": [],
        "beneficial_owners": [], "officers": [], "members": [], "is_stub": False,
    }
    hit = _build_result_hit("ur_latvia", bundle, _ctx("40003032949", "AS Latvenergo"))
    assert hit is not None
    assert hit.name == 'Akciju sabiedrība "Latvenergo"'
    assert hit.identifiers == {"lv_regcode": "40003032949"}
    assert hit.finding is None
    assert list(map_ur_latvia(bundle))
