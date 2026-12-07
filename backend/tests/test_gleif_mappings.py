"""GLEIF's official LEI mapping files as local tables (the mapping-files
ticket, "Use LEI to PermID mapping files", 7 Dec 2026).

Pinned here: the build refuses a wrong header and skips malformed rows; a
single-valued attribute is never chosen from two values; a stale table is
not read; a store-served GLEIF anchor fills its cross-references from the
files and stops recording the "cross-references not read" degradation; the
live record's values always win; the listing reads PermID from the file and
skips PermID's search, falling back to it when the file's PermID names
another LEI.
"""

from __future__ import annotations

import io
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
import respx
from pytest_httpx import HTTPXMock

from opencheck import entity_pages as ep
from opencheck import gleif_mappings as gm
from opencheck import listing
from opencheck.bods.mapper import map_gleif
from opencheck.config import get_settings
from opencheck.gleif_throttle import reset_throttle_for_tests
from opencheck.sources.gleif import GleifAdapter
from tests.test_gleif_throttle import _LEI, _entity_store_db

OTHER = "529900T8BM49AURSDO55"
TWO = "549300MLUDYVRQOOXS22"


def _zip(tmp: Path, name: str, header: str, rows: list[str]) -> Path:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(name.replace(".zip", ".csv"), "\n".join([header, *rows]) + "\n")
    path = tmp / name
    path.write_bytes(buf.getvalue())
    return path


def _now(days_ago: float = 0) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days_ago)).isoformat()


def _build(tmp: Path, kind: str, header: str, rows: list[str], *, days_ago: float = 0) -> dict:
    spec = gm.SPECS[kind]
    src = _zip(tmp, f"{kind}.zip", header, rows)
    meta = gm.build_table(
        spec, src, gm.table_path(kind),
        file_name=f"{kind}-test.zip", uploaded_at=_now(days_ago),
    )
    gm.reset_connection(kind)
    return meta


@pytest.fixture
def mapping_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    d = tmp_path / "mappings"
    monkeypatch.setenv("OPENCHECK_GLEIF_MAPPINGS_DIR", str(d))
    get_settings.cache_clear()
    gm.reset_for_tests()
    yield d
    gm.reset_for_tests()
    get_settings.cache_clear()


def _shell_tables(tmp: Path) -> None:
    _build(tmp, "permid-lei", "LEI,PermID", [f"{_LEI},4295885039", f"{TWO},1", f"{TWO},2"])
    _build(tmp, "oc-lei", "LEI,OpenCorporatesID", [f"{_LEI},gb/04366849"])
    _build(tmp, "bic-lei", "LEI,BIC", [f"{_LEI},SHELGB2L", f"{_LEI},SHELGB2LXXX"])
    _build(tmp, "gem-lei", "LEI,GEM", [f"{_LEI},E100000000834"])


# ---------------------------------------------------------------------------
# The tables
# ---------------------------------------------------------------------------


def test_build_skips_malformed_rows_and_counts_them(mapping_dir: Path, tmp_path: Path) -> None:
    meta = _build(
        tmp_path, "permid-lei", "LEI,PermID",
        [f"{_LEI},4295885039", "not-an-lei,1", f"{OTHER},abc", f"{OTHER}", f"{OTHER},42"],
    )
    assert meta["pairs"] == "2" and meta["leis"] == "2" and meta["skipped_rows"] == "3"
    assert gm.values_for("permid-lei", _LEI) == ["4295885039"]
    assert gm.leis_for("permid-lei", "42") == [OTHER]
    assert gm.values_for("permid-lei", "5493001KJTIIGC8Y1R12") == []


def test_a_wrong_header_builds_nothing(mapping_dir: Path, tmp_path: Path) -> None:
    with pytest.raises(gm.MappingBuildError):
        _build(tmp_path, "permid-lei", "LEI,ISIN", [f"{_LEI},4295885039"])
    assert not gm.table_path("permid-lei").exists()
    assert gm.values_for("permid-lei", _LEI) is None  # no table ≠ no pair


def test_opencorporates_ids_keep_their_case(mapping_dir: Path, tmp_path: Path) -> None:
    _build(tmp_path, "oc-lei", "LEI,OpenCorporatesID", [f"{_LEI},gb/04366849", f"{OTHER},us_de/ABC1"])
    assert gm.single_value("oc-lei", OTHER) == "us_de/ABC1"


def test_two_values_are_never_one(mapping_dir: Path, tmp_path: Path) -> None:
    _shell_tables(tmp_path)
    assert gm.values_for("permid-lei", TWO) == ["1", "2"]
    assert gm.single_value("permid-lei", TWO) is None
    attrs: dict = {}
    gm.fill_attributes(attrs, TWO)
    assert "permid" not in attrs


def test_a_stale_table_is_not_read(mapping_dir: Path, tmp_path: Path) -> None:
    _build(tmp_path, "permid-lei", "LEI,PermID", [f"{_LEI},4295885039"], days_ago=30)
    assert not gm.usable("permid-lei")
    assert gm.values_for("permid-lei", _LEI) is None
    assert gm.status()["permid-lei"]["usable"] is False


def test_fill_never_overrides_the_record(mapping_dir: Path, tmp_path: Path) -> None:
    _shell_tables(tmp_path)
    attrs: dict = {"ocid": "gb/LIVE", "bic": []}
    filled = gm.fill_attributes(attrs, _LEI)
    assert attrs["ocid"] == "gb/LIVE"
    assert attrs["bic"] == ["SHELGB2L", "SHELGB2LXXX"]  # an empty list is not a value
    assert attrs["permid"] == "4295885039" and attrs["gem"] == "E100000000834"
    assert set(filled) == {"bic", "permid", "gem"}


def test_no_download_without_sync(mapping_dir: Path) -> None:
    out = gm.warm_mappings()
    assert {v["outcome"] for v in out.values()} == {"not_configured"}


def test_status_names_no_lei(mapping_dir: Path, tmp_path: Path) -> None:
    _shell_tables(tmp_path)
    text = repr(gm.status())
    assert _LEI not in text and "4295885039" not in text


# ---------------------------------------------------------------------------
# The GLEIF anchor
# ---------------------------------------------------------------------------


@pytest.fixture
def gleif_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mapping_dir: Path):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_GLEIF_RATE_LIMIT_PER_MINUTE", "0")
    monkeypatch.setenv("OPENCHECK_ENTITY_PAGES_DB_FILE", str(_entity_store_db(tmp_path)))
    monkeypatch.delenv("OPENCHECK_GLEIF_MIRROR_FIRST", raising=False)
    get_settings.cache_clear()
    ep.reset_store_for_tests()
    reset_throttle_for_tests()
    yield
    get_settings.cache_clear()
    ep.reset_store_for_tests()
    reset_throttle_for_tests()


async def test_a_refused_anchor_takes_its_cross_references_from_the_files(
    gleif_env, httpx_mock: HTTPXMock, tmp_path: Path
) -> None:
    _shell_tables(tmp_path)
    httpx_mock.add_response(status_code=429, is_reusable=True)

    bundle = await GleifAdapter().fetch(_LEI)

    assert bundle["snapshot_source"] == "fallback"
    attrs = bundle["record"]["attributes"]
    assert attrs["ocid"] == "gb/04366849"
    assert attrs["permid"] == "4295885039"
    assert bundle["crossrefs_available"] is True
    assert bundle["crossrefs_source"] == "gleif_mapping_files"
    assert "crossrefs_unavailable_reason" not in bundle

    subject = next(
        st for st in list(map_gleif(bundle))
        if st.get("recordType") == "entity"
        and any(i.get("id") == _LEI for i in st["recordDetails"].get("identifiers") or [])
    )
    schemes = {i["scheme"]: i for i in subject["recordDetails"]["identifiers"]}
    assert schemes["PERMID"]["uri"] == "https://permid.org/1-4295885039"
    assert schemes["GEM-ENTITY"]["id"] == "E100000000834"
    assert schemes["OpenCorporates"]["id"] == "gb/04366849"


async def test_without_the_opencorporates_file_the_gap_is_still_said(
    gleif_env, httpx_mock: HTTPXMock, tmp_path: Path
) -> None:
    _build(tmp_path, "permid-lei", "LEI,PermID", [f"{_LEI},4295885039"])
    httpx_mock.add_response(status_code=429, is_reusable=True)

    bundle = await GleifAdapter().fetch(_LEI)

    assert bundle["record"]["attributes"]["permid"] == "4295885039"
    assert bundle["crossrefs_available"] is False
    assert bundle["crossrefs_unavailable_reason"] == "rate_limited"


# ---------------------------------------------------------------------------
# The listing
# ---------------------------------------------------------------------------

TOKEN = "test-permid-token-7f3a9c"
SEARCH = "https://api-eit.refinitiv.com/permid/search"
ORG = "https://permid.org/1-4295885039"
QUOTE = "https://permid.org/1-55836049491"
_ORG = {
    "@id": ORG,
    "tr-org:hasLEI": _LEI,
    "hasOrganizationPrimaryQuote": QUOTE,
}
_QUOTE = {"@id": QUOTE, "tr-fin:hasExchangeTicker": "SHEL", "tr-fin:hasMic": "XLON"}


@pytest.fixture
def keyed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mapping_dir: Path):
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("PERMID_API_KEY", TOKEN)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@respx.mock
async def test_the_listing_reads_permid_from_the_file_and_skips_the_search(
    keyed, tmp_path: Path
) -> None:
    _shell_tables(tmp_path)
    search = respx.get(SEARCH).mock(return_value=httpx.Response(500))
    respx.get(ORG).mock(return_value=httpx.Response(200, json=_ORG))
    respx.get(QUOTE).mock(return_value=httpx.Response(200, json=_QUOTE))

    got = await listing.fetch_listing(_LEI)

    assert got is not None and got["status"] == "listed"
    assert got["matched_via"] == listing.MATCHED_VIA_MAPPING
    assert got["quote"]["ticker"] == "SHEL"
    assert not search.called


@respx.mock
async def test_a_mapped_permid_naming_another_lei_falls_back_to_the_search(
    keyed, tmp_path: Path
) -> None:
    _build(tmp_path, "permid-lei", "LEI,PermID", [f"{_LEI},999"])
    respx.get("https://permid.org/1-999").mock(
        return_value=httpx.Response(200, json={"@id": "x", "tr-org:hasLEI": OTHER})
    )
    search = respx.get(SEARCH).mock(
        return_value=httpx.Response(
            200, json={"result": {"organizations": {"entities": [{"@id": ORG}]}}}
        )
    )
    respx.get(ORG).mock(return_value=httpx.Response(200, json=_ORG))
    respx.get(QUOTE).mock(return_value=httpx.Response(200, json=_QUOTE))

    got = await listing.fetch_listing(_LEI)

    assert search.called
    assert got is not None and got["status"] == "listed"
    assert got["matched_via"] == listing.MATCHED_VIA_SEARCH


@respx.mock
async def test_without_the_file_the_search_runs_as_before(keyed) -> None:
    search = respx.get(SEARCH).mock(
        return_value=httpx.Response(
            200, json={"result": {"organizations": {"entities": [{"@id": ORG}]}}}
        )
    )
    respx.get(ORG).mock(return_value=httpx.Response(200, json=_ORG))
    respx.get(QUOTE).mock(return_value=httpx.Response(200, json=_QUOTE))

    got = await listing.fetch_listing(_LEI)

    assert search.called
    assert got is not None and got["matched_via"] == listing.MATCHED_VIA_SEARCH


# ---------------------------------------------------------------------------
# One report names one PermID (the ticket "One report can name two different
# PermIDs for a company LSEG lists twice", 7 Dec 2026)
# ---------------------------------------------------------------------------

# American Engineering Corporation(OKINAWA): the file pairs the LEI with two
# PermIDs; GLEIF's live record carries 4298529441; PermID's search answered
# 5083480227, so the GLEIF statement and the listing named two organisations.
AEC = "3538003VFXTSG5S5PI06"
AEC_GLEIF = "4298529441"
AEC_OTHER = "5083480227"


def _org(permid: str, lei: str) -> dict:
    return {"@id": f"https://permid.org/1-{permid}", "tr-org:hasLEI": lei}


@respx.mock
async def test_an_ambiguous_file_reads_the_permid_gleif_names(keyed, tmp_path: Path) -> None:
    _build(tmp_path, "permid-lei", "LEI,PermID", [f"{AEC},{AEC_OTHER}", f"{AEC},{AEC_GLEIF}"])
    search = respx.get(SEARCH).mock(return_value=httpx.Response(500))
    other = respx.get(f"https://permid.org/1-{AEC_OTHER}").mock(
        return_value=httpx.Response(200, json=_org(AEC_OTHER, AEC))
    )
    respx.get(f"https://permid.org/1-{AEC_GLEIF}").mock(
        return_value=httpx.Response(200, json=_org(AEC_GLEIF, AEC))
    )

    got = await listing.fetch_listing(AEC, gleif_permid=AEC_GLEIF)

    assert got is not None and got["status"] == "not_listed"
    assert got["organisation"]["permid"] == AEC_GLEIF
    assert got["matched_via"] == listing.MATCHED_VIA_MAPPING
    assert "note" not in got and "gleif_permid" not in got
    assert not search.called and not other.called


@respx.mock
async def test_without_the_file_gleifs_record_is_still_read_first(keyed) -> None:
    search = respx.get(SEARCH).mock(return_value=httpx.Response(500))
    respx.get(f"https://permid.org/1-{AEC_GLEIF}").mock(
        return_value=httpx.Response(200, json=_org(AEC_GLEIF, AEC))
    )

    got = await listing.fetch_listing(AEC, gleif_permid=AEC_GLEIF)

    assert got is not None and got["organisation"]["permid"] == AEC_GLEIF
    assert got["matched_via"] == listing.MATCHED_VIA_GLEIF_RECORD
    assert not search.called


@respx.mock
async def test_a_difference_from_gleif_is_said_never_silent(keyed) -> None:
    respx.get(f"https://permid.org/1-{AEC_GLEIF}").mock(
        return_value=httpx.Response(200, json=_org(AEC_GLEIF, OTHER))
    )
    respx.get(SEARCH).mock(
        return_value=httpx.Response(
            200,
            json={"result": {"organizations": {"entities": [
                {"@id": f"https://permid.org/1-{AEC_GLEIF}"},
                {"@id": f"https://permid.org/1-{AEC_OTHER}"},
            ]}}},
        )
    )
    respx.get(f"https://permid.org/1-{AEC_OTHER}").mock(
        return_value=httpx.Response(200, json=_org(AEC_OTHER, AEC))
    )

    got = await listing.fetch_listing(AEC, gleif_permid=AEC_GLEIF)

    assert got is not None and got["organisation"]["permid"] == AEC_OTHER
    assert got["matched_via"] == listing.MATCHED_VIA_SEARCH
    assert got["gleif_permid"] == AEC_GLEIF
    assert AEC_GLEIF in got["note"] and AEC_OTHER in got["note"]


@respx.mock
async def test_a_cached_listing_naming_another_organisation_is_read_again(keyed) -> None:
    from opencheck.cache import Cache

    stale = listing._unlisted(AEC, datetime.now(timezone.utc).date(), AEC_OTHER)
    stale["matched_via"] = listing.MATCHED_VIA_SEARCH
    Cache().put(f"permid/listing/{AEC}", stale)
    respx.get(f"https://permid.org/1-{AEC_GLEIF}").mock(
        return_value=httpx.Response(200, json=_org(AEC_GLEIF, AEC))
    )

    got = await listing.fetch_listing(AEC, gleif_permid=AEC_GLEIF)
    assert got is not None and got["organisation"]["permid"] == AEC_GLEIF

    # Without GLEIF's PermID the cached answer stands, as before.
    assert (await listing.fetch_listing(AEC))["organisation"]["permid"] == AEC_GLEIF


def test_the_listing_reads_the_permid_the_gleif_statement_publishes() -> None:
    bundle = {"record": {"attributes": {"permid": AEC_GLEIF}}}
    assert listing.gleif_permid_of(bundle) == AEC_GLEIF
    assert listing.gleif_permid_of({"record": {"attributes": {"permid": [AEC_GLEIF]}}}) == AEC_GLEIF
    assert listing.gleif_permid_of({"record": {"attributes": {}}}) is None
    assert listing.gleif_permid_of(None) is None
