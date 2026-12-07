"""Unit tests for the Climate TRACE / GEM adapter (offline / stub paths)."""

from __future__ import annotations

import csv
import io
import zipfile
from pathlib import Path
from unittest.mock import patch

import pytest

from opencheck.sources.climatetrace import (
    ClimateTRACEAdapter,
    _load_gleif_gem_mapping,
    _parse_emissions,
    _parse_parents,
    _stub_bundle,
)
from opencheck.sources.base import SearchKind


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_gem_zip(
    tmp_path: Path,
    rows: list[dict],
    rel_rows: list[dict] | None = None,
    asset_rows: list[dict] | None = None,
) -> Path:
    """Create a minimal GEM ownership.zip under *tmp_path* and return its path.

    Optionally include the entity-relationship and entity-asset CSVs that real
    releases ship alongside the entities CSV.
    """
    gem_dir = tmp_path / "gem"
    gem_dir.mkdir(parents=True, exist_ok=True)
    zip_path = gem_dir / "ownership.zip"

    fieldnames = [
        "Entity ID",
        "Full Name",
        "Global Legal Entity Identifier Index",
        "Headquarters Country",
        "Entity Type",
        "Gem parents IDs",
        "Gem parents",
    ]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    for row in rows:
        writer.writerow({f: row.get(f, "") for f in fieldnames})

    def _csv_text(fields: list[str], data: list[dict]) -> str:
        b = io.StringIO()
        w = csv.DictWriter(b, fieldnames=fields)
        w.writeheader()
        for r in data:
            w.writerow({f: r.get(f, "") for f in fields})
        return b.getvalue()

    with zipfile.ZipFile(zip_path, "w") as zf:
        # Use a dated filename like real GEM releases (e.g. ownership_all_entities_020626.csv)
        zf.writestr("ownership_all_entities_test.csv", buf.getvalue())
        if rel_rows is not None:
            zf.writestr(
                "ownership_all_entity_relationships_test.csv",
                _csv_text(
                    [
                        "subject_entity_id",
                        "subject_name",
                        "owner_entity_id",
                        "owner_name",
                        "percent_of_ownership",
                        "data_source_url",
                    ],
                    rel_rows,
                ),
            )
        if asset_rows is not None:
            zf.writestr(
                "ownership_all_entity_asset_relationships_test.csv",
                _csv_text(
                    [
                        "source_id",
                        "source_name",
                        "immediate_source_owner_entity_id",
                        "immediate_source_owner",
                        "source_sector",
                        "source_subsector",
                    ],
                    asset_rows,
                ),
            )

    return zip_path


@pytest.fixture(autouse=True)
def _no_gleif_gem_mapping_download(monkeypatch):
    """The index tests build from a temp data root that holds no GLEIF
    GEM↔LEI mapping, and ``_ensure_gleif_gem_data`` downloaded it from
    mapping.gleif.org whenever it was absent (Phase 266). A test that needs
    the mapping seeds the zip itself; the loader still reads what is there."""
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(_ct_mod, "_ensure_gleif_gem_data", lambda: None)


def _reset_indexes() -> None:
    import opencheck.sources.climatetrace as _ct_mod

    _ct_mod._lei_index = None
    _ct_mod._entity_index = None
    _ct_mod._rel_children = None
    _ct_mod._asset_index = None
    _ct_mod._rel_owners = None


# ---------------------------------------------------------------------------
# _parse_emissions
# ---------------------------------------------------------------------------


def test_parse_emissions_v7_structured_response() -> None:
    """Primary path: real Climate TRACE v7 API shape."""
    payload = {
        "totals": {
            "summaries": [
                {"gas": "co2e_100yr", "emissionsQuantity": 345_183_438.27, "percentage": 100}
            ]
        },
        "sectors": {
            "summaries": [
                {"sector": "fossil-fuel-operations", "gas": "co2e_100yr", "emissionsQuantity": 333_224_762.65},
                {"sector": "power", "gas": "co2e_100yr", "emissionsQuantity": 1_386_099.9},
                {"sector": "manufacturing", "gas": "co2e_100yr", "emissionsQuantity": 10_572_575.71},
            ]
        },
    }
    result = _parse_emissions(payload)
    assert result["total_co2e_tonnes"] == pytest.approx(345_183_438.27)
    assert result["by_sector"]["fossil-fuel-operations"] == pytest.approx(333_224_762.65)
    assert result["by_sector"]["power"] == pytest.approx(1_386_099.9)
    assert result["year"] == 2024


def test_parse_emissions_v7_ignores_non_co2e_summaries() -> None:
    """Only the co2e_100yr gas summary is used for the total."""
    payload = {
        "totals": {
            "summaries": [
                {"gas": "ch4", "emissionsQuantity": 9_999_999},
                {"gas": "co2e_100yr", "emissionsQuantity": 500_000},
            ]
        },
        "sectors": {"summaries": []},
    }
    result = _parse_emissions(payload)
    assert result["total_co2e_tonnes"] == pytest.approx(500_000)


def test_parse_emissions_legacy_list_of_rows() -> None:
    """Fallback: pre-v7 flat-list shape still works."""
    rows = [
        {"emissions_quantity": "1000000", "sector": "oil-and-gas"},
        {"emissions_quantity": "500000", "sector": "coal"},
    ]
    result = _parse_emissions(rows)
    assert result["total_co2e_tonnes"] == pytest.approx(1_500_000)
    assert result["by_sector"]["oil-and-gas"] == pytest.approx(1_000_000)
    assert result["by_sector"]["coal"] == pytest.approx(500_000)
    assert result["year"] == 2024


def test_parse_emissions_legacy_dict_with_emissions_key() -> None:
    payload = {
        "emissions": [
            {"emissions_quantity": "200000", "sector": "power"},
        ]
    }
    result = _parse_emissions(payload)
    assert result["total_co2e_tonnes"] == pytest.approx(200_000)


def test_parse_emissions_empty_returns_zero() -> None:
    result = _parse_emissions([])
    assert result["total_co2e_tonnes"] == 0.0


def test_parse_emissions_bad_value_is_skipped() -> None:
    rows = [{"emissions_quantity": "not-a-number", "sector": "unknown"}]
    result = _parse_emissions(rows)
    assert result["total_co2e_tonnes"] == 0.0


# ---------------------------------------------------------------------------
# _parse_parents
# ---------------------------------------------------------------------------


def test_parse_parents_single_parent() -> None:
    row = {
        "Gem parents IDs": "E100000000001",
        "Gem parents": "Acme Corp",
    }
    parents = _parse_parents(row)
    assert len(parents) == 1
    assert parents[0]["entity_id"] == "E100000000001"
    assert parents[0]["name"] == "Acme Corp"


def test_parse_parents_multiple_parents_semicolon_delimited() -> None:
    row = {
        "Gem parents IDs": "E100000000001;E100000000002",
        "Gem parents": "Acme Corp;Beta Industries",
    }
    parents = _parse_parents(row)
    assert len(parents) == 2
    assert parents[1]["entity_id"] == "E100000000002"


def test_parse_parents_empty_returns_empty_list() -> None:
    assert _parse_parents({}) == []


def test_parse_parents_strips_share_brackets() -> None:
    """GEM embeds shares in both columns: 'E1000… [55.0%]' / 'Vivant Corp [55.0%]'."""
    row = {
        "Gem parents IDs": "E100000000817 [55.0%]",
        "Gem parents": "Vivant Corp [55.0%]",
    }
    parents = _parse_parents(row)
    assert len(parents) == 1
    assert parents[0]["entity_id"] == "E100000000817"
    assert parents[0]["name"] == "Vivant Corp"
    assert parents[0]["share"] == pytest.approx(55.0)


def test_parse_parents_share_without_decimal() -> None:
    row = {
        "Gem parents IDs": "E100002017082 [100%]",
        "Gem parents": "1 Thing Investments SA [100%]",
    }
    parents = _parse_parents(row)
    assert parents[0]["entity_id"] == "E100002017082"
    assert parents[0]["share"] == pytest.approx(100.0)


def test_parse_parents_multiple_with_shares() -> None:
    row = {
        "Gem parents IDs": "E100000000651 [50.0%]; E100000001982 [50.0%]",
        "Gem parents": "Mitsui & Co Ltd [50.0%]; The Chugoku Electric Power Co Inc [50.0%]",
    }
    parents = _parse_parents(row)
    assert len(parents) == 2
    assert parents[0]["entity_id"] == "E100000000651"
    assert parents[0]["name"] == "Mitsui & Co Ltd"
    assert parents[1]["entity_id"] == "E100000001982"
    assert parents[1]["share"] == pytest.approx(50.0)


def test_parse_parents_no_share_is_none() -> None:
    row = {"Gem parents IDs": "E100002016820", "Gem parents": "Plain Parent Ltd"}
    parents = _parse_parents(row)
    assert parents[0]["entity_id"] == "E100002016820"
    assert parents[0]["share"] is None


# ---------------------------------------------------------------------------
# _stub_bundle
# ---------------------------------------------------------------------------


def test_stub_bundle_shape() -> None:
    bundle = _stub_bundle(
        entity_id="E100000001096",
        gem_row={"Full Name": "BP p.l.c.", "Gem parents IDs": "", "Gem parents": ""},
        lei="213800LH1BZH3DI6G760",
    )
    assert bundle["source_id"] == "climatetrace"
    assert bundle["entity_id"] == "E100000001096"
    assert bundle["entity_name"] == "BP p.l.c."
    assert bundle["is_stub"] is True
    assert bundle["emissions"] == {}


# ---------------------------------------------------------------------------
# ClimateTRACEAdapter.info
# ---------------------------------------------------------------------------


def test_adapter_info_category_is_esg(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    from opencheck.config import get_settings

    get_settings.cache_clear()
    try:
        adapter = ClimateTRACEAdapter()
        assert adapter.info.category == "esg"
        assert adapter.info.id == "climatetrace"
        assert adapter.info.requires_api_key is False
        assert SearchKind.ENTITY in adapter.info.supports
        assert SearchKind.PERSON not in adapter.info.supports
    finally:
        get_settings.cache_clear()


# ---------------------------------------------------------------------------
# LEI → entity lookup via GEM index
# ---------------------------------------------------------------------------


def test_fetch_by_lei_returns_none_for_unknown_lei(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    _make_gem_zip(tmp_path, [])
    from opencheck.config import get_settings
    from opencheck.sources.climatetrace import _lei_index, _entity_index
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _ct_mod._lei_index = None
    _ct_mod._entity_index = None
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        result = asyncio.run(
            adapter.fetch_by_lei("XXXXXXXXXXXXXXXXXXXX")
        )
        assert result is None
    finally:
        get_settings.cache_clear()
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


def test_fetch_by_lei_returns_stub_when_live_disabled(tmp_path, monkeypatch) -> None:
    """When live is disabled and LEI is in the GEM index, return stub bundle."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    _make_gem_zip(
        tmp_path,
        [
            {
                "Entity ID": "E100000001096",
                "Full Name": "BP p.l.c.",
                "Global Legal Entity Identifier Index": "213800LH1BZH3DI6G760",
                "Headquarters Country": "GBR",
                "Gem parents IDs": "",
                "Gem parents": "",
            }
        ],
    )

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _ct_mod._lei_index = None
    _ct_mod._entity_index = None
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        result = asyncio.run(
            adapter.fetch_by_lei("213800LH1BZH3DI6G760")
        )
        assert result is not None
        assert result["entity_id"] == "E100000001096"
        assert result["entity_name"] == "BP p.l.c."
        assert result["is_stub"] is True
    finally:
        get_settings.cache_clear()
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


def test_gem_index_maps_multiple_leis(tmp_path, monkeypatch) -> None:
    """Multiple entities in the CSV each get their own LEI index entry."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    _make_gem_zip(
        tmp_path,
        [
            {
                "Entity ID": "E100000000001",
                "Full Name": "Alpha Energy Ltd",
                "Global Legal Entity Identifier Index": "AAAABBBBCCCCDDDDEEEE",
                "Headquarters Country": "DEU",
                "Gem parents IDs": "",
                "Gem parents": "",
            },
            {
                "Entity ID": "E100000000002",
                "Full Name": "Beta Coal Inc",
                "Global Legal Entity Identifier Index": "FFFFGGGGHHHHIIIIJJJJ",
                "Headquarters Country": "USA",
                "Gem parents IDs": "",
                "Gem parents": "",
            },
        ],
    )

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _ct_mod._lei_index = None
    _ct_mod._entity_index = None
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()

        r1 = asyncio.run(
            adapter.fetch_by_lei("AAAABBBBCCCCDDDDEEEE")
        )
        r2 = asyncio.run(
            adapter.fetch_by_lei("FFFFGGGGHHHHIIIIJJJJ")
        )
        assert r1 is not None and r1["entity_id"] == "E100000000001"
        assert r2 is not None and r2["entity_id"] == "E100000000002"
    finally:
        get_settings.cache_clear()
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


def test_gem_index_skips_not_found_lei(tmp_path, monkeypatch) -> None:
    """Rows where the LEI column says 'not found' are excluded from the index."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    _make_gem_zip(
        tmp_path,
        [
            {
                "Entity ID": "E100000000099",
                "Full Name": "Mystery Corp",
                "Global Legal Entity Identifier Index": "not found",
                "Headquarters Country": "FRA",
                "Gem parents IDs": "",
                "Gem parents": "",
            }
        ],
    )

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _ct_mod._lei_index = None
    _ct_mod._entity_index = None
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        result = asyncio.run(
            adapter.fetch_by_lei("NOTFOUNDXXXXXXXXXXX0")
        )
        assert result is None
    finally:
        get_settings.cache_clear()
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


# ---------------------------------------------------------------------------
# Ownership summary (entity-relationship + entity-asset indexes)
# ---------------------------------------------------------------------------


def test_ownership_summary_counts_direct_and_group_assets(tmp_path, monkeypatch) -> None:
    """Group counts walk the entity→entity graph; direct counts don't."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    _make_gem_zip(
        tmp_path,
        rows=[
            {"Entity ID": "E1", "Full Name": "Parent Plc"},
            {"Entity ID": "E2", "Full Name": "Sub One Ltd"},
            {"Entity ID": "E3", "Full Name": "Sub Two Ltd"},
        ],
        rel_rows=[
            # E1 owns E2 (60%), E2 owns E3 (100%) — two-hop chain.
            {"subject_entity_id": "E2", "subject_name": "Sub One Ltd",
             "owner_entity_id": "E1", "owner_name": "Parent Plc",
             "percent_of_ownership": "60.0"},
            {"subject_entity_id": "E3", "subject_name": "Sub Two Ltd",
             "owner_entity_id": "E2", "owner_name": "Sub One Ltd",
             "percent_of_ownership": "100.0"},
        ],
        asset_rows=[
            {"source_id": "A1", "source_name": "Plant One",
             "immediate_source_owner_entity_id": "E1",
             "source_sector": "power", "source_subsector": "electricity-generation"},
            {"source_id": "A2", "source_name": "Plant Two",
             "immediate_source_owner_entity_id": "E2",
             "source_sector": "power", "source_subsector": "electricity-generation"},
            {"source_id": "A3", "source_name": "Mine One",
             "immediate_source_owner_entity_id": "E3",
             "source_sector": "fossil-fuel-operations", "source_subsector": "coal-mining"},
            # Duplicate asset row for A3 — must not be double counted.
            {"source_id": "A3", "source_name": "Mine One",
             "immediate_source_owner_entity_id": "E3",
             "source_sector": "fossil-fuel-operations", "source_subsector": "coal-mining"},
        ],
    )

    from opencheck.config import get_settings
    from opencheck.sources.climatetrace import _ownership_summary

    get_settings.cache_clear()
    _reset_indexes()
    try:
        summary = _ownership_summary("E1")
        assert summary["direct_asset_count"] == 1
        assert summary["group_asset_count"] == 3   # A1 + A2 + A3, deduped
        assert summary["subsidiary_count"] == 2    # E2 + E3 (transitive)
        assert summary["group_assets_by_sector"] == {
            "power": 2,
            "fossil-fuel-operations": 1,
        }
        assert summary["direct_subsidiaries"][0]["entity_id"] == "E2"
        assert summary["direct_subsidiaries"][0]["percent"] == pytest.approx(60.0)

        leaf = _ownership_summary("E3")
        assert leaf["direct_asset_count"] == 1
        assert leaf["group_asset_count"] == 1
        assert leaf["subsidiary_count"] == 0
    finally:
        get_settings.cache_clear()
        _reset_indexes()


def test_ownership_summary_is_cycle_safe(tmp_path, monkeypatch) -> None:
    """Cross-shareholding cycles (E1 ↔ E2) must not loop forever."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")

    _make_gem_zip(
        tmp_path,
        rows=[{"Entity ID": "E1", "Full Name": "A"}, {"Entity ID": "E2", "Full Name": "B"}],
        rel_rows=[
            {"subject_entity_id": "E2", "owner_entity_id": "E1",
             "percent_of_ownership": "50.0"},
            {"subject_entity_id": "E1", "owner_entity_id": "E2",
             "percent_of_ownership": "50.0"},
        ],
        asset_rows=[
            {"source_id": "A1", "immediate_source_owner_entity_id": "E2",
             "source_sector": "power"},
        ],
    )

    from opencheck.config import get_settings
    from opencheck.sources.climatetrace import _ownership_summary

    get_settings.cache_clear()
    _reset_indexes()
    try:
        summary = _ownership_summary("E1")
        assert summary["subsidiary_count"] == 1
        assert summary["group_asset_count"] == 1
    finally:
        get_settings.cache_clear()
        _reset_indexes()


def test_ownership_summary_empty_without_relationship_csvs(tmp_path, monkeypatch) -> None:
    """Older zips without the relationship CSVs degrade to zero counts."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")

    _make_gem_zip(tmp_path, rows=[{"Entity ID": "E1", "Full Name": "A"}])

    from opencheck.config import get_settings
    from opencheck.sources.climatetrace import _ownership_summary

    get_settings.cache_clear()
    _reset_indexes()
    try:
        summary = _ownership_summary("E1")
        assert summary["direct_asset_count"] == 0
        assert summary["group_asset_count"] == 0
        assert summary["subsidiary_count"] == 0
    finally:
        get_settings.cache_clear()
        _reset_indexes()


def test_stub_bundle_includes_ownership_summary(tmp_path, monkeypatch) -> None:
    """fetch_by_lei stub path carries the ownership summary."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    _make_gem_zip(
        tmp_path,
        rows=[
            {
                "Entity ID": "E100000001096",
                "Full Name": "BP p.l.c.",
                "Global Legal Entity Identifier Index": "213800LH1BZH3DI6G760",
                "Headquarters Country": "GBR",
            }
        ],
        rel_rows=[],
        asset_rows=[
            {"source_id": "A9", "immediate_source_owner_entity_id": "E100000001096",
             "source_sector": "fossil-fuel-operations"},
        ],
    )

    from opencheck.config import get_settings

    get_settings.cache_clear()
    _reset_indexes()
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        result = asyncio.run(
            adapter.fetch_by_lei("213800LH1BZH3DI6G760")
        )
        assert result is not None
        assert result["ownership"]["direct_asset_count"] == 1
        assert result["ownership"]["group_asset_count"] == 1
    finally:
        get_settings.cache_clear()
        _reset_indexes()


# ---------------------------------------------------------------------------
# GEOT project portfolio artifact
# ---------------------------------------------------------------------------


def test_geot_projects_loads_shipped_artifact() -> None:
    """The committed geot_projects.json.gz parses and has sane meta."""
    import opencheck.sources.climatetrace as _ct_mod

    _ct_mod._geot_data = None
    try:
        data = _ct_mod._get_geot_data()
        assert data["meta"]["control_threshold_pct"] == 50.0
        assert data["meta"]["entity_count"] == len(data["entities"]) > 10_000
        # Every record: total = [live, operating, controlled] with
        # controlled ≤ live and operating ≤ live; trackers sum to total live.
        sample = list(data["entities"].items())[:200]
        for _eid, rec in sample:
            live, operating, controlled = rec["total"]
            assert operating <= live and controlled <= live
            assert sum(v[0] for v in rec["trackers"].values()) == live
    finally:
        _ct_mod._geot_data = None


def test_geot_projects_for_known_parent() -> None:
    """BP plc (E100000001096) is a GEOT parent with live projects."""
    import opencheck.sources.climatetrace as _ct_mod

    _ct_mod._geot_data = None
    try:
        rec = _ct_mod._geot_projects("E100000001096")
        assert rec is not None
        live, operating, controlled = rec["total"]
        assert live > 0 and operating > 0
        assert "meta" in rec and rec["meta"]["release"]
    finally:
        _ct_mod._geot_data = None


def test_geot_artifact_entity_status_section() -> None:
    """The committed artifact carries the entity_status section (August 2026+).

    Guards the artifact shape the Phase 142 adapter work consumes: records are
    status-flagged (dissolved/amalgamated) and/or joint ventures; successor
    fields appear only alongside a status; successor LEIs are valid 20-char
    codes; URLs are real lists, not GEM's stringified-Python-list cells.
    """
    import opencheck.sources.climatetrace as _ct_mod

    _ct_mod._geot_data = None
    try:
        data = _ct_mod._get_geot_data()
        status = data.get("entity_status") or {}
        assert data["meta"]["entity_status_count"] == len(status) > 100
        assert any(r.get("merged_into_lei") for r in status.values())
        for eid, rec in status.items():
            assert eid.startswith("E")
            assert rec.get("status") in ("dissolved", "amalgamated") or rec.get("jv") is True
            if "merged_into" in rec:
                # Successors ride with amalgamated entities, and occasionally
                # with dissolved ones — but never without a status.
                assert rec.get("status") in ("dissolved", "amalgamated")
                assert not rec["merged_into"].endswith(".0")  # float artifact stripped
            for key in ("merged_into_name", "merged_into_lei"):
                assert key not in rec or rec.get("merged_into")
            lei = rec.get("merged_into_lei")
            assert lei is None or (len(lei) == 20 and lei == lei.upper())
            urls = rec.get("urls")
            assert urls is None or (
                isinstance(urls, list)
                and all(not u.startswith("[") for u in urls)
            )
    finally:
        _ct_mod._geot_data = None


def test_geot_projects_none_for_unknown_entity() -> None:
    import opencheck.sources.climatetrace as _ct_mod

    _ct_mod._geot_data = None
    try:
        assert _ct_mod._geot_projects("E000000000000") is None
    finally:
        _ct_mod._geot_data = None


def test_geot_projects_missing_artifact_degrades(tmp_path, monkeypatch) -> None:
    """A missing artifact yields empty data, not an exception."""
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(_ct_mod, "_GEOT_PROJECTS_PATH", tmp_path / "absent.json.gz")
    _ct_mod._geot_data = None
    try:
        assert _ct_mod._geot_projects("E100000001096") is None
    finally:
        _ct_mod._geot_data = None


def test_stub_bundle_carries_geot_projects(tmp_path, monkeypatch) -> None:
    """fetch_by_lei stub path includes the projects summary for GEOT parents."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    _make_gem_zip(
        tmp_path,
        rows=[
            {
                "Entity ID": "E100000001096",
                "Full Name": "BP p.l.c.",
                "Global Legal Entity Identifier Index": "213800LH1BZH3DI6G760",
                "Headquarters Country": "GBR",
            }
        ],
    )
    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _reset_indexes()
    _ct_mod._geot_data = None
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        result = asyncio.run(adapter.fetch_by_lei("213800LH1BZH3DI6G760"))
        assert result is not None
        assert result["projects"] is not None
        assert result["projects"]["total"][0] > 0
    finally:
        get_settings.cache_clear()
        _reset_indexes()
        _ct_mod._geot_data = None


# ---------------------------------------------------------------------------
# Entity status — dissolved / amalgamated / joint venture (August 2026 GEOT)
# ---------------------------------------------------------------------------


def test_row_entity_status_parses_new_columns() -> None:
    """CSV-row fallback: strips the '.0' float suffix, parses list-URLs, and
    resolves the successor's name and LEI from the entities index."""
    import opencheck.sources.climatetrace as _ct_mod

    _ct_mod._lei_index = {}
    _ct_mod._entity_index = {
        "E100001014363": {
            "Entity ID": "E100001014363",
            "Full Name": "Delek Logistics Partners LP",
            "Global Legal Entity Identifier Index": "549300UVYITDIU51P724",
        }
    }
    try:
        rec = _ct_mod._row_entity_status(
            {
                "Entity Status": "amalgamated",
                "Merged Into": "E100001014363.0",
                "Entity Status Data Source URL": "['https://a.example', 'https://b.example']",
                "Joint Venture": "False",
            }
        )
        assert rec == {
            "status": "amalgamated",
            "merged_into": "E100001014363",
            "merged_into_name": "Delek Logistics Partners LP",
            "merged_into_lei": "549300UVYITDIU51P724",
            "urls": ["https://a.example", "https://b.example"],
        }
    finally:
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


_STATUS_URL_CELLS = [
    # August 2026: a stringified Python list.
    ("['https://a.example', 'https://b.example']", ["https://a.example", "https://b.example"]),
    # September 2026: one semicolon-delimited string.
    ("https://a.example; https://b.example", ["https://a.example", "https://b.example"]),
    ("['https://a.example; https://b.example']", ["https://a.example", "https://b.example"]),
    ("https://a.example", ["https://a.example"]),
    ("", []),
    (None, []),
    # Same URL twice (either wrapper) is one piece of evidence.
    ("https://a.example; https://a.example", ["https://a.example"]),
]


@pytest.mark.parametrize("cell,expected", _STATUS_URL_CELLS)
def test_status_urls_read_both_published_formats(cell, expected) -> None:
    """A multi-URL cell is split, never served as one unopenable string."""
    import opencheck.sources.climatetrace as _ct_mod

    assert _ct_mod._parse_status_urls(cell) == expected


@pytest.mark.parametrize("cell,expected", _STATUS_URL_CELLS)
def test_status_url_parsers_agree_across_the_two_carriers(cell, expected) -> None:
    """The adapter (CSV) and the build script (xlsx) read the cell alike.

    They are separate implementations — the script is standalone tooling and
    must not import the backend — so nothing but this test stops them
    drifting when GEM changes the format again.
    """
    import importlib.util
    from pathlib import Path

    import opencheck.sources.climatetrace as _ct_mod

    script = Path(__file__).resolve().parent.parent / "scripts" / "build_geot_projects.py"
    spec = importlib.util.spec_from_file_location("_build_geot_projects", script)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module._parse_status_urls(cell) == expected
    assert module._parse_status_urls(cell) == _ct_mod._parse_status_urls(cell)


def test_row_entity_status_dangling_successor_keeps_bare_id() -> None:
    import opencheck.sources.climatetrace as _ct_mod

    _ct_mod._lei_index = {}
    _ct_mod._entity_index = {}
    try:
        rec = _ct_mod._row_entity_status(
            {"Entity Status": "dissolved", "Merged Into": "E100002009178.0"}
        )
        assert rec == {"status": "dissolved", "merged_into": "E100002009178"}
    finally:
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


def test_row_entity_status_jv_true_and_unknown() -> None:
    """JV 'True' is a record on its own; the literal 'Unknown' is not."""
    import opencheck.sources.climatetrace as _ct_mod

    assert _ct_mod._row_entity_status({"Joint Venture": "True"}) == {"jv": True}
    assert _ct_mod._row_entity_status({"Joint Venture": "Unknown"}) is None


def test_row_entity_status_none_for_active_and_old_schema() -> None:
    """Active entities and pre-August-2026 rows (no columns) yield None."""
    import opencheck.sources.climatetrace as _ct_mod

    assert _ct_mod._row_entity_status({"Entity Status": "", "Joint Venture": "False"}) is None
    assert _ct_mod._row_entity_status({"Entity ID": "E1", "Full Name": "X"}) is None


def test_entity_status_prefers_artifact_over_row() -> None:
    """The curated artifact record wins; the CSV row covers unlisted entities."""
    import opencheck.sources.climatetrace as _ct_mod

    _ct_mod._geot_data = {
        "meta": {},
        "entities": {},
        "entity_status": {"E1": {"status": "amalgamated", "merged_into": "E2"}},
    }
    try:
        art = _ct_mod._entity_status("E1", {"Entity Status": "dissolved"})
        assert art == {"status": "amalgamated", "merged_into": "E2"}
        fallback = _ct_mod._entity_status("E3", {"Joint Venture": "True"})
        assert fallback == {"jv": True}
        assert _ct_mod._entity_status("E4", {}) is None
    finally:
        _ct_mod._geot_data = None


def test_stub_bundle_carries_entity_status(tmp_path, monkeypatch) -> None:
    """fetch_by_lei stub path includes the artifact's entity_status record."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    _make_gem_zip(
        tmp_path,
        rows=[
            {
                "Entity ID": "E100001013982",
                "Full Name": "3Bear Energy LLC",
                "Global Legal Entity Identifier Index": "AAAAAAAAAAAAAAAAAA03",
                "Headquarters Country": "USA",
            }
        ],
    )
    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _reset_indexes()
    _ct_mod._geot_data = {
        "meta": {},
        "entities": {},
        "entity_status": {
            "E100001013982": {
                "status": "amalgamated",
                "merged_into": "E100001014363",
                "merged_into_name": "Delek Logistics Partners LP",
                "merged_into_lei": "549300UVYITDIU51P724",
            }
        },
    }
    try:
        import asyncio

        adapter = ClimateTRACEAdapter()
        result = asyncio.run(adapter.fetch_by_lei("AAAAAAAAAAAAAAAAAA03"))
        assert result is not None
        assert result["entity_status"]["status"] == "amalgamated"
        assert result["entity_status"]["merged_into_lei"] == "549300UVYITDIU51P724"
    finally:
        get_settings.cache_clear()
        _reset_indexes()
        _ct_mod._geot_data = None


# ---------------------------------------------------------------------------
# Startup cache warm-up
# ---------------------------------------------------------------------------


def test_warm_caches_builds_all_indexes(tmp_path, monkeypatch) -> None:
    """warm_caches() populates every lazy index in one call and returns
    stats; with a pre-seeded zip it needs no network."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    _make_gem_zip(
        tmp_path,
        rows=[{
            "Entity ID": "E1", "Full Name": "A",
            "Global Legal Entity Identifier Index": "AAAABBBBCCCCDDDDEEEE",
        }],
        rel_rows=[], asset_rows=[],
    )
    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _reset_indexes()
    try:
        stats = _ct_mod.warm_caches()
        assert stats["entities"] == 1
        assert stats["lei_mappings"] >= 1
        assert stats["geot_entities"] > 10_000  # committed artifact
        # Indexes are now hot — module singletons populated.
        assert _ct_mod._lei_index is not None
        assert _ct_mod._rel_children is not None
    finally:
        get_settings.cache_clear()
        _reset_indexes()
        _ct_mod._geot_data = None


def test_lifespan_warmup_is_nonfatal(monkeypatch, tmp_path) -> None:
    """App startup must survive a warm-up failure (lazy fallback remains)."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")

    import opencheck.sources.climatetrace as _ct_mod

    def boom() -> dict:
        raise RuntimeError("warm-up exploded")

    monkeypatch.setattr(_ct_mod, "warm_caches", boom)
    # The suite turns the boot warm-up off (Phase 266); this test is about
    # the warm-up, so it turns it back on, with every other download stubbed.
    monkeypatch.setenv("OPENCHECK_WARM_CACHES_ON_START", "1")
    from tests.test_offline_suite import stub_every_warm_up

    stub_every_warm_up(monkeypatch, keep=("climatetrace",))
    from opencheck.config import get_settings

    get_settings.cache_clear()

    from fastapi.testclient import TestClient
    from opencheck.app import app

    try:
        with TestClient(app) as client:  # context manager runs the lifespan
            r = client.get("/health")
            assert r.status_code == 200
    finally:
        get_settings.cache_clear()


# ---------------------------------------------------------------------------
# GCS-first data refresh
# ---------------------------------------------------------------------------


def test_ensure_gem_data_skips_network_when_zip_present(tmp_path, monkeypatch) -> None:
    """A pre-seeded zip with no cached CSVs must not trigger any download."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    _make_gem_zip(tmp_path, rows=[])

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    try:
        with patch.object(_ct_mod, "_download_gem_csvs_from_gcs") as gcs_mock, \
             patch.object(_ct_mod.httpx, "Client") as client_mock:
            _ct_mod._ensure_gem_data()
            gcs_mock.assert_not_called()
            client_mock.assert_not_called()
    finally:
        get_settings.cache_clear()


def test_ensure_gem_data_prefers_gcs_when_nothing_on_disk(tmp_path, monkeypatch) -> None:
    """With no local data, the GCS bucket is tried before the GitHub zip."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    try:
        with patch.object(
            _ct_mod, "_download_gem_csvs_from_gcs", return_value=True
        ) as gcs_mock, patch.object(_ct_mod.httpx, "Client") as client_mock:
            _ct_mod._ensure_gem_data()
            gcs_mock.assert_called_once()
            client_mock.assert_not_called()  # no GitHub zip fallback needed
    finally:
        get_settings.cache_clear()


def test_ensure_gem_data_fresh_csv_short_circuits(tmp_path, monkeypatch) -> None:
    """A fresh cached entities CSV means no network access at all."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    try:
        csv_path = _ct_mod._gem_csv_path("entities")
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        csv_path.write_text("Entity ID,Full Name\nE1,Test Co\n")

        with patch.object(_ct_mod, "_download_gem_csvs_from_gcs") as gcs_mock:
            _ct_mod._ensure_gem_data()
            gcs_mock.assert_not_called()
    finally:
        get_settings.cache_clear()


def test_cached_gcs_csv_preferred_over_zip(tmp_path, monkeypatch) -> None:
    """When both a cached CSV and a zip exist, the CSV (newer release) wins."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    # Zip says "Old Name"; cached GCS CSV says "New Name".
    _make_gem_zip(
        tmp_path,
        rows=[{"Entity ID": "E1", "Full Name": "Old Name",
               "Global Legal Entity Identifier Index": "AAAABBBBCCCCDDDDEEEE"}],
    )
    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _reset_indexes()
    try:
        csv_path = _ct_mod._gem_csv_path("entities")
        csv_path.write_text(
            "Entity ID,Full Name,Global Legal Entity Identifier Index\n"
            "E1,New Name,AAAABBBBCCCCDDDDEEEE\n"
        )
        import asyncio
        adapter = ClimateTRACEAdapter()
        result = asyncio.run(
            adapter.fetch_by_lei("AAAABBBBCCCCDDDDEEEE")
        )
        assert result is not None
        assert result["entity_name"] == "New Name"
    finally:
        get_settings.cache_clear()
        _reset_indexes()


# ---------------------------------------------------------------------------
# Stub search path
# ---------------------------------------------------------------------------


def test_search_returns_stub_when_live_disabled(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    from opencheck.config import get_settings

    get_settings.cache_clear()
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        hits = asyncio.run(
            adapter.search("BP", SearchKind.ENTITY)
        )
        assert len(hits) == 1
        assert hits[0].is_stub is True
    finally:
        get_settings.cache_clear()


def _make_gleif_gem_zip(tmp_path: Path, rows: list[dict]) -> Path:
    """Create a minimal GLEIF GEM-to-LEI zip under *tmp_path* and return its path."""
    gem_dir = tmp_path / "gem"
    gem_dir.mkdir(parents=True, exist_ok=True)
    zip_path = gem_dir / "gleif-gem-lei.zip"

    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=["LEI", "GEM"])
    writer.writeheader()
    for row in rows:
        writer.writerow(row)

    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("LEI-GEM-20260520.csv", buf.getvalue())

    return zip_path


def test_search_returns_empty_for_person_kind(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    from opencheck.config import get_settings

    get_settings.cache_clear()
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        hits = asyncio.run(
            adapter.search("Shell", SearchKind.PERSON)
        )
        assert hits == []
    finally:
        get_settings.cache_clear()


# ---------------------------------------------------------------------------
# GLEIF-certified GEM mapping
# ---------------------------------------------------------------------------


def test_gleif_mapping_parses_two_column_csv(tmp_path, monkeypatch) -> None:
    """_load_gleif_gem_mapping() correctly parses a LEI,GEM CSV from the zip."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    import opencheck.sources.climatetrace as _ct_mod

    # Both are exactly 20-character LEIs
    _make_gleif_gem_zip(
        tmp_path,
        [
            {"LEI": "213800LH1BZH3DI6G760", "GEM": "E100000001096"},
            {"LEI": "AAAABBBBCCCCDDDDEEEE", "GEM": "E100000000001"},
        ],
    )
    mapping = _load_gleif_gem_mapping()
    assert mapping["213800LH1BZH3DI6G760"] == "E100000001096"
    assert mapping["AAAABBBBCCCCDDDDEEEE"] == "E100000000001"
    assert len(mapping) == 2


def test_gleif_mapping_overrides_gem_self_reported_lei(tmp_path, monkeypatch) -> None:
    """When GLEIF and GEM disagree on the LEI for an entity, GLEIF wins."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    # GEM CSV says entity E100000000042 has LEI "GEMREPORTED0000000001" (20 chars)
    _make_gem_zip(
        tmp_path,
        [
            {
                "Entity ID": "E100000000042",
                "Full Name": "Acme Energy Ltd",
                "Global Legal Entity Identifier Index": "GEMREPORTED000000001",
                "Headquarters Country": "GBR",
                "Gem parents IDs": "",
                "Gem parents": "",
            }
        ],
    )
    # GLEIF certified mapping assigns a different LEI "GLEIFCERTIFIED000001" (20 chars)
    _make_gleif_gem_zip(
        tmp_path,
        [{"LEI": "GLEIFCERTIFIED000001", "GEM": "E100000000042"}],
    )

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _ct_mod._lei_index = None
    _ct_mod._entity_index = None
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()

        # The GLEIF-certified LEI resolves to the entity
        r_gleif = asyncio.run(
            adapter.fetch_by_lei("GLEIFCERTIFIED000001")
        )
        assert r_gleif is not None
        assert r_gleif["entity_id"] == "E100000000042"
        assert r_gleif["entity_name"] == "Acme Energy Ltd"
    finally:
        get_settings.cache_clear()
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


def test_gleif_mapping_adds_new_lei_not_in_gem_csv(tmp_path, monkeypatch) -> None:
    """GLEIF mapping makes an entity findable by LEI even when GEM's CSV has no LEI."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    # GEM CSV has no LEI for this entity
    _make_gem_zip(
        tmp_path,
        [
            {
                "Entity ID": "E100000000099",
                "Full Name": "Mystery Corp",
                "Global Legal Entity Identifier Index": "not found",
                "Headquarters Country": "FRA",
                "Gem parents IDs": "",
                "Gem parents": "",
            }
        ],
    )
    # GLEIF certified mapping now provides the LEI (exactly 20 chars)
    _make_gleif_gem_zip(
        tmp_path,
        [{"LEI": "NEWLEIFROMGLEIF00001", "GEM": "E100000000099"}],
    )

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _ct_mod._lei_index = None
    _ct_mod._entity_index = None
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        result = asyncio.run(
            adapter.fetch_by_lei("NEWLEIFROMGLEIF00001")
        )
        assert result is not None
        assert result["entity_id"] == "E100000000099"
        assert result["entity_name"] == "Mystery Corp"
    finally:
        get_settings.cache_clear()
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


def test_gleif_mapping_missing_file_falls_back_gracefully(tmp_path, monkeypatch) -> None:
    """When the GLEIF zip doesn't exist, the index is built from GEM only — no error."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")

    # GEM CSV has a well-formed LEI; GLEIF zip is deliberately absent
    _make_gem_zip(
        tmp_path,
        [
            {
                "Entity ID": "E100000001096",
                "Full Name": "BP p.l.c.",
                "Global Legal Entity Identifier Index": "213800LH1BZH3DI6G760",
                "Headquarters Country": "GBR",
                "Gem parents IDs": "",
                "Gem parents": "",
            }
        ],
    )
    # Do NOT call _make_gleif_gem_zip — the file should simply be absent

    from opencheck.config import get_settings
    import opencheck.sources.climatetrace as _ct_mod

    get_settings.cache_clear()
    _ct_mod._lei_index = None
    _ct_mod._entity_index = None
    try:
        import asyncio
        adapter = ClimateTRACEAdapter()
        result = asyncio.run(
            adapter.fetch_by_lei("213800LH1BZH3DI6G760")
        )
        # GEM self-reported LEI still works
        assert result is not None
        assert result["entity_id"] == "E100000001096"
    finally:
        get_settings.cache_clear()
        _ct_mod._lei_index = None
        _ct_mod._entity_index = None


# ---------------------------------------------------------------------------
# _parse_parents — parent typing from the parent's own entities-CSV row
# ---------------------------------------------------------------------------


def test_parse_parents_carries_parent_entity_type_and_country(monkeypatch) -> None:
    """The parent's BODS type comes from the parent's row, not the subject's.

    GEM's real shape for PT Pertamina (Persero): the subject's row names the
    parent by ID and share only, and only the parent's own row says it is a
    `state`. Without this lookup the state above an SOE is untyped and the BODS
    state-owned-enterprise structure cannot be built.
    """
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(
        _ct_mod,
        "_entity_index",
        {
            "E100001000084": {
                "Entity ID": "E100001000084",
                "Name": "Government of Indonesia",
                "Entity Type": "state",
                "Headquarters Country": "IDN",
            }
        },
    )
    row = {
        "Gem parents IDs": "E100001000084 [100.0%]",
        "Gem parents": "Government of Indonesia [100%]",
    }
    parents = _parse_parents(row)
    assert len(parents) == 1
    assert parents[0]["entity_type"] == "state"
    assert parents[0]["country"] == "IDN"
    assert parents[0]["share"] == pytest.approx(100.0)


def test_parse_parents_unknown_parent_has_no_type(monkeypatch) -> None:
    """A parent with no row of its own reports no type — never a guessed one."""
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(_ct_mod, "_entity_index", {})
    parents = _parse_parents(
        {"Gem parents IDs": "E100000000001", "Gem parents": "Acme Corp"}
    )
    assert parents[0]["entity_type"] is None
    assert parents[0]["country"] is None


def test_parent_gem_row_does_not_load_indexes(monkeypatch) -> None:
    """The lookup must never trigger a data download as a side effect."""
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(_ct_mod, "_entity_index", None)

    def _boom() -> None:  # pragma: no cover - must not be called
        raise AssertionError("_parse_parents must not build the GEM indexes")

    monkeypatch.setattr(_ct_mod, "_get_indexes", _boom)
    assert _ct_mod._parent_gem_row("E100001000084") is None


# ---------------------------------------------------------------------------
# Phase 199 — direct owners from the relationships CSV
# ---------------------------------------------------------------------------


def _pertamina_zip(tmp_path: Path) -> None:
    """GEM's real shape for PT Pertamina (Persero): its parent column names
    itself, and only the relationships CSV says who holds it."""
    _make_gem_zip(
        tmp_path,
        rows=[
            {
                "Entity ID": "E100000000538",
                "Full Name": "PT Pertamina (Persero) PT",
                "Global Legal Entity Identifier Index": "254900NDAKGNZ2IBBL45",
                "Headquarters Country": "IDN",
                "Entity Type": "legal entity",
                "Gem parents IDs": "E100000000538 [100%]",
                "Gem parents": "PT Pertamina (Persero) PT [100%]",
            },
            {
                "Entity ID": "E100001000084",
                "Full Name": "Government of Indonesia",
                "Headquarters Country": "IDN",
                "Entity Type": "state",
            },
            {
                "Entity ID": "E100002000001",
                "Full Name": "Mahanada Suppliers Pvt Ltd",
                "Headquarters Country": "IND",
                "Entity Type": "legal entity",
            },
        ],
        rel_rows=[
            {"subject_entity_id": "E100000000538",
             "subject_name": "PT Pertamina (Persero)",
             "owner_entity_id": "E100001000084",
             "owner_name": "Government of Indonesia",
             "percent_of_ownership": "100.0",
             "data_source_url": "https://www.pertamina.com/en/Investor-relations"},
            # The CSV abbreviates names; the owner's own row is the one to use.
            {"subject_entity_id": "E100000000538",
             "subject_name": "PT Pertamina (Persero)",
             "owner_entity_id": "E100002000001",
             "owner_name": "Mahanada Suppliers",
             "percent_of_ownership": "",
             "data_source_url": "https://a.example/x?q=1,2,https://b.example/y"},
        ],
        asset_rows=[],
    )


def test_relationship_index_is_read_owner_ward(tmp_path, monkeypatch) -> None:
    """The same file that feeds the asset walk now also answers "who owns X"."""
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    _pertamina_zip(tmp_path)

    import opencheck.sources.climatetrace as _ct_mod
    from opencheck.config import get_settings

    get_settings.cache_clear()
    _reset_indexes()
    try:
        _ct_mod._get_indexes()
        _ct_mod._get_relationship_indexes()
        owners = _ct_mod._parse_owners("E100000000538")
        assert [o["entity_id"] for o in owners] == ["E100001000084", "E100002000001"]

        state = owners[0]
        assert state["name"] == "Government of Indonesia"
        assert state["entity_type"] == "state"
        assert state["country"] == "IDN"
        assert state["share"] == pytest.approx(100.0)
        assert state["source_urls"] == ["https://www.pertamina.com/en/Investor-relations"]

        company = owners[1]
        assert company["name"] == "Mahanada Suppliers Pvt Ltd"
        assert company["share"] is None
        # A comma inside one URL's query string must not split it.
        assert company["source_urls"] == [
            "https://a.example/x?q=1,2",
            "https://b.example/y",
        ]

        # The child-ward index the asset walk uses is unchanged.
        children, _ = _ct_mod._get_relationship_indexes()
        assert children["E100001000084"][0]["entity_id"] == "E100000000538"
    finally:
        get_settings.cache_clear()
        _reset_indexes()


def test_fetch_by_lei_bundle_carries_owners(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    _pertamina_zip(tmp_path)

    from opencheck.config import get_settings

    get_settings.cache_clear()
    _reset_indexes()
    try:
        import asyncio

        result = asyncio.run(ClimateTRACEAdapter().fetch_by_lei("254900NDAKGNZ2IBBL45"))
        assert result is not None
        assert [o["name"] for o in result["owners"]] == [
            "Government of Indonesia",
            "Mahanada Suppliers Pvt Ltd",
        ]
    finally:
        get_settings.cache_clear()
        _reset_indexes()


def test_parse_owners_does_not_load_indexes(monkeypatch) -> None:
    """Like ``_parent_gem_row``: a parser must not trigger a data download."""
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(_ct_mod, "_rel_owners", None)

    def _boom() -> None:  # pragma: no cover - must not be called
        raise AssertionError("_parse_owners must not build the GEM indexes")

    monkeypatch.setattr(_ct_mod, "_get_indexes", _boom)
    monkeypatch.setattr(_ct_mod, "_get_relationship_indexes", _boom)
    monkeypatch.setattr(_ct_mod, "_load_relationship_indexes", _boom)
    assert _ct_mod._parse_owners("E100000000538") == []


def test_owner_without_its_own_row_has_no_type(monkeypatch) -> None:
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(_ct_mod, "_entity_index", {})
    monkeypatch.setattr(
        _ct_mod,
        "_rel_owners",
        {"E1": [{"entity_id": "E9", "name": "Acme", "percent": 5.0, "source_urls": []}]},
    )
    [owner] = _ct_mod._parse_owners("E1")
    assert owner["name"] == "Acme"
    assert owner["entity_type"] is None
    assert owner["country"] is None



def test_repeated_owner_row_is_one_owner(monkeypatch) -> None:
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(_ct_mod, "_entity_index", {})
    edge = {"entity_id": "E9", "name": "Acme", "percent": 5.0, "source_urls": []}
    monkeypatch.setattr(_ct_mod, "_rel_owners", {"E1": [edge, dict(edge, percent=6.0)]})
    assert [o["share"] for o in _ct_mod._parse_owners("E1")] == [5.0]


# ---------------------------------------------------------------------------
# GEM's "Share Imputed?" column — both carriers, and the artifact fallback
# ---------------------------------------------------------------------------

_SHARE_IMPUTED_CELLS = [
    ("imputed value", True),
    ("known value, not imputed", False),
    ("Imputed Value ", True),
    ("known  value, not imputed", False),
    ("True", True),
    ("false", False),
    (True, True),
    (False, False),
    ("", None),
    (None, None),
    ("Unknown", None),
]


@pytest.mark.parametrize("cell,expected", _SHARE_IMPUTED_CELLS)
def test_share_imputed_parsers_agree_across_the_two_carriers(cell, expected) -> None:
    """The adapter (CSV) and the build script (xlsx) read the flag alike."""
    import importlib.util
    from pathlib import Path

    import opencheck.sources.climatetrace as _ct_mod

    script = Path(__file__).resolve().parent.parent / "scripts" / "build_geot_projects.py"
    spec = importlib.util.spec_from_file_location("_build_geot_projects", script)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert _ct_mod._parse_share_imputed(cell) is expected
    assert module._parse_share_imputed(cell) is _ct_mod._parse_share_imputed(cell)


def test_share_imputed_column_found_whatever_its_spelling() -> None:
    import opencheck.sources.climatetrace as _ct_mod

    base = ["subject_entity_id", "owner_entity_id", "percent_of_ownership"]
    assert _ct_mod._share_imputed_column(base) is None
    assert _ct_mod._share_imputed_column(None) is None
    for name in ("Share Imputed?", "share_imputed", "is_share_imputed"):
        assert _ct_mod._share_imputed_column([*base, name]) == name


_REL_CSV_HEAD = (
    "subject_entity_id,subject_name,owner_entity_id,owner_name,"
    "percent_of_ownership,data_source_url"
)


def _load_rel_csv(monkeypatch, text: str):
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(
        _ct_mod,
        "_read_gem_csv_text",
        lambda kind: text if kind == "entity_relationships" else None,
    )
    return _ct_mod._load_relationship_indexes()[2]


def test_relationships_csv_with_the_column_carries_the_flag(monkeypatch) -> None:
    owners = _load_rel_csv(
        monkeypatch,
        _REL_CSV_HEAD + ",share_imputed\n"
        "E1,Sub,E2,Imputed Co,50.0,,imputed value\n"
        "E1,Sub,E3,Known Co,50.0,,\"known value, not imputed\"\n"
        "E1,Sub,E4,Blank Co,25.0,,\n",
    )
    flags = {o["entity_id"]: o["share_imputed"] for o in owners["E1"]}
    assert flags == {"E2": True, "E3": False, "E4": None}


def test_relationships_csv_without_the_column_reads_as_today(monkeypatch) -> None:
    owners = _load_rel_csv(monkeypatch, _REL_CSV_HEAD + "\nE1,Sub,E2,Co,50.0,\n")
    [edge] = owners["E1"]
    assert edge["percent"] == 50.0
    assert edge["share_imputed"] is None


def _with_artifact(monkeypatch, imputed: dict) -> None:
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(
        _ct_mod, "_geot_data", {"meta": {}, "entities": {}, "imputed_shares": imputed}
    )


def test_share_imputed_row_flag_wins_over_the_artifact(monkeypatch) -> None:
    import opencheck.sources.climatetrace as _ct_mod

    _with_artifact(monkeypatch, {"E1": {"E2": 50.0}})
    assert _ct_mod._share_imputed("E1", "E2", 50.0, False) is False
    assert _ct_mod._share_imputed("E1", "E9", 50.0, True) is True


def test_share_imputed_from_the_artifact_only_at_the_same_figure(monkeypatch) -> None:
    import opencheck.sources.climatetrace as _ct_mod

    _with_artifact(monkeypatch, {"E1": {"E2": 33.3}})
    assert _ct_mod._share_imputed("E1", "E2", 33.3, None) is True
    assert _ct_mod._share_imputed("E1", "E2", 33.33, None) is True
    # The CSV says something else: not the number GEM imputed.
    assert _ct_mod._share_imputed("E1", "E2", 40.0, None) is None
    assert _ct_mod._share_imputed("E1", "E3", 33.3, None) is None
    # Nothing to flag without a stated size.
    assert _ct_mod._share_imputed("E1", "E2", None, True) is None
    assert _ct_mod._share_imputed("E1", "E2", 0.0, True) is None


def test_share_imputed_without_the_artifact_section(monkeypatch) -> None:
    """The committed September artifact predates the section: no flag, no crash."""
    import opencheck.sources.climatetrace as _ct_mod

    monkeypatch.setattr(_ct_mod, "_geot_data", {"meta": {}, "entities": {}})
    assert _ct_mod._share_imputed("E1", "E2", 50.0, None) is None


def test_owners_and_parents_carry_the_flag(monkeypatch) -> None:
    import opencheck.sources.climatetrace as _ct_mod

    _with_artifact(monkeypatch, {"E1": {"E5": 100.0}})
    monkeypatch.setattr(_ct_mod, "_entity_index", {})
    monkeypatch.setattr(
        _ct_mod,
        "_rel_owners",
        {
            "E1": [
                {"entity_id": "E2", "name": "A", "percent": 50.0, "share_imputed": True},
                {"entity_id": "E5", "name": "B", "percent": 100.0, "share_imputed": None},
            ]
        },
    )
    flags = {o["entity_id"]: o["share_imputed"] for o in _ct_mod._parse_owners("E1")}
    assert flags == {"E2": True, "E5": True}

    [parent] = _ct_mod._parse_parents(
        {"Entity ID": "E1", "Gem parents IDs": "E5 [100.0%]", "Gem parents": "B [100.0%]"}
    )
    assert parent["share"] == 100.0
    assert parent["share_imputed"] is True


def _fake_workbook(sheets: dict[str, list[tuple]]):
    class _Ws:
        def __init__(self, rows):
            self._rows = rows

        def iter_rows(self, values_only=True):
            return iter(self._rows)

    class _Wb:
        sheetnames = list(sheets)

        def __getitem__(self, name):
            return _Ws(sheets[name])

    return _Wb()


def _build_script():
    import importlib.util
    from pathlib import Path

    script = Path(__file__).resolve().parent.parent / "scripts" / "build_geot_projects.py"
    spec = importlib.util.spec_from_file_location("_build_geot_projects", script)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_build_script_extracts_imputed_shares_and_drops_zeros() -> None:
    header = (
        "Subject Entity ID", "Subject Entity Name", "Interested Party ID",
        "Interested Party Name", "% Share of Ownership", "Data Source URL",
        "Share Imputed?",
    )
    wb = _fake_workbook(
        {
            "Entity Ownership": [
                header,
                ("E1", "Sub", "E2", "A", 50, None, "imputed value"),
                ("E1", "Sub", "E3", "B", 50, None, "known value, not imputed"),
                ("E1", "Sub", "E4", "C", 0, None, "imputed value"),
                ("E6", "Sub2", "E2", "A", 33.3, None, "imputed value"),
            ]
        }
    )
    assert _build_script().extract_imputed_shares(wb) == {
        "E1": {"E2": 50.0},
        "E6": {"E2": 33.3},
    }


def test_build_script_tolerates_a_workbook_without_the_column() -> None:
    module = _build_script()
    assert module.extract_imputed_shares(_fake_workbook({})) == {}
    wb = _fake_workbook(
        {"Entity Ownership": [("Subject Entity ID", "Interested Party ID", "% Share of Ownership")]}
    )
    assert module.extract_imputed_shares(wb) == {}


def test_build_script_and_adapter_agree_on_the_flag_end_to_end(monkeypatch) -> None:
    """A holding the xlsx marks imputed reaches the owner dict as imputed when
    the CSV states the same figure — the two carriers, one reading."""
    import opencheck.sources.climatetrace as _ct_mod

    header = ("Subject Entity ID", "Interested Party ID", "% Share of Ownership", "Share Imputed?")
    wb = _fake_workbook(
        {"Entity Ownership": [header, ("E1", "E2", 25, "imputed value")]}
    )
    _with_artifact(monkeypatch, _build_script().extract_imputed_shares(wb))
    monkeypatch.setattr(_ct_mod, "_entity_index", {})
    monkeypatch.setattr(
        _ct_mod,
        "_rel_owners",
        _load_rel_csv(monkeypatch, _REL_CSV_HEAD + "\nE1,Sub,E2,Co,25.0,\n"),
    )
    [owner] = _ct_mod._parse_owners("E1")
    assert owner["share_imputed"] is True


def test_geot_build_reads_the_november_2026_sheets_and_statuses() -> None:
    """November 2026 added LNG terminal and chemicals sheets, with status
    words ("idled", "developing", "mothballed pre-retirement") no earlier
    sheet used. Unread, the sheets were silently left out; unmapped, the
    words landed in "other" and the projects stopped counting as live."""
    import importlib.util
    from pathlib import Path

    script = Path(__file__).resolve().parent.parent / "scripts" / "build_geot_projects.py"
    spec = importlib.util.spec_from_file_location("_build_geot_projects", script)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    trackers = {v[4] for v in module.SHEET_SPEC.values()}
    assert {"lng_terminal", "chemicals"} <= trackers
    assert module.SHEET_SPEC["LNG Terminal Ownership"][1:3] == ("ProjectID", "UnitID")
    assert module._bucket("idled") == "mothballed"
    assert module._bucket("Developing") == "development"
    assert module._bucket("mothballed pre-retirement") == "mothballed"


def test_climatetrace_licence_links_to_global_energy_monitors_page() -> None:
    """GEM names its own copy of CC BY 4.0 as the licence to cite."""
    from opencheck.licensing import source_licensing

    lic = source_licensing("climatetrace")
    assert lic is not None
    assert lic.license == "GEM-CC-BY-4.0"
    assert lic.terms.url == "https://globalenergymonitor.org/creative-commons-license"
    assert lic.terms.commercial_use == "yes" and lic.terms.attribution_required
    assert not lic.terms.share_alike


# ---------------------------------------------------------------------------
# A Climate TRACE outage is said, never read as "no emissions" (the
# failure-path audit, 7 Dec 2026)
# ---------------------------------------------------------------------------


def _fingrid_store(tmp_path, monkeypatch) -> str:
    lei = "7437006ZZI1F7CUA5518"
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("OPENCHECK_DISABLE_DOTENV", "1")
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    _make_gem_zip(tmp_path, [{
        "Entity ID": "E100000000834",
        "Full Name": "Fingrid Oyj",
        "Global Legal Entity Identifier Index": lei,
        "Headquarters Country": "FIN",
    }])
    from opencheck.config import get_settings

    get_settings.cache_clear()
    _reset_indexes()
    return lei


@pytest.mark.parametrize("failure", ["http_503", "timeout"])
def test_a_climate_trace_failure_is_a_degradation_and_never_cached(
    tmp_path, monkeypatch, failure
) -> None:
    import asyncio

    import httpx
    import respx

    from opencheck import degradation
    from opencheck.cache import Cache
    from opencheck.config import get_settings

    lei = _fingrid_store(tmp_path, monkeypatch)
    adapter = ClimateTRACEAdapter()
    adapter._cache = Cache(root=tmp_path / "cache")
    try:
        with respx.mock(assert_all_called=False) as router:
            route = router.get(url__startswith="https://api.climatetrace.org/")
            if failure == "http_503":
                route.mock(return_value=httpx.Response(503))
            else:
                route.mock(side_effect=httpx.ReadTimeout("slow"))
            with degradation.recording() as recorded:
                bundle = asyncio.run(adapter.fetch_by_lei(lei))
        assert bundle is not None and bundle["is_stub"] is False
        assert bundle["entity_name"] == "Fingrid Oyj", "GEM's rows still make the card"
        assert bundle["climate_trace_unread"] == ["emissions", "assets"]
        (entry,) = [d for d in recorded if d.source_id == "climatetrace"]
        assert entry.check == degradation.CHECK_SOURCE_READ
        assert entry.reason == (
            degradation.REASON_TIMEOUT if failure == "timeout" else degradation.REASON_UPSTREAM_ERROR
        )
        assert "not a confirmation" in entry.detail
        assert not adapter._cache.has(f"climatetrace/by_lei/{lei}")
    finally:
        get_settings.cache_clear()
        _reset_indexes()


def test_a_climate_trace_answer_is_cached_with_no_degradation(tmp_path, monkeypatch) -> None:
    import asyncio

    import httpx
    import respx

    from opencheck import degradation
    from opencheck.cache import Cache
    from opencheck.config import get_settings

    lei = _fingrid_store(tmp_path, monkeypatch)
    adapter = ClimateTRACEAdapter()
    adapter._cache = Cache(root=tmp_path / "cache")
    try:
        with respx.mock(assert_all_called=False) as router:
            router.get("https://api.climatetrace.org/v7/sources/emissions").mock(
                return_value=httpx.Response(200, json={})
            )
            router.get("https://api.climatetrace.org/v7/sources").mock(
                return_value=httpx.Response(200, json=[])
            )
            with degradation.recording() as recorded:
                bundle = asyncio.run(adapter.fetch_by_lei(lei))
        assert "climate_trace_unread" not in bundle
        assert [d for d in recorded if d.source_id == "climatetrace"] == []
        assert adapter._cache.has(f"climatetrace/by_lei/{lei}")
    finally:
        get_settings.cache_clear()
        _reset_indexes()
