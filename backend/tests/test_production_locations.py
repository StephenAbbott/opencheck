"""Production locations from GLEIF's OS ID to LEI file (the Open Supply Hub
ticket, 8 Dec 2026).

Pinned here: the three-column table keeps the site/parent level and refuses
the two-column header; an unknown level is skipped; the file never fills the
LEI record's ``openSupplyHub`` attribute; the payload is absent rather than
empty; the event folds as recorded and touches no BODS or signal; the MCP
block caps its list; nothing that decides risk or ownership imports the
module; the frontend's words match the backend's.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from opencheck import gleif_mappings as gm
from opencheck import production_locations as pl
from opencheck.mcp import shaping
from tests.test_gleif_mappings import _build, mapping_dir  # noqa: F401 — fixture

PACKAGE = Path(__file__).resolve().parents[1] / "opencheck"
FRONTEND_LIB = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib"

LEI = "5493001KJTIIGC8Y1R12"
OTHER = "529900T8BM49AURSDO55"
HEADER = "LEI,OpenSupplyHubID,OpenSupplyHubEntityLevel"
SITE_A = "US2024155ABCDEF"
SITE_B = "CN2023001ZZZ999"
PARENT = "BD2019341A1B2C3"


def _table(tmp: Path) -> dict:
    return _build(tmp, "osid-lei", HEADER, [
        f"{LEI},{SITE_B},Site",
        f"{LEI},{PARENT},Parent",
        f"{LEI},{SITE_A},Site",
        f"{LEI},US2024155BADLVL,Owner",      # not a level the file uses
        f"{LEI},not-an-os-id,Site",          # malformed OS ID
        f"{OTHER},GB2022111AAAAAA,Parent",
    ])


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------


def test_the_table_keeps_the_level_and_skips_bad_rows(mapping_dir, tmp_path) -> None:  # noqa: F811
    meta = _table(tmp_path)
    assert (meta["pairs"], meta["leis"], meta["skipped_rows"]) == ("4", "2", "2")
    assert gm.pairs_with_detail("osid-lei", LEI) == [
        (PARENT, "Parent"), (SITE_B, "Site"), (SITE_A, "Site"),
    ]
    assert gm.pairs_with_detail("osid-lei", OTHER) == [("GB2022111AAAAAA", "Parent")]
    assert gm.pairs_with_detail("osid-lei", "XXXXXXXXXXXXXXXXXXXX") == []


def test_the_two_column_header_is_refused(mapping_dir, tmp_path) -> None:  # noqa: F811
    with pytest.raises(gm.MappingBuildError):
        _build(tmp_path, "osid-lei", "LEI,OpenSupplyHubID", [f"{LEI},{SITE_A}"])


def test_no_table_reads_none(mapping_dir) -> None:  # noqa: F811
    assert gm.pairs_with_detail("osid-lei", LEI) is None
    assert pl.build_payload(LEI) is None


def test_the_file_never_fills_the_lei_record(mapping_dir, tmp_path) -> None:  # noqa: F811
    _table(tmp_path)
    attrs: dict[str, Any] = {}
    assert "openSupplyHub" not in gm.fill_attributes(attrs, LEI)
    assert "openSupplyHub" not in attrs
    assert not gm.covers_attribute("openSupplyHub")
    assert "openSupplyHub" not in gm.file_backed_attributes()


# ---------------------------------------------------------------------------
# The payload
# ---------------------------------------------------------------------------


def test_the_payload_lists_own_locations_first(mapping_dir, tmp_path) -> None:  # noqa: F811
    _table(tmp_path)
    payload = pl.build_payload(LEI)
    assert payload is not None
    assert payload["status"] == "found"
    assert (payload["total"], payload["site"], payload["parent"]) == (3, 2, 1)
    assert [loc["os_id"] for loc in payload["locations"]] == [SITE_B, SITE_A, PARENT]
    assert payload["locations"][0] == {
        "os_id": SITE_B, "level": "site",
        "url": f"https://opensupplyhub.org/facilities/{SITE_B}",
    }
    assert payload["file_name"] == "osid-lei-test.zip"
    assert payload["as_of"] and len(payload["as_of"]) == 10
    assert payload["summary"] == (
        "Open Supply Hub links 3 production locations to this LEI: 2 as the "
        "location's own legal entity, 1 where the company is named as the parent company."
    )


def test_an_lei_the_file_does_not_name_has_no_payload(mapping_dir, tmp_path) -> None:  # noqa: F811
    _table(tmp_path)
    assert pl.build_payload("XXXXXXXXXXXXXXXXXXXX") is None
    assert pl.build_payload(None) is None


def test_the_summary_words() -> None:
    assert pl.summary(None) is None
    assert pl.summary({"total": 0}) is None
    assert pl.summary({"total": 1, "site": 1, "parent": 0}) == (
        "Open Supply Hub links 1 production location to this LEI, as the "
        "location's own legal entity."
    )
    assert pl.summary({"total": 2, "site": 0, "parent": 2}) == (
        "Open Supply Hub links 2 production locations to this LEI, naming the "
        "company as the parent company of each."
    )


def test_no_sentence_claims_ownership() -> None:
    words = " ".join([pl.HEADING, pl.NOTE, *pl.LEVEL_WORDS.values(), pl.summary(
        {"total": 2, "site": 1, "parent": 1}) or ""]).lower()
    for banned in ("owns", "owned by", "owner", "subsidiar", "controls", "beneficial"):
        assert banned not in words.replace("not a statement of ownership", "")


# ---------------------------------------------------------------------------
# The event, the response and MCP
# ---------------------------------------------------------------------------


def _fold(payload: dict[str, Any] | None):
    from opencheck.routers.lookup import fold_lookup_events

    subject = {
        "statementId": "e-subject", "recordId": "e-subject", "recordType": "entity",
        "recordDetails": {"name": "EXAMPLE FOODS INC",
                          "identifiers": [{"id": LEI, "scheme": "XI-LEI"}]},
    }
    events: list[tuple[str, dict]] = [
        ("gleif_done", {"lei": LEI, "legal_name": "EXAMPLE FOODS INC",
                        "jurisdiction": "US-DE", "derived_identifiers": {}}),
        ("deepen_result", {"bods": [subject]}),
    ]
    if payload is not None:
        events.append(("production_locations", payload))
    events.append(("done", {"bods_issues": [], "license_notices": []}))
    return fold_lookup_events(LEI, events)


def test_the_event_folds_as_recorded_and_touches_no_bods(mapping_dir, tmp_path) -> None:  # noqa: F811
    _table(tmp_path)
    payload = pl.build_payload(LEI)
    with_it, without = _fold(payload), _fold(None)
    assert with_it.production_locations == payload
    assert without.production_locations is None
    assert with_it.bods == without.bods
    assert with_it.risk_signals == without.risk_signals == []
    assert SITE_A not in str(with_it.bods)


def test_the_mcp_block_caps_its_list() -> None:
    locations = [
        {"os_id": f"US2024155A{i:05d}", "level": "site",
         "url": f"https://opensupplyhub.org/facilities/US2024155A{i:05d}"}
        for i in range(30)
    ]
    payload = {"status": "found", "total": 30, "site": 30, "parent": 0,
               "locations": locations, "as_of": "2026-11-23"}
    payload["summary"] = pl.summary(payload)
    block = shaping._production_locations(SimpleNamespace(production_locations=payload))
    assert block is not None
    assert len(block["locations"]) == shaping.PRODUCTION_LOCATIONS_SHOWN
    assert block["locations_not_shown"] == 30 - shaping.PRODUCTION_LOCATIONS_SHOWN
    assert block["note"] == pl.NOTE and block["attribution"] == pl.ATTRIBUTION
    assert shaping._production_locations(SimpleNamespace(production_locations=None)) is None


# ---------------------------------------------------------------------------
# Structural rules
# ---------------------------------------------------------------------------

NEVER_IMPORT = (
    "risk.py", "cross_check.py", "verdict.py", "coverage.py", "degradation.py",
    "subject_profile.py", "integrated_ownership.py", "owners.py", "disclosure.py",
    "signalstats.py",
)


def _imports_module(path: Path) -> bool:
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if (node.module or "").endswith("production_locations") or any(
                a.name == "production_locations" for a in node.names
            ):
                return True
        elif isinstance(node, ast.Import) and any(
            a.name.endswith("production_locations") for a in node.names
        ):
            return True
    return False


@pytest.mark.parametrize("name", NEVER_IMPORT)
def test_no_risk_or_ownership_module_reads_it(name: str) -> None:
    assert not _imports_module(PACKAGE / name), f"{name} imports production_locations"


def test_no_bods_narrative_or_source_module_reads_it() -> None:
    for folder in ("bods", "narrative", "sources", "timeline"):
        for path in (PACKAGE / folder).rglob("*.py"):
            assert not _imports_module(path), f"{path.relative_to(PACKAGE)}"


def _ts_string(ts: str, name: str) -> str:
    m = re.search(rf"export const {name}\s*=\s*((?:\s*\"[^\"]*\"\s*\+?)+);", ts)
    assert m, f"{name} not found in productionLocations.ts"
    return "".join(re.findall(r'"([^"]*)"', m.group(1)))


def test_the_frontend_words_match() -> None:
    ts = (FRONTEND_LIB / "productionLocations.ts").read_text()
    assert _ts_string(ts, "HEADING") == pl.HEADING
    assert _ts_string(ts, "NOTE") == pl.NOTE
    assert _ts_string(ts, "ATTRIBUTION") == pl.ATTRIBUTION
    m = re.search(r"export const LEVEL_WORDS[^=]*=\s*\{([^}]*)\}", ts)
    assert m
    assert dict(re.findall(r'(\w+):\s*"([^"]*)"', m.group(1))) == pl.LEVEL_WORDS
