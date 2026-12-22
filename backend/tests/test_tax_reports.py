"""Links to country-by-country tax reports on Taxplorer (the Taxplorer
ticket, 22 Dec 2026).

Pinned here: the committed crosswalk is well formed and holds no figures;
only accepted rows are read; the payload is absent rather than empty and
carries links alone; the event folds as recorded and touches no BODS or
signal; nothing that decides risk or ownership imports the module; the
frontend's words match the backend's.
"""

from __future__ import annotations

import ast
import csv
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from opencheck import tax_reports as tr
from opencheck.mcp import shaping

PACKAGE = Path(__file__).resolve().parents[1] / "opencheck"
FRONTEND_LIB = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib"

IBERDROLA = "5QK37QC7NWOJ8D7WVQ45"
VOLKSWAGEN = "529900NNUPAGGOMPXZ31"  # its one Taxplorer page is TRATON's
TWO_GROUPS = "959800M1H5YG8KUFPT85"  # FCC and INMOCEMENTO
HELD_BACK = "213800D1EI4B9WTWWD28"  # London Stock Exchange plc


def _rows() -> list[dict[str, str]]:
    with open(tr.CROSSWALK_PATH, encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


# ---------------------------------------------------------------------------
# The crosswalk
# ---------------------------------------------------------------------------


def _checksum_ok(lei: str) -> bool:
    return int("".join(str(int(c, 36)) for c in lei)) % 97 == 1


def test_every_row_is_a_valid_lei_and_a_page() -> None:
    rows = _rows()
    assert len(rows) > 1_500
    for row in rows:
        assert re.fullmatch(r"[A-Z0-9]{18}[0-9]{2}", row["lei"]), row
        assert _checksum_ok(row["lei"]), row
        assert re.fullmatch(r"[a-z0-9-]+", row["slug"]), row
        assert row["taxplorer_group"] and row["taxplorer_parent"], row
        assert row["decision"] in {"accepted", "review"}, row
    assert len({row["slug"] for row in rows}) == len(rows)


def test_the_crosswalk_holds_no_year_and_no_figure() -> None:
    """Taxplorer's terms: a link is fine, its figures are not."""
    assert set(_rows()[0]) == {
        "taxplorer_group", "slug", "taxplorer_parent", "country", "lei",
        "gleif_name", "decision", "method", "note",
    }


# ---------------------------------------------------------------------------
# The payload
# ---------------------------------------------------------------------------


def test_the_payload_is_links_only() -> None:
    payload = tr.build_payload(IBERDROLA)
    assert payload is not None
    assert payload["reports"] == [{
        "group": "IBERDROLA", "parent": "Iberdrola, S.A.",
        "url": "https://www.taxplorer.eu/company/iberdrola/",
    }]
    assert set(payload) == {
        "status", "reports", "match_basis", "matched_on", "source_url", "summary",
    }
    assert payload["summary"] == (
        "Taxplorer has a page on the public country-by-country tax report of "
        "IBERDROLA and names Iberdrola, S.A. as that group's parent company."
    )


def test_a_group_that_is_not_the_companys_own_is_named() -> None:
    """Taxplorer's TRATON page leads to Volkswagen AG: "this group's" would
    pass one part's report off as the whole group's."""
    payload = tr.build_payload(VOLKSWAGEN)
    assert payload is not None
    assert payload["summary"] == (
        "Taxplorer has a page on the public country-by-country tax report of "
        "TRATON and names Volkswagen AG as that group's parent company."
    )
    block = shaping._tax_reports(SimpleNamespace(tax_reports=payload))
    assert block is not None and block["summary"] == payload["summary"]


def test_one_parent_can_have_two_groups() -> None:
    payload = tr.build_payload(TWO_GROUPS)
    assert payload is not None
    assert [r["group"].split(" ")[0] for r in payload["reports"]] == ["FCC", "INMOCEMENTO"]
    assert "2 groups" in payload["summary"] and "of each" in payload["summary"]


def test_a_row_held_for_review_has_no_payload() -> None:
    assert any(r["lei"] == HELD_BACK and r["decision"] == "review" for r in _rows())
    assert tr.build_payload(HELD_BACK) is None


def test_an_lei_with_no_match_has_no_payload() -> None:
    assert tr.build_payload("XXXXXXXXXXXXXXXXXXXX") is None
    assert tr.build_payload(None) is None
    assert tr.summary(None) is None


def test_no_sentence_claims_ownership() -> None:
    words = " ".join([tr.HEADING, tr.NOTE, tr.build_payload(TWO_GROUPS)["summary"]]).lower()
    words = words.replace("not a statement of ownership", "")
    for banned in ("owns", "owned by", "owner", "subsidiar", "controls", "beneficial"):
        assert banned not in words


# ---------------------------------------------------------------------------
# The event, the response and MCP
# ---------------------------------------------------------------------------


def _fold(payload: dict[str, Any] | None):
    from opencheck.routers.lookup import fold_lookup_events

    subject = {
        "statementId": "e-subject", "recordId": "e-subject", "recordType": "entity",
        "recordDetails": {"name": "IBERDROLA SA",
                          "identifiers": [{"id": IBERDROLA, "scheme": "XI-LEI"}]},
    }
    events: list[tuple[str, dict]] = [
        ("gleif_done", {"lei": IBERDROLA, "legal_name": "IBERDROLA SA",
                        "jurisdiction": "ES", "derived_identifiers": {}}),
        ("deepen_result", {"bods": [subject]}),
    ]
    if payload is not None:
        events.append(("tax_reports", payload))
    events.append(("done", {"bods_issues": [], "license_notices": []}))
    return fold_lookup_events(IBERDROLA, events)


def test_the_event_folds_as_recorded_and_touches_no_bods() -> None:
    payload = tr.build_payload(IBERDROLA)
    with_it, without = _fold(payload), _fold(None)
    assert with_it.tax_reports == payload
    assert without.tax_reports is None
    assert with_it.bods == without.bods
    assert with_it.risk_signals == without.risk_signals == []
    assert with_it.license_notices == without.license_notices == []


def test_the_mcp_block_carries_the_note() -> None:
    payload = tr.build_payload(IBERDROLA)
    block = shaping._tax_reports(SimpleNamespace(tax_reports=payload))
    assert block is not None
    assert block["reports"] == payload["reports"]
    assert block["note"] == tr.NOTE and block["match_basis"] == tr.MATCH_BASIS
    assert shaping._tax_reports(SimpleNamespace(tax_reports=None)) is None


# ---------------------------------------------------------------------------
# Structural rules
# ---------------------------------------------------------------------------

NEVER_IMPORT = (
    "risk.py", "cross_check.py", "verdict.py", "coverage.py", "degradation.py",
    "subject_profile.py", "integrated_ownership.py", "owners.py", "disclosure.py",
    "signalstats.py", "reconcile.py",
)


def _imports_module(path: Path) -> bool:
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ImportFrom):
            names = [node.module or "", *(a.name for a in node.names)]
        elif isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        else:
            continue
        if any(n.split(".")[-1] == "tax_reports" for n in names):
            return True
    return False


@pytest.mark.parametrize("name", NEVER_IMPORT)
def test_no_risk_or_ownership_module_reads_it(name: str) -> None:
    assert not _imports_module(PACKAGE / name), f"{name} imports tax_reports"


def test_no_bods_narrative_or_source_module_reads_it() -> None:
    for folder in ("bods", "narrative", "sources", "timeline"):
        for path in (PACKAGE / folder).rglob("*.py"):
            assert not _imports_module(path), f"{path.relative_to(PACKAGE)}"


def _ts_string(ts: str, name: str) -> str:
    m = re.search(rf"export const {name}\s*=\s*((?:\s*\"[^\"]*\"\s*\+?)+);", ts)
    assert m, f"{name} not found in taxReports.ts"
    return "".join(re.findall(r'"([^"]*)"', m.group(1)))


@pytest.mark.parametrize("name", ["HEADING", "MATCH_BASIS", "NOTE", "ATTRIBUTION"])
def test_the_frontend_words_match(name: str) -> None:
    ts = (FRONTEND_LIB / "taxReports.ts").read_text()
    assert _ts_string(ts, name) == getattr(tr, name)
