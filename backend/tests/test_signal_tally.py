"""One count of risk signals on every surface (the signal-count ticket, Dec 2026).

Énergie Éolienne PPAW 2 Inc. (production, 7 Dec 2026) read "no risk signals"
in the verdict, 3 on the results page, 4 on the share card, 7 in the MCP
summary and 10 in the Markdown report: five surfaces, five counting rules.
``opencheck.signal_tally`` is the one rule; this file pins it on every
surface, and pins the frontend copy (``frontend/src/lib/signalTally.ts``)
to it through a case file both suites run.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from opencheck import verdict
from opencheck.signal_tally import SignalTally, lead_phrase, split, tally

FRONTEND = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib"
CASES = json.loads((FRONTEND / "signalTallyCases.json").read_text())["cases"]
LEI = "254900MXXKFFFNQ1NE70"
LEAD_PHRASES = [
    "1 related party with a possible name-only match",
    "3 related parties with possible name-only matches",
    "a possible name-only match on the company itself",
    "the company itself and 1 related party with possible name-only matches",
    "the company itself and 2 related parties with possible name-only matches",
]


@pytest.fixture
def client() -> TestClient:
    from opencheck.app import app

    return TestClient(app)


def _case(prefix: str) -> dict[str, Any]:
    return next(c for c in CASES if c["name"].startswith(prefix))


@pytest.mark.parametrize("case", CASES, ids=[c["name"][:40] for c in CASES])
def test_the_cases_the_frontend_also_runs(case: dict[str, Any]) -> None:
    assert tally(case["signals"]).as_dict() == case["expect"]


def test_split_agrees_with_the_tally() -> None:
    signals = _case("Énergie")["signals"]
    findings, leads, context = split(signals)
    counted = tally(signals)
    assert {s["code"] for s in findings} == set(counted.risk_codes)
    assert {s["code"] for s in leads} == set(counted.lead_codes)
    assert {s["code"] for s in context} == set(counted.context_codes)


def test_the_verdict_counts_leads_by_the_same_party_key() -> None:
    signals = _case("Énergie")["signals"]
    sentence = verdict._lead_sentence(  # noqa: SLF001
        [s for s in signals if verdict.is_name_only_lead(s)]
    )
    assert f"{tally(signals).lead_parties} related parties" in sentence


# --- the frontend copy --------------------------------------------------------


def _ts() -> str:
    return (FRONTEND / "signalTally.ts").read_text()


def test_the_frontend_lead_codes_are_the_verdicts() -> None:
    block = re.search(r"LEAD_CODES[^=]*=\s*\[(.*?)\]", _ts(), re.S)
    assert block, "LEAD_CODES not found in signalTally.ts"
    codes = set(re.findall(r'"([A-Z_]+)"', block.group(1)))
    assert codes == set(verdict._LEAD_CODES)  # noqa: SLF001


def test_the_frontend_lead_phrase_is_the_backends() -> None:
    """The words themselves; ``signalTally.test.ts`` pins the same five."""
    assert [lead_phrase(SignalTally(lead_parties=n, lead_subject=s)) for n, s in
            ((1, False), (3, False), (1, True), (2, True), (3, True))] == LEAD_PHRASES
    test_ts = (FRONTEND / "signalTally.test.ts").read_text()
    for words in LEAD_PHRASES:
        assert f'"{words}"' in test_ts


# --- every surface, one count -------------------------------------------------


def _response(signals: list[dict[str, Any]]) -> Any:
    from opencheck.routers.lookup import fold_lookup_events

    return fold_lookup_events(
        LEI,
        [
            ("gleif_done", {"lei": LEI, "legal_name": "Énergie Éolienne PPAW 2 Inc.",
                            "jurisdiction": "CA-QC", "derived_identifiers": {}}),
            ("risk_signals", {"signals": signals, "degraded_sources": [],
                              "verdict": "No risk signals."}),
            ("done", {"bods_issues": [], "license_notices": []}),
        ],
    )


def test_every_surface_gives_the_same_count() -> None:
    from opencheck.mcp.shaping import shape_batch_row, shape_lookup
    from opencheck.og_image import card_alt_text
    from opencheck.reporting.html_report import tally_sentence
    from opencheck.reporting.markdown_report import _risk as md_risk

    case = _case("Énergie")
    signals = case["signals"]
    want = case["expect"]
    assert (want["risk"], want["name_only_leads"], want["context"]) == (0, 3, 2)

    resp = _response(signals)
    shaped = shape_lookup(resp)
    assert shaped["counts"]["risk_signals"] == want["risk"]
    assert shaped["counts"]["name_only_leads"] == want["name_only_leads"]
    assert shaped["counts"]["context_signals"] == want["context"]
    assert "3 related parties with possible name-only matches" in shaped["summary"]
    # One row per code and party: ten upstream records fold into four rows
    # (two PEP parties, two offshore-leaks parties; one person is both).
    lead_rows = [r for r in shaped["risk_signals"] if r.get("name_only_lead")]
    assert len(lead_rows) == 4
    assert sum(r["records"] for r in lead_rows) == 10

    row = shape_batch_row(resp)
    assert row["risk_count"] == want["risk"]
    assert row["name_only_leads"] == want["name_only_leads"]
    assert row["context_count"] == want["context"]

    alt = card_alt_text("Énergie Éolienne PPAW 2 Inc.", LEI, signals)
    assert "showing no risk signals found" in alt
    assert LEAD_PHRASES[1] in alt

    report = resp.model_dump()
    sentence = tally_sentence(report)
    assert sentence == (
        "Counted: 0 risk signals; 3 related parties with possible name-only "
        "matches to review; 2 structural observations."
    )
    assert sentence in "\n".join(md_risk(report))

    # The AMLA joint-BO note is context on every surface, never a risk or a lead.
    joint = {
        "code": "JOINT_BO_WITH_PEP",
        "kind": "context",
        "confidence": "medium",
        "source_id": "companies_house",
        "hit_id": "Q123",
        "summary": "'A' and 'B', who matches a PEP record, are both recorded as beneficial owners of X.",
        "evidence": {"subject_statement_id": "p-co", "search_name": "A", "kind": "person"},
    }
    resp2 = _response([*signals, joint])
    shaped2 = shape_lookup(resp2)
    assert shaped2["counts"]["risk_signals"] == want["risk"]
    assert shaped2["counts"]["name_only_leads"] == want["name_only_leads"]
    assert shaped2["counts"]["context_signals"] == want["context"] + 1
    assert shape_batch_row(resp2)["context_count"] == want["context"] + 1
    assert tally([*signals, joint]).context == want["context"] + 1


def test_the_share_page_description_uses_the_count(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    from opencheck.routers import share

    signals = _case("Énergie")["signals"]
    monkeypatch.setattr(
        share, "_summary_from_replay", lambda lei: ("Énergie Éolienne PPAW 2 Inc.", signals)
    )
    text = client.get(f"/share/{LEI}").text
    assert "0 risk signals · 3 related parties with possible name-only matches to review" in text


def test_a_finding_and_a_lead_of_one_code() -> None:
    counted = tally(_case("A medium PEP")["signals"])
    assert list(counted.risk_codes) == ["RELATED_PEP"]
    assert counted.lead_parties == 1
