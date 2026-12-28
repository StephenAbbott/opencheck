"""Phase 277 — the weekly findings regression's runner, offline.

The run itself reads production weekly (``.github/workflows/findings-regression.yml``);
these tests pin the parts that must not drift silently: the golden files'
schema, the golden set against the homepage cards, each failure class on a
fixture, the pacing and retry behaviour, and the week-over-week diff.
"""

from __future__ import annotations

import asyncio
import copy
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from opencheck import findings_regression as fr

LEI = "5493001KJTIIGC8Y1R12"


# --- fixtures ------------------------------------------------------------------


def _exp(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "lei": LEI,
        "name": "Example Ltd",
        "role": "anchor",
        "why": "fixture",
        "example_card": False,
        "no_risk": False,
        "risk": {"SANCTIONED": "high"},
        "context": ["GLEIF_REPORTING_EXCEPTION"],
        "absent": ["FATF_GREY_LIST"],
        "verdict": {"matches": [r"sanctions findings"], "not_matches": [r"watch list"]},
        "sources_found": ["gleif", "opensanctions"],
        "liveness": {"gleif": ["live", "cached"]},
        "lei_confirmed_min": 2,
        "intermediate_layers_min": None,
    }
    base.update(over)
    return base


def _sig(
    code: str, kind: str | None = "risk", conf: str = "high", source: str = "opensanctions"
) -> dict[str, Any]:
    sig: dict[str, Any] = {"code": code, "confidence": conf, "source_id": source, "hit_id": "h"}
    if kind is not None:
        sig["kind"] = kind
    return sig


def _payload(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "lei": LEI,
        "legal_name": "EXAMPLE LTD",
        "verdict": "The records show sanctions findings on the company itself.",
        "risk_signals": [
            _sig("SANCTIONED"),
            _sig("GLEIF_REPORTING_EXCEPTION", "context", source="gleif"),
        ],
        "degraded_sources": [],
        "hits": [
            {"source_id": "gleif", "is_stub": False},
            {"source_id": "opensanctions", "is_stub": False},
            {"source_id": "climatetrace", "is_stub": True},
        ],
        "source_liveness": {
            "gleif": {"liveness": "live"},
            "opensanctions": {"liveness": "live"},
            "climatetrace": {"liveness": "stub"},
        },
        "cross_source_links": [
            {
                "key": "lei",
                "key_value": LEI,
                "hits": [{"source_id": "gleif"}, {"source_id": "wikidata"}],
            }
        ],
        "graph_shape": {},
        "subject_profile": {"lei_registration": {"status": "ISSUED"}},
        "sources_applicable": ["opensanctions", "climatetrace"],
        "disclosure_status": {
            "sources": {
                "gleif": {"values": ["exempt"]},
                "opensanctions": {"values": ["not_covered"]},
                "climatetrace": {"values": ["no_record"]},
            },
            "not_covered": ["opensanctions"],
            "as_of": "2026-11-03",
        },
        "replayed": False,
    }
    base.update(over)
    return base


RULES = fr.Rules(
    structural_codes=frozenset(
        {"NON_EU_JURISDICTION", "STATE_CONTROLLED", "COMPLEX_OWNERSHIP_LAYERS"}
    ),
    retired_codes=frozenset({"COMPLEX_CORPORATE_STRUCTURE"}),
)


def _checks(findings: list[fr.Finding]) -> list[str]:
    return [f.check for f in findings]


# --- the golden files -------------------------------------------------------------


def test_every_golden_file_validates() -> None:
    exps = fr.load_expectations()
    assert len(exps) == 16  # the no-LEI follow-ups: metastar-invest-llp
    roles = {e["role"] for e in exps}
    assert roles == {"curated", "anchor", "control"}
    assert sum(1 for e in exps if e["role"] == "control") == 3
    for e in exps:
        assert e["_file"].endswith(".json")


def test_golden_verdict_patterns_are_wording_the_verdict_can_still_write() -> None:
    """A reworded clause must fail here, not in production's weekly run: the
    state-shareholder change turned "state ownership" into "control of the
    company by a state or state body" and left two golden files behind
    (28 Dec 2026)."""
    import re

    from opencheck.verdict import build_verdict

    for exp in fr.load_expectations():
        if not exp["risk"]:
            continue
        written = "\n".join(
            build_verdict([{**_sig(code, conf=conf), "evidence": {"intermediate_layers": 3}}]) or ""
            for code in exp["risk"]
            for conf in ("high", "medium")
        )
        for pattern in exp["verdict"]["matches"]:
            assert re.search(pattern, written), (exp["name"], pattern)


def test_curated_golden_files_are_exactly_the_homepage_cards() -> None:
    """The golden set and the cards cannot drift apart: a card added or
    removed without its golden file (or the reverse) fails here, offline."""
    cards = fr.load_example_cards()
    curated = {e["lei"] for e in fr.load_expectations() if e["role"] == "curated"}
    carded = {e["lei"] for e in fr.load_expectations() if e["example_card"]}
    assert curated == set(cards)
    assert carded == set(cards)


def test_controls_expect_no_risk_and_the_rules_hold_against_the_engine() -> None:
    rules = fr.Rules.from_code()
    assert "COMPLEX_CORPORATE_STRUCTURE" in rules.retired_codes
    assert "SUBSIDIARY_LISTED_JURISDICTION" in rules.structural_codes
    for e in fr.load_expectations():
        if e["role"] == "control":
            assert e["no_risk"] and not e["risk"]
        # A golden file may not expect a structural code as risk below the
        # firing confidence, nor expect a retired code at all.
        assert not (set(e["risk"]) | set(e["context"])) & rules.retired_codes


@pytest.mark.parametrize(
    ("over", "message"),
    [
        ({"risk": {"SANCTIONED": "certain"}}, "confidence"),
        ({"lei_confirmed_min": True}, "integer"),
        ({"absent": ["SANCTIONED"]}, "both expected and ruled out"),
        ({"context": ["SANCTIONED", "GLEIF_REPORTING_EXCEPTION"]}, "both risk and context"),
        ({"role": "showcase"}, "role"),
        ({"lei": "not-an-lei"}, "not an LEI"),
        ({"verdict": {"matches": ["("], "not_matches": []}}, "bad verdict pattern"),
        ({"no_risk": True}, "no_risk"),
        ({"liveness": {"gleif": []}}, "non-empty"),
        ({"surprise": 1}, "unknown field"),
    ],
)
def test_validate_expectation_rejects(over: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        fr.validate_expectation(_exp(**over))


def test_validate_expectation_rejects_a_missing_field() -> None:
    data = _exp()
    del data["verdict"]
    with pytest.raises(ValueError, match="missing 'verdict'"):
        fr.validate_expectation(data)


def test_load_expectations_rejects_a_duplicate_lei(tmp_path: Path) -> None:
    for name in ("a.json", "b.json"):
        (tmp_path / name).write_text(json.dumps(_exp()))
    with pytest.raises(ValueError, match="two files"):
        fr.load_expectations(tmp_path)


# --- the homepage cards -----------------------------------------------------------


def test_parse_example_cards_reads_the_real_file() -> None:
    cards = fr.load_example_cards()
    assert len(cards) == 4
    assert cards["253400JT3MQWNDKMJE44"]["SANCTIONED"] in fr.CONFIDENCE_RANK
    assert all(cards.values()), "every curated card lists at least one risk code"


def test_parse_example_cards_splits_entries_and_fails_loudly() -> None:
    tsx = """
export const EXAMPLE_LEIS: ExampleLei[] = [
  {
    lei: "AAAAAAAAAAAAAAAAAA11",
    signals: [
      { code: "SANCTIONED", confidence: "high" },
    ],
  },
  {
    lei: "BBBBBBBBBBBBBBBBBB22",
  },
];
"""
    assert fr.parse_example_cards(tsx) == {
        "AAAAAAAAAAAAAAAAAA11": {"SANCTIONED": "high"},
        "BBBBBBBBBBBBBBBBBB22": {},
    }
    with pytest.raises(ValueError, match="not found"):
        fr.parse_example_cards("export const OTHER = [];")


# --- each failure class ----------------------------------------------------------------


def test_a_lookup_that_meets_its_expectations_passes() -> None:
    findings, summary = fr.evaluate(_exp(), _payload(), rules=RULES)
    assert findings == []
    assert summary["signals"]["SANCTIONED"] == {
        "kinds": ["risk"],
        "confidence": "high",
        "sources": ["opensanctions"],
        "count": 1,
        "leads": 0,
    }
    assert summary["lei_confirmed_by"] == ["gleif", "wikidata"]


def test_kind_mismatch_on_the_files_claim_a_missing_kind_and_a_mixed_kind() -> None:
    payload = _payload(
        risk_signals=[
            _sig("SANCTIONED", "context"),
            _sig("GLEIF_REPORTING_EXCEPTION", "context", source="gleif"),
            _sig("SANCTIONED_SECURITY", None),
            _sig("RELATED_PEP", "risk"),
            _sig("RELATED_PEP", "context", source="openaleph"),
        ]
    )
    findings, _ = fr.evaluate(_exp(), payload, rules=RULES)
    messages = [f.message for f in findings if f.check == "kind_mismatch"]
    assert any("SANCTIONED is expected as a risk finding" in m for m in messages)
    assert any("SANCTIONED_SECURITY" in m and "no valid kind" in m for m in messages)
    assert any("RELATED_PEP arrives as both" in m for m in messages)


def test_missing_and_unexpected_signals() -> None:
    payload = _payload(
        risk_signals=[
            _sig("SANCTIONED", conf="medium"),
            _sig("FATF_GREY_LIST", source="gleif"),
            _sig("COMPLEX_CORPORATE_STRUCTURE", source="companies_house"),
        ]
    )
    findings, _ = fr.evaluate(_exp(), payload, rules=RULES)
    messages = [(f.check, f.message) for f in findings]
    assert ("missing_signal", "SANCTIONED is at medium, below the expected floor high") in messages
    assert any(c == "missing_signal" and "GLEIF_REPORTING_EXCEPTION" in m for c, m in messages)
    assert any(
        c == "unexpected_signal" and m.startswith("FATF_GREY_LIST is present") for c, m in messages
    )
    assert (
        "unexpected_signal",
        "retired code COMPLEX_CORPORATE_STRUCTURE is emitted again",
    ) in messages


def test_a_control_with_a_risk_finding_fails_but_context_is_fine() -> None:
    exp = _exp(risk={}, no_risk=True, verdict={"matches": [], "not_matches": []})
    clean = _payload(
        risk_signals=[_sig("GLEIF_REPORTING_EXCEPTION", "context", source="gleif")],
        verdict="No risk signals surfaced across the sources that answered.",
    )
    assert fr.evaluate(exp, clean, rules=RULES)[0] == []
    dirty = _payload(
        risk_signals=[*clean["risk_signals"], _sig("OFFSHORE_LEAKS", conf="medium", source="icij")]
    )
    findings, _ = fr.evaluate(exp, dirty, rules=RULES)
    assert any(f.check == "unexpected_signal" and "OFFSHORE_LEAKS" in f.message for f in findings)


def test_structural_code_repeated_in_one_lookup() -> None:
    payload = _payload(
        risk_signals=[
            *_payload()["risk_signals"],
            _sig("NON_EU_JURISDICTION", "context", "low", "gleif"),
            _sig("NON_EU_JURISDICTION", "context", "low", "opensanctions"),
        ]
    )
    findings, _ = fr.evaluate(_exp(), payload, rules=RULES)
    assert _checks(findings) == ["structural_repeated"]
    assert "appears 2 times (gleif, opensanctions)" in findings[0].message


def test_degraded_reads_clean_whatever_the_verdict_states() -> None:
    exp = _exp(risk={}, verdict={"matches": [], "not_matches": []})
    degraded = [{"source_id": "wikirate", "check": "source_read"}]
    absence = _payload(
        risk_signals=[_sig("GLEIF_REPORTING_EXCEPTION", "context", source="gleif")],
        degraded_sources=degraded,
        verdict="No risk signals surfaced across the sources that answered.",
    )
    assert _checks(fr.evaluate(exp, absence, rules=RULES)[0]) == ["degraded_reads_clean"]

    caveated = {
        **absence,
        "verdict": "No risk signals surfaced, but one source answered only in part.",
    }
    assert fr.evaluate(exp, caveated, rules=RULES)[0] == []

    # A sentence stating a finding needs the caveat too (verdict template 12).
    found = _payload(degraded_sources=degraded)
    assert _checks(fr.evaluate(_exp(), found, rules=RULES)[0]) == ["degraded_reads_clean"]
    found["verdict"] += " One source answered only in part."
    assert fr.evaluate(_exp(), found, rules=RULES)[0] == []

    # Structural-only risk is not a finding the caveat may be dropped for.
    layered = {
        **absence,
        "risk_signals": [_sig("COMPLEX_OWNERSHIP_LAYERS", conf="medium", source="companies_house")],
    }
    layered["verdict"] = "Its ownership chain has 3 intermediate corporate layers."
    assert "degraded_reads_clean" in _checks(fr.evaluate(exp, layered, rules=RULES)[0])


def test_verdict_patterns() -> None:
    findings, _ = fr.evaluate(
        _exp(),
        _payload(verdict="The records show a jurisdiction on an international watch list."),
        rules=RULES,
    )
    assert [f.check for f in findings if f.check == "verdict"] == ["verdict", "verdict"]
    findings, _ = fr.evaluate(_exp(), _payload(verdict=None), rules=RULES)
    assert any(f.message == "no verdict sentence" for f in findings)


def test_sources_liveness_and_the_placeholder_badge() -> None:
    payload = _payload(
        hits=[
            {"source_id": "gleif", "is_stub": False},
            {"source_id": "companies_house", "is_stub": False},
        ],
        source_liveness={
            "gleif": {"liveness": "snapshot"},
            "companies_house": {"liveness": "stub"},
        },
    )
    findings, _ = fr.evaluate(_exp(), payload, rules=RULES)
    checks = _checks(findings)
    assert "source_not_found" in checks  # opensanctions returned nothing
    assert "liveness" in checks  # gleif snapshot, not live/cached
    assert any(
        f.check == "placeholder_badge" and f.message.startswith("companies_house") for f in findings
    )


def test_lei_confirmation_counts_independent_origins_only() -> None:
    # OpenAleph's register collections are GLEIF: two sources, one origin.
    links = [
        {
            "key": "lei",
            "key_value": LEI.lower(),
            "hits": [{"source_id": "gleif"}, {"source_id": "openaleph"}],
        }
    ]
    findings, summary = fr.evaluate(_exp(), _payload(cross_source_links=links), rules=RULES)
    assert summary["lei_confirmed_by"] == ["gleif"]
    assert _checks(findings) == ["lei_confirmation"]


def test_layers_and_lei_registration() -> None:
    exp = _exp(intermediate_layers_min=2)
    payload = _payload(graph_shape={"intermediate_layers": 1}, subject_profile={})
    checks = _checks(fr.evaluate(exp, payload, rules=RULES)[0])
    assert "layers" in checks and "lei_registration" in checks
    ok = _payload(graph_shape={"intermediate_layers": 7})
    assert fr.evaluate(exp, ok, rules=RULES)[0] == []


def test_card_drift_in_all_three_directions() -> None:
    exp = _exp(example_card=True)
    payload = _payload(
        risk_signals=[
            *_payload()["risk_signals"],
            _sig("RELATED_PEP", conf="high", source="openaleph"),
        ]
    )
    cards = {LEI: {"SANCTIONED": "medium", "RELATED_PEP": "high", "DEBARMENT": "high"}}
    payload["risk_signals"] = [s for s in payload["risk_signals"] if s["code"] != "RELATED_PEP"]
    payload["risk_signals"].append(_sig("EXPORT_RISK", conf="medium"))
    findings, _ = fr.evaluate(exp, payload, rules=RULES, cards=cards)
    drift = sorted(f.message for f in findings if f.check == "card_drift")
    assert drift == [
        "SANCTIONED: the card says medium, production's highest is high",
        "production returns EXPORT_RISK (medium); the card does not list it",
        "the card lists DEBARMENT (high); production no longer returns it",
        "the card lists RELATED_PEP (high); production no longer returns it",
    ]
    findings, _ = fr.evaluate(exp, _payload(), rules=RULES, cards={})
    assert [f.message for f in findings] == ["no EXAMPLE_LEIS card for this curated subject"]


def test_card_drift_ignores_context_codes() -> None:
    exp = _exp(example_card=True)
    findings, _ = fr.evaluate(exp, _payload(), rules=RULES, cards={LEI: {"SANCTIONED": "high"}})
    assert findings == []


def test_mcp_disagreeing_with_lookup() -> None:
    payload = _payload()
    mcp = {
        "verdict": payload["verdict"],
        "risk_signals": [
            {"code": "SANCTIONED", "kind": "risk"},
            {"code": "GLEIF_REPORTING_EXCEPTION", "kind": "context"},
        ],
        "degraded_sources": [],
        "counts": {"risk_signals": 1, "sources_applicable": 3},
    }
    assert fr.evaluate(_exp(), payload, rules=RULES, mcp=mcp)[0] == []

    bad = copy.deepcopy(mcp)
    bad["risk_signals"][1]["kind"] = "risk"  # the Phase 153 class
    bad["verdict"] = "Something else."
    bad["counts"]["sources_applicable"] = 11
    bad["counts"]["risk_signals"] = 2
    messages = [f.message for f in fr.evaluate(_exp(), payload, rules=RULES, mcp=bad)[0]]
    assert any("risk codes differ" in m and "GLEIF_REPORTING_EXCEPTION" in m for m in messages)
    assert any("MCP verdict" in m for m in messages)
    assert any("applicable sources" in m for m in messages)
    assert any("counts.risk_signals 2" in m for m in messages)


def test_mcp_counts_follow_the_one_counting_rule_not_rows() -> None:
    """The signal-count ticket (7 Dec 2026): MCP counts distinct codes and
    name-only leads by party, so a code repeated over several records, or a
    lead, is never a mismatch. Bank Saderat read "11 ≠ 18 risk rows"."""
    payload = _payload()
    lead = {
        "code": "RELATED_DEBARMENT", "kind": "risk", "confidence": "low",
        "source_id": "opensanctions", "summary": "Possible name match only",
        "evidence": {"name_match_only": True, "subject_statement_id": "p1"},
    }
    payload["risk_signals"] = [
        {"code": "SANCTIONED", "kind": "risk", "confidence": "high", "source_id": "opensanctions"},
        {"code": "SANCTIONED", "kind": "risk", "confidence": "high", "source_id": "openaleph"},
        lead, dict(lead, source_id="openaleph"),
        {"code": "GLEIF_REPORTING_EXCEPTION", "kind": "context", "confidence": "high"},
    ]
    rows = [dict(s) for s in payload["risk_signals"]]
    mcp = {
        "verdict": payload["verdict"], "risk_signals": rows, "degraded_sources": [],
        "counts": {"risk_signals": 1, "name_only_leads": 1, "context_signals": 1,
                   "sources_applicable": 3},
    }
    messages = [f.message for f in fr.evaluate(_exp(), payload, rules=RULES, mcp=mcp)[0]
                if f.check == "mcp_mismatch"]
    assert messages == []
    mcp["counts"]["name_only_leads"] = 2
    messages = [f.message for f in fr.evaluate(_exp(), payload, rules=RULES, mcp=mcp)[0]
                if f.check == "mcp_mismatch"]
    assert messages == ["MCP counts.name_only_leads 2 ≠ 1 by the one counting rule on /lookup's signals"]


def test_an_mcp_failure_is_a_warning_not_a_failure() -> None:
    findings, _ = fr.evaluate(_exp(), _payload(), rules=RULES, mcp={"error": "ReadTimeout"})
    assert [(f.check, f.severity) for f in findings] == [("mcp_mismatch", fr.WARN)]


# --- fetching and pacing -----------------------------------------------------------


def _client(handler: Any) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_fetch_lookup_waits_out_retry_after_then_succeeds() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        return httpx.Response(200, json=_payload())

    slept: list[float] = []
    got = fr.fetch_lookup(_client(handler), "https://api.example", LEI, sleep=slept.append)
    assert got.payload is not None and got.error is None
    assert slept == [7.0] and got.attempts == 2
    assert calls[0].url.params["refresh"] == "true" and calls[0].url.params["lei"] == LEI
    assert calls[0].url.path == "/lookup"


def test_fetch_lookup_caps_the_wait_and_gives_up_after_the_retries() -> None:
    slept: list[float] = []
    got = fr.fetch_lookup(
        _client(lambda r: httpx.Response(503, headers={"Retry-After": "9999"})),
        "https://api.example",
        LEI,
        sleep=slept.append,
    )
    assert got.payload is None and got.error == "HTTP 503"
    assert slept == [120.0, 120.0]


def test_fetch_lookup_does_not_retry_a_plain_error() -> None:
    slept: list[float] = []
    got = fr.fetch_lookup(
        _client(lambda r: httpx.Response(404)), "https://api.example", LEI, sleep=slept.append
    )
    assert got.error == "HTTP 404" and slept == [] and got.attempts == 1


def test_run_paces_between_subjects_and_reports_a_failed_lookup() -> None:
    other = "5493002KJTIIGC8Y1R13"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params["lei"] == other:
            return httpx.Response(500)
        return httpx.Response(200, json=_payload())

    mcp_calls: list[str] = []

    async def mcp_call(lei: str) -> dict[str, Any]:
        mcp_calls.append(lei)
        return {"error": "not configured"}

    slept: list[float] = []
    report = asyncio.run(
        fr.run(
            [_exp(), _exp(lei=other, name="Other")],
            client=_client(handler),
            base_url="https://api.example",
            rules=RULES,
            cards={},
            mcp_call=mcp_call,
            pace_s=42.0,
            sleep=slept.append,
            stamps={"verdict_template": 4, "signal_rules": 2, "signal_rules_changed": {}},
            now=lambda: "2026-10-05T08:30:00Z",
        )
    )
    assert slept == [42.0], "one pause between two subjects, none before the first"
    assert mcp_calls == [LEI], "no MCP call when /lookup itself failed"
    first, second = report["subjects"]
    assert [f["severity"] for f in first["findings"]] == ["warn"]
    assert second["findings"] == [
        {"check": "lookup_failed", "severity": "fail", "message": "/lookup failed: HTTP 500"}
    ]
    assert report["totals"] == {
        "subjects": 2,
        "passed": 1,
        "failed": 1,
        "failed_leis": [other],
        "by_check": {"lookup_failed": 1, "mcp_mismatch": 1},
    }
    assert fr.failed(report)
    md = fr.render_markdown(report)
    assert "**1 of 2 subjects as expected**" in md
    assert "No previous report to compare against." in md


def test_fetch_lookup_retries_a_gateway_error() -> None:
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(502) if len(calls) == 1 else httpx.Response(200, json=_payload())

    slept: list[float] = []
    got = fr.fetch_lookup(_client(handler), "https://api.example", LEI, sleep=slept.append)
    assert got.payload is not None and got.attempts == 2 and slept == [30.0]


_OUTAGE = {"source_id": "wikidata", "check": "source_fetch", "reason": "timeout", "detail": "x"}
_CAP = {
    "source_id": "opencheck",
    "check": "cross_source_names",
    "reason": "truncated",
    "detail": "x",
}


def _run_twice(
    first: dict[str, Any], second: dict[str, Any]
) -> tuple[dict[str, Any], list[float], int]:
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(200, json=first if len(calls) == 1 else second)

    slept: list[float] = []
    report = asyncio.run(
        fr.run(
            [_exp()],
            client=_client(handler),
            base_url="https://api.example",
            rules=RULES,
            cards={},
            sleep=slept.append,
            stamps={"verdict_template": 4, "signal_rules": 2, "signal_rules_changed": {}},
            now=lambda: "2026-11-24T08:30:00Z",
            rerun_wait_s=99.0,
        )
    )
    return report, slept, len(calls)


def test_a_failure_during_a_source_outage_is_looked_up_again() -> None:
    # The 23 Nov 2026 shape: Wikidata did not answer, a signal fell below its
    # floor; the next lookup found it again.
    bad = _payload(degraded_sources=[_OUTAGE, _CAP])
    bad["verdict"] += " One source did not answer, so its records were not consulted."
    bad["risk_signals"][0]["confidence"] = "medium"
    report, slept, calls = _run_twice(bad, _payload())
    (subject,) = report["subjects"]
    assert calls == 2 and slept == [99.0]
    assert subject["findings"] == []
    assert subject["rerun"]["after"] == ["wikidata:source_fetch"]
    assert [f["check"] for f in subject["rerun"]["first_findings"]] == ["missing_signal"]
    assert not fr.failed(report)
    md = fr.render_markdown(report)
    assert "Looked up again" in md and "`wikidata:source_fetch`" in md
    assert "the second lookup met the expectations" in md


def test_a_failure_that_repeats_on_the_second_lookup_still_fails() -> None:
    bad = _payload(degraded_sources=[_OUTAGE])
    bad["risk_signals"][0]["confidence"] = "medium"
    report, _, calls = _run_twice(bad, bad)
    assert calls == 2 and fr.failed(report)
    assert "the second lookup failed the same way" in fr.render_markdown(report)


def test_a_screen_cap_alone_is_not_a_reason_to_look_up_again() -> None:
    bad = _payload(degraded_sources=[_CAP])
    bad["risk_signals"][0]["confidence"] = "medium"
    report, slept, calls = _run_twice(bad, _payload())
    assert calls == 1 and slept == [] and "rerun" not in report["subjects"][0]
    assert fr.failed(report)


def test_a_passing_subject_is_not_looked_up_again_whatever_was_degraded() -> None:
    good = _payload(degraded_sources=[_OUTAGE])
    good["verdict"] += " One source did not answer, so its records were not consulted."
    report, _, calls = _run_twice(good, _payload())
    assert calls == 1 and "rerun" not in report["subjects"][0]


# --- week over week -------------------------------------------------------------------


def _report(
    signals: dict[str, Any], verdict: str, rules: dict[str, Any], when: str
) -> dict[str, Any]:
    return {
        "generated_at": when,
        "rules": rules,
        "subjects": [
            {
                "lei": LEI,
                "name": "Example",
                "summary": {"signals": signals, "verdict": verdict},
                "findings": [],
            }
        ],
    }


def _row(conf: str, *sources: str, kinds: tuple[str, ...] = ("risk",)) -> dict[str, Any]:
    return {
        "kinds": list(kinds),
        "confidence": conf,
        "sources": list(sources),
        "count": len(sources),
    }


def test_diff_names_what_appeared_disappeared_and_moved() -> None:
    stamps = {"verdict_template": 4, "signal_rules": 2, "signal_rules_changed": {}}
    before = _report(
        {"RELATED_PEP": _row("medium", "openaleph"), "DEBARMENT": _row("high", "opensanctions")},
        "Old.",
        stamps,
        "2026-09-28T08:30:00Z",
    )
    now = _report(
        {
            "RELATED_PEP": _row("high", "openaleph", "opensanctions"),
            "RELATED_EXPORT_CONTROLLED": _row("high", "openaleph"),
        },
        "New.",
        stamps,
        "2026-10-05T08:30:00Z",
    )
    assert fr.diff_against(before, now) == {
        LEI: [
            "+RELATED_EXPORT_CONTROLLED (openaleph)",
            "−DEBARMENT (opensanctions)",
            "RELATED_PEP: confidence medium → high",
            "RELATED_PEP: sources +opensanctions",
            "verdict changed: 'New.'",
        ]
    }
    assert fr.diff_against(None, now) == {}


def test_diff_labels_a_rule_change_as_a_rule_change() -> None:
    before = _report(
        {"FATF_GREY_LIST": _row("high", "gleif")},
        "Watch list.",
        {"verdict_template": 3, "signal_rules": 1, "signal_rules_changed": {}},
        "a",
    )
    now = _report(
        {"SUBSIDIARY_LISTED_JURISDICTION": _row("low", "gleif", kinds=("context",))},
        "No risk signals.",
        {
            "verdict_template": 4,
            "signal_rules": 2,
            "signal_rules_changed": {"2": ["FATF_GREY_LIST", "SUBSIDIARY_LISTED_JURISDICTION"]},
        },
        "b",
    )
    assert fr.diff_against(before, now) == {
        LEI: [
            "+SUBSIDIARY_LISTED_JURISDICTION (gleif) (rule change)",
            "−FATF_GREY_LIST (gleif) (rule change)",
            "verdict changed (verdict template changed): 'No risk signals.'",
        ]
    }


def test_rule_stamps_come_from_the_watchlist() -> None:
    from opencheck import watchlist
    from opencheck.verdict import VERDICT_TEMPLATE

    stamps = fr.rule_stamps()
    assert stamps["verdict_template"] == VERDICT_TEMPLATE
    assert stamps["signal_rules"] == watchlist.SIGNAL_RULES
    assert set(stamps["signal_rules_changed"]) == {str(k) for k in watchlist.SIGNAL_RULES_CHANGED}


def test_the_script_refuses_to_start_without_golden_files(tmp_path: Path) -> None:
    import importlib.util

    path = Path(fr.__file__).resolve().parent.parent / "scripts" / "findings_regression.py"
    spec = importlib.util.spec_from_file_location("findings_regression_script", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.main(["--golden", str(tmp_path), "--out", str(tmp_path / "r")]) == 2
    (tmp_path / "bad.json").write_text("{}")
    assert module.main(["--golden", str(tmp_path), "--out", str(tmp_path / "r")]) == 2


# --- disclosure (the disclosure-status ticket, 3 Nov 2026) ---------------------


def _disclosure_findings(exp_extra: dict[str, Any], **payload_over: Any) -> list[str]:
    exp = {**_exp(), **exp_extra}
    findings, _ = fr.evaluate(exp, _payload(**payload_over), rules=RULES)
    return [f.message for f in findings if f.check == "disclosure"]


def test_disclosure_floor_passes_and_fails() -> None:
    assert _disclosure_findings({"disclosure": {"gleif": ["exempt"]}}) == []
    msgs = _disclosure_findings({"disclosure": {"gleif": ["declared"]}})
    assert msgs == ["gleif: expected disclosure value 'declared', got ['exempt']"]


def test_every_applicable_source_needs_a_value() -> None:
    status = _payload()["disclosure_status"]
    status["sources"].pop("climatetrace")
    assert _disclosure_findings({}, disclosure_status=status) == [
        "climatetrace has no disclosure value"
    ]


def test_a_run_without_the_field_warns_unless_the_file_asserts_it() -> None:
    exp = _exp()
    findings, _ = fr.evaluate(exp, _payload(disclosure_status=None), rules=RULES)
    d = [f for f in findings if f.check == "disclosure"]
    assert [f.severity for f in d] == [fr.WARN]
    findings, _ = fr.evaluate(
        {**exp, "disclosure": {"gleif": ["exempt"]}}, _payload(disclosure_status=None), rules=RULES
    )
    assert [f.severity for f in findings if f.check == "disclosure"] == [fr.FAIL]


def test_a_disclosure_expectation_is_validated() -> None:
    with pytest.raises(ValueError, match="unknown value"):
        fr.validate_expectation({**_exp(), "disclosure": {"gleif": ["hidden"]}})
    with pytest.raises(ValueError, match="non-empty list"):
        fr.validate_expectation({**_exp(), "disclosure": {"gleif": []}})


# --- a register subject (the no-LEI search ticket) ------------------------------

REG = "GB-COH:OC346224"


def _reg_exp(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "lei": REG,
        "risk": {},
        "context": [],
        "sources_found": ["companies_house"],
        "liveness": {"companies_house": ["live", "cached"]},
        "lei_confirmed_min": 0,
        "verdict": {"matches": [r"^Dissolved"], "not_matches": []},
    }
    base.update(over)
    return _exp(**base)


def _reg_payload(**over: Any) -> dict[str, Any]:
    base = _payload(
        lei=None,
        scheme="GB-COH",
        id="OC346224",
        verdict="Dissolved on 19 Jan 2016, according to UK Companies House.",
        risk_signals=[],
        hits=[{"source_id": "companies_house", "is_stub": False}],
        source_liveness={"companies_house": {"liveness": "cached"}},
        cross_source_links=[],
        subject_profile={"lei_registration": None},
        sources_applicable=["companies_house"],
        disclosure_status={"sources": {"companies_house": {"values": ["none_filed"]}}},
    )
    base.update(over)
    return base


def test_a_register_subject_validates_and_must_not_claim_an_lei() -> None:
    fr.validate_expectation(_reg_exp())
    assert fr.is_register_subject(REG) and not fr.is_register_subject(LEI)
    assert fr.register_parts(REG) == ("GB-COH", "OC346224")
    with pytest.raises(ValueError, match="no LEI to confirm"):
        fr.validate_expectation(_reg_exp(lei_confirmed_min=1))
    with pytest.raises(ValueError, match="homepage card"):
        fr.validate_expectation(_reg_exp(example_card=True))


def test_a_register_subject_is_looked_up_on_the_register_route() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200, json=_reg_payload())

    got = fr.fetch_lookup(_client(handler), "https://api.example", REG, sleep=lambda s: None)
    assert got.payload is not None
    assert calls[0].url.path == "/lookup-register"
    assert dict(calls[0].url.params) == {"scheme": "GB-COH", "id": "OC346224", "refresh": "true"}


def test_a_register_subject_carries_no_lei_registration_and_no_gleif_count() -> None:
    mcp = {"risk_signals": [], "verdict": _reg_payload()["verdict"], "degraded_sources": [],
           "counts": {"sources_applicable": 1, "risk_signals": 0}}
    findings, _ = fr.evaluate(_reg_exp(), _reg_payload(), rules=RULES, mcp=mcp)
    assert findings == []
    borrowed = _reg_payload(subject_profile={"lei_registration": {"status": "ISSUED"}})
    findings, _ = fr.evaluate(_reg_exp(), borrowed, rules=RULES)
    assert _checks(findings) == ["lei_registration"]
