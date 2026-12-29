"""The week-over-week statement diff: a retyped edge is not a lost edge.

Phase 199 retyped GEM's direct owners from ``otherInfluenceOrControl`` to
``shareholding``. The Fingrid probe's ``interest:otherInfluenceOrControl`` went
4 → 0 with the same four edges still there, and because the diff compares
against the last *successful* run, that would have redded the sweep every
Monday. These tests pin both halves: the reclassification is excused, and a
real loss of one interest type is still the alarm it was built to be.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

_had_allow_live = "OPENCHECK_ALLOW_LIVE" in os.environ
import source_health as sweep  # noqa: E402

if not _had_allow_live:
    os.environ.pop("OPENCHECK_ALLOW_LIVE", None)


def _run(counts: dict[str, int], source_id: str = "climatetrace") -> dict:
    return {source_id: {"statement_counts": counts}}


def _previous(counts: dict[str, int], source_id: str = "climatetrace") -> dict:
    return {"sources": _run(counts, source_id)}


FINGRID_BEFORE = {
    "entity": 5, "person": 0, "relationship": 4, "interest:otherInfluenceOrControl": 4,
}
FINGRID_AFTER = {
    "entity": 5, "person": 0, "relationship": 4, "interest:shareholding": 4,
}


def test_retyped_edges_are_not_a_collapse() -> None:
    assert sweep.diff_statement_counts(_run(FINGRID_AFTER), _previous(FINGRID_BEFORE)) == {}


def test_retyped_edges_are_still_reported_as_a_reclassification() -> None:
    assert sweep.reclassified_statement_counts(
        _run(FINGRID_AFTER), _previous(FINGRID_BEFORE)
    ) == {
        "climatetrace": {
            "interest:otherInfluenceOrControl": {"was": 4, "now": 0},
            "interest:shareholding": {"was": 0, "now": 4},
        }
    }


def test_losing_an_interest_type_with_nothing_in_its_place_is_still_a_collapse() -> None:
    """Estonia's beneficial owners arrive as otherInfluenceOrControl beside the
    officers' seniorManagingOfficial. If the BO half disappears behind an access
    wall the relationship total need not halve — this is the alarm."""
    before = {
        "entity": 1, "person": 6, "relationship": 6,
        "interest:seniorManagingOfficial": 4, "interest:otherInfluenceOrControl": 2,
    }
    after = {
        "entity": 1, "person": 4, "relationship": 4,
        "interest:seniorManagingOfficial": 4,
    }
    collapses = sweep.diff_statement_counts(
        _run(after, "ariregister"), _previous(before, "ariregister")
    )
    assert collapses == {
        "ariregister": {"interest:otherInfluenceOrControl": {"was": 2, "now": 0}}
    }
    assert sweep.reclassified_statement_counts(
        _run(after, "ariregister"), _previous(before, "ariregister")
    ) == {}


def test_a_retyping_that_also_loses_edges_is_still_a_collapse() -> None:
    """Gains elsewhere must not paper over a shrinking total: 50 interests
    becoming 31 is a loss whatever the per-type arithmetic says."""
    before = {"relationship": 50, "interest:a": 10, "interest:b": 40}
    after = {"relationship": 31, "interest:b": 21, "interest:c": 10}
    assert sweep.diff_statement_counts(_run(after), _previous(before)) == {
        "climatetrace": {"interest:a": {"was": 10, "now": 0}}
    }
    assert sweep.reclassified_statement_counts(_run(after), _previous(before)) == {}


def test_a_record_type_collapse_is_never_excused_by_interest_gains() -> None:
    before = {"entity": 10, "relationship": 8, "interest:otherInfluenceOrControl": 8}
    after = {"entity": 2, "relationship": 8, "interest:shareholding": 8}
    assert sweep.diff_statement_counts(_run(after), _previous(before)) == {
        "climatetrace": {"entity": {"was": 10, "now": 2}}
    }


def test_markdown_names_the_reclassification_and_still_says_no_collapse() -> None:
    report = sweep.build_report([], [], {"generated_at": "2026-09-07T06:00:00Z", "sources": {}})
    report["statement_reclassifications"] = sweep.reclassified_statement_counts(
        _run(FINGRID_AFTER), _previous(FINGRID_BEFORE)
    )
    md = sweep.render_markdown(report)
    assert "- ✅ no collapse against the run of 2026-09-07T06:00:00Z." in md
    assert (
        "- ↔️ `climatetrace` — interest types reclassified, not a collapse: "
        "interest:otherInfluenceOrControl 4 → 0, interest:shareholding 0 → 4"
    ) in md


def test_a_source_that_did_not_answer_is_not_counted_as_zero() -> None:
    """KvK, 26 Oct 2026: a 429 that outlasted the retries returned a stub
    bundle, its zeros were compared with last week's 1 entity, and the run went
    red over a rate limit already reported as a degradation."""
    probe = sweep.PROBES["kvk"]
    stub = {"source_id": "kvk", "kvk_number": "33302047", "company": None,
            "legal_name": None, "is_stub": True}
    assert sweep.statement_counts("kvk", probe, stub) is None
    now = {"kvk": {"statement_counts": sweep.statement_counts("kvk", probe, stub)}}
    assert sweep.diff_statement_counts(now, _previous({"entity": 1, "person": 0, "relationship": 0}, "kvk")) == {}


def test_a_source_that_answered_with_nothing_is_still_a_collapse() -> None:
    """The alarm the diff exists for: the register answers and the statements
    are gone."""
    now = _run({"entity": 1, "person": 0, "relationship": 0}, "ariregister")
    then = _previous({"entity": 1, "person": 3, "relationship": 3}, "ariregister")
    assert "ariregister" in sweep.diff_statement_counts(now, then)


CANADA_BEFORE = {"entity": 1, "person": 11, "relationship": 11, "interest:seniorManagingOfficial": 11}
CANADA_PARTIAL = {"entity": 1, "person": 0, "relationship": 0}


def _report(status: str, counts: dict[str, int], previous: dict) -> dict:
    row = sweep.Result(
        source_id="corporations_canada", tier="index", status=status,
        reason="", statement_counts=counts,
    )
    return sweep.build_report([row], [], previous)


def _last_week(counts: dict[str, int]) -> dict:
    return {"generated_at": "2026-12-21T17:10:00Z", **_previous(counts, "corporations_canada")}


def test_a_drop_beside_a_failed_read_does_not_fail_the_first_sweep() -> None:
    """Corporations Canada, 28 Dec 2026: one 502 on the directors call."""
    report = _report(sweep.DEGRADED, CANADA_PARTIAL, _last_week(CANADA_BEFORE))
    assert report["statement_collapses"] == {}
    assert report["statement_collapses_unconfirmed"]["corporations_canada"]["person"] == {
        "was": 11, "now": 0,
    }
    assert "- ⚠️ `corporations_canada` — " in sweep.render_markdown(report)


def test_the_same_drop_from_a_source_that_answered_still_fails() -> None:
    report = _report(sweep.OK, CANADA_PARTIAL, _last_week(CANADA_BEFORE))
    assert "corporations_canada" in report["statement_collapses"]
    assert report["statement_collapses_unconfirmed"] == {}


def test_a_drop_that_outlasts_one_sweep_fails_whatever_the_status() -> None:
    first = _report(sweep.DEGRADED, CANADA_PARTIAL, _last_week(CANADA_BEFORE))
    for status in (sweep.DEGRADED, sweep.OK):
        second = _report(status, CANADA_PARTIAL, first)
        assert second["statement_collapses"]["corporations_canada"]["person"] == {
            "was": 11, "now": 0,
        }


def test_a_recovered_source_starts_a_fresh_baseline() -> None:
    first = _report(sweep.DEGRADED, CANADA_PARTIAL, _last_week(CANADA_BEFORE))
    second = _report(sweep.OK, CANADA_BEFORE, first)
    assert second["statement_collapses"] == {}
    assert not second["sources"]["corporations_canada"].get("statement_counts_baseline")


def _week(status: str, counts: dict[str, int] | None, latest: dict | None, day: str) -> dict:
    """A sweep in a run of red weeks: the green run it is compared with stays put."""
    row = sweep.Result(
        source_id="corporations_canada", tier="index", status=status,
        reason="", statement_counts=counts,
    )
    report = sweep.build_report([row], [], _last_week(CANADA_BEFORE), latest)
    report["generated_at"] = f"2027-01-{day}T07:30:00Z"
    return report


def test_the_grace_is_used_once_while_another_source_keeps_the_sweep_red() -> None:
    first = _week(sweep.DEGRADED, CANADA_PARTIAL, None, "04")
    assert first["statement_collapses"] == {}
    second = _week(sweep.DEGRADED, CANADA_PARTIAL, first, "11")
    assert second["statement_collapses"]["corporations_canada"]["person"] == {"was": 11, "now": 0}
    third = _week(sweep.DEGRADED, CANADA_PARTIAL, second, "18")
    assert "corporations_canada" in third["statement_collapses"]


def test_a_week_with_no_counts_does_not_renew_the_grace() -> None:
    first = _week(sweep.DEGRADED, CANADA_PARTIAL, None, "04")
    silent = _week(sweep.FAIL, None, first, "11")
    assert silent["statement_collapses"] == {}
    third = _week(sweep.DEGRADED, CANADA_PARTIAL, silent, "18")
    assert "corporations_canada" in third["statement_collapses"]


def test_a_recovery_in_a_red_week_earns_the_grace_again() -> None:
    first = _week(sweep.DEGRADED, CANADA_PARTIAL, None, "04")
    recovered = _week(sweep.OK, CANADA_BEFORE, first, "11")
    third = _week(sweep.DEGRADED, CANADA_PARTIAL, recovered, "18")
    assert third["statement_collapses"] == {}
    assert "corporations_canada" in third["statement_collapses_unconfirmed"]


def test_a_published_report_older_than_the_green_run_is_not_asked() -> None:
    """The publish step failed on the green run: the release still holds the
    report before it, whose mark that run has since answered."""
    stale = _week(sweep.DEGRADED, CANADA_PARTIAL, None, "04")
    stale["generated_at"] = "2026-12-14T07:30:00Z"
    assert _week(sweep.DEGRADED, CANADA_PARTIAL, stale, "11")["statement_collapses"] == {}


def test_the_workflow_passes_both_reports() -> None:
    text = (Path(__file__).parents[2] / ".github/workflows/source-health.yml").read_text("utf-8")
    assert "gh release download source-health-latest --pattern source-health.json --dir latest" in text
    assert '--latest "$GITHUB_WORKSPACE/latest/source-health.json"' in text
