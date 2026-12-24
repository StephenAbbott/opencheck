"""The verdict sentence must state findings without implying a conclusion,
and must never read as a clean screen when a screen did not run.
"""

from __future__ import annotations

from typing import Any

import pytest

from opencheck.verdict import build_verdict


def _sig(code: str, kind: str = "risk", **evidence: Any) -> dict[str, Any]:
    return {
        "code": code,
        "confidence": "high",
        "summary": f"{code} fired.",
        "source_id": "opensanctions",
        "hit_id": "hit-1",
        "evidence": evidence,
        "kind": kind,
    }


def _degraded(source_id: str = "opentender") -> dict[str, Any]:
    return {
        "source_id": source_id,
        "check": "debarment",
        "affected_signals": ["DEBARMENT"],
        "detail": "the upstream service timed out",
        "reason": "timeout",
    }


def test_a_genuinely_empty_run_says_so_plainly() -> None:
    # Every source answered and none of them found anything. That is a
    # result, and the sentence names the qualifier that makes it one.
    assert build_verdict([], []) == (
        "No risk signals surfaced across the sources that answered."
    )


def test_subject_sanctions_lead_the_sentence() -> None:
    v = build_verdict([_sig("SANCTIONED")], [])
    assert v == "The records show sanctions findings on the company itself."


def test_two_findings_are_joined_but_a_third_is_not() -> None:
    v = build_verdict(
        [
            _sig("SANCTIONED"),
            _sig("EXPORT_CONTROLLED"),
            _sig("OFFSHORE_LEAKS"),
        ],
        [],
    )
    assert v is not None
    # Two clauses read as a sentence; three read as a list, and the chips
    # beside the sentence already carry the full set.
    assert v.count(" and ") == 1
    assert "offshore-leaks" not in v


def test_subject_findings_outrank_related_ones() -> None:
    v = build_verdict([_sig("RELATED_SANCTIONED"), _sig("SANCTIONED")], [])
    assert v is not None
    assert v.startswith("The records show sanctions findings on the company itself")


def test_structure_is_a_second_sentence_not_asserted_as_a_finding() -> None:
    # Phase 245: risk first, structure second, as two sentences. The old
    # single sentence hung the structure off the finding with "over".
    v = build_verdict(
        [_sig("SANCTIONED"), _sig("COMPLEX_OWNERSHIP_LAYERS", layers=4)],
        [],
    )
    assert v == (
        "The records show sanctions findings on the company itself. "
        "Its ownership chain has 3 intermediate corporate layers."
    )


def test_layer_count_is_read_from_the_signal_not_recomputed() -> None:
    v = build_verdict([_sig("COMPLEX_OWNERSHIP_LAYERS", layers=7)], [])
    assert v is not None
    assert "6 intermediate corporate layers" in v


def test_deepest_layer_count_wins_when_several_are_present() -> None:
    v = build_verdict(
        [
            _sig("COMPLEX_OWNERSHIP_LAYERS", layers=3),
            _sig("COMPLEX_OWNERSHIP_LAYERS", layers=5),
        ],
        [],
    )
    assert v is not None
    assert "4 intermediate corporate layers" in v


def test_context_signals_never_produce_a_risk_clause() -> None:
    # NON_EU_JURISDICTION is kind="context" — a structural observation, not
    # an adverse finding, and the sentence must not present it as one.
    v = build_verdict([_sig("NON_EU_JURISDICTION", kind="context")], [])
    assert v is not None
    assert "finding" not in v


def test_a_clean_run_with_a_failed_check_never_reads_as_clean() -> None:
    v = build_verdict([], [_degraded()])
    assert v is not None
    assert "not a clean screen" in v
    assert "one check did not run" in v


def test_failed_checks_are_counted_by_distinct_source() -> None:
    v = build_verdict([], [_degraded("opentender"), _degraded("icij"), _degraded("icij")])
    assert v is not None
    assert "2 checks did not run" in v


def test_structure_only_run_with_a_failed_check_keeps_the_caveat() -> None:
    v = build_verdict(
        [_sig("COMPLEX_OWNERSHIP_LAYERS", layers=3)],
        [_degraded()],
    )
    assert v is not None
    assert "2 intermediate corporate layers" in v
    assert "not a clean screen" in v


def test_the_sentence_never_grades_the_company() -> None:
    # The verdict states what the records contain. Grading is the analyst's.
    banned = ("high risk", "low risk", "safe", "clean", "recommend", "should not")
    for signals in (
        [_sig("SANCTIONED"), _sig("PEP")],
        [_sig("RELATED_DEBARMENT")],
        [_sig("STATE_CONTROLLED"), _sig("COMPLEX_OWNERSHIP_LAYERS", layers=6)],
        [],
    ):
        v = build_verdict(signals, []) or ""
        lowered = v.lower()
        for word in banned:
            # "not a clean screen" is the one permitted use of "clean".
            if word == "clean" and "not a clean screen" in lowered:
                continue
            assert word not in lowered, f"{word!r} in {v!r}"


def test_the_verdict_is_at_most_two_sentences_with_no_pivot() -> None:
    # Phase 245 (Opus 5.5 check, D-H4): Shell's verdict pivoted on "over" and
    # "under" across four clauses. Two short sentences, each starting with a
    # capital, and neither preposition used to hang one clause off another.
    exc = _sig("GLEIF_REPORTING_EXCEPTION", kind="context")
    for signals, degraded in (
        ([_sig("SANCTIONED")], []),
        ([_sig("SANCTIONED"), _sig("EXPORT_CONTROLLED"), _sig("COMPLEX_OWNERSHIP_LAYERS", layers=4)], []),
        ([_sig("STATE_CONTROLLED")], []),
        ([_sig("RELATED_PEP"), _sig("RELATED_COUNTER_SANCTIONED"), exc], []),
        ([exc], [_degraded()]),
        ([_sig("COMPLEX_OWNERSHIP_LAYERS", layers=3)], [_degraded()]),
        ([], [_degraded()]),
    ):
        v = build_verdict(signals, degraded)
        assert v is not None
        sentences = [x for x in v.split(". ") if x]
        assert 1 <= len(sentences) <= 2, v
        assert v.endswith(".")
        for sentence in sentences:
            assert sentence[0].isupper(), v
        assert ", over " not in v and ", under " not in v, v


def test_shell_reads_risk_then_structure() -> None:
    # The shape the ticket quoted, as two sentences.
    v = build_verdict(
        [
            _sig("RELATED_PEP"),
            _sig("RELATED_COUNTER_SANCTIONED"),
            _sig("GLEIF_REPORTING_EXCEPTION", kind="context"),
        ],
        [],
    )
    assert v == (
        "The records show a politically exposed person among the parties named "
        "and a counter-sanctions designation by a non-mainstream authority. "
        "No parent is filed with GLEIF, which the LEI reporting rules permit."
    )


def test_structure_only_run_names_the_gap_in_its_own_sentence() -> None:
    v = build_verdict([_sig("COMPLEX_OWNERSHIP_LAYERS", layers=3)], [_degraded()])
    assert v == (
        "Its ownership chain has 2 intermediate corporate layers. "
        "One check did not run — an empty result there is not a clean screen."
    )


def test_unknown_codes_are_dropped_rather_than_half_rendered() -> None:
    # A code added to risk.py without a clause here must simply not appear,
    # never produce "Findings on the company itself" with an empty subject.
    v = build_verdict([_sig("SOME_FUTURE_CODE")], [])
    assert v is None


def test_a_source_that_did_not_answer_is_not_called_a_failed_screen() -> None:
    """A register that refused us is a coverage gap, not a screening gap.

    "an empty result there is not a clean screen" is a claim about screening —
    it is what makes an unrun sanctions check impossible to mistake for a clean
    one. A source that did not answer (jar_lithuania getting a 403) warrants
    saying so, but not that phrase: nothing about screening was affected.
    """
    source_gap = {
        "source_id": "jar_lithuania",
        "check": "source_fetch",
        "affected_signals": [],
        "detail": "The Lithuanian JAR interface did not answer (HTTP 403).",
        "reason": "upstream_error",
    }
    v = build_verdict([], [source_gap])
    assert v is not None
    assert "one source did not answer" in v
    assert "not a clean screen" not in v
    assert "did not run" not in v


def test_both_kinds_of_gap_are_reported_separately() -> None:
    source_gap = {
        "source_id": "jar_lithuania",
        "check": "source_fetch",
        "affected_signals": [],
        "detail": "did not answer",
        "reason": "upstream_error",
    }
    v = build_verdict([], [_degraded("icij"), source_gap])
    assert v is not None
    assert "one check did not run" in v
    assert "one source did not answer" in v


def test_counter_sanctions_never_read_as_sanctions() -> None:
    # Phase 153. A counter-designation is issued by the target of mainstream
    # sanctions against the sanctioning side's citizens (Phase 105). Shell plc
    # carried "Records linking it to sanctioned parties" on the strength of a
    # name-only match against Russia's list of US citizens; the sentence must
    # say what the record is and never borrow the vocabulary of a listing.
    for code in ("COUNTER_SANCTIONED", "RELATED_COUNTER_SANCTIONED"):
        v = build_verdict([_sig(code)], [])
        assert v == "The records show a counter-sanctions designation by a non-mainstream authority."
        assert "sanctioned parties" not in v.lower()
        assert "sanctions findings" not in v.lower()


def test_counter_sanctions_are_read_after_every_other_finding() -> None:
    # Two clauses make the sentence; a counter-designation must be the one
    # that drops out, never the one that displaces a PEP or a leak.
    v = build_verdict(
        [_sig("RELATED_COUNTER_SANCTIONED"), _sig("RELATED_PEP"), _sig("OFFSHORE_LEAKS")],
        [],
    )
    assert v is not None
    assert v.startswith("The records show a politically exposed person among the parties named and an appearance")
    assert "counter-sanctions" not in v
    # And with only the PEP beside it, it appears — after the PEP.
    v2 = build_verdict([_sig("RELATED_COUNTER_SANCTIONED"), _sig("RELATED_PEP")], [])
    assert v2 == (
        "The records show a politically exposed person among the parties named "
        "and a counter-sanctions designation by a non-mainstream authority."
    )


def test_intermediate_layers_evidence_is_preferred_and_layers_is_the_fallback() -> None:
    """Phase 272: the sentence counts intermediate layers, as the chip does.
    A current signal carries ``intermediate_layers``; one from a run saved
    before Phase 272 carries only ``layers`` (subject included). Both must
    give the same sentence for the same chain."""
    current = _sig("COMPLEX_OWNERSHIP_LAYERS", layers=4)
    current["evidence"]["intermediate_layers"] = 3
    legacy = _sig("COMPLEX_OWNERSHIP_LAYERS", layers=4)
    assert build_verdict([current], []) == build_verdict([legacy], []) == (
        "Its ownership chain has 3 intermediate corporate layers."
    )
    assert "deep" not in build_verdict([current], [])


def test_verdict_template_was_bumped_for_the_layer_wording() -> None:
    from opencheck.verdict import VERDICT_TEMPLATE

    # 4 = Phase 272 (intermediate layers); 5 = Phase 293 (name-only
    # offshore-leaks person matches are leads, not findings).
    assert VERDICT_TEMPLATE >= 4


def _gleif_exc(code: str, *levels: str, reason: str = "NO_LEI") -> dict[str, Any]:
    return _sig(
        code,
        kind="context" if code == "GLEIF_REPORTING_EXCEPTION" else "risk",
        exceptions=[{"relationship": lv, "reason": reason} for lv in levels],
    )


def test_an_exception_for_the_direct_parent_alone_names_the_level() -> None:
    # EIDE SEAFOOD AS (1595T7RFSMR9TFCTJX53), production check of 23 Nov
    # 2026: NO_LEI for the direct parent, an ultimate parent filed (EIDE
    # FJORDBRUK HOLDING AS). The verdict said "No parent is filed with GLEIF".
    v = build_verdict([_gleif_exc("GLEIF_REPORTING_EXCEPTION", "direct")], [])
    assert v is not None
    assert "No parent is filed" not in v
    assert v.endswith(
        "GLEIF files no direct parent, which the LEI reporting rules permit; "
        "it files an ultimate parent."
    )


def test_an_exception_for_the_ultimate_parent_alone_names_the_level() -> None:
    v = build_verdict([_gleif_exc("GLEIF_REPORTING_EXCEPTION", "ultimate")], [])
    assert v is not None and v.endswith(
        "GLEIF files no ultimate parent, which the LEI reporting rules permit; "
        "it files a direct parent."
    )


def test_both_levels_excepted_still_reads_no_parent() -> None:
    v = build_verdict(
        [_gleif_exc("GLEIF_REPORTING_EXCEPTION", "direct", "ultimate",
                    reason="NATURAL_PERSONS")],
        [],
    )
    assert v is not None and v.endswith(
        "No parent is filed with GLEIF, which the LEI reporting rules permit."
    )


def test_a_withheld_other_level_is_not_called_filed() -> None:
    # Direct permitted (NO_LEI), ultimate withheld (NON_PUBLIC → OPAQUE_OWNERSHIP):
    # GLEIF has no ultimate parent on file either, so the verdict does not
    # say it files one.
    v = build_verdict(
        [
            _gleif_exc("GLEIF_REPORTING_EXCEPTION", "direct"),
            _gleif_exc("OPAQUE_OWNERSHIP", "ultimate", reason="NON_PUBLIC"),
        ],
        [],
    )
    assert v is not None
    assert "files an ultimate parent" not in v
    assert "GLEIF files no direct parent, which the LEI reporting rules permit." in v


def test_a_finding_says_when_a_check_did_not_fully_run() -> None:
    """RIO TINTO PLC, 22 Dec 2026: 4 of 29 related parties were not screened
    and the verdict, which stated two findings, did not say so."""
    capped = {"source_id": "opencheck", "check": "cross_source_names", "reason": "truncated"}
    exc = _sig("GLEIF_REPORTING_EXCEPTION", kind="context")
    v = build_verdict([_sig("PEP"), exc], [capped])
    assert v == (
        "The records show a politically exposed person among the parties named. "
        "No parent is filed with GLEIF, which the LEI reporting rules permit. "
        "One check answered only in part — not every related party was screened."
    )
    assert "screened" not in (build_verdict([_sig("PEP"), exc], []) or "")


def test_a_code_with_no_wording_still_states_the_gap() -> None:
    v = build_verdict([_sig("SOMETHING_NEW")], [_degraded()])
    assert v is not None and "did not run" in v and "No risk signals" not in v


# ---------------------------------------------------------------------------
# Ended relationships (the ended-owner ticket, 22 Dec 2026). Structural signals
# keep them and say so; the verdict has to say it too.
# ---------------------------------------------------------------------------


def _ended(code: str, **evidence: Any) -> dict[str, Any]:
    return _sig(
        code,
        includes_ended_relationships=True,
        ended_relationship_statement_ids=["opencheck-ended"],
        **evidence,
    )


def test_a_layer_count_with_an_ended_owner_says_so() -> None:
    # JAGUAR LAND ROVER LIMITED: Tata Sons' holding ended on 22 Oct 2025 and
    # was still counted as the third layer, in the present tense.
    v = build_verdict([_ended("COMPLEX_OWNERSHIP_LAYERS", intermediate_layers=3)], [])
    assert v == (
        "Its ownership chain has 3 intermediate corporate layers, "
        "including ended relationships."
    )


def test_the_qualifier_belongs_to_the_chain_that_is_counted() -> None:
    ended_3 = _ended("COMPLEX_OWNERSHIP_LAYERS", intermediate_layers=3)
    current_3 = _sig("COMPLEX_OWNERSHIP_LAYERS", intermediate_layers=3)
    current_2 = _sig("COMPLEX_OWNERSHIP_LAYERS", intermediate_layers=2)
    current_4 = _sig("COMPLEX_OWNERSHIP_LAYERS", intermediate_layers=4)
    # A chain just as deep on current records needs no qualifier, in either order.
    for signals in ([ended_3, current_3], [current_3, ended_3], [ended_3, current_4]):
        assert "ended" not in (build_verdict(signals, []) or "")
    assert (build_verdict([current_2, ended_3], []) or "").endswith(
        "3 intermediate corporate layers, including ended relationships."
    )


@pytest.mark.parametrize(
    ("code", "phrase"),
    [
        ("STATE_CONTROLLED", "control of the company by a state or state body"),
        ("FATF_BLACK_LIST", "a jurisdiction on an international watch list"),
        ("EU_TAX_NON_COOPERATIVE", "a jurisdiction on the EU's tax non-cooperation list"),
        ("OPAQUE_OWNERSHIP", "ownership recorded in a form that obscures who benefits"),
        ("NOMINEE", "ownership recorded in a form that obscures who benefits"),
    ],
)
def test_a_risk_clause_resting_on_ended_relationships_says_so(code: str, phrase: str) -> None:
    assert build_verdict([_ended(code)], []) == (
        f"The records show {phrase} (including ended relationships)."
    )
    assert build_verdict([_sig(code)], []) == f"The records show {phrase}."


def test_one_current_signal_behind_a_clause_drops_the_qualifier() -> None:
    v = build_verdict([_ended("NOMINEE"), _sig("OPAQUE_OWNERSHIP")], [])
    assert v == "The records show ownership recorded in a form that obscures who benefits."
