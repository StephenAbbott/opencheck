"""The variance check's arithmetic (scripts/eval_narrative_variance.py).

The script itself calls the model and runs by hand; what is pinned here is the
per-packet row it reports, built from canned results, so a change to the
measures is caught without a key.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND / "scripts"))

from eval_narrative_variance import jaccard, mean_pairwise, summarise_runs, words  # noqa: E402

from opencheck.narrative import EvidencePacket  # noqa: E402
from opencheck.narrative.summarise import NarrativeResult  # noqa: E402
from opencheck.narrative.validate import ValidationResult  # noqa: E402

PACKET = EvidencePacket.model_validate(
    json.loads((BACKEND / "tests/golden_narrative/03_no_psc_gap.json").read_text())
)


def _run(summary: str, ids: list[list[str]], confidence: str = "medium", ok: bool = True):
    claims = [{"id": f"c{i}", "text": "x", "fact_ids": f} for i, f in enumerate(ids)]
    return NarrativeResult(
        summary=summary,
        claims=claims,
        overall_confidence=confidence,
        model="m",
        validation=ValidationResult(ok=ok, valid_claims=claims, summary=summary),
    )


def test_jaccard_and_pairwise():
    assert jaccard(set(), set()) == 1.0
    assert jaccard({"a", "b"}, {"b", "c"}) == 1 / 3
    assert mean_pairwise([{"a"}]) is None
    assert mean_pairwise([{"a"}, {"a"}, {"a"}]) == 1.0


def test_words_ignores_case_and_punctuation():
    assert words("Harbourpoint, B.V. is REGISTERED.") == {"harbourpoint", "b", "v", "is", "registered"}


def test_identical_runs_read_as_stable():
    every = sorted(PACKET.risk_ids() | PACKET.gap_ids() | {"f1"})
    runs = [_run("Harbourpoint Nominees B.V. is registered.", [every]) for _ in range(3)]
    row = summarise_runs(PACKET, runs)
    assert row["runs"] == 3
    assert row["grounded"] == 3
    assert row["core_ids"] == row["union_ids"] == every
    assert row["all_gaps_cited"] == 3
    assert row["id_overlap"] == 1.0 and row["word_overlap"] == 1.0
    assert row["confidence"] == ["medium"]


def test_a_run_that_chose_other_evidence_shows_in_core_and_union():
    gaps = sorted(PACKET.gap_ids())
    a = _run("Harbourpoint Nominees B.V. is registered.", [["f1", *gaps]])
    b = _run("Harbourpoint Nominees B.V. has no disclosed owner.", [[*gaps]], confidence="low", ok=False)
    row = summarise_runs(PACKET, [a, b])
    assert row["core_ids"] == gaps
    assert row["union_ids"] == sorted({"f1", *gaps})
    assert row["grounded"] == 1
    assert row["id_overlap"] < 1.0 and row["word_overlap"] < 1.0
    assert row["confidence"] == ["low", "medium"]
