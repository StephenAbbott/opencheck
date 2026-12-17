#!/usr/bin/env python3
"""Does the AI summary say the same thing twice? The variance check.

Runs every golden evidence packet in ``tests/golden_narrative/`` several times
through the production ``summarise()`` (same prompt, model and validator as
``/narrative``) and reports, per packet, what stayed the same and what moved:

* **grounded**     — runs where every claim cited a real packet item (the
                     validator passed). Anything below N/N is a finding.
* **rubric**       — runs passing the whole ``eval_narrative.score`` rubric.
* **core / union** — evidence ids cited in *every* run, against ids cited in
                     *any* run. A gap between them is evidence the model chose
                     differently; it is never evidence it invented anything,
                     because an uncited id cannot reach the user.
* **risks / gaps** — runs that cited every packet risk / every packet gap.
* **id overlap**   — mean pairwise Jaccard of the cited-id sets (1.0 = the
                     same evidence every time).
* **word overlap** — mean pairwise Jaccard of the summaries' word sets: how
                     much the *wording* moves. Expected to be well below 1.0.
* **confidence**   — the ``overall_confidence`` values returned.
* **chars / claims** — min–max across runs.

Why it exists: ACRA's Audit Practice Guidance No. 1 of 2026 asks whether an AI
tool gives consistent results for the same inputs, and the narrative docs had
carried "run each golden packet 3–5x" as an open follow-up since Phase 0.
Sonnet 5.5 refuses a set ``temperature``, so sampling cannot be pinned; this
measures what that leaves.

Usage (needs ``ANTHROPIC_API_KEY`` in the environment or ``backend/.env``):

    uv run python scripts/eval_narrative_variance.py --runs 5
    uv run python scripts/eval_narrative_variance.py --runs 3 --only 02 --json out.json

The golden packets are synthetic, so nothing real leaves the machine.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import re
import sys
import time
from pathlib import Path
from statistics import mean
from typing import Any

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))
sys.path.insert(0, str(BACKEND / "scripts"))

from eval_narrative import load_packets, score  # noqa: E402

from opencheck.narrative import EvidencePacket  # noqa: E402
from opencheck.narrative.prompt import PROMPT_VERSION  # noqa: E402
from opencheck.narrative.summarise import (  # noqa: E402
    DEFAULT_MODEL,
    NarrativeResult,
    NarrativeUnavailable,
    summarise,
)


def jaccard(a: set[str], b: set[str]) -> float:
    if not a and not b:
        return 1.0
    return len(a & b) / len(a | b)


def mean_pairwise(sets: list[set[str]]) -> float | None:
    pairs = list(itertools.combinations(sets, 2))
    if not pairs:
        return None
    return mean(jaccard(a, b) for a, b in pairs)


def words(text: str) -> set[str]:
    return set(re.findall(r"[a-z0-9]+(?:['’][a-z]+)?", text.lower()))


def cited_ids(result: NarrativeResult) -> set[str]:
    ids: set[str] = set()
    for claim in result.validation.valid_claims:
        ids.update(claim.get("fact_ids") or [])
    return ids


def summarise_runs(packet: EvidencePacket, runs: list[NarrativeResult]) -> dict[str, Any]:
    """The per-packet row. Pure, so the test suite can pin it without a model."""
    cards = [score(packet, r.summary, r.validation) for r in runs]
    id_sets = [cited_ids(r) for r in runs]
    risk_ids, gap_ids = packet.risk_ids(), packet.gap_ids()
    n = len(runs)
    return {
        "runs": n,
        "grounded": sum(c["grounded"] for c in cards),
        "rubric_all": sum(all(c.values()) for c in cards),
        "rubric_failures": sorted({k for c in cards for k, v in c.items() if not v}),
        "core_ids": sorted(set.intersection(*id_sets)) if id_sets else [],
        "union_ids": sorted(set.union(*id_sets)) if id_sets else [],
        "all_risks_cited": sum(risk_ids.issubset(s) for s in id_sets),
        "all_gaps_cited": sum(gap_ids.issubset(s) for s in id_sets),
        "id_overlap": mean_pairwise(id_sets),
        "word_overlap": mean_pairwise([words(r.summary) for r in runs]),
        "confidence": sorted({r.overall_confidence for r in runs}),
        "chars": [min(len(r.summary) for r in runs), max(len(r.summary) for r in runs)] if runs else [],
        "claims": [min(len(r.claims) for r in runs), max(len(r.claims) for r in runs)] if runs else [],
        "dropped_claims": sum(len(r.validation.dropped_claims) for r in runs),
    }


def _fmt(x: float | None) -> str:
    return "–" if x is None else f"{x:.2f}"


def table(rows: dict[str, dict[str, Any]]) -> str:
    head = (
        "| Packet | Grounded | Rubric | Core / union ids | All risks cited | All gaps cited "
        "| Id overlap | Word overlap | Confidence | Chars | Claims |\n"
        "|---|---|---|---|---|---|---|---|---|---|---|"
    )
    lines = [head]
    for name, r in rows.items():
        n = r["runs"]
        lines.append(
            f"| {name} | {r['grounded']}/{n} | {r['rubric_all']}/{n} "
            f"| {len(r['core_ids'])} / {len(r['union_ids'])} "
            f"| {r['all_risks_cited']}/{n} | {r['all_gaps_cited']}/{n} "
            f"| {_fmt(r['id_overlap'])} | {_fmt(r['word_overlap'])} "
            f"| {', '.join(r['confidence'])} "
            f"| {r['chars'][0]}–{r['chars'][1]} | {r['claims'][0]}–{r['claims'][1]} |"
        )
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--model", default=os.environ.get("OPENCHECK_NARRATIVE_MODEL", DEFAULT_MODEL))
    ap.add_argument("--only", help="run only packets whose file name starts with this")
    ap.add_argument("--json", type=Path, help="also write the rows (and every summary) here")
    args = ap.parse_args()
    if args.runs < 2:
        ap.error("--runs must be at least 2: one run has nothing to compare")

    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key:
        try:
            from opencheck.config import get_settings

            api_key = get_settings().anthropic_api_key
        except Exception:
            api_key = None
    if not api_key:
        print("No ANTHROPIC_API_KEY (checked env and backend/.env); nothing to run.")
        return 2
    api_key = api_key.strip()

    packets = [(n, p) for n, p in load_packets() if not args.only or n.startswith(args.only)]
    rows: dict[str, dict[str, Any]] = {}
    texts: dict[str, list[str]] = {}
    started = time.monotonic()
    for name, packet in packets:
        results: list[NarrativeResult] = []
        for i in range(args.runs):
            try:
                results.append(summarise(packet, api_key=api_key, model=args.model))
            except NarrativeUnavailable as exc:
                print(f"✗ {name} run {i + 1}: {type(exc).__name__}")
            except Exception as exc:  # an API error is a result too: count it, carry on
                print(f"✗ {name} run {i + 1}: {type(exc).__name__}")
        print(f"• {name}: {len(results)}/{args.runs} runs answered", flush=True)
        if results:
            rows[name] = summarise_runs(packet, results)
            rows[name]["errors"] = args.runs - len(results)
            texts[name] = [r.summary for r in results]

    print()
    print(f"Model {args.model} · prompt {PROMPT_VERSION} · {args.runs} runs per packet · "
          f"{time.monotonic() - started:.0f} s\n")
    print(table(rows))
    if args.json:
        args.json.write_text(json.dumps(
            {"model": args.model, "prompt_version": PROMPT_VERSION, "runs": args.runs,
             "rows": rows, "summaries": texts},
            indent=2, ensure_ascii=False,
        ))
        print(f"\nWrote {args.json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
