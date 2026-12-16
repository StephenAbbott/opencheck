"""The OKF bundle at ``okf/`` is a conformant v0.2 bundle, and stays one.

``scripts/generate_okf.py --check`` runs in CI's drift job; these tests pin
the same thing in the suite, plus the reading rules of ``opencheck.okf`` that
a consumer of the bundle (a catalogue importing it, the viewer) relies on.
"""

from __future__ import annotations

import importlib.util
from datetime import datetime, timezone
from pathlib import Path

import pytest

from opencheck import okf
from opencheck.sources import REGISTRY

REPO = Path(__file__).resolve().parents[2]
BUNDLE = REPO / "okf"


def _script(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "backend" / "scripts" / f"{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


generate_okf = _script("generate_okf")
generate_okf_viz = _script("generate_okf_viz")


def _concepts() -> dict[str, tuple[dict, str]]:
    return {
        f.relative_to(BUNDLE).as_posix(): okf.parse_concept(f.read_text(encoding="utf-8"))
        for f in sorted(BUNDLE.rglob("*.md"))
        if f.name not in okf.RESERVED
    }


# --- the committed bundle ------------------------------------------------------


def test_the_bundle_is_conformant_v0_2() -> None:
    concepts, issues = generate_okf.bundle_issues()
    assert concepts > len(REGISTRY)
    assert issues == []


def test_the_root_index_declares_the_version() -> None:
    assert okf.index_issues((BUNDLE / "index.md").read_text(encoding="utf-8"), is_root=True) == []


def test_generated_concepts_match_the_registry() -> None:
    assert generate_okf.stale_concepts() == []


def test_every_registered_source_has_a_concept() -> None:
    concepts = _concepts()
    assert {f"sources/{sid}.md" for sid in REGISTRY} <= set(concepts)


def test_every_concept_says_who_wrote_it_and_what_from() -> None:
    for path, (meta, _) in _concepts().items():
        assert meta["generated"]["by"], path
        assert okf.status_of(meta) in okf.STATUSES, path
    for sid in REGISTRY:
        meta, body = _concepts()[f"sources/{sid}.md"]
        assert meta["generated"]["by"] == generate_okf.GENERATOR
        ids = [s["id"] for s in meta["sources"]]
        # Every source a generated concept lists is cited by a claim in it.
        assert sorted(ids) == sorted(set(okf.footnote_references(body))), sid


def test_no_concept_claims_a_review_that_is_not_recorded() -> None:
    """``verified`` is a statement that someone checked the concept. Nothing
    records such a check yet, so nothing may carry it: a trust tier every
    concept gets for free tells a consumer nothing. When reviews are recorded,
    this test changes to read them."""
    for path, (meta, _) in _concepts().items():
        assert "verified" not in meta, path
        assert okf.trust_tier(meta) == "unverified"


def test_no_generated_concept_depends_on_the_environment() -> None:
    """``live_available`` depends on which API keys are set; a generated
    concept that carried it would differ between a laptop and CI."""
    for sid in REGISTRY:
        text = (BUNDLE / "sources" / f"{sid}.md").read_text(encoding="utf-8")
        assert "live_available" not in text


def test_the_drift_check_ignores_only_the_dates() -> None:
    text = (BUNDLE / "sources" / "gleif.md").read_text(encoding="utf-8")
    redated = text.replace("at: 20", "at: 19").replace("last_modified: 20", "last_modified: 19")
    assert redated != text
    assert generate_okf._norm(redated) == generate_okf._norm(text)
    assert generate_okf._norm(text.replace("status: stable", "status: draft")) != generate_okf._norm(text)


def test_without_git_history_the_committed_date_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    """CI checks out one commit, where every file's last commit reads as that
    commit. The generator must then keep the date already committed."""
    path = BUNDLE / "sources" / "gleif.md"
    committed, _ = okf.parse_concept(path.read_text(encoding="utf-8"))
    monkeypatch.setattr(generate_okf, "_history_available", lambda: False)
    generate_okf._git_last_changed.cache_clear()
    try:
        regenerated, _ = okf.parse_concept(generate_okf._source_concept(REGISTRY["gleif"]))
    finally:
        generate_okf._git_last_changed.cache_clear()
    assert regenerated["generated"] == committed["generated"]


def test_the_viewer_reads_the_same_fields() -> None:
    bundle = generate_okf_viz.build_bundle()
    by_id = {c["id"]: c for c in bundle["concepts"]}
    gleif = by_id["sources/gleif"]
    assert gleif["status"] == "stable" and gleif["trust"] == "unverified"
    assert gleif["generated_by"] == generate_okf.GENERATOR
    assert {s["id"] for s in gleif["sources"]} >= {"adapter", "licence-matrix"}
    # A `sources` entry naming another concept is an edge, as a body link is.
    assert "licensing/matrix" in gleif["links"]
    assert "standards/bods" in by_id["api/export"]["links"]


# --- the reading rules (OKF v0.2 §5) -------------------------------------------


def test_a_bare_verified_mapping_is_one_event() -> None:
    event = {"by": "human:someone", "at": "2026-06-25T09:00:00Z"}
    assert okf.normalize_verified({"verified": event}) == [event]
    assert okf.normalize_verified({"verified": [event, event]}) == [event, event]
    assert okf.normalize_verified({}) == []


def test_trust_tiers() -> None:
    assert okf.trust_tier({}) == "unverified"
    assert okf.trust_tier({"verified": {"by": "process:nightly", "at": "x"}}) == "machine-confirmed"
    assert (
        okf.trust_tier({"verified": [{"by": "process:nightly"}, {"by": "human:someone"}]})
        == "human-reviewed"
    )


def test_absent_status_is_stable() -> None:
    assert okf.status_of({}) == "stable"
    assert okf.status_of({"status": "deprecated"}) == "deprecated"


def test_stale_is_a_plain_comparison_with_an_absolute_instant() -> None:
    now = datetime(2026, 9, 23, tzinfo=timezone.utc)
    assert okf.is_stale({"stale_after": "2026-09-23T00:00:00Z"}, now)
    assert not okf.is_stale({"stale_after": "2026-09-23T00:00:01Z"}, now)
    assert not okf.is_stale({}, now)
    # A bare date has no UTC offset, so it is not an OKF timestamp.
    assert not okf.is_stale({"stale_after": "2026-01-01"}, now)


def test_timestamps_read_the_same_quoted_or_not() -> None:
    meta, _ = okf.parse_concept(
        "---\ntype: T\ngenerated:\n  by: process:x\n  at: 2026-06-30T14:00:00Z\n"
        "stale_after: '2026-12-31T00:00:00Z'\n---\n\nBody.\n"
    )
    assert okf.as_datetime(meta["generated"]["at"]) == datetime(2026, 6, 30, 14, tzinfo=timezone.utc)
    assert okf.as_datetime(meta["stale_after"]) == datetime(2026, 12, 31, tzinfo=timezone.utc)
    assert okf.concept_issues(meta, "Body.\n") == []


def test_footnotes_in_code_are_not_citations() -> None:
    body = "A claim.[^a]\n\n```sql\nSELECT x WHERE y ~ '[^b]'\n```\n\nInline `[^c]`.\n\n[^a]: Source A\n"
    assert okf.footnote_references(body) == ["a"]
    assert okf.footnote_definitions(body) == ["a"]


@pytest.mark.parametrize(
    ("meta", "body", "expected"),
    [
        ({}, "", "required `type`"),
        ({"type": "T", "timestamp": "2026-06-14"}, "", "v0.1 key"),
        ({"type": "T", "generated": {"at": "2026-06-14T00:00:00Z"}}, "", "generated has no `by`"),
        ({"type": "T", "generated": {"by": "process:x", "at": "2026-06-14"}}, "", "generated.at"),
        ({"type": "T", "verified": {"by": "human:x"}}, "", "verified[0] has no `at`"),
        ({"type": "T", "status": "live"}, "", "`status`"),
        ({"type": "T", "stale_after": "soon"}, "", "`stale_after`"),
        ({"type": "T", "sources": [{"id": "a"}]}, "", "sources[0] has no `resource`"),
        (
            {"type": "T", "sources": [{"id": "a", "resource": "x"}, {"id": "a", "resource": "y"}]},
            "",
            "more than once",
        ),
        ({"type": "T"}, "# Citations\n\n- x\n", "v0.1 heading"),
        ({"type": "T"}, "Claim.[^a]\n\n[^a]: A\n", "names no `sources` id"),
        ({"type": "T", "sources": [{"id": "a", "resource": "x"}]}, "Claim.[^a]\n", "no definition"),
        ({"type": "T", "sources": [{"id": "a", "resource": "x"}]}, "[^a]: A\n", "never cited"),
    ],
)
def test_what_the_check_refuses(meta: dict, body: str, expected: str) -> None:
    assert any(expected in issue for issue in okf.concept_issues(meta, body))


def test_only_the_root_index_may_carry_frontmatter() -> None:
    assert okf.index_issues("# Concepts\n", is_root=False) == []
    assert okf.index_issues('---\nokf_version: "0.2"\n---\n\n# X\n', is_root=False)
    assert okf.index_issues('---\nokf_version: "0.1"\n---\n\n# X\n', is_root=True)
    assert okf.index_issues("# X\n", is_root=True)


def test_log_headings_are_iso_dates() -> None:
    assert okf.log_issues("# Log\n\n## 2026-12-16\n* x\n") == []
    assert okf.log_issues("# Log\n\n## 16 December 2026\n* x\n")


def test_a_missing_or_broken_block_is_named() -> None:
    with pytest.raises(okf.FrontmatterError):
        okf.parse_concept("# No frontmatter\n")
    with pytest.raises(okf.FrontmatterError):
        okf.parse_concept("---\ntype: T\n\nnever closed\n")
    with pytest.raises(okf.FrontmatterError):
        okf.parse_concept("---\n- a list\n---\n")
