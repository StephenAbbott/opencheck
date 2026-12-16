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


def test_verified_is_only_what_the_records_say() -> None:
    """``verified`` says someone or something checked the concept. It is
    written from two committed records and from nothing else, so a concept
    cannot be given a trust tier by hand or by default."""
    for path, (meta, _) in _concepts().items():
        earned = generate_okf.trust_fields(path)
        events = [
            {"by": e["by"], "at": okf.as_datetime(e["at"])} for e in okf.normalize_verified(meta)
        ]
        expected = [
            {"by": e["by"], "at": okf.as_datetime(e["at"])} for e in earned.get("verified", [])
        ]
        assert events == expected, path
        assert okf.as_datetime(meta.get("stale_after")) == okf.as_datetime(
            earned.get("stale_after")
        ), path


def test_a_review_gives_the_human_tier_and_an_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    reviews = {
        "review_interval_months": 12,
        "reviews": {"overview.md": {"by": "human:someone", "at": "2026-02-28T00:00:00Z"}},
    }
    monkeypatch.setattr(generate_okf, "load_reviews", lambda: reviews)
    fields = generate_okf.trust_fields("overview.md")
    assert fields["verified"] == [{"by": "human:someone", "at": "2026-02-28T00:00:00Z"}]
    assert fields["stale_after"] == "2027-02-28T00:00:00Z"
    assert okf.trust_tier(fields) == "human-reviewed"
    # A hand-written concept takes the keys without a word of it changing.
    before = (BUNDLE / "overview.md").read_text(encoding="utf-8")
    after = generate_okf._restamp_hand_written(BUNDLE / "overview.md")
    meta, body = okf.parse_concept(after)
    assert okf.trust_tier(meta) == "human-reviewed"
    assert body == okf.parse_concept(before)[1]
    assert okf.concept_issues(meta, body) == []


def test_a_review_must_be_a_persons(monkeypatch: pytest.MonkeyPatch) -> None:
    reviews = {
        "review_interval_months": 12,
        "reviews": {"glossary.md": {"by": "process:robot", "at": "2026-02-28T00:00:00Z"}},
    }
    monkeypatch.setattr(generate_okf, "load_reviews", lambda: reviews)
    with pytest.raises(ValueError):
        generate_okf.trust_fields("glossary.md")


def test_a_month_end_review_expires_on_a_real_day() -> None:
    leap = datetime(2028, 2, 29, tzinfo=timezone.utc)
    assert generate_okf._add_months(leap, 12) == datetime(2029, 2, 28, tzinfo=timezone.utc)
    assert generate_okf._add_months(datetime(2026, 8, 31, tzinfo=timezone.utc), 6).day == 28


def test_a_sweep_confirms_a_source_until_a_sweep_fails_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(generate_okf, "load_reviews", lambda: {"review_interval_months": 12, "reviews": {}})
    checks = {"sources": {"gleif": {"last_ok": "2026-12-07T08:00:00Z", "last_status": "ok"}}}
    monkeypatch.setattr(generate_okf, "load_machine_checks", lambda: checks)
    fields = generate_okf.trust_fields("sources/gleif.md")
    assert fields == {"verified": [{"by": generate_okf.SWEEP, "at": "2026-12-07T08:00:00Z"}]}
    assert okf.trust_tier(fields) == "machine-confirmed"
    # Not tested this week: last week's pass still stands.
    checks["sources"]["gleif"]["last_status"] = "skipped"
    assert generate_okf.trust_fields("sources/gleif.md") == fields
    # Failed this week: an earlier pass no longer vouches for it.
    checks["sources"]["gleif"]["last_status"] = "fail"
    assert generate_okf.trust_fields("sources/gleif.md") == {}
    # A sweep says nothing about a concept that is not a source.
    assert generate_okf.trust_fields("glossary.md") == {}


def test_folding_a_sweep_report() -> None:
    record = _script("record_okf_checks")
    first = record.fold(
        {
            "generated_at": "2026-12-07T08:00:00Z",
            "sources": {"a": {"status": "ok"}, "b": {"status": "fail"}, "gone": {"status": "ok"}},
        },
        {},
    )
    assert first["sources"]["a"] == {"last_ok": "2026-12-07T08:00:00Z", "last_status": "ok"}
    assert first["sources"]["b"] == {"last_status": "fail"}
    second = record.fold(
        {
            "generated_at": "2026-12-14T08:00:00Z",
            "sources": {"a": {"status": "degraded"}, "b": {"status": "ok"}},
        },
        first,
    )
    assert second["sources"]["a"] == {"last_ok": "2026-12-07T08:00:00Z", "last_status": "degraded"}
    assert second["sources"]["b"]["last_ok"] == "2026-12-14T08:00:00Z"
    assert "gone" not in second["sources"]
    with pytest.raises(ValueError):
        record.fold({"sources": {}}, {})


def test_unregistered_adapters_have_a_concept_that_says_so() -> None:
    from tests.test_sources import _DELIBERATELY_UNREGISTERED

    assert set(generate_okf.UNREGISTERED) == _DELIBERATELY_UNREGISTERED
    concepts = _concepts()
    for sid, spec in generate_okf.UNREGISTERED.items():
        meta, body = concepts[f"sources/{sid}.md"]
        assert meta["status"] == spec["status"] != "stable"
        assert meta["registered"] is False
        assert "# Status" in body
        assert sid not in REGISTRY


def test_the_review_checklist_names_every_unreviewed_concept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    review = _script("okf_review")
    now = datetime(2027, 1, 10, tzinfo=timezone.utc)
    reviews = {
        "review_interval_months": 12,
        "reviews": {
            "glossary.md": {"by": "human:someone", "at": "2026-12-20T00:00:00Z"},
            "overview.md": {"by": "human:someone", "at": "2025-12-20T00:00:00Z"},
        },
    }
    monkeypatch.setattr(review.generate_okf, "load_reviews", lambda: reviews)
    assert review.needs_review("glossary.md", reviews, now) == ""
    assert "expired" in review.needs_review("overview.md", reviews, now)
    assert review.needs_review("sources/gleif.md", reviews, now) == "never reviewed"
    waiting = {row["concept"]: row for row in review.pending(now)}
    assert "glossary.md" not in waiting and "overview.md" in waiting
    assert set(waiting) == set(_concepts()) - {"glossary.md"}
    gleif = waiting["sources/gleif.md"]
    assert gleif["kind"] == "Source" and gleif["source_url"].startswith("http")
    assert any(REGISTRY["gleif"].info.attribution in check for check in gleif["checks"])
    assert waiting["sources/brightquery.md"]["kind"] == "Source (not queried)"
    assert "- [ ]" in review.render(list(waiting.values()))


def test_a_review_is_dated_the_day_it_was_done_by_a_person() -> None:
    review = _script("okf_review")
    with pytest.raises(SystemExit):
        review.confirm(["glossary.md"], on="2026-12-01", by="process:robot", note="")
    with pytest.raises(SystemExit):
        review.confirm(["glossary.md"], on="2999-01-01", by="human:someone", note="")
    with pytest.raises(SystemExit):
        review.confirm(["no/such.md"], on="2026-12-01", by="human:someone", note="")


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
    assert gleif["status"] == "stable"
    assert gleif["trust"] == okf.trust_tier(_concepts()["sources/gleif.md"][0])
    assert by_id["sources/brightquery"]["status"] == "deprecated"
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


def test_bundle_titles_name_known_sources_and_reach_the_concept():
    """A longer bundle title is for a real source, and the concept carries it."""
    from opencheck.sources import REGISTRY

    known = set(REGISTRY) | set(generate_okf.UNREGISTERED)
    assert set(generate_okf.OKF_TITLES) <= known
    for source_id, title in generate_okf.OKF_TITLES.items():
        meta, _ = okf.parse_concept(
            (generate_okf.OKF_ROOT / "sources" / f"{source_id}.md").read_text(encoding="utf-8")
        )
        assert meta["title"] == title


def test_bundle_title_leaves_the_site_name_alone():
    """The site keeps SourceInfo.name: GLEIF stays GLEIF on a result card."""
    from opencheck.sources import REGISTRY

    assert REGISTRY["gleif"].info.name == "GLEIF"
    assert generate_okf.okf_title("gleif", "GLEIF").startswith("GLEIF — ")
    assert generate_okf.okf_title("wikidata", "Wikidata") == "Wikidata"


def test_a_review_ends_when_what_it_vouched_for_changes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A review is of the concept as it read that day."""
    fingerprint = generate_okf.review_fingerprint("sources/gleif.md")
    record = {"by": "human:someone", "at": "2026-02-28T00:00:00Z", "fingerprint": fingerprint}
    reviews = {"review_interval_months": 12, "reviews": {"sources/gleif.md": record}}
    monkeypatch.setattr(generate_okf, "load_reviews", lambda: reviews)
    monkeypatch.setattr(generate_okf, "load_machine_checks", lambda: {"sources": {}})
    assert okf.trust_tier(generate_okf.trust_fields("sources/gleif.md")) == "human-reviewed"
    # The licence, description or attribution changed after the review.
    record["fingerprint"] = "0" * 16
    assert generate_okf.trust_fields("sources/gleif.md") == {}
    # The title is not a claim: a longer bundle title leaves the review alone.
    monkeypatch.setitem(generate_okf.OKF_TITLES, "gleif", "Another title")
    assert generate_okf.review_fingerprint("sources/gleif.md") == fingerprint
    # The matrix has no fingerprint: the source reviews cover its rows.
    assert generate_okf.review_fingerprint("licensing/matrix.md") is None


def test_every_recorded_review_says_what_it_vouched_for() -> None:
    """Each stored review carries a fingerprint (the matrix has none)."""
    for concept, record in generate_okf.load_reviews()["reviews"].items():
        if concept != "licensing/matrix.md":
            assert record.get("fingerprint"), concept


def test_no_review_is_recorded_for_a_concept_that_is_gone() -> None:
    present = {
        f.relative_to(BUNDLE).as_posix() for f in BUNDLE.rglob("*.md") if f.name not in okf.RESERVED
    }
    assert set(generate_okf.load_reviews()["reviews"]) <= present
