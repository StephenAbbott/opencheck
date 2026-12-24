"""Tests for the related-party name cross-check.

Covers the deterministic helpers (target extraction, name scoring,
DOB compatibility, dedupe) directly, plus an integration test that
exercises ``assess_cross_source_names`` against mocked OpenSanctions
and EveryPolitician adapters.
"""

from __future__ import annotations

from typing import Any

import pytest

from opencheck import cross_check
from opencheck.config import get_settings
from opencheck.cross_check import (
    RELATED_PEP,
    RELATED_SANCTIONED,
    _birth_year_compatible,
    _collect_targets,
    _name_score,
    _normalise,
    NameScreen,
    assess_cross_source_names,
    match_summary,
)
from opencheck.sources import REGISTRY, SearchKind, SourceHit, source_display_name


# ---------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------


def test_normalise_strips_diacritics_and_punctuation() -> None:
    assert _normalise("Władysław Sikorski") == "wladyslaw sikorski"
    assert _normalise("María-José d'Almeida") == "maria jose d almeida"
    assert _normalise("  Vladimir   Putin!  ") == "vladimir putin"


def test_name_score_exact_after_normalisation_is_one() -> None:
    assert _name_score("Vladimir Putin", "VLADIMIR PUTIN") == 1.0
    assert _name_score("María-José", "Maria Jose") == 1.0


def test_name_score_returns_high_for_minor_differences() -> None:
    # Single-character typos still cross the 0.88 threshold the
    # cross-check uses.
    assert _name_score("Vladimir Putin", "Vladmir Putin") > 0.88


def test_name_score_is_low_for_unrelated_names() -> None:
    assert _name_score("Vladimir Putin", "John Smith") < 0.5


# ---------------------------------------------------------------------
# Target extraction
# ---------------------------------------------------------------------


def _person(sid: str, full_name: str | None = None, *, birth: str | None = None,
            person_type: str = "knownPerson") -> dict[str, Any]:
    rd: dict[str, Any] = {"personType": person_type}
    if full_name:
        rd["names"] = [{"type": "individual", "fullName": full_name}]
    if birth:
        rd["birthDate"] = birth
    return {"statementId": sid, "recordType": "person", "recordDetails": rd}


def _entity(sid: str, name: str | None = None, *, entity_type: str = "registeredEntity") -> dict[str, Any]:
    rd: dict[str, Any] = {"entityType": {"type": entity_type}}
    if name:
        rd["name"] = name
    return {"statementId": sid, "recordType": "entity", "recordDetails": rd}


def test_collect_targets_extracts_known_persons_and_entities() -> None:
    bods = [
        _person("p1", "Vladimir Putin", birth="1952-10-07"),
        _entity("e1", "Acme Holdings"),
    ]
    targets = _collect_targets(bods)
    assert {(t["kind"], t["name"]) for t in targets} == {
        ("person", "Vladimir Putin"),
        ("entity", "Acme Holdings"),
    }
    p = next(t for t in targets if t["kind"] == "person")
    assert p["birth_year"] == 1952


def test_collect_targets_skips_unknown_persons_and_anonymous_entities() -> None:
    bods = [
        _person("p1", person_type="unknownPerson"),
        _entity("e1", "Anon Co", entity_type="anonymousEntity"),
        _person("p2", "Real Person"),
    ]
    targets = _collect_targets(bods)
    assert [t["statement_id"] for t in targets] == ["p2"]


def test_collect_targets_skips_records_without_a_name() -> None:
    bods = [
        _person("p1", None),
        _entity("e1", None),
    ]
    assert _collect_targets(bods) == []


# ---------------------------------------------------------------------
# DOB compatibility
# ---------------------------------------------------------------------


def _hit_with_birth(years: list[str]) -> SourceHit:
    return SourceHit(
        source_id="opensanctions",
        hit_id="X",
        kind=SearchKind.PERSON,
        name="X",
        summary="",
        identifiers={},
        raw={"properties": {"birthDate": years}},
        is_stub=False,
    )


def test_birth_year_compatible_passes_when_target_has_no_year() -> None:
    assert _birth_year_compatible(None, _hit_with_birth(["1980"])) is True


def test_birth_year_compatible_passes_when_hit_has_no_year() -> None:
    hit = SourceHit(
        source_id="opensanctions",
        hit_id="X",
        kind=SearchKind.PERSON,
        name="X",
        summary="",
        identifiers={},
        raw={"properties": {}},
        is_stub=False,
    )
    assert _birth_year_compatible(1952, hit) is True


def test_birth_year_compatible_within_one_year() -> None:
    assert _birth_year_compatible(1952, _hit_with_birth(["1952-10-07"])) is True
    assert _birth_year_compatible(1952, _hit_with_birth(["1953"])) is True
    assert _birth_year_compatible(1952, _hit_with_birth(["1990"])) is False


# ---------------------------------------------------------------------
# Integration — assess_cross_source_names
# ---------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _live_with_key(monkeypatch):
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENSANCTIONS_API_KEY", "test-key")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


class _StubAdapter:
    """Tiny stand-in for an adapter — returns a canned list of hits
    regardless of query, used to inject results into the cross-check."""

    def __init__(self, hits: list[SourceHit]) -> None:
        self._hits = hits

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        return list(self._hits)


def _stub(monkeypatch, source_id: str, hits: list[SourceHit]) -> None:
    monkeypatch.setitem(REGISTRY, source_id, _StubAdapter(hits))


async def test_no_op_when_live_disabled(monkeypatch) -> None:
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    get_settings.cache_clear()
    bundle = [_person("p1", "Vladimir Putin")]
    assert await assess_cross_source_names(bundle) == []


async def test_no_op_without_opensanctions_key(monkeypatch) -> None:
    monkeypatch.delenv("OPENSANCTIONS_API_KEY", raising=False)
    get_settings.cache_clear()
    bundle = [_person("p1", "Vladimir Putin")]
    assert await assess_cross_source_names(bundle) == []


async def test_emits_related_sanctioned_for_matching_person(monkeypatch) -> None:
    """OS returns a sanctioned record matching the related person's name."""
    sanctioned_hit = SourceHit(
        source_id="opensanctions",
        hit_id="NK-bp",
        kind=SearchKind.PERSON,
        name="Vladimir Putin",
        summary="",
        identifiers={"opensanctions_id": "NK-bp"},
        raw={
            "id": "NK-bp",
            "schema": "Person",
            "properties": {
                "name": ["Vladimir Putin"],
                "topics": ["sanction"],
                "birthDate": ["1952-10-07"],
            },
            "topics": ["sanction"],
        },
        is_stub=False,
    )
    _stub(monkeypatch, "opensanctions", [sanctioned_hit])
    _stub(monkeypatch, "everypolitician", [])

    bundle = [_person("p1", "Vladimir Putin", birth="1952-10-07")]
    signals = await assess_cross_source_names(bundle)
    assert [s.code for s in signals] == [RELATED_SANCTIONED]
    s = signals[0]
    assert s.confidence == "high"
    assert s.evidence["subject_statement_id"] == "p1"
    assert s.evidence["matched_name"] == "Vladimir Putin"
    assert s.source_id == "opensanctions"


def _os_person_hit(
    hit_id: str,
    name: str,
    topics: list[str],
    *,
    birth: str | None = None,
    country: str | None = None,
) -> SourceHit:
    props: dict[str, Any] = {"name": [name], "topics": topics}
    if birth:
        props["birthDate"] = [birth]
    if country:
        props["country"] = [country]
    return SourceHit(
        source_id="opensanctions",
        hit_id=hit_id,
        kind=SearchKind.PERSON,
        name=name,
        summary="",
        identifiers={"opensanctions_id": hit_id},
        raw={"id": hit_id, "schema": "Person", "properties": props, "topics": topics},
        is_stub=False,
    )


async def test_name_only_person_match_is_not_asserted(monkeypatch) -> None:
    """The Liverpool FC false positive (2026-08-15).

    A connected "Michael Gordon" name-matched Michael R. Gordon, a Wall
    Street Journal correspondent on Russia's MFA retaliation list. The
    record publishes no birth date and no nationality, so nothing beyond
    the name agrees — and the report asserted a related-party finding
    anyway. It must now read as a possible match, not a fact.
    """
    _stub(monkeypatch, "opensanctions",
          [_os_person_hit("ru-mfa-x", "Michael R. Gordon", ["sanction.counter"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names(
        [_person("p1", "Michael Gordon", birth="1962-01-01")]
    )
    assert len(signals) == 1
    sig = signals[0]
    # 0.9333 — under 0.95, so the fuzzy band, so low.
    assert sig.confidence == "low"
    assert sig.evidence["name_match_only"] is True
    assert sig.evidence["corroboration"] == []
    assert sig.summary.startswith("Possible name match only")
    # Knowing OUR side's birth date must not read as agreement when the
    # hit publishes none. That inference is the bug.
    assert "no birth date or nationality in common" in sig.summary


async def test_agreeing_birth_year_restores_full_confidence(monkeypatch) -> None:
    """With a second attribute agreeing, the match is an assertion again."""
    _stub(monkeypatch, "opensanctions",
          [_os_person_hit("NK-p", "Vladimir Putin", ["sanction"], birth="1952-10-07")])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names(
        [_person("p1", "Vladimir Putin", birth="1952-10-07")]
    )
    assert [s.confidence for s in signals] == ["high"]
    assert signals[0].evidence["corroboration"] == ["birth_year"]
    assert signals[0].evidence["name_match_only"] is False
    # The clause is English, not a field name: "confirmed on birth_year" put a
    # column name in a sentence a reader sees on the report.
    assert "birth year also agrees" in signals[0].summary
    assert "birth_year" not in signals[0].summary


def test_match_summary_names_the_source_the_way_the_registry_does() -> None:
    """The sentence is read on the report; the slug belongs in `source_id`.

    Live on a Related PEP finding: "shares a name with a record on openaleph".
    The registry calls it OpenAleph, and every other user-facing surface goes
    through `sourceLabel` for exactly this reason.
    """
    prose = match_summary(
        target={"kind": "person", "name": "A B"},
        source_id="openaleph",
        summary_extra="PEP (role.pep)",
        corroboration=(),
    )
    assert "on OpenAleph," in prose
    assert "openaleph" not in prose

    # A source that is not a registered adapter still gets a name — `icij`
    # produces signals through the reconciliation endpoint, not an adapter.
    assert "ICIJ Offshore Leaks" in match_summary(
        target={"kind": "entity", "name": "C D"},
        source_id="icij",
        summary_extra="in a leak collection",
        corroboration=(),
    )


def test_source_display_name_falls_back_to_the_id_not_to_a_guess() -> None:
    assert source_display_name("opensanctions") == "OpenSanctions"
    assert source_display_name("no_such_source") == "no_such_source"


async def test_an_entity_matched_on_name_alone_is_medium_and_says_so(monkeypatch) -> None:
    """No identifier and no country in common: a possible match, capped at
    medium (the company-name ticket, 24 Dec 2026)."""
    _stub(monkeypatch, "opensanctions",
          [_os_entity_hit("NK-g", "Gazprom", ["sanction"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Gazprom")])
    assert [s.confidence for s in signals] == ["medium"]
    assert signals[0].evidence["name_match_only"] is True
    assert signals[0].summary.startswith("Possible name match only: related entity 'Gazprom'")


def test_conflicting_middle_initials_still_score_above_the_gate() -> None:
    """Pins *why* the corroboration rule exists rather than a higher
    threshold. Two definitively different people score HIGHER than a
    genuine abbreviation pair, so no threshold separates them: raising
    the gate drops the true positive first.
    """
    from opencheck.cross_check import _name_score

    true_pair = _name_score("Michael Gordon", "Michael R. Gordon")
    false_pair = _name_score("Michael R. Gordon", "Michael E. Gordon")
    assert false_pair > true_pair, (
        "if this ever inverts, a threshold fix becomes viable and the "
        "corroboration rule can be revisited"
    )
    assert true_pair >= 0.88 and false_pair >= 0.88


def _os_entity_hit(hit_id: str, name: str, topics: list[str]) -> SourceHit:
    return SourceHit(
        source_id="opensanctions",
        hit_id=hit_id,
        kind=SearchKind.ENTITY,
        name=name,
        summary="",
        identifiers={"opensanctions_id": hit_id},
        raw={
            "id": hit_id,
            "schema": "Company",
            "properties": {"name": [name], "topics": topics},
            "topics": topics,
        },
        is_stub=False,
    )


async def test_sanction_linked_emits_related_sanctions_linked_not_sanctioned(monkeypatch) -> None:
    """A matched record tagged `sanction.linked` (only) must NOT be reported as
    a related *sanctioned* entity — it's a distinct, softer
    RELATED_SANCTIONS_LINKED signal."""
    from opencheck.cross_check import RELATED_SANCTIONS_LINKED

    _stub(monkeypatch, "opensanctions", [_os_entity_hit("NK-l", "Vale S.A.", ["corp.public", "sanction.linked"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Vale S.A.")])
    assert [s.code for s in signals] == [RELATED_SANCTIONS_LINKED]
    assert "linked to sanctioned entities" in signals[0].summary


async def test_debarment_emits_related_debarment(monkeypatch) -> None:
    """A matched record tagged `debarment` → RELATED_DEBARMENT."""
    from opencheck.cross_check import RELATED_DEBARMENT

    _stub(monkeypatch, "opensanctions", [_os_entity_hit("NK-d", "Acme Ltd", ["debarment"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Acme Ltd")])
    assert [s.code for s in signals] == [RELATED_DEBARMENT]
    assert "on an exclusion list" in signals[0].summary


async def test_debarment_and_adjacency_are_both_reported(monkeypatch) -> None:
    """A related hit that is both sanctions-linked and debarred reports both.

    These are two independent facts about the same party, so the old
    one-signal-per-hit ladder was discarding one of them. Order stays
    most-severe-first so a caller taking ``[0]`` gets the headline (the
    Vale S.A. related case).
    """
    from opencheck.cross_check import RELATED_DEBARMENT, RELATED_SANCTIONS_LINKED

    _stub(monkeypatch, "opensanctions",
          [_os_entity_hit("NK-v", "Vale S.A.", ["corp.public", "sanction.linked", "debarment"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Vale S.A.")])
    assert [s.code for s in signals] == [RELATED_DEBARMENT, RELATED_SANCTIONS_LINKED]
    assert all(s.hit_id == "NK-v" for s in signals)


async def test_control_suppresses_adjacency_but_not_debarment(monkeypatch) -> None:
    """The one suppression that survives multi-signal reporting.

    ``sanction.linked`` is a declared superset of ``sanction.control``, so a
    controlled entity always carries both and the weaker chip is the same
    fact stated less precisely — dropped. A debarment is a genuinely
    different fact, so it is kept alongside.
    """
    from opencheck.cross_check import (
        RELATED_DEBARMENT,
        RELATED_SANCTIONS_CONTROLLED,
        RELATED_SANCTIONS_LINKED,
    )

    _stub(monkeypatch, "opensanctions",
          [_os_entity_hit("NK-sub", "Rosneft Trading SA",
                          ["sanction.control", "sanction.linked", "debarment"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Rosneft Trading SA")])
    codes = [s.code for s in signals]
    assert codes == [RELATED_SANCTIONS_CONTROLLED, RELATED_DEBARMENT]
    assert RELATED_SANCTIONS_LINKED not in codes
    assert "ownership chain" in signals[0].summary


async def test_designated_and_controlled_both_reported(monkeypatch) -> None:
    """A related party designated in its own right *and* inside another
    designated party's ownership chain reports both — matching what
    ``risk.py`` already does for the subject. Being sanctioned and being
    owned by someone sanctioned are different facts."""
    from opencheck.cross_check import RELATED_SANCTIONED, RELATED_SANCTIONS_CONTROLLED

    _stub(monkeypatch, "opensanctions",
          [_os_entity_hit("NK-d", "Designated Co", ["sanction", "sanction.control"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Designated Co")])
    assert [s.code for s in signals] == [
        RELATED_SANCTIONED,
        RELATED_SANCTIONS_CONTROLLED,
    ]


async def test_counter_sanctioned_related_party_is_not_related_sanctioned(
    monkeypatch,
) -> None:
    """The Liverpool FC case (2026-08-15). A connected person name-matched a
    record on Russia's MFA retaliation list — a genuine counter-designation
    of a US journalist — and the report said "Related sanctioned". The
    counter-designation must surface as its own code, and RELATED_SANCTIONED
    must not appear at all."""
    from opencheck.cross_check import RELATED_COUNTER_SANCTIONED, RELATED_SANCTIONED

    _stub(monkeypatch, "opensanctions",
          [_os_entity_hit("ru-mfa-x", "Counter Listed Co", ["sanction.counter"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Counter Listed Co")])
    assert [s.code for s in signals] == [RELATED_COUNTER_SANCTIONED]
    assert RELATED_SANCTIONED not in {s.code for s in signals}
    assert "weak democratic institutions" in signals[0].summary


async def test_counter_sanction_is_ranked_last(monkeypatch) -> None:
    """Ordering is a contract: consumers take ``[0]`` as the headline
    finding. A counter-designation is structurally a direct listing, so a
    naive ladder would put it first — ahead of a real OFAC designation on
    the same record."""
    from opencheck.cross_check import (
        RELATED_COUNTER_SANCTIONED,
        RELATED_SANCTIONED,
        RELATED_SANCTIONS_LINKED,
    )

    _stub(monkeypatch, "opensanctions",
          [_os_entity_hit("NK-mix", "Mixed Listing Co",
                          ["sanction", "sanction.counter", "sanction.linked"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Mixed Listing Co")])
    assert [s.code for s in signals] == [
        RELATED_SANCTIONED,
        RELATED_SANCTIONS_LINKED,
        RELATED_COUNTER_SANCTIONED,
    ]


async def test_export_control_emits_related_export_controlled(monkeypatch) -> None:
    """A matched record tagged `export.control` → RELATED_EXPORT_CONTROLLED
    (Phase 118). Before, an export-controlled related party produced no
    signal at all — fetched, matched, silently unclassified."""
    from opencheck.cross_check import RELATED_EXPORT_CONTROLLED

    _stub(monkeypatch, "opensanctions",
          [_os_entity_hit("NK-bis", "Acme Ltd", ["export.control"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Acme Ltd")])
    assert [s.code for s in signals] == [RELATED_EXPORT_CONTROLLED]
    assert "export-control restrictions" in signals[0].summary
    # The prose no longer prints the slug (Phase 134) — it is a taxonomy key,
    # and the sentence already says the same thing in English. What the
    # classification was derived from is kept machine-readably instead.
    assert "export.control" not in signals[0].summary
    assert signals[0].evidence["topics"] == ["export.control"]


async def test_export_family_no_suppression_and_ladder_order(monkeypatch) -> None:
    """No suppression within the export family (upstream declares no superset
    relationship, unlike sanction.linked over sanction.control), and the
    export-controlled rung outranks plain sanction adjacency: it is a
    restriction on the party itself, so a caller taking ``[0]`` must get it
    ahead of `linked to sanctioned entities`."""
    from opencheck.cross_check import (
        RELATED_EXPORT_CONTROL_LINKED,
        RELATED_EXPORT_CONTROLLED,
        RELATED_EXPORT_RISK,
        RELATED_SANCTIONS_LINKED,
    )

    _stub(monkeypatch, "opensanctions",
          [_os_entity_hit("NK-mix-exp", "Acme Ltd",
                          ["sanction.linked", "export.control",
                           "export.control.linked", "export.risk"])])
    _stub(monkeypatch, "everypolitician", [])

    signals = await assess_cross_source_names([_entity("e1", "Acme Ltd")])
    assert [s.code for s in signals] == [
        RELATED_EXPORT_CONTROLLED,
        RELATED_SANCTIONS_LINKED,
        RELATED_EXPORT_CONTROL_LINKED,
        RELATED_EXPORT_RISK,
    ]


async def test_emits_related_pep_for_pep_topic_or_everypolitician(
    monkeypatch,
) -> None:
    """OS returns ``role.pep`` topic; EP returns the same PEP — dedupe
    keeps the higher-confidence signal."""
    os_hit = SourceHit(
        source_id="opensanctions",
        hit_id="OS-1",
        kind=SearchKind.PERSON,
        name="Vladimir Putin",
        summary="",
        identifiers={},
        raw={"properties": {"topics": ["role.pep"]}, "topics": ["role.pep"]},
        is_stub=False,
    )
    ep_hit = SourceHit(
        source_id="everypolitician",
        hit_id="Q7747-pep",
        kind=SearchKind.PERSON,
        name="Vladimir Putin",
        summary="",
        identifiers={},
        raw={"properties": {}},
        is_stub=False,
    )
    _stub(monkeypatch, "opensanctions", [os_hit])
    _stub(monkeypatch, "everypolitician", [ep_hit])

    bundle = [_person("p1", "Vladimir Putin")]
    signals = await assess_cross_source_names(bundle)
    codes_by_source = {(s.code, s.source_id) for s in signals}
    assert (RELATED_PEP, "opensanctions") in codes_by_source
    assert (RELATED_PEP, "everypolitician") in codes_by_source


async def test_no_match_below_threshold(monkeypatch) -> None:
    """Names that don't match at >=0.88 don't produce signals."""
    hit = SourceHit(
        source_id="opensanctions",
        hit_id="OS-noise",
        kind=SearchKind.PERSON,
        name="Volodymyr Zelenskyy",
        summary="",
        identifiers={},
        raw={"topics": ["sanction"]},
        is_stub=False,
    )
    _stub(monkeypatch, "opensanctions", [hit])
    _stub(monkeypatch, "everypolitician", [])
    bundle = [_person("p1", "Vladimir Putin")]
    assert await assess_cross_source_names(bundle) == []


async def test_birth_year_filter_drops_wrong_dob(monkeypatch) -> None:
    """Same name + wildly different birth year → not a match."""
    hit = SourceHit(
        source_id="opensanctions",
        hit_id="OS-other-putin",
        kind=SearchKind.PERSON,
        name="Vladimir Putin",
        summary="",
        identifiers={},
        raw={
            "topics": ["sanction"],
            "properties": {"birthDate": ["1990-01-01"]},
        },
        is_stub=False,
    )
    _stub(monkeypatch, "opensanctions", [hit])
    _stub(monkeypatch, "everypolitician", [])
    bundle = [_person("p1", "Vladimir Putin", birth="1952-10-07")]
    assert await assess_cross_source_names(bundle) == []


async def test_entity_targets_only_emit_sanctioned_signal(monkeypatch) -> None:
    """Entities can be SANCTIONED but never PEP."""
    pep_hit = SourceHit(
        source_id="opensanctions",
        hit_id="OS-pep",
        kind=SearchKind.ENTITY,
        name="Acme Holdings",
        summary="",
        identifiers={},
        raw={"topics": ["role.pep"]},
        is_stub=False,
    )
    sanction_hit = SourceHit(
        source_id="opensanctions",
        hit_id="OS-sanction",
        kind=SearchKind.ENTITY,
        name="Acme Holdings",
        summary="",
        identifiers={},
        raw={"topics": ["sanction"]},
        is_stub=False,
    )
    # OS returns both for the same entity name; only the sanctioned
    # record should emit a signal.
    _stub(monkeypatch, "opensanctions", [pep_hit, sanction_hit])

    bundle = [_entity("e1", "Acme Holdings")]
    signals = await assess_cross_source_names(bundle)
    assert [s.code for s in signals] == [RELATED_SANCTIONED]


async def test_max_targets_caps_request_volume(monkeypatch) -> None:
    """``max_targets`` bounds how many statements get cross-checked."""
    calls: list[str] = []

    class CountingAdapter:
        async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
            calls.append(query)
            return []

    monkeypatch.setitem(REGISTRY, "opensanctions", CountingAdapter())
    monkeypatch.setitem(REGISTRY, "everypolitician", CountingAdapter())

    bundle = [_person(f"p{i}", f"Person {i}") for i in range(10)]
    await assess_cross_source_names(bundle, max_targets=3)
    # 3 targets × 2 adapters (OS + EP) = 6 calls.
    assert len(calls) == 6


async def test_dedupe_collapses_duplicate_signals(monkeypatch) -> None:
    """Two probes hitting the same upstream record id should collapse
    to one signal."""

    # Stub both OS and EP to return the same hit — dedupe should
    # collapse them, since they share (code, source_id, hit_id, subject).
    same_hit = SourceHit(
        source_id="opensanctions",
        hit_id="OS-same",
        kind=SearchKind.PERSON,
        name="Vladimir Putin",
        summary="",
        identifiers={},
        raw={"topics": ["role.pep"]},
        is_stub=False,
    )
    _stub(monkeypatch, "opensanctions", [same_hit, same_hit])
    _stub(monkeypatch, "everypolitician", [])

    bundle = [_person("p1", "Vladimir Putin")]
    signals = await assess_cross_source_names(bundle)
    assert len(signals) == 1


# ---------------------------------------------------------------------
# Degraded-screen visibility
#
# An upstream failure must never be indistinguishable from a clean
# screen — "no RELATED_SANCTIONED signals" has to mean "we asked and
# nothing came back", not "the probe threw and we swallowed it".
# ---------------------------------------------------------------------


class _FailingAdapter:
    """Adapter whose search always raises — stands in for an upstream
    outage (HTTP 5xx, timeout, auth expiry)."""

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        raise RuntimeError("upstream exploded")


async def test_opensanctions_failure_logs_degraded_warning(
    monkeypatch, caplog
) -> None:
    monkeypatch.setitem(REGISTRY, "opensanctions", _FailingAdapter())
    _stub(monkeypatch, "everypolitician", [])

    bundle = [_person("p1", "Vladimir Putin")]
    with caplog.at_level("WARNING", logger="opencheck.cross_check"):
        signals = await assess_cross_source_names(bundle)

    # Still fails soft — the rest of the lookup is unaffected.
    assert signals == []
    text = caplog.text
    assert "degraded" in text
    assert "opensanctions failed for 1 of 1 name(s)" in text
    assert "not a clean screen" in text
    # Privacy: related-party names must not reach hosted logs.
    assert "Vladimir Putin" not in text


async def test_everypolitician_failure_is_reported_separately(
    monkeypatch, caplog
) -> None:
    _stub(monkeypatch, "opensanctions", [])
    monkeypatch.setitem(REGISTRY, "everypolitician", _FailingAdapter())

    bundle = [_person("p1", "Vladimir Putin")]
    with caplog.at_level("WARNING", logger="opencheck.cross_check"):
        await assess_cross_source_names(bundle)

    assert "everypolitician failed for 1 of 1 name(s)" in caplog.text
    assert "opensanctions failed" not in caplog.text


async def test_clean_screen_logs_no_warning(monkeypatch, caplog) -> None:
    _stub(monkeypatch, "opensanctions", [])
    _stub(monkeypatch, "everypolitician", [])

    bundle = [_person("p1", "Vladimir Putin")]
    with caplog.at_level("WARNING", logger="opencheck.cross_check"):
        assert await assess_cross_source_names(bundle) == []

    assert caplog.text == ""


async def test_missing_key_in_live_mode_warns(monkeypatch, caplog) -> None:
    """Live mode with no key means the screen never runs at all —
    that is a deployment fault and must be visible in the logs."""
    monkeypatch.delenv("OPENSANCTIONS_API_KEY", raising=False)
    get_settings.cache_clear()

    bundle = [_person("p1", "Vladimir Putin")]
    with caplog.at_level("WARNING", logger="opencheck.cross_check"):
        assert await assess_cross_source_names(bundle) == []

    assert "OPENSANCTIONS_API_KEY is not set" in caplog.text


async def test_offline_mode_is_quiet(monkeypatch, caplog) -> None:
    """Offline/demo mode is an expected state, not a degradation."""
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "false")
    get_settings.cache_clear()

    bundle = [_person("p1", "Vladimir Putin")]
    with caplog.at_level("WARNING", logger="opencheck.cross_check"):
        assert await assess_cross_source_names(bundle) == []

    assert caplog.text == ""


# ---------------------------------------------------------------------------
# The screen reports itself — EveryPolitician gets a card (Phase 132)
# ---------------------------------------------------------------------------


async def test_screen_reports_names_read_and_the_records_matched(monkeypatch) -> None:
    """EveryPolitician is queried on every lookup and was announced on none.

    The out-collector is what lets the report say so: how many related-party
    names the screen actually read, and which EveryPolitician records matched
    — carried whole, with the party they matched, because the row's sentence
    is about the party named in the company's records and not the politician.
    """
    ep_hit = SourceHit(
        source_id="everypolitician",
        hit_id="poli-1",
        kind=SearchKind.PERSON,
        name="Vladimir Putin",
        summary="President · RU",
        identifiers={"opensanctions_id": "poli-1"},
        raw={
            "id": "poli-1",
            "schema": "Person",
            "properties": {"name": ["Vladimir Putin"], "topics": ["role.pep"]},
        },
        is_stub=False,
    )
    _stub(monkeypatch, "opensanctions", [])
    _stub(monkeypatch, "everypolitician", [ep_hit])

    screen = NameScreen()
    bundle = [
        _person("p1", "Vladimir Putin"),
        _entity("e1", "Acme Holdings"),  # entities are not screened against EP
    ]
    signals = await assess_cross_source_names(bundle, screen=screen)

    assert [s.code for s in signals] == [RELATED_PEP]
    assert screen.names_screened == 2
    assert len(screen.matches) == 1
    match = screen.matches[0]
    assert match.source_id == "everypolitician"
    assert match.hit.hit_id == "poli-1"
    assert match.target_name == "Vladimir Putin"
    assert match.subject_statement_id == "p1"


async def test_screen_records_nothing_when_it_could_not_run(monkeypatch) -> None:
    """No key means no query, so the report must not claim a source answered."""
    monkeypatch.delenv("OPENSANCTIONS_API_KEY", raising=False)
    get_settings.cache_clear()
    screen = NameScreen()
    await assess_cross_source_names([_person("p1", "Vladimir Putin")], screen=screen)
    assert screen.names_screened == 0
    assert screen.matches == []


async def test_a_clean_screen_still_reports_the_names_it_read(monkeypatch) -> None:
    """"Screened, nothing found" is a different answer from "not screened",
    and the card has to be able to tell them apart."""
    _stub(monkeypatch, "opensanctions", [])
    _stub(monkeypatch, "everypolitician", [])
    screen = NameScreen()
    await assess_cross_source_names(
        [_person("p1", "Nobody Notable"), _person("p2", "Also Nobody")],
        screen=screen,
    )
    assert screen.names_screened == 2
    assert screen.matches == []


# ---------------------------------------------------------------------
# Phase 290 — the subject's own name, screened at subject level
# ---------------------------------------------------------------------


def _os_entity_hit(hit_id: str, name: str, topics: list[str]) -> SourceHit:
    return SourceHit(
        source_id="opensanctions",
        hit_id=hit_id,
        kind=SearchKind.ENTITY,
        name=name,
        summary="",
        identifiers={"opensanctions_id": hit_id},
        raw={"id": hit_id, "schema": "Company", "properties": {"name": [name], "topics": topics}, "topics": topics},
        is_stub=False,
    )


def _register_subject_bundle() -> list[dict[str, Any]]:
    subj = {
        "statementId": "ch-metastar",
        "recordType": "entity",
        "recordDetails": {
            "entityType": {"type": "registeredEntity"},
            "name": "METASTAR INVEST LLP",
            "jurisdiction": {"code": "GB"},
            "identifiers": [{"scheme": "GB-COH", "id": "OC346224"}],
        },
        "source": {"description": "UK Companies House"},
    }
    return [subj, _person("p1", "Vladimir Putin", birth="1952-10-07")]


async def test_screen_subject_words_and_codes_the_match_as_the_companys_own(monkeypatch) -> None:
    """A subject anchored on a register number has no LEI-keyed OpenSanctions
    record to be screened through. With ``screen_subject`` its own name is
    screened once: the match carries the subject-level code, is anchored on
    ``evidence.statement_id`` with ``subject: True``, and never reads
    "Related entity". The related person is still screened as before."""
    _stub(monkeypatch, "opensanctions", [
        _os_entity_hit("NK-metastar", "METASTAR INVEST LLP", ["sanction"]),
    ])
    _stub(monkeypatch, "everypolitician", [])
    bundle = _register_subject_bundle()

    signals = await assess_cross_source_names(
        bundle, subject_lei="GB-COH:OC346224", screen_subject=True
    )
    by_code = {s.code: s for s in signals}
    assert "SANCTIONED" in by_code and "RELATED_SANCTIONED" not in by_code
    subject_sig = by_code["SANCTIONED"]
    assert subject_sig.evidence["statement_id"] == "ch-metastar"
    assert subject_sig.evidence["subject"] is True
    assert "subject_statement_id" not in subject_sig.evidence
    assert subject_sig.summary.lower().startswith(
        "possible name match only: the looked-up company's name 'metastar invest llp' matches a record on opensanctions"
    )
    assert "Related entity" not in subject_sig.summary


async def test_without_screen_subject_the_register_subject_is_simply_excluded(monkeypatch) -> None:
    """Phase 235's exclusion holds for a register reference: the subject's
    statement is not a related party, and without ``screen_subject`` it is
    not screened at all here (the hop's bundle anchor, say)."""
    _stub(monkeypatch, "opensanctions", [
        _os_entity_hit("NK-metastar", "METASTAR INVEST LLP", ["sanction"]),
    ])
    _stub(monkeypatch, "everypolitician", [])
    signals = await assess_cross_source_names(
        _register_subject_bundle(), subject_lei="GB-COH:OC346224"
    )
    assert all(s.evidence.get("subject_statement_id") != "ch-metastar" for s in signals)
    assert "SANCTIONED" not in {s.code for s in signals}


# ---------------------------------------------------------------------
# Distinctive-token gate on the OpenSanctions path (the Phase 120 rule,
# extended from ICIJ to cross_check)
# ---------------------------------------------------------------------


def _os_linked_entity_hit(name: str, hit_id: str = "OS-ent") -> SourceHit:
    return SourceHit(
        source_id="opensanctions",
        hit_id=hit_id,
        kind=SearchKind.ENTITY,
        name=name,
        summary="",
        identifiers={},
        raw={"topics": ["sanction.linked"]},
        is_stub=False,
    )


async def test_boilerplate_legal_form_collision_is_not_a_signal(monkeypatch) -> None:
    """The Rosneft shape: two Russian LLCs whose names are the same
    «Общество с ограниченной ответственностью» text around a different
    company name. Similarity clears 0.88 on the legal form alone; the
    distinctive tokens ("rn kapital" / "rn bunker") disagree, so no
    RELATED_SANCTIONS_LINKED."""
    from opencheck import names

    target = 'Общество с ограниченной ответственностью "РН-Капитал"'
    matched = 'Общество с ограниченной ответственностью "РН-Бункер"'
    # Self-check: the score gate alone would let this through.
    assert names.name_similarity(target, matched) >= 0.88
    _stub(monkeypatch, "opensanctions", [_os_linked_entity_hit(matched)])
    assert await assess_cross_source_names([_entity("e1", target)]) == []


@pytest.mark.parametrize(
    ("target", "matched"),
    [
        # A shared last word, and one letter apart: both cleared 0.88 on the
        # legal form and passed the token rule (24 Dec 2026).
        ("Товариство з обмеженою відповідальністю «Баварія Центр»", "Товариство з обмеженою відповідальністю «Центр»"),
        ("Товариство з обмеженою відповідальністю «Контакт Б»", "Товариство з обмеженою відповідальністю «Контракт»"),
    ],
)
async def test_a_long_legal_form_does_not_carry_a_different_company(
    monkeypatch, target: str, matched: str
) -> None:
    from opencheck import names

    assert names.name_similarity(target, matched) >= names.NAME_MATCH_THRESHOLD
    _stub(monkeypatch, "opensanctions", [_os_linked_entity_hit(matched)])
    assert await assess_cross_source_names([_entity("e1", target)]) == []
    # The same company still matches.
    _stub(monkeypatch, "opensanctions", [_os_linked_entity_hit(target)])
    assert await assess_cross_source_names([_entity("e1", target)]) != []


async def test_same_company_with_and_without_legal_form_still_matches(
    monkeypatch,
) -> None:
    """The gate is a precision filter, not a recall cut: an entity whose
    names differ only in legal form or case still produces its signal."""
    _stub(monkeypatch, "opensanctions", [_os_linked_entity_hit("GAZPROM PJSC")])
    signals = await assess_cross_source_names([_entity("e1", "Gazprom PJSC")])
    assert [s.code for s in signals] == [cross_check.RELATED_SANCTIONS_LINKED]

    _stub(monkeypatch, "opensanctions", [_os_linked_entity_hit("BP RUSSIAN INVESTMENTS LIMITED")])
    signals = await assess_cross_source_names(
        [_entity("e2", "BP Russian Investments Ltd")]
    )
    assert [s.code for s in signals] == [cross_check.RELATED_SANCTIONS_LINKED]


async def test_person_names_bypass_the_token_gate(monkeypatch) -> None:
    """A personal name carries no legal form and is all distinctive
    tokens; it keeps the person path (score + corroboration ladder) and is
    never routed through the organisation gate."""
    hit = SourceHit(
        source_id="opensanctions",
        hit_id="OS-sechin",
        kind=SearchKind.PERSON,
        name="Igor Ivanovich Sechin",
        summary="",
        identifiers={},
        raw={"topics": ["sanction"]},
        is_stub=False,
    )
    _stub(monkeypatch, "opensanctions", [hit])
    _stub(monkeypatch, "everypolitician", [])
    signals = await assess_cross_source_names([_person("p1", "Igor Ivanovich Sechin")])
    assert RELATED_SANCTIONED in {s.code for s in signals}


async def test_corporate_officer_filed_as_a_person_is_gated_as_an_organisation(
    monkeypatch,
) -> None:
    """A person statement holding a company name is an organisation for
    matching purposes — the same classifier the ICIJ screen uses."""
    from opencheck import names

    target = "CSC CORPORATE SERVICES (UK) LIMITED"
    matched = "HMSA CORPORATE SERVICES (UK) LIMITED"
    assert names.name_similarity(target, matched) >= 0.88
    hit = SourceHit(
        source_id="opensanctions",
        hit_id="OS-hmsa",
        kind=SearchKind.PERSON,
        name=matched,
        summary="",
        identifiers={},
        raw={"topics": ["sanction"]},
        is_stub=False,
    )
    _stub(monkeypatch, "opensanctions", [hit])
    _stub(monkeypatch, "everypolitician", [])
    assert await assess_cross_source_names([_person("p1", target)]) == []
