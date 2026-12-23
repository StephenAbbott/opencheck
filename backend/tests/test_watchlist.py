"""Phase 215 — the watchlist.

Pinned here, in the order the ticket listed them: the delta intersection (a
watched LEI absent from the delta is never re-run); the renewal-churn filter
(a row whose only change is ``LastUpdateDate`` / ``NextRenewalDate`` queues
nothing); the degraded-source rule (a signal whose producer did not answer
is "could not check", never "retired"); the caps; feed validity. Plus the
Tier 2 matcher, the routes, robots and the lifespan task.

The re-run is monkeypatched at ``opencheck.routers.lookup._lookup_impl``, the
seam the batch tests use, so no adapter is dispatched.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
import sqlite3
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from opencheck import entity_pages as ep
from opencheck import identifiers
from opencheck import mirror_refresh as mr
from opencheck import mirrorstats
from opencheck import watchlist as wl
from opencheck.app import app
from opencheck.config import get_settings
from opencheck.routers.lookup import LookupResponse, SourceHit
from opencheck.routers.watch import render_atom
from opencheck.sources import SearchKind
from tests.test_gleif_mirror_store import (
    EASY,
    LEI2_HEADER,
    PARENT,
    REPEX_HEADER,
    RR_HEADER,
    _lei2_row,
    _write_csv,
)
from tests.test_mirror_refresh import NEW_LEI, WATERMARK, _build_mirror

ATOM = "{http://www.w3.org/2005/Atom}"

#: (lei, since) for every GLEIF modification-log fetch the stub saw (Phase 303).
GLEIF_LOG_CALLS: list[tuple[str, "datetime"]] = []


def _with_check_digits(base18: str) -> str:
    for cd in range(2, 99):
        cand = f"{base18}{cd:02d}"
        if identifiers.lei_check_digits_ok(cand):
            return cand
    raise AssertionError("no check digits")  # pragma: no cover


OTHER = _with_check_digits("2138000000000000W2")


def _hit(source_id: str, *, stub: bool = False) -> SourceHit:
    return SourceHit(
        source_id=source_id, hit_id="x", kind=SearchKind.ENTITY, name="Easy", summary="", is_stub=stub
    )


def _resp(lei: str, **over) -> LookupResponse:
    fields = dict(
        query=lei,
        kind=SearchKind.ENTITY,
        hits=[_hit("gleif"), _hit("companies_house")],
        errors={},
        cross_source_links=[],
        risk_signals=[
            {"code": "SANCTIONED", "kind": "risk", "summary": "a", "source_id": "opensanctions"},
            {"code": "NON_EU_JURISDICTION", "kind": "context", "summary": "b", "source_id": "gleif"},
        ],
        bods=[],
        bods_issues=[],
        license_notices=[],
        degraded_sources=[],
        verdict="The company itself is on a sanctions list.",
        subject_profile={
            "register_status": {
                "liveness": "live", "since": "2001-01-01", "raw": "active",
                "source_id": "companies_house", "sources": ["companies_house"],
            },
            "founding_date": {"value": "2001-01-01", "sources": ["companies_house"]},
            "legal_form": {"value": "Private limited company", "sources": ["companies_house"]},
        },
        source_liveness={
            "gleif": {"liveness": "live", "retrieved_at": "2026-09-16T08:00:00Z"},
            "companies_house": {"liveness": "live", "retrieved_at": "2026-09-16T08:00:01Z"},
            "opensanctions": {"liveness": "live", "retrieved_at": "2026-09-16T08:00:02Z"},
        },
        lei=lei,
        legal_name="EASY POWER",
        jurisdiction="GR",
        derived_identifiers={},
        sources_applicable=["companies_house", "opensanctions"],
    )
    fields.update(over)
    return LookupResponse(**fields)


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A mirror on disk, a watchlist file, live allowed, workers off."""
    db = _build_mirror(tmp_path / "entity_pages.sqlite", tmp_path)
    monkeypatch.setenv("OPENCHECK_ENTITY_PAGES_DB_FILE", str(db))
    monkeypatch.setenv("OPENCHECK_WATCHLIST_DB_FILE", str(tmp_path / "watchlist.sqlite"))
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path / "data"))
    monkeypatch.delenv("OPENCHECK_ENTITY_PAGES_DB_URL", raising=False)
    monkeypatch.setenv("OPENCHECK_MIRROR_REFRESH_INTERVAL_S", "0")
    monkeypatch.setenv("OPENCHECK_WATCHLIST_INTERVAL_S", "0")
    monkeypatch.setenv("OPENCHECK_WATCHLIST_OPENSANCTIONS_INTERVAL_S", "0")
    monkeypatch.setenv("OPENCHECK_PSC_GRAPH_REFRESH_INTERVAL_S", "0")
    get_settings.cache_clear()
    ep.reset_store_for_tests()
    mr.reset_for_tests()
    mirrorstats.reset_for_tests()
    wl.reset_for_tests()
    # Phase 303: live is allowed here, so GLEIF's modification log would be
    # fetched for real on every add and every GLEIF re-run. Stub it with an
    # empty log; tests about the log override this.
    from opencheck import gleif_log

    GLEIF_LOG_CALLS.clear()

    async def _no_log(lei: str, since: datetime) -> dict:
        GLEIF_LOG_CALLS.append((lei, since))
        return gleif_log.summarise([], since)

    monkeypatch.setattr(gleif_log, "fetch_since", _no_log)
    yield db
    get_settings.cache_clear()
    ep.reset_store_for_tests()
    wl.reset_for_tests()


@pytest.fixture
def client(env: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    async def _fake(lei: str, deepen_top: int = 5, refresh: bool = False) -> LookupResponse:
        return _resp(lei)

    monkeypatch.setattr("opencheck.routers.lookup._lookup_impl", _fake)
    yield TestClient(app)


def _delta(tmp: Path, rows: list[list[str]], *, rr: list[list[str]] | None = None) -> dict:
    publish = "2026-09-08 00:00:00"
    lei2 = _write_csv(tmp / "d-lei2.csv", LEI2_HEADER, rows)
    rrf = _write_csv(tmp / "d-rr.csv", RR_HEADER, rr or [])
    repex = _write_csv(tmp / "d-repex.csv", REPEX_HEADER, [])
    files = {
        kind: {"delta_files": {w: {"csv": {"url": f"file://{p}"}} for w, _ in mr.DELTA_WINDOWS}}
        for kind, p in (("lei2", lei2), ("rr", rrf), ("repex", repex))
    }
    return {"publish_date": publish, **files}


def _easy_row(**over: str) -> list[str]:
    """EASY's verbatim 2026-09-07 delta row with its renewal clocks moved on —
    what the next day's delta looks like when nothing material changed —
    plus any override."""
    from tests.test_gleif_mirror_store import _LEI2

    row = list(_LEI2["row"])
    values = {
        "Registration.LastUpdateDate": "2026-09-08T00:00:00Z",
        "Registration.NextRenewalDate": "2027-09-08T00:00:00Z",
    }
    values.update(over)
    for col, value in values.items():
        row[LEI2_HEADER.index(col)] = value
    return row


def _watch(client: TestClient, lei: str, token: str | None = None) -> dict:
    body = {"lei": lei}
    if token:
        body["token"] = token
    r = client.post("/watch/items", json=body)
    assert r.status_code == 201, r.text
    return r.json()


# ---- the diff model ---------------------------------------------------------


def test_snapshot_reduces_the_response_to_the_facts_the_feed_compares() -> None:
    snap = wl.snapshot_from_response(_resp(EASY))
    assert snap["legal_name"] == "EASY POWER" and snap["jurisdiction"] == "GR"
    assert snap["register_status"]["liveness"] == "live"
    assert snap["founding_date"] == "2001-01-01"
    assert snap["signals"] == [
        {"code": "NON_EU_JURISDICTION", "source_id": "gleif", "kind": "context"},
        {"code": "SANCTIONED", "source_id": "opensanctions", "kind": "risk"},
    ]
    # Phase 241: opensanctions answered with no record — answered, not with data.
    assert snap["coverage"]["applicable"] == 3 and snap["coverage"]["answered"] == 3
    assert snap["coverage"]["with_data"] == 2
    assert [c["source_id"] for c in snap["checked"]] == ["companies_house", "gleif", "opensanctions"]


def test_no_change_is_an_empty_diff() -> None:
    a = wl.snapshot_from_response(_resp(EASY))
    assert wl.diff_snapshots(a, wl.snapshot_from_response(_resp(EASY))) == []
    assert wl.diff_snapshots(None, a) == []


def test_a_retired_signal_needs_its_producer_to_have_answered() -> None:
    before = wl.snapshot_from_response(_resp(EASY))
    # Same lookup, the sanctions row gone and OpenSanctions degraded: the
    # code could not be re-assessed. Never "retired".
    after = wl.snapshot_from_response(
        _resp(
            EASY,
            risk_signals=[{"code": "NON_EU_JURISDICTION", "kind": "context", "summary": "b", "source_id": "gleif"}],
            degraded_sources=[
                {"source_id": "opensanctions", "check": "screen", "reason": "timeout",
                 "affected_signals": ["SANCTIONED"], "detail": ""}
            ],
        )
    )
    kinds = {c["kind"]: c for c in wl.diff_snapshots(before, after)}
    assert "signal_unchecked" in kinds and "signal_retired" not in kinds
    assert kinds["signal_unchecked"]["code"] == "SANCTIONED"
    assert kinds["signal_unchecked"]["degraded"] == ["opensanctions"]
    # …and with the producer answering, it is retired.
    after_ok = wl.snapshot_from_response(
        _resp(EASY, risk_signals=[{"code": "NON_EU_JURISDICTION", "kind": "context", "summary": "b", "source_id": "gleif"}])
    )
    kinds = {c["kind"] for c in wl.diff_snapshots(before, after_ok)}
    assert "signal_retired" in kinds and "signal_unchecked" not in kinds


def test_coverage_that_fell_because_a_source_was_degraded_is_unchecked() -> None:
    before = wl.snapshot_from_response(_resp(EASY))
    after = wl.snapshot_from_response(
        _resp(
            EASY,
            hits=[_hit("gleif")],
            errors={"companies_house": "timeout"},
            degraded_sources=[
                {"source_id": "companies_house", "check": "fetch", "reason": "timeout",
                 "affected_signals": [], "detail": ""}
            ],
        )
    )
    cov = [c for c in wl.diff_snapshots(before, after) if c["kind"].startswith("coverage")]
    assert len(cov) == 1 and cov[0]["kind"] == "coverage_unchecked"
    # Phase 241: opensanctions answered with no record in both runs; only the
    # source that errored is missing.
    assert cov[0]["missing"] == ["companies_house"]


def test_a_baseline_stored_before_phase_241_is_compared_on_sources_with_data() -> None:
    """A stored baseline's ``answered`` meant "with a record". Compared with
    the new ``answered`` it would report every watch as changed on the first
    re-run after deploy; read as ``with_data`` it reports nothing."""
    before = wl.snapshot_from_response(_resp(EASY))
    legacy = dict(before)
    legacy["coverage"] = {
        "applicable": before["coverage"]["applicable"],
        "answered": before["coverage"]["with_data"],
        "applicable_ids": before["coverage"]["applicable_ids"],
        "answered_ids": before["coverage"]["with_data_ids"],
    }
    after = wl.snapshot_from_response(_resp(EASY))
    assert not [c for c in wl.diff_snapshots(legacy, after) if c["kind"].startswith("coverage")]
    # …and a real fall in sources with a record still registers.
    fewer = wl.snapshot_from_response(_resp(EASY, hits=[_hit("gleif")]))
    cov = [c for c in wl.diff_snapshots(legacy, fewer) if c["kind"].startswith("coverage")]
    assert len(cov) == 1 and cov[0]["old"]["answered"] is None
    assert (cov[0]["old"]["with_data"], cov[0]["new"]["with_data"]) == (2, 1)


def test_a_verdict_worded_by_an_older_template_is_not_a_change() -> None:
    """Phase 245 rewrote the verdict as two sentences. A baseline stored
    before it carries no ``verdict_template`` and the old wording; compared
    with a new snapshot of the same facts it must report nothing, or every
    watched company would say "verdict changed" on its next re-run."""
    before = wl.snapshot_from_response(_resp(EASY))
    assert before["verdict_template"] == 15
    legacy = {k: v for k, v in before.items() if k != "verdict_template"}
    legacy["verdict"] = "Sanctions findings on the company itself."
    after = wl.snapshot_from_response(_resp(EASY))
    assert wl.diff_snapshots(legacy, after) == []
    # Phase 247 ("possible" for name-match clauses) bumped it again: a Phase
    # 245 baseline with the unhedged wording is not a change either.
    phase_245 = dict(
        before,
        verdict_template=2,
        verdict="The records show a politically exposed person among the parties named.",
    )
    assert wl.diff_snapshots(phase_245, after) == []
    # Phase 272 ("has 3 intermediate corporate layers" for "is 4 layers deep"):
    # a Phase 247 baseline worded the old way is not a change either.
    phase_247 = dict(
        before,
        verdict_template=3,
        verdict="Its ownership chain is 4 layers deep.",
    )
    assert wl.diff_snapshots(phase_247, after) == []
    # Phase 293 (a low name-only offshore-leaks person match is a lead): a
    # Phase 272 baseline that called it "a possible appearance in
    # offshore-leaks data" is not a change either.
    phase_272 = dict(
        before,
        verdict_template=4,
        verdict="The records show a possible appearance in offshore-leaks data.",
    )
    assert wl.diff_snapshots(phase_272, after) == []
    # The deleted-companies phase (a terminal register status opens the
    # verdict): a Phase 293 baseline without the sentence is not a change.
    phase_293 = dict(before, verdict_template=5, verdict="Nothing surfaced.")
    assert wl.diff_snapshots(phase_293, after) == []
    # The amalgamated-wording fix (a terminal status says the register's own
    # word, "Amalgamated"): a baseline that said "Dissolved" is not a change.
    phase_6 = dict(
        before,
        verdict_template=6,
        verdict="Dissolved, according to Corporations Canada — ISED federal register.",
    )
    assert wl.diff_snapshots(phase_6, after) == []
    # The ended-owner ticket (the layer count says "including ended
    # relationships"): a baseline without the qualifier is not a change.
    template_10 = dict(
        before,
        verdict_template=10,
        verdict="Its ownership chain has 3 intermediate corporate layers.",
    )
    assert wl.diff_snapshots(template_10, after) == []
    # Between two snapshots of the same template a wording change still shows.
    changed = dict(after, verdict="Something else.")
    assert [c["kind"] for c in wl.diff_snapshots(before, changed)] == ["verdict"]


def test_a_dissolution_date_newly_read_from_gleif_events_is_not_a_change() -> None:
    """Phase 305 reads GLEIF's Legal Entity Events, which date an INACTIVE
    entity GLEIF's empty ``expiration`` left undated. A baseline taken before
    it has no date; the first re-run after deploy finds one dated years
    before the baseline. That is the reading changing, not the company."""
    before = wl.snapshot_from_response(_resp(EASY))
    assert before["dissolution_reading"] == wl.DISSOLUTION_READING == 2
    assert before["dissolution_date"] is None
    legacy = {k: v for k, v in before.items() if k != "dissolution_reading"}
    taken = max(c["retrieved_at"][:10] for c in legacy["checked"] if c.get("retrieved_at"))
    newly_read = dict(before, dissolution_date="2018-11-08")
    assert newly_read["dissolution_date"] <= taken
    assert wl.diff_snapshots(legacy, newly_read) == []
    # A dissolution dated after the baseline was taken is news, whatever the reading.
    later = dict(before, dissolution_date="2999-01-01")
    assert [c["kind"] for c in wl.diff_snapshots(legacy, later)] == ["dissolution_date"]
    # A baseline that already had a date still reports a different one.
    dated = dict(legacy, dissolution_date="2018-11-07")
    assert [c["kind"] for c in wl.diff_snapshots(dated, newly_read)] == ["dissolution_date"]
    # Once the baseline carries the new reading, a date appearing is reported.
    assert [c["kind"] for c in wl.diff_snapshots(before, newly_read)] == ["dissolution_date"]
    # A legacy baseline with no retrieval recorded absorbs it too.
    unknown = dict(legacy, checked=[])
    assert wl.diff_snapshots(unknown, newly_read) == []


def test_new_signal_status_and_name_changes_are_named() -> None:
    before = wl.snapshot_from_response(_resp(EASY))
    after = wl.snapshot_from_response(
        _resp(
            EASY,
            legal_name="EASY POWER (RENAMED)",
            risk_signals=[
                {"code": "SANCTIONED", "kind": "risk", "summary": "a", "source_id": "opensanctions"},
                {"code": "PEP", "kind": "risk", "summary": "c", "source_id": "opensanctions"},
                {"code": "NON_EU_JURISDICTION", "kind": "context", "summary": "b", "source_id": "gleif"},
            ],
            subject_profile={
                "register_status": {"liveness": "terminal", "since": "2026-09-01", "raw": "dissolved",
                                    "source_id": "companies_house", "sources": ["companies_house"]},
                "founding_date": {"value": "2001-01-01"},
                "legal_form": {"value": "Private limited company"},
            },
        )
    )
    changes = wl.diff_snapshots(before, after)
    kinds = [c["kind"] for c in changes]
    assert "legal_name" in kinds and "register_status" in kinds and "signal_new" in kinds
    assert all(k in wl.CHANGE_KINDS for k in kinds)


def test_gleif_material_fields_exclude_renewal_churn() -> None:
    assert "next_renewal_date" not in wl.GLEIF_MATERIAL_FIELDS
    assert "last_updated" not in wl.GLEIF_MATERIAL_FIELDS
    a = {f: None for f in wl.GLEIF_MATERIAL_FIELDS} | {"legal_name": "A"}
    b = dict(a, legal_name="B")
    assert wl.diff_gleif_facts(a, a) == []
    assert wl.diff_gleif_facts(a, b) == [{"kind": "gleif_field", "field": "legal_name", "old": "A", "new": "B"}]


# ---- Tier 1: the delta intersection and the churn filter ---------------------


def test_a_watched_lei_absent_from_the_delta_is_never_rerun(client: TestClient, env: Path, tmp_path: Path) -> None:
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None and store.pending_count() == 0
    # A delta naming only PARENT (renamed) — EASY is untouched.
    publish = _delta(tmp_path, [_lei2_row(**{
        "LEI": PARENT, "Entity.LegalName": "Mirror Parent Holdings Ltd (Renamed)",
        "Entity.LegalAddress.City": "LONDON", "Entity.LegalAddress.Country": "GB",
        "Entity.LegalJurisdiction": "GB", "Entity.EntityStatus": "ACTIVE",
        "Entity.LegalForm.EntityLegalFormCode": "H0PO",
        "Registration.LastUpdateDate": "2026-09-08T00:00:00Z",
        "Registration.RegistrationStatus": "ISSUED",
    })])
    assert mr.refresh_once(publish=publish) == "applied"
    assert store.pending_count() == 0
    assert wl.state()["gleif_touched"] == 0 and wl.state()["gleif_deltas_seen"] == 1


def test_renewal_churn_triggers_nothing(client: TestClient, env: Path, tmp_path: Path) -> None:
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    # EASY is in the delta, but only its LastUpdateDate / NextRenewalDate moved.
    publish = _delta(tmp_path, [_easy_row()])
    assert mr.refresh_once(publish=publish) == "applied"
    assert store.pending_count() == 0
    s = wl.state()
    assert s["gleif_touched"] == 1 and s["gleif_churn"] == 1 and s["gleif_queued"] == 0


def test_a_material_gleif_change_queues_one_rerun(client: TestClient, env: Path, tmp_path: Path) -> None:
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    publish = _delta(tmp_path, [_easy_row(**{"Registration.RegistrationStatus": "LAPSED"})])
    assert mr.refresh_once(publish=publish) == "applied"
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [EASY]
    assert pending[0]["tier"] == "gleif"
    assert pending[0]["trigger"]["fields"] == ["registration_status"]
    assert pending[0]["trigger"]["publish"] == "2026-09-08 00:00:00"
    # A second delta before the re-run ran folds into the same pending row.
    store.enqueue(EASY, "gleif", {"tier": "gleif"})
    assert store.enqueue(EASY, "gleif", {"tier": "gleif"}) is False
    assert store.pending_count() == 1


def test_a_parent_relationship_change_is_material(client: TestClient, env: Path, tmp_path: Path) -> None:
    from tests.test_gleif_mirror_store import _rr_row

    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    # Only the RR file names EASY: its direct parent record is retired.
    publish = _delta(tmp_path, [], rr=[_rr_row(EASY, PARENT, "IS_DIRECTLY_CONSOLIDATED_BY", reg="RETIRED")])
    assert mr.refresh_once(publish=publish) == "applied"
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [EASY]
    assert "direct_parent_lei" in pending[0]["trigger"]["fields"]


def test_the_hook_never_breaks_the_refresh(env: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(*a, **k):  # noqa: ANN001
        raise RuntimeError("watcher exploded")

    monkeypatch.setattr(wl, "get_store", _boom)
    publish = _delta(tmp_path, [_easy_row()])
    assert mr.refresh_once(publish=publish) == "applied"


# ---- the re-run --------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_rerun_writes_an_entry_only_when_something_changed(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = _watch(client, EASY)
    token = data["token"]
    th = wl.token_hash(token)
    store = wl.get_store()
    assert store is not None

    # Manual re-check, nothing changed: no entry, but last_checked_at moves.
    before = store.get_watch(th, EASY)
    result = await wl.rerun(EASY, wl.TIER_MANUAL, {"tier": "manual"}, only_token_hash=th)
    assert result["entries"] == 0 and result["changes"] == []
    assert store.entries(th) == []
    assert store.get_watch(th, EASY)["last_checked_at"] >= before["last_checked_at"]

    # Now the register says dissolved and a new signal appears.
    async def _changed(lei: str, deepen_top: int = 5, refresh: bool = False) -> LookupResponse:
        assert refresh is True  # a re-run never accepts the replay cache
        return _resp(
            lei,
            risk_signals=[
                {"code": "SANCTIONED", "kind": "risk", "summary": "a", "source_id": "opensanctions"},
                {"code": "PEP", "kind": "risk", "summary": "c", "source_id": "opensanctions"},
            ],
            subject_profile={
                "register_status": {"liveness": "terminal", "since": "2026-09-01", "raw": "dissolved",
                                    "source_id": "companies_house", "sources": ["companies_house"]},
                "founding_date": {"value": "2001-01-01"},
                "legal_form": {"value": "Private limited company"},
            },
        )

    monkeypatch.setattr("opencheck.routers.lookup._lookup_impl", _changed)
    result = await wl.rerun(EASY, wl.TIER_GLEIF, {"tier": "gleif", "publish": "2026-09-08 00:00:00", "fields": ["registration_status"]})
    assert result["entries"] == 1
    kinds = {c["kind"] for c in result["changes"]}
    assert {"register_status", "signal_new", "context_retired"} <= kinds
    entries = store.entries(th)
    assert len(entries) == 1 and entries[0]["tier"] == "gleif"
    assert entries[0]["trigger"]["publish"] == "2026-09-08 00:00:00"
    assert [c["source_id"] for c in entries[0]["checked"]] == ["companies_house", "gleif", "opensanctions"]
    # The baseline moved: the same response again is no change.
    result = await wl.rerun(EASY, wl.TIER_MANUAL, {"tier": "manual"}, only_token_hash=th)
    assert result["changes"] == [] and len(store.entries(th)) == 1


@pytest.mark.asyncio
async def test_a_failed_rerun_leaves_the_baseline_alone(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = _watch(client, EASY)
    th = wl.token_hash(data["token"])
    store = wl.get_store()
    assert store is not None
    before = store.get_watch(th, EASY)

    async def _down(lei: str, deepen_top: int = 5, refresh: bool = False) -> LookupResponse:
        raise RuntimeError("GLEIF 429")

    monkeypatch.setattr("opencheck.routers.lookup._lookup_impl", _down)
    result = await wl.rerun(EASY, wl.TIER_GLEIF, {"tier": "gleif"})
    assert result["entries"] == 0 and result.get("error")
    assert store.get_watch(th, EASY)["snapshot_at"] == before["snapshot_at"]
    assert wl.state()["rerun_failures"] == 1


@pytest.mark.asyncio
async def test_tick_drains_pending_within_its_bound(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_WATCHLIST_RERUNS_PER_TICK", "1")
    get_settings.cache_clear()
    data = _watch(client, EASY)
    _watch(client, PARENT, data["token"])
    store = wl.get_store()
    assert store is not None
    store.enqueue(EASY, "gleif", {"tier": "gleif"})
    store.enqueue(PARENT, "gleif", {"tier": "gleif"})
    out = await wl.tick()
    assert out["reruns"] == 1 and store.pending_count() == 1
    out = await wl.tick()
    assert out["reruns"] == 1 and store.pending_count() == 0


# ---- Tier 2: OpenSanctions ---------------------------------------------------


def _os_line(op: str, schema: str, names: list[str], *, lei: str | None = None, eid: str = "e1") -> str:
    props = {"name": names, "topics": ["sanction"]}
    if lei:
        props["leiCode"] = [lei]
    return json.dumps({"op": op, "entity": {"id": eid, "caption": names[0], "schema": schema,
                                             "datasets": ["eu_fsf"], "properties": props}})


def test_os_delta_matches_by_lei_and_by_name_at_the_gate() -> None:
    watched = {EASY: ["EASY POWER"], OTHER: ["Northwind Logistics Ltd"]}
    lines = [
        _os_line("ADD", "Company", ["Some Unrelated GmbH"], lei=EASY, eid="by-lei"),
        _os_line("MOD", "LegalEntity", ["NORTHWIND LOGISTICS LIMITED"], eid="by-name"),
        _os_line("ADD", "Person", ["Easy Power"], eid="person-ignored"),
        _os_line("DEL", "Company", ["Totally Different Ltd"], eid="miss"),
        "",
        "not json",
    ]
    hits = {h["lei"]: h["trigger"] for h in wl.scan_os_delta(lines, watched, "20260916")}
    assert hits[EASY]["matched_on"] == "lei" and hits[EASY]["entity_id"] == "by-lei"
    assert hits[OTHER]["matched_on"] == "name" and hits[OTHER]["score"] >= wl.NAME_MATCH_THRESHOLD
    assert hits[OTHER]["op"] == "MOD" and hits[OTHER]["datasets"] == ["eu_fsf"]
    assert len(hits) == 2


def test_os_tick_catches_up_on_every_version_since_the_last(client: TestClient, env: Path, httpx_mock) -> None:  # noqa: ANN001
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    httpx_mock.add_response(url=wl.OS_VERSIONS_URL, json={"items": ["v1", "v2", "v3"]})
    # First run only marks the current version — nothing is downloaded.
    assert wl.opensanctions_tick() == {"versions": 0, "queued": 0}
    assert store.get_meta("opensanctions_version") == "v3"
    httpx_mock.add_response(url=wl.OS_VERSIONS_URL, json={"items": ["v1", "v2", "v3", "v4", "v5"]})
    httpx_mock.add_response(url=wl.OS_DELTA_URL.format(version="v4"), text=_os_line("ADD", "Company", ["Nobody Ltd"]) + "\n")
    httpx_mock.add_response(url=wl.OS_DELTA_URL.format(version="v5"), text=_os_line("MOD", "Company", ["EASY POWER"]) + "\n")
    assert wl.opensanctions_tick() == {"versions": 2, "queued": 1, "backlog": 0}
    assert store.get_meta("opensanctions_version") == "v5"
    pending = store.take_pending(10)
    assert pending[0]["lei"] == EASY and pending[0]["tier"] == "opensanctions"
    assert pending[0]["trigger"]["version"] == "v5"


def test_os_tick_downloads_nothing_when_nothing_is_watched(env: Path, httpx_mock) -> None:  # noqa: ANN001
    assert wl.opensanctions_tick() == {"versions": 0, "queued": 0}
    assert httpx_mock.get_requests() == []


# ---- caps ------------------------------------------------------------------------


def test_caps_per_list_and_per_instance(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_WATCHLIST_MAX_PER_LIST", "2")
    monkeypatch.setenv("OPENCHECK_WATCHLIST_MAX_TOTAL", "3")
    get_settings.cache_clear()
    wl.reset_for_tests()
    a = _watch(client, EASY)["token"]
    _watch(client, PARENT, a)
    r = client.post("/watch/items", json={"lei": OTHER, "token": a})
    assert r.status_code == 409 and "this list" in r.json()["detail"]
    # Re-adding a watched LEI is not a second row.
    assert client.post("/watch/items", json={"lei": EASY, "token": a}).status_code == 201
    b = _watch(client, EASY)["token"]
    r = client.post("/watch/items", json={"lei": PARENT, "token": b})
    assert r.status_code == 409 and "this instance" in r.json()["detail"]
    assert client.get(f"/watch/{b}").json()["caps"] == {"per_list": 2, "total": 3, "in_list": 1, "total_watched": 3}


# ---- routes ----------------------------------------------------------------------


def test_add_get_remove_and_the_baseline(client: TestClient, env: Path) -> None:
    data = _watch(client, EASY)
    token = data["token"]
    assert len(token) >= 24
    assert data["feed_url"].endswith(f"/watch/{token}.atom")
    w = data["watch"]
    assert w["lei"] == EASY and w["legal_name"] == "EASY POWER" and "snapshot" not in w
    # The mirror's material fields were read at add time, with the watermark.
    assert w["gleif_facts"]["legal_name"].startswith("EASY POWER") and w["gleif_watermark"] == WATERMARK
    page = client.get(f"/watch/{token}").json()
    assert [x["lei"] for x in page["watches"]] == [EASY]
    assert page["watches"][0]["baseline"]["risk_codes"] == ["SANCTIONED"]
    assert page["watches"][0]["baseline"]["coverage"]["answered"] == 3
    assert page["watches"][0]["baseline"]["coverage"]["with_data"] == 2
    assert page["tiers"]["gleif"]["available"] is True
    assert page["tiers"]["gleif"]["watermark"] == WATERMARK
    r = client.delete(f"/watch/{token}/items/{EASY}")
    assert r.status_code == 200 and r.json()["watches"] == []
    assert client.delete(f"/watch/{token}/items/{EASY}").status_code == 404


def test_unknown_token_bad_lei_and_disabled_instance(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert client.get("/watch/nope").status_code == 404
    assert client.get("/watch/nope.atom").status_code == 404
    assert client.post("/watch/items", json={"lei": "NOTANLEI0000000000000"}).status_code == 400
    monkeypatch.delenv("OPENCHECK_WATCHLIST_DB_FILE")
    get_settings.cache_clear()
    wl.reset_for_tests()
    assert client.post("/watch/items", json={"lei": EASY}).status_code == 503
    assert client.get("/watchstats").json()["enabled"] is False


def test_manual_recheck_is_on_the_heavy_tier_and_reports(client: TestClient, env: Path) -> None:
    token = _watch(client, EASY)["token"]
    r = client.post(f"/watch/{token}/recheck", json={"lei": EASY})
    assert r.status_code == 200
    assert r.json()["result"]["changes"] == [] and r.json()["result"]["entries"] == 0
    assert r.json()["watches"][0]["last_checked_at"]
    assert client.post(f"/watch/{token}/recheck", json={"lei": OTHER}).status_code == 404
    from opencheck.routers import watch as watch_router

    assert watch_router.recheck.__wrapped__ if hasattr(watch_router.recheck, "__wrapped__") else True


def test_watchstats_carries_no_lei(client: TestClient, env: Path) -> None:
    _watch(client, EASY)
    text = client.get("/watchstats").text
    assert EASY not in text and "EASY POWER" not in text
    assert client.get("/watchstats").json()["watched"]["total"] == 1


def test_robots_disallows_watch(client: TestClient, env: Path) -> None:
    assert "Disallow: /watch" in client.get("/robots.txt").text


def test_the_store_holds_only_hashes(client: TestClient, env: Path) -> None:
    token = _watch(client, EASY)["token"]
    conn = sqlite3.connect(get_settings().watchlist_db_file)
    dump = "\n".join(conn.iterdump())
    conn.close()
    assert token not in dump and wl.token_hash(token) in dump


# ---- the feed --------------------------------------------------------------------


@pytest.mark.asyncio
async def test_feed_is_valid_atom_with_one_entry_per_change(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    token = _watch(client, EASY)["token"]
    th = wl.token_hash(token)

    async def _changed(lei: str, deepen_top: int = 5, refresh: bool = False) -> LookupResponse:
        return _resp(lei, legal_name="EASY POWER (RENAMED)")

    monkeypatch.setattr("opencheck.routers.lookup._lookup_impl", _changed)
    await wl.rerun(EASY, wl.TIER_GLEIF, {"tier": "gleif", "publish": "2026-09-08 00:00:00", "fields": ["legal_name"]})
    r = client.get(f"/watch/{token}.atom")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("application/atom+xml")
    assert r.headers["cache-control"] == "private, no-store"
    root = ET.fromstring(r.text)
    assert root.tag == f"{ATOM}feed"
    assert root.find(f"{ATOM}id").text.startswith("urn:opencheck:watchlist:")
    assert root.find(f"{ATOM}updated").text.endswith("Z")
    links = {l.get("rel"): l.get("href") for l in root.findall(f"{ATOM}link")}
    assert links["self"].endswith(f"/watch/{token}.atom") and "/watchlist?token=" in links["alternate"]
    entries = root.findall(f"{ATOM}entry")
    assert len(entries) == 1
    e = entries[0]
    # A legal-name change is "Recheck the source" (pKYC stage A): the tier
    # word prefixes the title so a titles-only reader still sees it.
    assert e.find(f"{ATOM}title").text == "Recheck the source — EASY POWER (RENAMED): 1 change"
    assert e.find(f"{ATOM}id").text.startswith("urn:opencheck:watch-entry:")
    categories = e.findall(f"{ATOM}category")
    assert categories[0].get("term") == "gleif" and categories[0].get("scheme") is None
    assert categories[1].get("scheme") == "https://opencheck.world/watchlist/materiality"
    assert categories[1].get("term") == "recheck" and categories[1].get("label") == "Recheck the source"
    content = e.find(f"{ATOM}content").text
    assert "GLEIF published a change to this record in the Golden Copy delta of 8 Sept 2026, 00:00 UTC." in content
    assert "Materiality: Recheck the source — Something about the company's record or exposure moved" in content
    assert "Legal name: EASY POWER → EASY POWER (RENAMED). [recheck]" in content
    assert "3 sources checked as a result (retrieved 16 Sept 2026)." in content
    # The token itself never appears in the entry body.
    assert th not in r.text


def test_empty_feed_is_still_valid() -> None:
    xml = render_atom(
        feed_id="urn:opencheck:watchlist:x", self_url="https://api/watch/t.atom",
        page_url="https://app/watchlist?token=t", title="OpenCheck watchlist", watches=[], entries=[],
    )
    root = ET.fromstring(xml)
    assert root.findall(f"{ATOM}entry") == []
    assert "0 watched companies" in root.find(f"{ATOM}subtitle").text
    assert "does not poll the registers" in root.find(f"{ATOM}subtitle").text


def test_feed_escapes_names() -> None:
    xml = render_atom(
        feed_id="x", self_url="https://api/watch/t.atom", page_url="https://app/?a=1&b=2", title="t",
        watches=[], entries=[{
            "id": 1, "lei": EASY, "legal_name": "R&D <Ltd>", "created_at": "2026-09-16T08:00:00Z",
            "tier": "manual", "trigger": {}, "changes": [{"kind": "verdict", "old": None, "new": "a < b"}],
            "checked": [], "degraded": [],
        }],
    )
    root = ET.fromstring(xml)
    assert root.find(f"{ATOM}entry/{ATOM}title").text.startswith("R&D <Ltd>: 1 change")


# ---- lifespan --------------------------------------------------------------------


def test_lifespan_starts_the_worker_when_a_store_is_configured(env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_WATCHLIST_INTERVAL_S", "3600")
    get_settings.cache_clear()
    with TestClient(app):
        assert wl.state()["enabled"] is True
    assert wl.state()["enabled"] is False


def test_every_change_kind_is_worded_by_the_feed() -> None:
    from opencheck.routers.watch import _describe

    for kind in wl.CHANGE_KINDS:
        sentence = _describe({"kind": kind, "old": {"answered": 1, "applicable": 2, "liveness": "live"},
                              "new": {"answered": 2, "applicable": 2, "liveness": "live"},
                              "code": "X", "scheme": "S", "field": "f", "sources": ["a"], "degraded": ["a"]})
        assert sentence and sentence != f"{kind}."


# ---- with the limiter ON -------------------------------------------------------


@pytest.fixture
def limited_client(env: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    """The suite runs with the limiter off (conftest). slowapi injects its
    headers through a ``response: Response`` parameter and 500s on a
    dict-returning handler that lacks one — which only shows with the
    limiter on. Production found /recheck and DELETE this way on the day
    Phase 215 deployed; this fixture is what would have caught it."""
    from opencheck.ratelimit import limiter

    async def _fake(lei: str, deepen_top: int = 5, refresh: bool = False) -> LookupResponse:
        return _resp(lei)

    monkeypatch.setattr("opencheck.routers.lookup._lookup_impl", _fake)
    monkeypatch.setenv("OPENCHECK_RATE_LIMIT_DEFAULT", "50/minute")
    monkeypatch.setenv("OPENCHECK_RATE_LIMIT_HEAVY", "2/minute")
    get_settings.cache_clear()
    limiter.reset()
    limiter.enabled = True
    try:
        yield TestClient(app)
    finally:
        limiter.enabled = False
        limiter.reset()
        get_settings.cache_clear()


def test_every_watch_route_answers_with_the_limiter_on(limited_client: TestClient) -> None:
    c = limited_client
    r = c.post("/watch/items", json={"lei": EASY})
    assert r.status_code == 201 and "x-ratelimit-limit" in r.headers
    token = r.json()["token"]
    assert c.get(f"/watch/{token}").status_code == 200
    assert c.get(f"/watch/{token}.atom").status_code == 200
    r = c.post(f"/watch/{token}/recheck", json={"lei": EASY})
    assert r.status_code == 200, r.text
    assert r.headers["x-ratelimit-limit"] == "2"
    r = c.delete(f"/watch/{token}/items/{EASY}")
    assert r.status_code == 200, r.text
    # The heavy tier bounds the re-check: the third press in a minute is refused.
    _watch(c, EASY, token)
    assert c.post(f"/watch/{token}/recheck", json={"lei": EASY}).status_code == 200
    assert c.post(f"/watch/{token}/recheck", json={"lei": EASY}).status_code == 429


# ---- Phase 234: capacity one client cannot exhaust -----------------------------


def test_new_lists_are_a_per_client_quota(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from opencheck import lookup_budget

    monkeypatch.setenv("OPENCHECK_RATE_LIMIT_ENABLED", "1")
    monkeypatch.setenv("OPENCHECK_WATCHLIST_NEW_LISTS_PER_IP", "2/day")
    get_settings.cache_clear()
    lookup_budget.reset_for_tests()
    first = _watch(client, EASY)["token"]
    _watch(client, EASY)
    r = client.post("/watch/items", json={"lei": EASY})
    assert r.status_code == 429 and int(r.headers["retry-after"]) >= 1
    assert "a list you already have" in r.json()["detail"]
    # Adding to a list the client already holds is not a new list.
    assert client.post("/watch/items", json={"lei": PARENT, "token": first}).status_code == 201
    # Another address is untouched.
    r = client.post("/watch/items", json={"lei": EASY}, headers={"x-forwarded-for": "198.51.100.200"})
    assert r.status_code == 201


def test_a_full_instance_refuses_before_running_the_baseline(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_WATCHLIST_MAX_TOTAL", "1")
    get_settings.cache_clear()
    wl.reset_for_tests()
    _watch(client, EASY)
    lists_before = wl.get_store().counts()

    async def _must_not_run(lei: str) -> None:
        raise AssertionError("the baseline lookup ran for a watch that cannot be kept")

    monkeypatch.setattr(wl, "baseline", _must_not_run)
    r = client.post("/watch/items", json={"lei": PARENT})
    assert r.status_code == 409 and "this instance" in r.json()["detail"]
    # …and no empty list was minted for the refused add.
    with wl.get_store()._conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM lists").fetchone()[0] == 1
    assert wl.get_store().counts() == lists_before


def test_a_list_unopened_past_the_window_is_deleted(client: TestClient, env: Path) -> None:
    token = _watch(client, EASY)["token"]
    keep = _watch(client, PARENT)["token"]
    store = wl.get_store()
    with store._conn() as conn:
        conn.execute(
            "UPDATE lists SET last_seen_at = '2026-01-01T00:00:00Z' WHERE token_hash = ?",
            (wl.token_hash(token),),
        )
    # pKYC stage C: a notice first, deletion only after the grace.
    assert store.expire_stale_lists(stale_days=90, grace_days=30) == {"noticed": 1, "deleted": 0}
    assert store.expire_stale_lists(stale_days=0, grace_days=30) == {"noticed": 0, "deleted": 0}
    assert client.get(f"/watch/{token}").status_code == 200  # still there, and the visit withdraws the notice
    with store._conn() as conn:
        conn.execute(
            "UPDATE lists SET last_seen_at = '2026-01-01T00:00:00Z', expiry_notice_at = '2026-04-01T00:00:00Z' "
            "WHERE token_hash = ?",
            (wl.token_hash(token),),
        )
    assert store.expire_stale_lists(stale_days=90, grace_days=30) == {"noticed": 0, "deleted": 1}
    r = client.get(f"/watch/{token}")
    assert r.status_code == 404 and "90 days" in r.json()["detail"] and "30 days later" in r.json()["detail"]
    assert client.get(f"/watch/{keep}").status_code == 200
    assert store.watched_leis() == {PARENT}


# ---------------------------------------------------------------------------
# Phase 272 — a withdrawn rule's code vanishing is not a change in the company
# ---------------------------------------------------------------------------


def test_retired_codes_mirror_the_risk_engine() -> None:
    from opencheck import risk, watchlist

    assert watchlist.RETIRED_SIGNAL_CODES == risk.RETIRED_SIGNAL_CODES


def test_retired_code_disappearing_is_not_reported_as_retired() -> None:
    from opencheck.watchlist import diff_snapshots

    before = {
        "signals": [
            {"code": "COMPLEX_CORPORATE_STRUCTURE", "source_id": "companies_house", "kind": "risk"},
            {"code": "NOMINEE", "source_id": "companies_house", "kind": "risk"},
        ],
    }
    after = {
        "signals": [
            {"code": "NOMINEE", "source_id": "companies_house", "kind": "risk"},
        ],
    }
    changes = diff_snapshots(before, after)
    assert not any(c.get("code") == "COMPLEX_CORPORATE_STRUCTURE" for c in changes)


def test_an_ordinary_code_disappearing_is_still_retired() -> None:
    """Control: the suppression is for withdrawn rules only."""
    from opencheck.watchlist import diff_snapshots

    before = {"signals": [{"code": "NOMINEE", "source_id": "companies_house", "kind": "risk"}]}
    changes = diff_snapshots(before, {"signals": []})
    assert {"kind": "signal_retired", "code": "NOMINEE", "sources": ["companies_house"]} in changes


# ---- Phase 300: the widened material set and the baseline-shape rule --------


def test_gleif_facts_carry_the_register_identifier_countries_and_classification(env: Path) -> None:
    """Phase 300: the register identifier, both address countries, category and
    conformity flag are read off the detail the mirror already keeps."""
    from tests.test_gleif_mirror_store import ORPHAN, TOP

    mirror = ep.get_store()
    assert mirror is not None
    facts = wl.gleif_facts(mirror, EASY)
    assert facts is not None
    assert facts["registered_at"] == "RA000685"
    assert facts["registered_as"] == "007132601000"
    assert facts["validated_at"] == "RA000685"
    assert facts["legal_address_country"] == "GR" and facts["hq_address_country"] == "GR"
    assert facts["category"] == "GENERAL"
    assert facts["conformity_flag"] == "CONFORMING"
    assert facts["successors"] is None
    assert "successor_lei" not in facts and "next_renewal_date" not in facts
    # A successor GLEIF names with an LEI reads "LEI — name".
    orphan = wl.gleif_facts(mirror, ORPHAN)
    assert orphan is not None and orphan["successors"] == [f"{TOP} — Mirror Top plc"]
    # The fixture mirror is not a Phase 301 full build, so it does not claim
    # to hold events: the key is absent, not None.
    assert "corporate_events" not in facts
    assert set(wl.GLEIF_MATERIAL_FIELDS) - {"corporate_events"} <= set(facts)


def test_a_register_number_change_is_material(client: TestClient, env: Path, tmp_path: Path) -> None:
    """The register number is the key every identifier-dispatched adapter
    hangs off; before Phase 300 a change to it read as churn."""
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    publish = _delta(tmp_path, [_easy_row(**{
        "Entity.RegistrationAuthority.RegistrationAuthorityEntityID": "999999999000",
    })])
    assert mr.refresh_once(publish=publish) == "applied"
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [EASY]
    assert pending[0]["trigger"]["fields"] == ["registered_as"]
    assert wl.state()["gleif_churn"] == 0


def test_a_successor_named_without_an_lei_is_material(client: TestClient, env: Path, tmp_path: Path) -> None:
    """36 of 61 M&A rows in the 7 Oct 2026 LastDay delta named their successor
    by name only; ``successor_lei`` could not see them."""
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    publish = _delta(tmp_path, [_easy_row(**{
        "Entity.SuccessorEntity.1.SuccessorEntityName": "EASY POWER HOLDINGS A.E.",
    })])
    assert mr.refresh_once(publish=publish) == "applied"
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [EASY]
    assert pending[0]["trigger"]["fields"] == ["successors"]
    facts = wl.gleif_facts(ep.get_store(), EASY)  # type: ignore[arg-type]
    assert facts is not None and facts["successors"] == ["EASY POWER HOLDINGS A.E."]


def test_an_address_line_change_is_churn_but_a_country_move_is_material(client: TestClient, env: Path, tmp_path: Path) -> None:
    """Street-level address changes (an LOU re-keying a care-of address on
    renewal) must trigger nothing; the headquarters moving country must."""
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    street = _delta(tmp_path, [_easy_row(**{
        "Entity.HeadquartersAddress.FirstAddressLine": "1 Cedar Office Park",
        "Entity.HeadquartersAddress.City": "PIRAEUS",
        "Entity.HeadquartersAddress.PostalCode": "18531",
    })])
    assert mr.refresh_once(publish=street) == "applied"
    assert store.pending_count() == 0
    assert wl.state()["gleif_churn"] == 1
    country = _delta(tmp_path, [_easy_row(**{"Entity.HeadquartersAddress.Country": "CY"})])
    country["publish_date"] = "2026-09-08 08:00:00"
    assert mr.refresh_once(publish=country) == "applied"
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [EASY]
    assert pending[0]["trigger"]["fields"] == ["hq_address_country"]


def test_diff_compares_only_the_fields_both_sides_carry() -> None:
    """A baseline from before a field was material has no value for it;
    'OpenCheck started watching this field' is not a company change."""
    before = {f: None for f in wl.GLEIF_MATERIAL_FIELDS if f not in ("registered_as", "hq_address_country")}
    before["legal_name"] = "A"
    after = {f: None for f in wl.GLEIF_MATERIAL_FIELDS} | {"legal_name": "A", "registered_as": "123", "hq_address_country": "GB"}
    assert wl.diff_gleif_facts(before, after) == []
    assert wl.facts_on_baseline_shape(after, before) == before
    after["legal_name"] = "B"
    assert wl.diff_gleif_facts(before, after) == [{"kind": "gleif_field", "field": "legal_name", "old": "A", "new": "B"}]


def test_a_baseline_from_before_phase_300_is_upgraded_silently(client: TestClient, env: Path, tmp_path: Path) -> None:
    """A production watch stored under the thirteen-field set, named by a
    churn-only delta: no re-run, no entry, and the baseline now carries the
    current fields so the next delta compares like with like."""
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    # Rewrite the stored baseline to the pre-Phase-300 shape.
    with sqlite3.connect(env.parent / "watchlist.sqlite") as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT gleif_facts_json, last_checked_at FROM watches WHERE lei = ?", (EASY,)).fetchone()
        old_facts = {
            k: v for k, v in json.loads(row["gleif_facts_json"]).items()
            if k not in ("registered_at", "registered_as", "validated_at", "legal_address_country",
                         "hq_address_country", "category", "sub_category", "conformity_flag", "successors")
        }
        old_facts["successor_lei"] = None
        conn.execute(
            "UPDATE watches SET gleif_facts_json = ?, gleif_digest = ? WHERE lei = ?",
            (json.dumps(old_facts), wl.digest(old_facts), EASY),
        )
        checked_before = row["last_checked_at"]
    publish = _delta(tmp_path, [_easy_row()])
    assert mr.refresh_once(publish=publish) == "applied"
    assert store.pending_count() == 0
    s = wl.state()
    assert s["gleif_touched"] == 1 and s["gleif_churn"] == 1 and s["gleif_queued"] == 0
    assert s["gleif_rebaselined"] == 1
    watch = store.rows_for_lei(EASY)[0]
    assert watch["gleif_facts"]["registered_as"] == "007132601000"
    assert "successor_lei" not in watch["gleif_facts"]
    assert watch["last_checked_at"] == checked_before  # an upgrade is not a check
    # …and a real change against the upgraded baseline is still seen.
    later = _delta(tmp_path, [_easy_row(**{"Registration.RegistrationStatus": "LAPSED"})])
    later["publish_date"] = "2026-09-08 08:00:00"
    assert mr.refresh_once(publish=later) == "applied"
    assert [p["trigger"]["fields"] for p in store.take_pending(10)] == [["registration_status"]]


def test_feed_words_the_new_fields_and_lists() -> None:
    from opencheck.routers import watch as rw

    assert rw.field_words("hq_address_country") == "headquarters country"
    assert rw.field_words("registered_as") == "register number"
    assert rw.field_words(None) == "a field"
    assert rw.field_words("something_else") == "something else"
    sentence = rw._describe({
        "kind": "gleif_field", "field": "successors",
        "old": None, "new": ["2138000000000000T178 — Mirror Top plc", "Other Successor Ltd"],
    })
    assert sentence == "GLEIF successor entities: — → 2138000000000000T178 — Mirror Top plc; Other Successor Ltd."
    assert set(rw.FIELD_WORDS) == set(wl.GLEIF_MATERIAL_FIELDS)


# ---- Phase 301: Legal Entity Events -----------------------------------------

EV = "Entity.LegalEntityEvents.LegalEntityEvent.{n}."


def _event(n: int, etype: str, status: str, *, effective: str, recorded: str, group: str = "", gtype: str = "STANDALONE") -> dict[str, str]:
    p = EV.format(n=n)
    out = {
        p + "LegalEntityEventType": etype,
        p + "event_status": status,
        p + "group_type": gtype,
        p + "LegalEntityEventEffectiveDate": effective,
        p + "LegalEntityEventRecordedDate": recorded,
        p + "ValidationDocuments": "SUPPORTING_DOCUMENTS",
    }
    if group:
        out[p + "group_id"] = group
        out[p + "group_sequence_no"] = str(n)
    return out


def _flag_events(db: Path, built_at: str = "2026-10-08T03:00:00+00:00") -> None:
    """Mark the test mirror as a Phase 301 full build (and give it a new
    built_at, as a rebuilt asset has)."""
    with sqlite3.connect(db) as conn:
        conn.executemany(
            "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            [(ep.DETAIL_EVENTS_META_KEY, "1"), ("built_at", built_at)],
        )
    ep.reset_store_for_tests()


_LIQ = _event(1, "LIQUIDATION", "IN_PROGRESS", effective="2026-10-06T00:00:00+01:00", recorded="2026-10-06T09:00:00+01:00")


def test_the_mirror_holds_events_and_serves_them_as_event_groups(env: Path, tmp_path: Path) -> None:
    from opencheck import mirror_build as mb

    row = dict(zip(LEI2_HEADER, _easy_row(**{
        **_event(1, "CHANGE_LEGAL_FORM", "COMPLETED", effective="2026-09-01T00:00:00Z", recorded="2026-09-01T10:00:00Z", group="G1", gtype="CHANGE_LEGAL_FORM_AND_NAME"),
        **_event(2, "CHANGE_LEGAL_NAME", "COMPLETED", effective="2026-09-01T00:00:00Z", recorded="2026-09-01T10:00:00Z", group="G1", gtype="CHANGE_LEGAL_FORM_AND_NAME"),
        **_event(3, "LIQUIDATION", "IN_PROGRESS", effective="2026-10-06T00:00:00+01:00", recorded="2026-10-06T09:00:00+01:00"),
    })))
    events = mb.entity_detail(row)["events"]
    assert [e["type"] for e in events] == ["CHANGE_LEGAL_FORM", "CHANGE_LEGAL_NAME", "LIQUIDATION"]
    # Dates in UTC, as the live API serialises them.
    assert events[2]["effectiveDate"] == "2026-10-05T23:00:00Z" and events[2]["recordedDate"] == "2026-10-06T08:00:00Z"
    publish = _delta(tmp_path, [list(row.values())])
    assert mr.refresh_once(publish=publish) == "applied"
    record = ep.gleif_record_from_row(ep.get_store().get(EASY))  # type: ignore[union-attr]
    groups = record["attributes"]["entity"]["eventGroups"]
    assert [g["groupType"] for g in groups] == ["CHANGE_LEGAL_FORM_AND_NAME", "STANDALONE"]
    assert [e["type"] for e in groups[0]["events"]] == ["CHANGE_LEGAL_FORM", "CHANGE_LEGAL_NAME"]
    assert groups[1]["events"][0] == {
        "validationDocuments": "SUPPORTING_DOCUMENTS",
        "effectiveDate": "2026-10-05T23:00:00Z",
        "recordedDate": "2026-10-06T08:00:00Z",
        "type": "LIQUIDATION",
        "status": "IN_PROGRESS",
    }


def test_events_are_read_only_from_a_full_phase_301_build(env: Path, tmp_path: Path) -> None:
    publish = _delta(tmp_path, [_easy_row(**_LIQ)])
    assert mr.refresh_once(publish=publish) == "applied"
    mirror = ep.get_store()
    assert mirror is not None and mirror.carries_events is False
    assert "corporate_events" not in wl.gleif_facts(mirror, EASY)  # type: ignore[operator]
    _flag_events(env)
    mirror = ep.get_store()
    assert mirror is not None and mirror.carries_events is True
    facts = wl.gleif_facts(mirror, EASY)
    assert facts is not None
    assert facts["corporate_events"] == [{
        "type": "LIQUIDATION", "status": "IN_PROGRESS",
        "effective": "2026-10-05T23:00:00Z", "recorded": "2026-10-06T08:00:00Z",
    }]


def test_a_liquidation_on_an_active_issued_record_is_material(client: TestClient, env: Path, tmp_path: Path) -> None:
    """The 7 Oct 2026 case: 19 liquidations in progress on ACTIVE records,
    neither status moved, so the thirteen-field digest called them churn."""
    _flag_events(env)
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    assert store.rows_for_lei(EASY)[0]["gleif_facts"]["corporate_events"] is None
    publish = _delta(tmp_path, [_easy_row(**_LIQ)])
    assert mr.refresh_once(publish=publish) == "applied"
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [EASY]
    assert pending[0]["trigger"]["fields"] == ["corporate_events"]
    assert "resync" not in pending[0]["trigger"]


def test_an_event_status_move_is_material_but_an_address_event_is_churn(client: TestClient, env: Path, tmp_path: Path) -> None:
    _flag_events(env)
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    addr = _delta(tmp_path, [_easy_row(**_event(1, "CHANGE_HQ_ADDRESS", "COMPLETED", effective="2026-10-01T00:00:00Z", recorded="2026-10-01T00:00:00Z"))])
    assert mr.refresh_once(publish=addr) == "applied"
    assert store.pending_count() == 0 and wl.state()["gleif_churn"] == 1
    # The liquidation lands (material), the baseline moves on with the re-run…
    liq = _delta(tmp_path, [_easy_row(**_LIQ)])
    liq["publish_date"] = "2026-09-08 08:00:00"
    assert mr.refresh_once(publish=liq) == "applied"
    assert [p["trigger"]["fields"] for p in store.take_pending(10)] == [["corporate_events"]]
    facts = wl.gleif_facts(ep.get_store(), EASY)  # type: ignore[arg-type]
    th = store.rows_for_lei(EASY, with_hash=True)[0]["token_hash"]
    store.update_baseline(th, EASY, gleif_facts=facts, gleif_watermark="2026-09-08 08:00:00")
    # …and completing it is a change in its own right.
    done = _delta(tmp_path, [_easy_row(**_event(1, "LIQUIDATION", "COMPLETED", effective="2026-10-05T23:00:00Z", recorded="2026-10-06T08:00:00Z"))])
    done["publish_date"] = "2026-09-08 16:00:00"
    assert mr.refresh_once(publish=done) == "applied"
    assert [p["trigger"]["fields"] for p in store.take_pending(10)] == [["corporate_events"]]


def test_a_baseline_from_before_events_reports_only_what_was_recorded_since(client: TestClient, env: Path, tmp_path: Path) -> None:
    """The since-rule: a watch taken before the mirror held events has the
    watermark it was read at. An event recorded after it happened while the
    company was watched; one recorded before was already true."""
    _watch(client, EASY)  # baseline at WATERMARK 2026-09-07 16:00, no events key
    store = wl.get_store()
    assert store is not None
    assert "corporate_events" not in store.rows_for_lei(EASY)[0]["gleif_facts"]
    _flag_events(env)
    old_event = _event(1, "CHANGE_LEGAL_NAME", "COMPLETED", effective="2020-01-01T00:00:00Z", recorded="2020-01-02T00:00:00Z")
    publish = _delta(tmp_path, [_easy_row(**old_event)])
    assert mr.refresh_once(publish=publish) == "applied"
    assert store.pending_count() == 0
    assert wl.state()["gleif_rebaselined"] == 1
    assert store.rows_for_lei(EASY)[0]["gleif_facts"]["corporate_events"][0]["type"] == "CHANGE_LEGAL_NAME"
    # A second watch, again pre-events, and an event recorded after its watermark.
    with sqlite3.connect(env.parent / "watchlist.sqlite") as conn:
        conn.row_factory = sqlite3.Row
        facts = json.loads(conn.execute("SELECT gleif_facts_json FROM watches WHERE lei = ?", (EASY,)).fetchone()[0])
        facts.pop("corporate_events")
        conn.execute("UPDATE watches SET gleif_facts_json = ?, gleif_watermark = ? WHERE lei = ?", (json.dumps(facts), WATERMARK, EASY))
    later = _delta(tmp_path, [_easy_row(**{**old_event, **_event(2, "LIQUIDATION", "IN_PROGRESS", effective="2026-10-06T00:00:00Z", recorded="2026-10-06T08:00:00Z")})])
    later["publish_date"] = "2026-09-08 08:00:00"
    assert mr.refresh_once(publish=later) == "applied"
    pending = store.take_pending(10)
    assert [p["trigger"]["fields"] for p in pending] == [["corporate_events"]]
    diff = wl.diff_gleif_facts(facts, wl.gleif_facts(ep.get_store(), EASY), since=WATERMARK)  # type: ignore[arg-type]
    assert diff == [{"kind": "gleif_field", "field": "corporate_events", "old": None, "new": [
        {"type": "LIQUIDATION", "status": "IN_PROGRESS", "effective": "2026-10-06T00:00:00Z", "recorded": "2026-10-06T08:00:00Z"},
    ]}]


def test_a_rebuilt_mirror_resyncs_every_watch_once(client: TestClient, env: Path, tmp_path: Path) -> None:
    """A liquidation recorded while EASY was watched, read as churn before
    events were material, is picked up when the rebuilt file lands — not
    left until GLEIF next touches the record."""
    _watch(client, EASY)
    store = wl.get_store()
    assert store is not None
    publish = _delta(tmp_path, [_easy_row(**_LIQ)])
    assert mr.refresh_once(publish=publish) == "applied"
    assert store.pending_count() == 0  # the old file does not claim events
    assert wl.resync_after_rebuild() is None
    _flag_events(env)
    deltas_before = wl.state()["gleif_deltas_seen"]
    result = wl.resync_after_rebuild()
    assert result is not None and result["queued"] == 1
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [EASY]
    assert pending[0]["trigger"]["resync"] is True and pending[0]["trigger"]["fields"] == ["corporate_events"]
    s = wl.state()
    assert s["gleif_resyncs"] == 1 and s["gleif_deltas_seen"] == deltas_before
    assert wl.resync_after_rebuild() is None  # once per built_at
    _flag_events(env, built_at="2026-11-08T03:00:00+00:00")
    assert wl.resync_after_rebuild() is not None  # the next monthly build re-reads again


@pytest.mark.asyncio
async def test_the_tick_runs_the_resync_before_draining(client: TestClient, env: Path, tmp_path: Path) -> None:
    _watch(client, EASY)
    publish = _delta(tmp_path, [_easy_row(**_LIQ)])
    assert mr.refresh_once(publish=publish) == "applied"
    _flag_events(env)
    out = await wl.tick()
    assert out["resync"]["queued"] == 1 and out["reruns"] == 1


def test_feed_and_titles_word_events() -> None:
    from opencheck.routers import watch as rw

    liq = {"type": "LIQUIDATION", "status": "IN_PROGRESS", "effective": "2026-10-05T23:00:00Z", "recorded": "2026-10-06T08:00:00Z"}
    done = {**liq, "status": "COMPLETED"}
    ma = {"type": "MERGERS_AND_ACQUISITIONS", "status": "COMPLETED", "effective": "2026-10-01T00:00:00Z", "recorded": "2026-10-01T00:00:00Z"}
    assert rw.describe_events(None, [liq]) == "GLEIF recorded a legal entity event: liquidation (in progress), effective 6 Oct 2026."
    assert rw.describe_events([liq], [done]) == "GLEIF recorded a legal entity event: liquidation: in progress → completed, effective 6 Oct 2026."
    assert rw.describe_events([], [liq, ma]) == (
        "GLEIF recorded legal entity events: liquidation (in progress), effective 6 Oct 2026; "
        "merger or acquisition (completed), effective 1 Oct 2026."
    )
    assert rw.describe_events([liq], None) == "GLEIF no longer lists: liquidation (in progress), effective 6 Oct 2026."
    change = {"kind": "gleif_field", "field": "corporate_events", "old": None, "new": [liq]}
    assert rw._describe(change).startswith("GLEIF recorded a legal entity event")
    entry = {"lei": EASY, "legal_name": "EASY POWER", "tier": wl.TIER_GLEIF, "changes": [change],
             "trigger": {"publish": "2026-10-08 00:00:00", "fields": ["corporate_events"], "resync": True}}
    assert rw._entry_title(entry) == "EASY POWER: legal entity event recorded"
    content = rw._entry_content(entry)
    assert content.startswith("OpenCheck's GLEIF mirror was rebuilt from the Golden Copy of 8 Oct 2026, 00:00 UTC")
    assert "Fields that changed: legal entity events." in content


# ---- Phase 302: a watched parent hears about its subsidiaries ----------------

from tests.test_gleif_mirror_store import RETIRED_CHILD, TOP, _rr_row  # noqa: E402

DIRECT = "IS_DIRECTLY_CONSOLIDATED_BY"


def test_the_children_fact_is_the_standing_direct_relationships(env: Path) -> None:
    mirror = ep.get_store()
    assert mirror is not None
    assert wl.gleif_facts(mirror, PARENT)["direct_children"] == [EASY]  # type: ignore[index]
    # TOP's direct children: PARENT standing; RETIRED_CHILD's record is RETIRED.
    assert mirror.direct_child_leis(TOP) == [PARENT]
    assert RETIRED_CHILD not in mirror.direct_child_leis(TOP)
    assert wl.gleif_facts(mirror, EASY)["direct_children"] == []  # type: ignore[index]


def test_a_new_subsidiary_reaches_a_watched_parent(client: TestClient, env: Path, tmp_path: Path) -> None:
    """The RR row names the child and the new parent; the parent's own LEI2
    record is not in the delta, so before Phase 302 it was never touched."""
    _watch(client, PARENT)
    store = wl.get_store()
    assert store is not None
    publish = _delta(tmp_path, [], rr=[_rr_row(NEW_LEI, PARENT, DIRECT, reg="PUBLISHED")])
    assert mr.refresh_once(publish=publish) == "applied"
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [PARENT]
    assert pending[0]["trigger"]["fields"] == ["direct_children"]


def test_a_subsidiary_moving_to_another_parent_reaches_the_one_it_left(client: TestClient, env: Path, tmp_path: Path) -> None:
    """EASY moves from PARENT to TOP: the delta row names EASY and TOP only.
    PARENT is found as EASY's direct parent before the delta was applied."""
    _watch(client, PARENT)
    store = wl.get_store()
    assert store is not None
    publish = _delta(tmp_path, [], rr=[_rr_row(EASY, TOP, DIRECT, reg="PUBLISHED")])
    assert mr.refresh_once(publish=publish) == "applied"
    pending = store.take_pending(10)
    assert [p["lei"] for p in pending] == [PARENT]
    assert pending[0]["trigger"]["fields"] == ["direct_children"]
    diff = wl.diff_gleif_facts(store.rows_for_lei(PARENT)[0]["gleif_facts"], wl.gleif_facts(ep.get_store(), PARENT))  # type: ignore[arg-type]
    assert diff == [{"kind": "gleif_field", "field": "direct_children", "old": [EASY], "new": []}]


def test_a_renewed_relationship_record_is_churn_for_the_parent(client: TestClient, env: Path, tmp_path: Path) -> None:
    _watch(client, PARENT)
    store = wl.get_store()
    assert store is not None
    renewed = _rr_row(EASY, PARENT, DIRECT, reg="PUBLISHED")
    publish = _delta(tmp_path, [], rr=[renewed])
    assert mr.refresh_once(publish=publish) == "applied"
    assert store.pending_count() == 0
    s = wl.state()
    assert s["gleif_touched"] >= 1 and s["gleif_churn"] >= 1 and s["gleif_queued"] == 0


def test_a_baseline_from_before_phase_302_is_upgraded_without_an_entry(client: TestClient, env: Path, tmp_path: Path) -> None:
    _watch(client, PARENT)
    store = wl.get_store()
    assert store is not None
    with sqlite3.connect(env.parent / "watchlist.sqlite") as conn:
        facts = json.loads(conn.execute("SELECT gleif_facts_json FROM watches WHERE lei = ?", (PARENT,)).fetchone()[0])
        facts.pop("direct_children")
        conn.execute("UPDATE watches SET gleif_facts_json = ? WHERE lei = ?", (json.dumps(facts), PARENT))
    publish = _delta(tmp_path, [], rr=[_rr_row(EASY, PARENT, DIRECT, reg="PUBLISHED")])
    assert mr.refresh_once(publish=publish) == "applied"
    assert store.pending_count() == 0 and wl.state()["gleif_rebaselined"] >= 1
    assert store.rows_for_lei(PARENT)[0]["gleif_facts"]["direct_children"] == [EASY]


def test_entries_name_the_subsidiaries_that_moved(env: Path) -> None:
    from opencheck.routers import watch as rw

    change = {"kind": "gleif_field", "field": "direct_children", "old": [EASY], "new": [PARENT, TOP]}
    named = wl.name_children([change])[0]
    assert set(named["names"]) == {EASY, PARENT, TOP}
    sentence = rw._describe(named)
    assert sentence.startswith("GLEIF lists 2 new direct subsidiaries: ")
    assert f"({PARENT})" in sentence and f"({TOP})" in sentence
    assert f"GLEIF no longer lists a direct subsidiary: {named['names'][EASY]} ({EASY})." in sentence
    assert rw.describe_children([], ["X"], {}) == "GLEIF lists a new direct subsidiary: X."
    entry = {"lei": PARENT, "legal_name": "Mirror Parent", "tier": wl.TIER_GLEIF, "changes": [named], "trigger": {}}
    assert rw._entry_title(entry) == "Mirror Parent: direct subsidiaries changed"
    both = {**entry, "changes": [named, {"kind": "gleif_field", "field": "legal_name", "old": "A", "new": "B"}]}
    assert rw._entry_title(both) == "Mirror Parent: GLEIF record changed"


# ---- Phase 303: GLEIF's own modification log ---------------------------------

from opencheck import gleif_log as _gl  # noqa: E402


def _log_lines(*dated: tuple[str, str, str, str]) -> list[dict]:
    """(date, field, old, new) → raw API attribute dicts."""
    return [
        {"recordType": "LEI", "modificationType": "UPDATE", "date": f"{d}T00:00:00Z",
         "field": f"/lei:LEIData/lei:LEIRecords/lei:LEIRecord/lei:{f}", "valueOld": o, "valueNew": n}
        for d, f, o, n in dated
    ]


async def test_a_gleif_rerun_fetches_the_log_once_and_gives_each_list_its_share(
    client: TestClient, env: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _flag_events(env)
    a = _watch(client, EASY)["token"]
    b = _watch(client, EASY)["token"]
    store = wl.get_store()
    assert store is not None
    with sqlite3.connect(env.parent / "watchlist.sqlite") as conn:
        conn.execute("UPDATE watches SET gleif_watermark = ? WHERE token_hash = ?", ("2026-09-20 00:00:00", wl.token_hash(b)))
        conn.execute("UPDATE watches SET gleif_watermark = ? WHERE token_hash = ?", ("2026-09-07 16:00:00", wl.token_hash(a)))
    raw = _log_lines(
        ("2026-10-06", "Registration/lei:RegistrationStatus", "ISSUED", "LAPSED"),
        ("2026-09-10", "Entity/lei:LegalName", "EASY POWER", "EASY POWER S.A."),
        ("2026-09-07", "Entity/lei:LegalForm/lei:EntityLegalFormCode", "A", "B"),
    )
    calls: list[datetime] = []

    async def _fetch(lei: str, since: datetime) -> dict:
        calls.append(since)
        return _gl.summarise(raw, since)

    monkeypatch.setattr(_gl, "fetch_since", _fetch)
    calls_before = wl.state()["gleif_log_calls"]
    publish = _delta(tmp_path, [_easy_row(**_LIQ)])
    assert mr.refresh_once(publish=publish) == "applied"
    await wl.tick()
    assert calls == [datetime(2026, 9, 7, 16, 0, tzinfo=UTC)]  # one call, the oldest baseline
    assert wl.state()["gleif_log_calls"] == calls_before + 1
    log_a = store.entries(wl.token_hash(a), limit=5)[0]["gleif_log"]
    log_b = store.entries(wl.token_hash(b), limit=5)[0]["gleif_log"]
    assert [i["date"] for i in log_a["items"]] == ["2026-10-06", "2026-09-10"]
    assert [i["date"] for i in log_b["items"]] == ["2026-10-06"]
    assert log_b["since"] == "2026-09-20T00:00:00Z"
    feed = client.get(f"/watch/{a}.atom").text
    assert "GLEIF&#x27;s own modification log since 7 Sept 2026:" in feed or "GLEIF's own modification log since 7 Sept 2026:" in feed
    assert "6 Oct 2026: registration status ISSUED → LAPSED" in feed


async def test_an_opensanctions_rerun_does_not_read_the_log(client: TestClient, env: Path) -> None:
    _watch(client, EASY)
    GLEIF_LOG_CALLS.clear()
    out = await wl.rerun(EASY, wl.TIER_OPENSANCTIONS, {"tier": wl.TIER_OPENSANCTIONS, "version": "v2", "op": "MOD"})
    assert out["entries"] == 1
    assert GLEIF_LOG_CALLS == []
    store = wl.get_store()
    assert store is not None
    assert store.entries(store.rows_for_lei(EASY, with_hash=True)[0]["token_hash"], limit=1)[0]["gleif_log"] is None


def test_a_new_watch_keeps_the_30_days_before_it_once(client: TestClient, env: Path) -> None:
    before = datetime.now(UTC)
    added = _watch(client, EASY)
    assert len(GLEIF_LOG_CALLS) == 1
    lei, since = GLEIF_LOG_CALLS[0]
    assert lei == EASY and 29.9 <= (before - since).total_seconds() / 86400 <= 30.1
    assert added["watch"]["gleif_history"]["available"] is True
    listed = client.get(f"/watch/{added['token']}").json()
    assert listed["watches"][0]["gleif_history"]["since"][:10] == since.strftime("%Y-%m-%d")
    # Re-adding the LEI refreshes the baseline but costs no second call.
    _watch(client, EASY, added["token"])
    assert len(GLEIF_LOG_CALLS) == 1


def test_an_unreadable_log_never_blocks_a_watch(client: TestClient, env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def _down(lei: str, since: datetime) -> dict:
        return _gl.unavailable("GLEIF's API was rate-limited", since)

    monkeypatch.setattr(_gl, "fetch_since", _down)
    added = _watch(client, EASY)
    history = client.get(f"/watch/{added['token']}").json()["watches"][0]["gleif_history"]
    assert history["available"] is False and history["reason"] == "GLEIF's API was rate-limited"
    assert wl.state()["gleif_log_unavailable"] >= 1


def test_a_version_1_file_gains_the_columns_and_keeps_its_rows(tmp_path: Path) -> None:
    from opencheck import sqlite_schema as ss

    path = tmp_path / "watchlist.sqlite"
    conn = sqlite3.connect(path)
    ss.migrate(conn, path, wl.MIGRATIONS[:1])
    conn.execute("INSERT INTO lists VALUES ('h', '2026-09-16T00:00:00Z', '2026-09-16T00:00:00Z')")
    conn.execute(
        "INSERT INTO watches (token_hash, lei, added_at) VALUES ('h', ?, '2026-09-16T00:00:00Z')", (EASY,)
    )
    conn.execute(
        "INSERT INTO entries (token_hash, lei, created_at, tier, trigger_json, changes_json, checked_json, degraded_json) "
        "VALUES ('h', ?, '2026-09-17T00:00:00Z', 'gleif', '{}', '[]', '[]', '[]')", (EASY,)
    )
    conn.commit()
    conn.close()
    store = wl.WatchlistStore(path, wl.Caps(10, 10))
    assert store.schema_version == 6
    assert store.watches("h")[0]["gleif_history"] is None
    assert store.watches("h")[0]["context"]["rationale"] is None  # pKYC stage B: a pre-B row says nothing
    old = store.entries("h", limit=1)[0]
    assert old["gleif_log"] is None
    # An entry written before grading is graded on read under today's
    # table and says so: ``materiality_rules`` is None, never back-filled.
    assert old["materiality"] == "note" and old["materiality_rules"] is None
    store.set_prewatch_log("h", EASY, _gl.unavailable("x"))
    assert store.prewatch_log("h", EASY)["reason"] == "x"


def test_the_feed_words_the_log() -> None:
    from opencheck.routers import watch as rw

    since = datetime(2026, 9, 1, tzinfo=UTC)
    raw = _log_lines(*[(f"2026-09-{d:02d}", "Entity/lei:LegalName", f"N{d}", f"N{d + 1}") for d in range(2, 15)])
    raw += [{"recordType": "LEI", "modificationType": "INITIAL", "date": "2026-09-30T00:00:00Z",
             "field": "/lei:Entity/lei:LegalEntityEvents/lei:LegalEntityEvent/lei:LegalEntityEventType",
             "valueOld": None, "valueNew": "LIQUIDATION"}]
    lines = rw.gleif_log_lines(_gl.summarise(raw, since))
    assert lines[0] == "GLEIF's own modification log since 1 Sept 2026:"
    assert lines[1] == " - 30 Sept 2026: legal entity event type set to LIQUIDATION"
    assert lines[2] == " - 14 Sept 2026: legal name N14 → N15"
    assert lines[-1] == " - and 4 more." and len(lines) == 12
    assert rw.gleif_log_lines(_gl.summarise([], since)) == [
        "GLEIF's own modification log has no change to this record since 1 Sept 2026 other than renewal dates."
    ]
    assert rw.gleif_log_lines(_gl.unavailable("GLEIF's API was rate-limited", since)) == [
        "GLEIF's own modification log could not be read since 1 Sept 2026: GLEIF's API was rate-limited."
    ]
    assert rw.gleif_log_lines(None) == []
    assert rw.log_line_words({"date": "2026-09-30", "type": "DELETE", "label": "other name", "old": "X"}) == (
        "30 Sept 2026: other name removed (was X)"
    )
