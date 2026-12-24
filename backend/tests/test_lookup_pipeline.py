"""Tests for the unified lookup pipeline driving /lookup and /lookup-stream.

Until Phase 47 the two endpoints were hand-synchronised copies; these tests
pin the single-pipeline contract: both endpoints draw from
``_lookup_pipeline()`` and therefore cannot diverge.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pytest_httpx import HTTPXMock

from opencheck.app import app
from opencheck.config import get_settings
from opencheck.routers.lookup import (
    _RA_DERIVERS,
    _REGISTRY_SOURCES,
    _LookupCtx,
    _build_derived,
    _TRANSIENT_EVENTS,
    _resolve_ctx,
)
from opencheck.sources import REGISTRY


@pytest.fixture(autouse=True)
def _isolated(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("OPENCHECK_ALLOW_LIVE", raising=False)
    # Pin the climatetrace in-memory indexes to empty so pipeline runs are
    # deterministic and never download GEM data mid-test.
    import opencheck.sources.climatetrace as _ct

    monkeypatch.setattr(_ct, "_lei_index", {})
    monkeypatch.setattr(_ct, "_entity_index", {})
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
def client() -> TestClient:
    return TestClient(app)


def _seed_bundle(tmp_path: Path, lei: str) -> None:
    target = tmp_path / "cache" / "bods_data" / "gleif" / f"{lei}.jsonl"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(
            {
                "statementId": "e-subject",
                "recordType": "entity",
                "recordDetails": {
                    "name": "Bundle Co P.L.C.",
                    "jurisdiction": {"name": "United Kingdom", "code": "GB"},
                    "identifiers": [
                        {"id": lei, "scheme": "XI-LEI"},
                        {"id": "12345678", "scheme": "GB-COH"},
                    ],
                },
            }
        )
        + "\n"
    )


def _stream_body(client: TestClient, lei: str) -> str:
    with client.stream("GET", "/lookup-stream", params={"lei": lei}) as r:
        assert r.status_code == 200
        return "".join(chunk for chunk in r.iter_text())


def _stream_events(body: str) -> list[tuple[str, dict]]:
    """Parse SSE frames into (event, payload) pairs."""
    events: list[tuple[str, dict]] = []
    current_event: str | None = None
    for line in body.splitlines():
        if line.startswith("event: "):
            current_event = line[len("event: "):]
        elif line.startswith("data: ") and current_event:
            events.append((current_event, json.loads(line[len("data: "):])))
            current_event = None
    return events


# ---------------------------------------------------------------------------
# Stream error handling (mirrors the /lookup HTTP errors)
# ---------------------------------------------------------------------------


def test_stream_rejects_invalid_lei(client: TestClient) -> None:
    events = _stream_events(_stream_body(client, "not-an-lei"))
    assert events, "expected at least one SSE event"
    name, payload = events[0]
    assert name == "error"
    assert "20-character" in payload["detail"]
    assert payload["status"] == 400


def test_stream_unknown_lei_emits_404_error(client: TestClient) -> None:
    events = _stream_events(_stream_body(client, "ZZZZ00000000000000ZZ"))
    error_events = [p for n, p in events if n == "error"]
    assert error_events and "No GLEIF record" in error_events[0]["detail"]
    assert error_events[0]["status"] == 404


# ---------------------------------------------------------------------------
# Parity: /lookup and /lookup-stream see the same pipeline output
# ---------------------------------------------------------------------------


def test_sync_and_stream_agree_on_offline_bundle(
    client: TestClient, tmp_path: Path
) -> None:
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    sync = client.get("/lookup", params={"lei": lei}).json()
    events = _stream_events(_stream_body(client, lei))

    by_name: dict[str, list[dict]] = {}
    for name, payload in events:
        by_name.setdefault(name, []).append(payload)

    # gleif_done carries the same anchor metadata as the sync response.
    gleif_done = by_name["gleif_done"][0]
    assert gleif_done["legal_name"] == sync["legal_name"] == "Bundle Co P.L.C."
    assert gleif_done["jurisdiction"] == sync["jurisdiction"] == "GB"
    assert (
        gleif_done["derived_identifiers"]
        == sync["derived_identifiers"]
    )
    assert sync["derived_identifiers"]["gb_coh"] == "12345678"

    # Identical hit sets (source_id, hit_id) in both views.
    stream_hits = {(p["source_id"], p["hit_id"]) for p in by_name.get("hit", [])}
    sync_hits = {(h["source_id"], h["hit_id"]) for h in sync["hits"]}
    assert stream_hits == sync_hits
    assert ("gleif", lei) in sync_hits

    # Stream terminates with done carrying the same issue list.
    done = by_name["done"][0]
    assert done["lei"] == lei
    assert done["bods_issues"] == sync["bods_issues"]

    # Risk signals match.
    stream_signals = by_name["risk_signals"][0]["signals"]
    assert {s["code"] for s in stream_signals} == {
        s["code"] for s in sync["risk_signals"]
    }

    # possibly_same_entities is emitted on the stream and matches the sync view
    # (single-entity bundle -> no name-only candidates, but the field/event
    # must still be present in both).
    assert "possibly_same_entities" in sync
    stream_same = by_name["possibly_same_entities"][0]["pairs"]
    assert stream_same == sync["possibly_same_entities"]

    # The subject profile (Phase 154) rides its own event and the sync field.
    assert "subject_profile" in sync
    assert by_name["subject_profile"][0]["profile"] == sync["subject_profile"]

    # The knowability statement (Phase 224) rides its own event and the sync
    # field, is emitted as soon as the jurisdiction is known (right after
    # gleif_done, before the fan-out), and is the same sentence the pure
    # /knowability endpoint gives for that jurisdiction today.
    names = [name for name, _ in events]
    assert names.index("knowability") == names.index("gleif_done") + 1
    assert names.index("knowability") < names.index("sources_applicable")
    know = by_name["knowability"][0]
    assert know == sync["knowability"]
    assert know["code"] == "GB" and know["as_of"] == date.today().isoformat()
    pure = client.get("/knowability", params={"jurisdictions": "GB"}).json()["statements"][0]
    assert know["sentence"] == pure["sentence"]

    # The chain (Phase 226) needs the deepened graph, so it rides after
    # subject_profile; it folds to the same field and starts with the subject.
    assert names.index("knowability_chain") > names.index("subject_profile")
    chain = by_name["knowability_chain"][0]
    assert chain == sync["knowability_chain"]
    assert chain["subject"] == "GB" and chain["codes"][0] == "GB"
    assert chain["statements"][0]["sentence"] == know["sentence"]
    assert chain["as_of"] == know["as_of"]

    # The merged declarationSubject pass rides its own event, after the
    # sources settle and before the profile, so the fold can apply it to the
    # response's bundle (the BODS quality sweep of 26 Oct 2026).
    assert names.index("declaration_subjects") < names.index("subject_profile")
    assert isinstance(by_name["declaration_subjects"][0]["subjects"], dict)


def test_meip_is_a_source_when_the_register_lists_the_lei(
    client: TestClient, tmp_path: Path, monkeypatch
) -> None:
    """Phase 208: MEIP rides the pipeline like any source — announced in
    ``sources_applicable``, a hit with the OECD's own statements, no
    ``meip`` side event. The store is a small register packed by the real
    build script (see tests/test_meip.py)."""
    from opencheck.meip import reload_store
    from tests.meip_fixture import SUB_A1, build

    _, stmts, _ = build(tmp_path)
    reload_store()  # OPENCHECK_DATA_ROOT is tmp_path, so data_root()/meip.sqlite is it

    lei = SUB_A1
    _seed_bundle(tmp_path, lei)
    sync = client.get("/lookup", params={"lei": lei}).json()
    assert "meip" not in sync, "the Phase 69 signpost field is gone"
    assert "meip" in sync["sources_applicable"]
    hit = next(h for h in sync["hits"] if h["source_id"] == "meip")
    assert hit["identifiers"] == {"lei": lei}, "the OECD publishes the LEI itself"
    assert hit["finding"].startswith("Listed in 2 groups: ALPHA GROUP PLC and BETA SA")
    assert hit["liveness"] == "snapshot"
    # The OECD's statements are in the merged bundle with the OECD's ids.
    ids = {s["statementId"] for s in sync["bods"]}
    # Every statement about the subject's memberships — never the head's
    # other children (entity-3 and its relationship).
    expected = {s["statementId"] for s in stmts if s["recordId"] not in ("meip-entity-3", "meip-rel-3")}
    assert expected <= ids
    assert not any(s.get("recordId") in ("meip-entity-3", "meip-rel-3") for s in sync["bods"])
    # And the stream says the same.
    events = _stream_events(_stream_body(client, lei))
    names = [n for n, _ in events]
    assert "meip" not in names
    assert "meip" in next(p for n, p in events if n == "sources_applicable")["source_ids"]
    reload_store()


def test_meip_absent_for_non_register_lei(
    client: TestClient, tmp_path: Path
) -> None:
    from opencheck.meip import reload_store

    reload_store()
    lei = "984500ABCDEF00000042"  # synthetic, not in the MEIP register
    _seed_bundle(tmp_path, lei)
    sync = client.get("/lookup", params={"lei": lei}).json()
    assert "meip" not in sync
    assert "meip" not in sync["sources_applicable"]
    assert not any(h["source_id"] == "meip" for h in sync["hits"])


def test_stream_announces_applicable_sources(client: TestClient, tmp_path: Path) -> None:
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)
    events = _stream_events(_stream_body(client, lei))
    applicable = [p for n, p in events if n == "sources_applicable"][0]["source_ids"]
    # GB bundle → Companies House dispatched, plus the LEI-keyed sources.
    assert "companies_house" in applicable
    started = {p["source_id"] for n, p in events if n == "source_started"}
    completed = {p["source_id"] for n, p in events if n == "source_completed"}
    # Every announced source starts and completes (sec_edgar is deferred).
    for sid in applicable:
        if sid != "sec_edgar":
            assert sid in started
            assert sid in completed or any(
                p["source_id"] == sid for n, p in events if n == "source_error"
            )


# ---------------------------------------------------------------------------
# Replay cache + per-source retry (/lookup-source)
# ---------------------------------------------------------------------------


def test_completed_lookup_is_served_from_replay_cache(
    client: TestClient, tmp_path: Path, monkeypatch
) -> None:
    """The second identical lookup replays cached events — the pipeline
    runs exactly once."""
    from opencheck.routers import lookup as lookup_mod

    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    calls = {"n": 0}
    real_pipeline = lookup_mod._lookup_pipeline

    async def counting_pipeline(*args, **kwargs):
        calls["n"] += 1
        async for ev in real_pipeline(*args, **kwargs):
            yield ev

    monkeypatch.setattr(lookup_mod, "_lookup_pipeline", counting_pipeline)

    first = client.get("/lookup", params={"lei": lei}).json()
    second = client.get("/lookup", params={"lei": lei}).json()
    assert calls["n"] == 1

    # The replayed response is identical data, but carries provenance so the
    # UI can badge it — a cached run must never masquerade as a live one.
    assert first["replayed"] is False and first["fetched_at"] is None
    assert second["replayed"] is True
    datetime.fromisoformat(second["fetched_at"])  # valid ISO timestamp
    strip = lambda r: {k: v for k, v in r.items() if k not in ("replayed", "fetched_at")}  # noqa: E731
    assert strip(second) == strip(first)

    # refresh=true bypasses the cache, re-runs the pipeline and is live again.
    third = client.get("/lookup", params={"lei": lei, "refresh": "true"}).json()
    assert calls["n"] == 2
    assert third["replayed"] is False and third["fetched_at"] is None


def test_replayed_stream_is_prefixed_with_provenance_event(
    client: TestClient, tmp_path: Path
) -> None:
    """A replayed /lookup-stream run starts with a `replayed` event carrying
    the original completion time; a fresh run never emits one."""
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    fresh = _stream_events(_stream_body(client, lei))
    assert [n for n, _ in fresh if n == "replayed"] == []

    replayed = _stream_events(_stream_body(client, lei))
    assert replayed[0][0] == "replayed"
    payload = replayed[0][1]
    datetime.fromisoformat(payload["fetched_at"])
    assert payload["age_seconds"] >= 0
    # The rest of the stream is the cached run, unchanged but for the events
    # that only describe a run under way (``_TRANSIENT_EVENTS``).
    kept = [e for e in fresh if e[0] not in _TRANSIENT_EVENTS]
    assert [e for e in replayed[1:]] == kept

    # refresh=true bypasses the cache → no provenance event.
    with client.stream(
        "GET", "/lookup-stream", params={"lei": lei, "refresh": "true"}
    ) as r:
        body = r.read().decode()
    assert "event: replayed" not in body


def test_failed_lookup_is_not_cached(client: TestClient, monkeypatch) -> None:
    """Runs that abort before "done" (e.g. unknown LEI) must not be cached."""
    from opencheck.routers import lookup as lookup_mod

    r1 = client.get("/lookup", params={"lei": "ZZZZ00000000000000ZZ"})
    assert r1.status_code == 404
    assert lookup_mod._REPLAY_CACHE == {}


def test_lookup_source_retries_one_source(
    client: TestClient, tmp_path: Path
) -> None:
    """Per-source retry re-runs just the requested source and reports
    stub results as zero hits without an error."""
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    r = client.get(
        "/lookup-source", params={"lei": lei, "source_id": "companies_house"}
    )
    assert r.status_code == 200
    body = r.json()
    assert body["lei"] == lei
    assert body["source_id"] == "companies_house"
    assert body["error"] is None
    assert body["hits"] == []  # offline → CH stub → no hit, no error


def test_lookup_source_rejects_inapplicable_source(
    client: TestClient, tmp_path: Path
) -> None:
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)  # GB bundle — no Danish CVR identifier
    r = client.get("/lookup-source", params={"lei": lei, "source_id": "cvr_denmark"})
    assert r.status_code == 404
    assert "not applicable" in r.json()["detail"]


def test_lookup_source_rejects_invalid_lei(client: TestClient) -> None:
    r = client.get("/lookup-source", params={"lei": "nope", "source_id": "kvk"})
    assert r.status_code == 400


def test_lookup_source_invalidates_replay_cache(
    client: TestClient, tmp_path: Path
) -> None:
    from opencheck.routers import lookup as lookup_mod

    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)
    client.get("/lookup", params={"lei": lei})
    assert lookup_mod._REPLAY_CACHE  # completed run cached
    client.get("/lookup-source", params={"lei": lei, "source_id": "companies_house"})
    assert lookup_mod._REPLAY_CACHE == {}


# ---------------------------------------------------------------------------
# Per-source wall-clock budgets
# ---------------------------------------------------------------------------


def test_hung_source_is_cut_off_by_its_time_budget(
    client: TestClient, tmp_path: Path, monkeypatch
) -> None:
    """A source that never returns is cancelled at its budget and reported
    as a timeout — the lookup itself still completes."""
    import asyncio as _asyncio

    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)  # GB → companies_house dispatched

    ch_adapter = REGISTRY["companies_house"]

    async def hung_fetch(*_a, **_kw):
        await _asyncio.sleep(30)

    monkeypatch.setattr(ch_adapter, "fetch", hung_fetch)
    monkeypatch.setattr(type(ch_adapter), "lookup_timeout_s", 0.05)

    r = client.get("/lookup", params={"lei": lei})
    assert r.status_code == 200
    body = r.json()
    assert "companies_house" in body["errors"]
    assert "time budget" in body["errors"]["companies_house"]
    # The rest of the lookup is unaffected.
    assert any(h["source_id"] == "gleif" for h in body["hits"])


def test_timeout_emits_timeout_error_type_on_stream(
    client: TestClient, tmp_path: Path, monkeypatch
) -> None:
    import asyncio as _asyncio

    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)
    ch_adapter = REGISTRY["companies_house"]

    async def hung_fetch(*_a, **_kw):
        await _asyncio.sleep(30)

    monkeypatch.setattr(ch_adapter, "fetch", hung_fetch)
    monkeypatch.setattr(type(ch_adapter), "lookup_timeout_s", 0.05)

    events = _stream_events(_stream_body(client, lei))
    timeout_errors = [
        p for n, p in events
        if n == "source_error" and p["source_id"] == "companies_house"
    ]
    assert timeout_errors and timeout_errors[0]["error_type"] == "timeout"


def test_every_adapter_declares_a_sane_budget() -> None:
    """Budgets must exist and be positive; slow-by-design adapters may
    exceed the default but nothing should be unbounded."""
    for sid, adapter in REGISTRY.items():
        budget = adapter.lookup_timeout_s
        assert 0 < budget <= 120, f"{sid} has unreasonable budget {budget}"


# ---------------------------------------------------------------------------
# Single-place wiring guarantees (replaces the old "two-place rule")
# ---------------------------------------------------------------------------


def test_registry_sources_exist_in_registry() -> None:
    """Every dispatch spec points at a registered adapter."""
    for spec in _REGISTRY_SOURCES:
        assert spec.source_id in REGISTRY, spec.source_id
        assert spec.derived_keys, spec.source_id


def test_every_ra_derived_key_has_a_dispatch_spec() -> None:
    """An RA-code deriver without a dispatch entry would silently never
    fire — exactly the class of bug the old duplicated blocks produced."""
    dispatchable = {k for spec in _REGISTRY_SOURCES for k in spec.derived_keys}
    for deriver in _RA_DERIVERS:
        assert deriver.derived_key in dispatchable, (
            f"derived key {deriver.derived_key!r} has no dispatch spec"
        )


def test_dispatch_specs_come_from_adapter_declarations() -> None:
    """The dispatch table is built from the adapters' own lookup specs —
    one spec per registry adapter that declares lookup keys."""
    declaring = {
        sid for sid, a in REGISTRY.items() if a.lookup_keys()
    }
    assert {s.source_id for s in _REGISTRY_SOURCES} == declaring
    for spec in _REGISTRY_SOURCES:
        adapter = REGISTRY[spec.source_id]
        assert spec.derived_keys == adapter.lookup_keys()
        assert spec.pass_legal_name == adapter.lookup_pass_legal_name
        assert callable(spec.build)


def test_missing_hit_builder_fails_fast() -> None:
    """An adapter declaring lookup keys without a _bh_<id>() builder must
    blow up at import/collection time, not silently at runtime."""
    from unittest.mock import patch

    # Phase 168: the collector and the builders live in hit_builders now, so
    # that is the module whose REGISTRY has to be patched — patching the name
    # re-exported by lookup would leave the collector reading the real one and
    # this guard passing for the wrong reason.
    from opencheck.routers import hit_builders as builders_mod
    from opencheck.sources.base import SourceAdapter, SourceInfo
    from opencheck.sources import SearchKind

    class GhostAdapter(SourceAdapter):
        id = "ghost_register"
        lookup_dispatch_keys = ("ghost_id",)

        @property
        def info(self) -> SourceInfo:  # pragma: no cover - never called
            raise NotImplementedError

        async def search(self, query: str, kind: SearchKind):  # pragma: no cover
            return []

        async def fetch(self, hit_id: str):  # pragma: no cover
            return {}

    fake_registry = dict(REGISTRY)
    fake_registry["ghost_register"] = GhostAdapter()
    with patch.object(builders_mod, "REGISTRY", fake_registry):
        with pytest.raises(RuntimeError, match="_bh_ghost_register"):
            builders_mod._collect_registry_sources()


def test_mapper_convention_covers_all_dispatch_sources() -> None:
    """Every lookup-dispatched adapter has a map_<id>() BODS mapper
    reachable by the naming convention (no hand-maintained mapper dict)."""
    from opencheck.routers.lookup import _mapper_for

    for spec in _REGISTRY_SOURCES:
        assert callable(_mapper_for(spec.source_id)), (
            f"no map_{spec.source_id}() exported from opencheck.bods"
        )
    # And the LEI-keyed specials used by the pipeline.
    for sid in ("gleif", "wikidata", "opencorporates", "opensanctions",
                "openaleph", "climatetrace", "sec_edgar", "meip"):
        assert callable(_mapper_for(sid)), sid


def test_build_derived_maps_ra_codes() -> None:
    from opencheck.sources.ariregister import EE_RA_CODE
    from opencheck.sources.brreg import NO_RA_CODE
    from opencheck.sources.cvr_denmark import DK_CVR_RA_CODE

    cases = [
        ("RA000585", "GB", "00102498", "gb_coh", "00102498"),
        (DK_CVR_RA_CODE, "DK", "12345678", "dk_cvr", "12345678"),
        (EE_RA_CODE, "EE", "1234567", "ee_registry_code", "01234567"),
        (NO_RA_CODE, "NO", "923 609 016", "no_orgnr", "923609016"),
    ]
    for ra_code, jur, registered_as, key, expected in cases:
        ctx = _LookupCtx(lei="X" * 20)
        ctx.jurisdiction = jur
        ctx.registered_as = registered_as
        _build_derived(ctx, ra_code)
        assert ctx.derived.get(key) == expected, (ra_code, key, ctx.derived)


def test_build_derived_skips_malformed_local_id() -> None:
    """A ValueError from a normaliser skips the source instead of crashing."""
    from opencheck.sources.bolagsverket import BV_RA_CODE

    ctx = _LookupCtx(lei="X" * 20)
    ctx.jurisdiction = "SE"
    ctx.registered_as = "not-a-number"
    _build_derived(ctx, BV_RA_CODE)  # Bolagsverket — strict normaliser
    assert "se_org_number" not in ctx.derived
    assert ctx.derived["lei"] == "X" * 20


def test_select_deepen_pairs_keeps_person_sources_past_cap():
    """Register / person sources are never dropped behind the deepen_top cap,
    and the selection is deterministic (issue #73)."""
    from opencheck.routers.lookup import (
        _PERSON_CAPABLE_SOURCES,
        _select_deepen_pairs,
    )

    assert "companies_house" in _PERSON_CAPABLE_SOURCES
    assert "opencorporates" in _PERSON_CAPABLE_SOURCES
    assert "wikidata" in _PERSON_CAPABLE_SOURCES
    # Leak / sanctions list-search sources must NOT be carved out.
    assert "openaleph" not in _PERSON_CAPABLE_SOURCES
    assert "opensanctions" not in _PERSON_CAPABLE_SOURCES

    bundles = [
        ("gleif", "L1"),
        ("wikidata", "Q"),
        ("wikirate", "w"),
        ("openaleph", "a"),
        ("openaleph", "b"),            # fills the top-5 by arrival order
        ("companies_house", "GB123"),  # 6th - dropped by the old hard cap
        ("openaleph", "c"),            # 7th - not person-capable, stays dropped
    ]
    pairs = _select_deepen_pairs(bundles, 5, None)

    assert pairs[:5] == bundles[:5]                      # top-5 preserved, in order
    assert ("companies_house", "GB123") in pairs         # register carved in past cap
    assert ("openaleph", "c") not in pairs               # non-register 7th stays out
    assert _select_deepen_pairs(bundles, 5, None) == pairs  # deterministic


def test_replay_does_not_advance_retrieved_at(client: TestClient, tmp_path: Path) -> None:
    """A replayed run reports when the data was originally retrieved.

    The replay cache stores completed events verbatim, so provenance stamped at
    fetch time travels with them. The risk this pins is a future change that
    re-derives retrievedAt at serve time — a bundle replayed 14 minutes later
    would then claim to have been fetched 14 minutes after it was.
    """
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    first = client.get("/lookup", params={"lei": lei}).json()
    second = client.get("/lookup", params={"lei": lei}).json()
    assert second["replayed"] is True

    def stamps(payload: dict) -> dict[str, object]:
        return {
            h["source_id"]: (h.get("liveness"), h.get("retrieved_at"))
            for h in payload["hits"]
        }

    assert stamps(second) == stamps(first)
    assert second.get("source_liveness") == first.get("source_liveness")

    # And the BODS statements themselves must not have re-stamped.
    def retrieved(payload: dict) -> list[str]:
        return sorted(
            s["source"]["retrievedAt"]
            for s in payload["bods"]
            if "retrievedAt" in (s.get("source") or {})
        )

    assert retrieved(second) == retrieved(first)


def test_stored_bundle_sources_report_as_snapshot(
    client: TestClient, tmp_path: Path
) -> None:
    """Pre-extracted Open Ownership bundles are a bulk snapshot, not a live call.

    They also carry Open Ownership's own publicationDate, which is a far better
    statement of currency than the moment we happened to serve them.
    """
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    payload = client.get("/lookup", params={"lei": lei}).json()
    liveness = payload.get("source_liveness") or {}
    assert liveness, "expected per-source liveness on the response"

    # Nothing in a test run reaches a real register, so nothing may claim to.
    assert "live" not in {v["liveness"] for v in liveness.values()}, (
        f"a source claimed to be live in an offline test run: {liveness}"
    )


async def test_curated_gleif_anchor_prefers_live_provenance(
    tmp_path: Path, monkeypatch, httpx_mock: HTTPXMock
) -> None:
    """A curated Open Ownership bundle supplies the richer ownership-chain
    BODS statements, but the GLEIF source card should say what it actually
    is: a live GLEIF record, not the date Open Ownership harvested its bulk
    dataset. Before this, every curated subject (Rosneft, Biffa, ...) showed
    "Snapshot, published <bundle date>" next to its GLEIF results even when
    live GLEIF answered the anchor fetch just fine.

    Calls ``_resolve_ctx`` directly (rather than ``/lookup``) so only GLEIF
    needs mocking -- the other sources ``OPENCHECK_ALLOW_LIVE`` unlocks are
    irrelevant to what this test is pinning.
    """
    monkeypatch.setenv("OPENCHECK_ALLOW_LIVE", "true")
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    get_settings.cache_clear()
    lei = "213800LH1BZH3DI6G760"
    api = "https://api.gleif.org/api/v1"

    httpx_mock.add_response(
        url=f"{api}/lei-records/{lei}",
        json={
            "data": {
                "id": lei,
                "type": "lei-records",
                "attributes": {
                    "lei": lei,
                    "entity": {
                        "legalName": {"name": "BP P.L.C."},
                        "jurisdiction": "GB",
                    },
                    "registration": {"status": "ISSUED"},
                },
            }
        },
    )
    for rel_path in (
        "direct-parent",
        "direct-parent-reporting-exception",
        "ultimate-parent",
        "ultimate-parent-reporting-exception",
    ):
        httpx_mock.add_response(
            url=f"{api}/lei-records/{lei}/{rel_path}", status_code=404
        )
    httpx_mock.add_response(
        url=f"{api}/lei-records/{lei}/direct-children?page[size]=100&page[number]=1",
        json={"data": [], "meta": {"pagination": {"total": 0}}},
    )
    # _resolve_ctx also tries to resolve a Wikidata QID for the anchor —
    # irrelevant to what this test pins, so just answer with no match.
    httpx_mock.add_response(
        url=(
            "https://query-next.wikidata.org/sparql?query=SELECT+%3Fitem+WHERE+%7B"
            f"+%3Fitem+wdt%3AP1278+%22{lei}%22+%7D+LIMIT+1"
        ),
        json={"results": {"bindings": []}},
    )

    _seed_bundle(tmp_path, lei)

    ctx, gleif_bundle = await _resolve_ctx(lei)

    assert gleif_bundle.get("_from_bundle") is True, "expected the curated override to be used"
    assert ctx.provenance is not None
    assert ctx.provenance.liveness == "live", ctx.provenance
    # The ownership statements themselves still come from the curated
    # bundle -- this only fixes the freshness badge, not which BODS
    # statements are shown for the subject.
    assert ctx.legal_name == "Bundle Co P.L.C."


def test_gleif_anchor_carries_provenance(client, tmp_path, monkeypatch) -> None:
    """The anchor must appear in source_liveness like every other source.

    GLEIF is resolved before the dispatch loop that fills ``provenances``, so
    for a long time it was the one source with no entry — and the one row on
    the report with no freshness note. A reader could reasonably read that
    silence as "we don't know when this was checked" for the single source
    every other row is anchored to.
    """
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    payload = client.get("/lookup", params={"lei": lei}).json()
    liveness = payload.get("source_liveness") or {}
    assert "gleif" in liveness, f"anchor missing from source_liveness: {sorted(liveness)}"
    assert liveness["gleif"]["liveness"] in {
        "live", "cached", "snapshot", "curated", "stub"
    }
    # And the hit itself carries it, so a consumer reading the hit rather than
    # the map gets the same answer.
    gleif_hits = [h for h in payload["hits"] if h["source_id"] == "gleif"]
    assert gleif_hits, "no GLEIF hit on the response"
    assert gleif_hits[0]["liveness"] == liveness["gleif"]["liveness"]


def test_graph_shape_counts_the_mapped_graph(client, tmp_path) -> None:
    """graph_shape counts what the check holds, deduplicated by statementId.

    The verdict strip's ownership-network column is an invitation with numbers
    on it. The numbers have to be the ones this check earned — not the GLEIF
    subsidiary total, which belongs to a scope FullCheck has not run yet.
    """
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    payload = client.get("/lookup", params={"lei": lei}).json()
    shape = payload.get("graph_shape") or {}
    assert set(shape) == {
        "companies", "people", "relationships", "depth", "intermediate_layers"
    }
    assert shape["companies"] >= 1, "the subject itself is a company statement"
    for key in ("companies", "people", "relationships"):
        assert isinstance(shape[key], int) and shape[key] >= 0
    # No measured chain means no claim about one — never 0, which renders as
    # a flat graph.
    assert shape["depth"] is None or shape["depth"] >= 1

    # Counts are over distinct *parties*, not statements. This assertion is
    # weak on its own — see test_graph_shape_merges_the_same_party below, which
    # is the one that would have caught the statementId-only version.
    ids = [s.get("statementId") for s in payload["bods"]]
    distinct = {i for i in ids if isinstance(i, str)}
    total = shape["companies"] + shape["people"] + shape["relationships"]
    assert total <= len(distinct)


def test_every_hit_source_has_a_freshness_claim(client, tmp_path) -> None:
    """No source may reach the report with nothing said about its currency.

    Two sources are dispatched outside the `_run` loop that fills
    `provenances`: the GLEIF anchor, resolved before it, and sec_edgar,
    resolved from a CIK during it. Both rendered a row with no freshness note
    at all — which a reader can only read as "we do not know when this was
    checked", next to rows that say "Checked today".
    """
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    payload = client.get("/lookup", params={"lei": lei}).json()
    liveness = payload.get("source_liveness") or {}
    hit_sources = {h["source_id"] for h in payload["hits"] if not h.get("is_stub")}
    missing = hit_sources - set(liveness)
    assert not missing, f"sources on the report with no liveness entry: {sorted(missing)}"


def test_graph_shape_merges_the_same_party_across_sources() -> None:
    """One company described by two sources is one company.

    Every mapper derives ids as `_stable_id(source_id, kind, local_id)`, so
    GLEIF's copy of a subject and Companies House's copy carry *different*
    statementIds by construction. The first version of `_graph_shape`
    deduplicated by statementId and so collapsed nothing at all: a graph of two
    companies was advertised in the verdict strip as three.
    """
    from opencheck.routers.lookup import _graph_shape

    bods = [
        {
            "statementId": "opencheck-gleif-subject",
            "recordType": "entity",
            "recordDetails": {
                "name": "Bundle Co P.L.C.",
                "identifiers": [{"scheme": "XI-LEI", "id": "213800LH1BZH3DI6G760"}],
            },
        },
        {
            "statementId": "opencheck-ch-subject",
            "recordType": "entity",
            "recordDetails": {
                "name": "BUNDLE CO PLC",
                "identifiers": [
                    {"scheme": "GB-COH", "id": "01234567"},
                    {"scheme": "XI-LEI", "id": "213800LH1BZH3DI6G760"},
                ],
            },
        },
        {
            "statementId": "opencheck-ch-parent",
            "recordType": "entity",
            "recordDetails": {
                "name": "Bundle Holdings Ltd",
                "identifiers": [{"scheme": "GB-COH", "id": "07654321"}],
            },
        },
        {
            "statementId": "opencheck-ch-psc",
            "recordType": "person",
            "recordDetails": {"names": [{"fullName": "Jane Smith"}]},
        },
        {"statementId": "rel-1", "recordType": "relationship", "recordDetails": {}},
    ]
    shape = _graph_shape(bods, [])
    assert shape["companies"] == 2, shape
    assert shape["people"] == 1
    assert shape["relationships"] == 1


def test_graph_shape_does_not_count_gleif_placeholders_as_people() -> None:
    """A GLEIF reporting-exception bridge is an ``unknownPerson``: a filing
    that some person controls, not a person. The header said "1 company and 5
    people" for one officer, two of them these placeholders (the PROFELIUM
    LIMITED ticket, 14 Dec 2026)."""
    from opencheck.routers.lookup import _graph_shape

    bods = [
        {"statementId": "e", "recordType": "entity", "recordDetails": {"name": "Co"}},
        {
            "statementId": "p-l1",
            "recordType": "person",
            "recordDetails": {"personType": "unknownPerson"},
        },
        {
            "statementId": "p-l2",
            "recordType": "person",
            "recordDetails": {"personType": "unknownPerson"},
        },
        {
            "statementId": "p-anon",
            "recordType": "person",
            "recordDetails": {"personType": "anonymousPerson"},
        },
        {
            "statementId": "p-known",
            "recordType": "person",
            "recordDetails": {"personType": "knownPerson", "names": [{"fullName": "A B"}]},
        },
        {"statementId": "r", "recordType": "relationship", "recordDetails": {}},
    ]
    shape = _graph_shape(bods, [])
    # An anonymousPerson is a real, withheld person and still counts.
    assert shape["people"] == 2, shape


def test_graph_shape_never_merges_on_name_alone() -> None:
    """A name match is not an identity claim — not here either.

    `possibly_same_entities` exists to hold name-only pairs *out* of the graph
    and hand them to a human. Merging them here to make the invitation's number
    smaller would assert in one line what the report refuses to assert in a
    whole section.
    """
    from opencheck.routers.lookup import _graph_shape

    bods = [
        {
            "statementId": "a",
            "recordType": "entity",
            "recordDetails": {"name": "Acme Trading Ltd", "identifiers": []},
        },
        {
            "statementId": "b",
            "recordType": "entity",
            "recordDetails": {"name": "Acme Trading Ltd", "identifiers": []},
        },
        {"statementId": "r", "recordType": "relationship", "recordDetails": {}},
    ]
    assert _graph_shape(bods, [])["companies"] == 2


def test_graph_shape_depth_only_when_measured() -> None:
    from opencheck.routers.lookup import _graph_shape

    assert _graph_shape([], [])["depth"] is None
    assert _graph_shape([], [{"code": "SANCTIONED", "evidence": {}}])["depth"] is None
    measured = [
        {
            "code": "COMPLEX_OWNERSHIP_LAYERS",
            "evidence": {"longest_path": ["a", "b", "c", "d"]},
        }
    ]
    assert _graph_shape([], measured)["depth"] == 4
    # Phase 272: the same chain without the subject, for the verdict strip.
    assert _graph_shape([], measured)["intermediate_layers"] == 3
    assert _graph_shape([], [])["intermediate_layers"] is None


def test_graph_shape_merge_is_transitive_across_partial_identifier_overlap() -> None:
    """Records sharing one identifier out of three are still one party.

    GLEIF publishes the LEI; Companies House publishes a company number and the
    LEI; a third source publishes the company number and a VAT id. All three
    describe one company, and no single identifier is present on all three — a
    "pick the lowest key" rule counts them as two or three. The join has to be
    transitive.
    """
    from opencheck.routers.lookup import _graph_shape

    bods = [
        {
            "statementId": "a",
            "recordType": "entity",
            "recordDetails": {"identifiers": [{"scheme": "XI-LEI", "id": "L1"}]},
        },
        {
            "statementId": "b",
            "recordType": "entity",
            "recordDetails": {
                "identifiers": [
                    {"scheme": "GB-COH", "id": "C1"},
                    {"scheme": "XI-LEI", "id": "L1"},
                ]
            },
        },
        {
            "statementId": "c",
            "recordType": "entity",
            "recordDetails": {
                "identifiers": [
                    {"scheme": "GB-COH", "id": "C1"},
                    {"scheme": "GB-VAT", "id": "V1"},
                ]
            },
        },
        {"statementId": "r", "recordType": "relationship", "recordDetails": {}},
    ]
    assert _graph_shape(bods, [])["companies"] == 1


def test_graph_shape_tolerates_missing_and_malformed_identifiers() -> None:
    """Provenance-style code must never sink a lookup on a shape it did not
    expect — a statement with no recordDetails, a null identifier list, or a
    non-dict entry counts as its own party rather than raising."""
    from opencheck.routers.lookup import _graph_shape

    bods = [
        {"statementId": "a", "recordType": "entity"},
        {"statementId": "b", "recordType": "entity", "recordDetails": None},
        {
            "statementId": "c",
            "recordType": "entity",
            "recordDetails": {"identifiers": ["not-a-dict", {"scheme": "X"}, {"id": "  "}]},
        },
        {"recordType": "entity", "recordDetails": {"identifiers": []}},
    ]
    assert _graph_shape(bods, [])["companies"] == 4


def test_sources_past_the_deepen_cap_still_report_freshness(client, tmp_path) -> None:
    """The count-only pass is the last chance to say when a source was read.

    `_select_deepen_pairs` caps full deepens at `deepen_top`; everything past it
    goes through `_count_only`, which fetched the bundle and then threw the
    provenance away. sec_edgar is resolved from a CIK outside the dispatch loop
    *and* is not carved out of the cap, so on a busy lookup it hit both gaps at
    once and rendered the only source row on the page with no freshness note.
    """
    lei = "213800LH1BZH3DI6G760"
    _seed_bundle(tmp_path, lei)

    payload = client.get("/lookup", params={"lei": lei, "deepen_top": 0}).json()
    liveness = payload.get("source_liveness") or {}
    hit_sources = {h["source_id"] for h in payload["hits"] if not h.get("is_stub")}
    missing = hit_sources - set(liveness)
    assert not missing, (
        f"with deepen_top=0 these sources reached the report with no liveness: "
        f"{sorted(missing)}"
    )
