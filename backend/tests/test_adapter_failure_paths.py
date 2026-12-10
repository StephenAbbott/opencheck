"""A register that does not answer is never read as "no record", for every adapter.

The codebase review of 20 Nov 2026 found adapters that returned an empty
stub, or an empty card, when their upstream answered 5xx or timed out —
without recording a degradation. ``_source_outcome`` turns a stub into "Did
not answer" only when a ``source_fetch`` degradation says so, so each of those
outages read as "Answered with no record", which is a statement about the
company. PR 653 fixed Latvia; the review fixed KRS, ABR and Firmenbuch; this
module looks for the rest and stops the next one.

Each registered adapter's own probe read path (``sources/probes.py``, the one
the weekly sweep and the provenance audit run) is called with every outbound
request answered **503**, then again with every request **timing out**.
Acceptable outcomes:

* the adapter raises — the pipeline reports a ``source_error``;
* it returns a stub and records a ``source_fetch`` degradation for itself;
* it returns a card and records a degradation (``source_read`` beside what
  it did read).

And whatever it returns: nothing is written to the response cache (the
Phase 262 rule — a failure is never cached), and the exception's text never
reaches the bundle (the ``secret_scrub`` rule; the marker below is in every
failure's message and body).

Not exercised, and said so rather than counted as clean: a source whose
credential or bulk store is absent (``skip_reason``) and a source that sends
no request without its store. A 404 — "no record" — is answered differently
by every register and is each adapter's own test.

A source whose probe needs a local index but which **also reads live** — a
number the index lacks sent to an API, the filings behind a crosswalk, a
trustee page beside an export — gets a tiny fixture index here
(``LIVE_BEHIND_INDEX``), built by its own test module's builder, so its live
read is graded like any other (the 7 Dec 2026 codebase audit, finding 2).
A source that sends no request at all by design is named in
``OFFLINE_BY_DESIGN``, and the test fails if one of them starts sending, or if
an exercised source sends nothing without being named there.

``KNOWN_GAPS`` names the adapters that fail today, each with what it does.
Fixing one means deleting its entry; ``test_known_gaps_are_still_gaps`` fails
on an entry that has started to pass, so the list only shrinks.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest

from opencheck import cache, degradation, provenance
from opencheck.cache import Cache
from opencheck.config import get_settings
from opencheck.sources import REGISTRY
from opencheck.sources.probes import PROBES, skip_reason
from opencheck.sources.provenance_audit import is_stub_bundle

MARKER = "OPENCHECK-FAILURE-AUDIT-MARKER"
MODES = ("http_503", "timeout")

#: Adapters that fail this check today, with what they do. Delete an entry in
#: the commit that fixes it.
KNOWN_GAPS: dict[str, str] = {}

#: How many adapters must actually be graded, so the check cannot hollow out
#: quietly as sources gain stores or credentials. 53 are graded today
#: (52 sources; nta_japan twice, with and without its index).
MIN_GRADED = 45

#: Exercised sources that send no request by design: curated offline sets with
#: no live path. Not graded — there is nothing to fail — but pinned, so a live
#: path added to one of them is noticed and graded.
OFFLINE_BY_DESIGN = frozenset({"cac_nigeria", "eiti_assessment", "eiti_bo", "eiti_zambia", "nrgi_noc"})


@dataclass(frozen=True)
class FixtureIndex:
    """A fixture index for a source that reads live behind its local index.

    ``build(tmp, monkeypatch)`` writes the index under ``tmp`` and returns the
    environment that points the adapter at it (plus any credential the live
    path needs); ``reset`` drops the adapter's cached connection; ``args``
    replaces the probe's arguments where the probe's own subject would be
    answered by the index and never reach the live read.
    """

    source_id: str
    build: Callable[[Path, pytest.MonkeyPatch], dict[str, str]]
    reset: Callable[[], None]
    live_read: str
    args: tuple[Any, ...] | None = None


def _nta_index(tmp: Path, mp: pytest.MonkeyPatch) -> dict[str, str]:
    from tests import test_nta_japan as t

    out, _ = t._build(tmp)
    return {"NTA_JAPAN_DB_FILE": str(out), "NTA_JAPAN_APP_ID": "failure-audit"}


def _nta_no_index(tmp: Path, mp: pytest.MonkeyPatch) -> dict[str, str]:
    return {
        "NTA_JAPAN_DB_FILE": str(tmp / "absent" / "nta_japan.sqlite"),
        "NTA_JAPAN_APP_ID": "failure-audit",
    }


def _dart_index(tmp: Path, mp: pytest.MonkeyPatch) -> dict[str, str]:
    from tests import test_dart_korea as t

    out, _ = t._build(tmp, mp)
    return {"DART_KOREA_DB_FILE": str(out), "OPENDART_API_KEY": "failure-audit"}


def _ccni_index(tmp: Path, mp: pytest.MonkeyPatch) -> dict[str, str]:
    from tests import test_ccni as t

    out, _ = t._build(tmp)
    return {"CCNI_DB_FILE": str(out)}


def _climatetrace_store(tmp: Path, mp: pytest.MonkeyPatch) -> dict[str, str]:
    """GEM's ownership zip with the probe's subject, in a data root of its
    own; the GLEIF GEM↔LEI mapping is not fetched (its loader reads what is
    there)."""
    from opencheck.sources import climatetrace as ct
    from tests import test_climatetrace as t

    root = tmp / "data"
    t._make_gem_zip(root, [{
        "Entity ID": "E100000000834",
        "Full Name": "Fingrid Oyj",
        "Global Legal Entity Identifier Index": PROBES["climatetrace"].args[0],
        "Headquarters Country": "FIN",
    }])
    mp.setattr(ct, "_ensure_gleif_gem_data", lambda: None)
    return {"OPENCHECK_DATA_ROOT": str(root)}


def _reset_climatetrace() -> None:
    from tests import test_climatetrace as t

    t._reset_indexes()


def _reset(module: str) -> Callable[[], None]:
    def reset() -> None:
        import importlib

        importlib.import_module(f"opencheck.sources.{module}").reset_connection()

    return reset


def _fresh_jcn() -> str:
    """A valid corporate number the fixture index does not hold."""
    from tests import test_nta_japan as t

    return t._fresh("011001977001")


#: Keyed by a label (a source id, or ``source_id[variant]``).
LIVE_BEHIND_INDEX: dict[str, FixtureIndex] = {
    "nta_japan": FixtureIndex(
        "nta_japan", _nta_index, _reset("nta_japan"),
        "the Web-API, for a number the index lacks",
        args=(_fresh_jcn(),),
    ),
    "nta_japan[no index]": FixtureIndex(
        "nta_japan", _nta_no_index, _reset("nta_japan"),
        "the Web-API, for every number when there is no index",
        args=(_fresh_jcn(),),
    ),
    "dart_korea": FixtureIndex(
        "dart_korea", _dart_index, _reset("dart_korea"),
        "Open DART's five reads behind the crosswalk",
    ),
    "ccni": FixtureIndex(
        "ccni", _ccni_index, _reset("ccni"),
        "the charity's register page, for its trustees",
    ),
    "climatetrace": FixtureIndex(
        "climatetrace", _climatetrace_store, _reset_climatetrace,
        "Climate TRACE's emissions and sources API, behind GEM's ownership CSVs",
    ),
}


def _source_of(label: str) -> str:
    return label.split("[", 1)[0]


@dataclass
class Outcome:
    source_id: str
    mode: str
    requests: int = 0
    raised: str = ""
    stub: bool = False
    fetch_degraded: bool = False
    degraded: bool = False
    cached: list[str] = field(default_factory=list)
    leaked: bool = False

    @property
    def graded(self) -> bool:
        return self.requests > 0

    def problems(self) -> list[str]:
        out = []
        if not self.raised:
            if self.stub and not self.fetch_degraded:
                out.append("stub with no source_fetch degradation")
            if not self.stub and not self.degraded:
                out.append("card with no degradation (counted as answered)")
        if self.cached:
            out.append(f"wrote to the cache: {', '.join(self.cached)}")
        if self.leaked:
            out.append("the failure's text reached the bundle")
        return out


async def _run(
    source_id: str, mode: str, puts: list[str], args: tuple[Any, ...] | None = None
) -> Outcome:
    probe = PROBES[source_id]
    outcome = Outcome(source_id, mode)

    def answer(request: httpx.Request) -> httpx.Response:
        outcome.requests += 1
        if mode == "http_503":
            return httpx.Response(503, text=MARKER, request=request)
        raise httpx.ReadTimeout(MARKER, request=request)

    async def _async_send(self, request, **kwargs):  # type: ignore[no-untyped-def]
        return answer(request)

    def _sync_send(self, request, **kwargs):  # type: ignore[no-untyped-def]
        return answer(request)

    original = httpx.AsyncClient.send, httpx.Client.send
    httpx.AsyncClient.send = _async_send  # type: ignore[method-assign]
    httpx.Client.send = _sync_send  # type: ignore[method-assign]
    puts.clear()
    result: Any = None
    try:
        with degradation.recording() as records, provenance.recording():
            try:
                call = getattr(REGISTRY[source_id], probe.method)
                result = await asyncio.wait_for(
                    call(*(probe.args if args is None else args), **dict(probe.kwargs)),
                    timeout=60,
                )
            except Exception as exc:  # noqa: BLE001 — raising is an answer
                outcome.raised = type(exc).__name__
    finally:
        httpx.AsyncClient.send, httpx.Client.send = original  # type: ignore[method-assign]

    own = [d for d in records if d.source_id == source_id]
    outcome.degraded = bool(own)
    outcome.fetch_degraded = any(d.check == degradation.CHECK_SOURCE_FETCH for d in own)
    outcome.stub = result is None or is_stub_bundle(result)
    outcome.cached = list(puts)
    outcome.leaked = MARKER in json.dumps(result, default=str)
    return outcome


async def _run_behind_index(
    label: str, fixture: FixtureIndex, tmp: Path, puts: list[str]
) -> dict[tuple[str, str], Outcome]:
    """One ``LIVE_BEHIND_INDEX`` scenario, under both failures, with the
    adapter pointed at its fixture index and given a cache of its own."""
    adapter = REGISTRY[fixture.source_id]
    previous_cache = getattr(adapter, "_cache", None)
    with pytest.MonkeyPatch.context() as mp:
        env = fixture.build(tmp, mp)
        for name, value in env.items():
            mp.setenv(name, value)
        get_settings.cache_clear()
        fixture.reset()
        if previous_cache is not None:
            adapter._cache = Cache(root=tmp / "cache")  # type: ignore[attr-defined]
        try:
            return {
                (label, mode): await _run(fixture.source_id, mode, puts, fixture.args)
                for mode in MODES
            }
        finally:
            if previous_cache is not None:
                adapter._cache = previous_cache  # type: ignore[attr-defined]
            fixture.reset()


@pytest.fixture(scope="module")
def outcomes(tmp_path_factory: pytest.TempPathFactory) -> dict[tuple[str, str], Outcome]:
    """Every exercisable adapter, under both failures, once — and every
    ``LIVE_BEHIND_INDEX`` scenario against its fixture index."""
    saved = dict(os.environ)
    os.environ["OPENCHECK_ALLOW_LIVE"] = "true"
    # A fake value for every credential a probe needs: the request is answered
    # by the failure either way, and without it the adapter never sends one.
    for probe in PROBES.values():
        for name in probe.requires_env:
            os.environ.setdefault(name, "failure-audit")
    get_settings.cache_clear()

    puts: list[str] = []
    original_put, original_absent = cache.Cache.put, cache.Cache.put_absent

    def _put(self, key, payload):  # type: ignore[no-untyped-def]
        puts.append(key)
        return self._path(key) if hasattr(self, "_path") else None

    def _put_absent(self, key):  # type: ignore[no-untyped-def]
        puts.append(f"{key} (absent)")
        return self._path(key) if hasattr(self, "_path") else None

    cache.Cache.put = _put  # type: ignore[method-assign]
    cache.Cache.put_absent = _put_absent  # type: ignore[method-assign]

    async def _all() -> dict[tuple[str, str], Outcome]:
        table: dict[tuple[str, str], Outcome] = {}
        for source_id in sorted(PROBES):
            if source_id not in REGISTRY or skip_reason(PROBES[source_id]):
                continue
            for mode in MODES:
                table[(source_id, mode)] = await _run(source_id, mode, puts)
        for label, fixture in LIVE_BEHIND_INDEX.items():
            tmp = tmp_path_factory.mktemp(label.replace("[", "-").replace("]", "").replace(" ", "-"))
            table.update(await _run_behind_index(label, fixture, tmp, puts))
            get_settings.cache_clear()
        return table

    try:
        return asyncio.run(_all())
    finally:
        cache.Cache.put, cache.Cache.put_absent = original_put, original_absent  # type: ignore[method-assign]
        os.environ.clear()
        os.environ.update(saved)
        get_settings.cache_clear()


def _failing(outcomes: dict[tuple[str, str], Outcome], source_id: str) -> list[str]:
    return [
        f"{mode}: {problem}"
        for mode in MODES
        if (o := outcomes.get((source_id, mode))) and o.graded
        for problem in o.problems()
    ]


def test_no_adapter_reads_a_failed_upstream_as_an_answer(outcomes) -> None:
    graded = {s for (s, _), o in outcomes.items() if o.graded}
    failures = {
        s: _failing(outcomes, s) for s in sorted(graded) if s not in KNOWN_GAPS
    }
    failures = {s: p for s, p in failures.items() if p}
    assert not failures, "\n".join(f"{s}: {'; '.join(p)}" for s, p in failures.items())


def test_known_gaps_are_still_gaps(outcomes) -> None:
    fixed = [s for s in KNOWN_GAPS if not _failing(outcomes, s)]
    assert not fixed, (
        "these adapters now pass — delete them from KNOWN_GAPS: " + ", ".join(fixed)
    )


def test_enough_adapters_are_graded(outcomes) -> None:
    graded = {s for (s, _), o in outcomes.items() if o.graded}
    assert len(graded) >= MIN_GRADED, sorted(graded)


def test_every_known_gap_names_a_registered_source() -> None:
    assert {_source_of(label) for label in KNOWN_GAPS} <= set(REGISTRY)


def test_every_live_read_behind_an_index_is_graded(outcomes) -> None:
    """The fixture indexes reach the live read: each scenario sent a request
    under both failures. A scenario that stops reaching it (the probe subject
    moved into the index, the live path was gated off) fails here rather
    than passing with nothing graded."""
    ungraded = [
        f"{label} ({mode}): {fixture.live_read} was not reached"
        for label, fixture in LIVE_BEHIND_INDEX.items()
        for mode in MODES
        if not outcomes[(label, mode)].graded
    ]
    assert not ungraded, "\n".join(ungraded)


def test_live_behind_index_names_registered_sources_with_an_index_probe() -> None:
    for label, fixture in LIVE_BEHIND_INDEX.items():
        assert _source_of(label) == fixture.source_id, label
        assert fixture.source_id in REGISTRY, label
        assert PROBES[fixture.source_id].requires_files, (
            f"{label}: its probe needs no index, so the main run grades it already"
        )


def test_sources_that_send_nothing_are_offline_by_design(outcomes) -> None:
    """A source that ran and sent no request is either one with no live path
    (named in ``OFFLINE_BY_DESIGN``) or one whose live path nothing drives —
    the gap this module exists to close. And an offline source that starts
    sending is no longer offline: grade it."""
    silent = {s for (s, _), o in outcomes.items() if not o.graded}
    sending = {s for (s, _), o in outcomes.items() if o.graded}
    assert silent <= OFFLINE_BY_DESIGN, sorted(silent - OFFLINE_BY_DESIGN)
    assert not (OFFLINE_BY_DESIGN & sending), sorted(OFFLINE_BY_DESIGN & sending)
    for source_id in OFFLINE_BY_DESIGN:
        assert PROBES[source_id].tier == "curated", source_id
