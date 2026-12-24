"""Each signal is shown as it is found; the answer still waits for all of them.

The risk stage used to send nothing until the slowest related-party screen had
ended. ``signals_found`` events now carry what is known so far, and
``risk_signals``, with the verdict, stays the last word.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

import opencheck.lookup_replay as replay_mod
import opencheck.routers.lookup as lk
from opencheck import pipelinestats
from opencheck.config import get_settings
from opencheck.risk import RiskSignal

LEI = "213800LH1BZH3DI6G760"
PERSON = "p-1"


@pytest.fixture(autouse=True)
def _isolated(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("OPENCHECK_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("OPENCHECK_ALLOW_LIVE", raising=False)
    import opencheck.sources.climatetrace as _ct

    monkeypatch.setattr(_ct, "_lei_index", {})
    monkeypatch.setattr(_ct, "_entity_index", {})
    get_settings.cache_clear()
    pipelinestats.reset()
    target = tmp_path / "cache" / "bods_data" / "gleif" / f"{LEI}.jsonl"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps({
        "statementId": "e-subject",
        "recordType": "entity",
        "recordDetails": {
            "name": "Bundle Co P.L.C.",
            "jurisdiction": {"name": "United Kingdom", "code": "GB"},
            "identifiers": [{"id": LEI, "scheme": "XI-LEI"}],
        },
    }) + "\n")
    yield
    pipelinestats.reset()
    get_settings.cache_clear()


def _signal(code: str, source_id: str, hit_id: str, **evidence: Any) -> RiskSignal:
    return RiskSignal(
        code=code, confidence="high", source_id=source_id, hit_id=hit_id,
        summary=f"{code} from {source_id}.",
        evidence={"subject_statement_id": PERSON, "search_name": "A Person", **evidence},
    )


SANCTIONED = _signal("RELATED_SANCTIONED", "opensanctions", "os-1")
PEP = _signal("RELATED_PEP", "opensanctions", "os-2")
LEAK = _signal("OFFSHORE_LEAKS", "icij", "n-1")


def _screens(monkeypatch, *, icij: asyncio.Event, names: int = 30) -> None:
    async def cross(bods, *, screen=None, **_k):
        screen.names_screened = names
        await asyncio.sleep(0)
        return [SANCTIONED, PEP]

    async def leaks(bods, *, screen=None, **_k):
        screen.names_screened = names
        await icij.wait()
        return [LEAK]

    async def aleph(bods, *, screen=None, **_k):
        await asyncio.sleep(0)
        return []

    monkeypatch.setattr(lk, "assess_cross_source_names", cross)
    monkeypatch.setattr(lk, "assess_icij_names", leaks)
    monkeypatch.setattr(lk, "assess_openaleph_names", aleph)


def _own_finding(monkeypatch) -> None:
    """The company's own record raises a signal in the dispatch stage."""
    monkeypatch.setattr(lk, "_search_signals", lambda *a, **k: [{
        "code": "SANCTIONED", "confidence": "high", "kind": "risk", "summary": "Own listing.",
        "source_id": "opensanctions", "hit_id": "os-subject", "evidence": {},
    }])


def _codes(payload: dict[str, Any]) -> set[str]:
    return {s["code"] for s in payload["signals"]}


async def _run(icij: asyncio.Event) -> list[tuple[str, Any]]:
    """Drive the pipeline, letting Offshore Leaks answer only once every other
    finding has been sent — a run that holds them back would never finish."""
    events: list[tuple[str, Any]] = []
    async for name, payload in lk._lookup_pipeline(LEI):
        events.append((name, payload))
        if name == "signals_found" and "RELATED_PEP" in _codes(payload):
            icij.set()
    return events


async def test_other_findings_do_not_wait_for_the_slowest_screen(monkeypatch) -> None:
    icij = asyncio.Event()
    _screens(monkeypatch, icij=icij)
    _own_finding(monkeypatch)
    events = await asyncio.wait_for(_run(icij), timeout=20)

    found = [p for n, p in events if n == "signals_found"]
    # The company's own listing first, before any connected party was screened.
    assert _codes(found[0]) == {"SANCTIONED"}
    assert found[0]["pending"] == []
    last = found[-1]
    assert {"SANCTIONED", "RELATED_SANCTIONED", "RELATED_PEP"} <= _codes(last)
    assert last["pending"] == [
        {"check": "icij_offshore_leaks", "source_ids": ["icij"], "names": 30}
    ]
    # Nothing found early reads as an answer.
    assert all("verdict" not in p for p in found)

    names = [n for n, _ in events]
    assert names.count("risk_signals") == 1
    assert names.index("risk_signals") > max(i for i, n in enumerate(names) if n == "signals_found")
    final = next(p for n, p in events if n == "risk_signals")
    assert final["verdict"]
    assert "OFFSHORE_LEAKS" in _codes(final)


async def test_nothing_shown_early_is_missing_or_softer_at_the_end(monkeypatch) -> None:
    """A PEP by a role at this company is context, and that is only known once
    the matches are merged, so no early event may call it a finding."""
    icij = asyncio.Event()
    _screens(monkeypatch, icij=icij)
    _own_finding(monkeypatch)

    async def role_only(signals, **_k):
        icij.set()
        return [
            {**s, "code": "RELATED_PEP_SUBJECT_ROLE", "kind": "context"}
            if s["code"] == "RELATED_PEP" else s
            for s in signals
        ]

    monkeypatch.setattr(lk._pep_merge, "consolidate_pep_signals", role_only)
    events = await asyncio.wait_for(_run(icij), timeout=20)

    final = {
        (s["code"], s.get("kind"), s["hit_id"])
        for n, p in events if n == "risk_signals" for s in p["signals"]
    }
    early = {
        (s["code"], s.get("kind"), s["hit_id"])
        for n, p in events if n == "signals_found" for s in p["signals"]
    }
    assert early <= final
    assert "RELATED_PEP" not in {code for code, _, _ in early}
    # The name screens stay pending while their PEPs are being read.
    held = [p for n, p in events if n == "signals_found" and "RELATED_SANCTIONED" in _codes(p)]
    assert "cross_source_names" in {c["check"] for c in held[0]["pending"]}


async def test_early_events_are_not_replayed_and_the_stage_is_timed(monkeypatch) -> None:
    icij = asyncio.Event()
    icij.set()
    _screens(monkeypatch, icij=icij)
    _own_finding(monkeypatch)
    live = [n async for n, _ in replay_mod._lookup_pipeline_cached(LEI)]
    assert "signals_found" in live
    entry = replay_mod.replay_entry(LEI)
    assert entry is not None
    kept = [n for n, _ in entry.events]
    assert "signals_found" not in kept and "risk_signals" in kept

    stages = pipelinestats.stats()["risk_stage_seconds"]
    assert set(stages) == set(pipelinestats.STAGES)
    assert all(row["n"] == 1 for row in stages.values())


async def test_a_screen_that_raises_stops_the_others(monkeypatch) -> None:
    icij = asyncio.Event()
    _screens(monkeypatch, icij=icij)
    cancelled = asyncio.Event()

    async def leaks(bods, **_k):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async def broken(bods, **_k):
        raise RuntimeError("screen failed")

    monkeypatch.setattr(lk, "assess_icij_names", leaks)
    monkeypatch.setattr(lk, "assess_cross_source_names", broken)
    with pytest.raises(RuntimeError, match="screen failed"):
        async for _ in lk._lookup_pipeline(LEI):
            pass
    await asyncio.wait_for(cancelled.wait(), timeout=5)


def test_a_stage_outside_the_vocabulary_is_not_counted() -> None:
    pipelinestats.record_stage("Some Person", 1.0)
    assert pipelinestats.stats()["risk_stage_seconds"] == {}
