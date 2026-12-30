"""A note card names the read behind it (the BORME placeholder-chip ticket).

A bundle with ``not_found`` True and ``is_stub`` False says "this source was
read, and it does not hold the company". When the adapter recorded nothing
about that read, ``provenance.Recorder.resolve`` falls back to ``stub`` and the
card tells the reader "Placeholder data: no source was contacted", beside a
sentence saying what the source does not hold. BORME did so for every Spanish
company with no act since 2020, and nineteen other index sources had the same
fault.

The opposite fault is caught too (the Swedish "Checked today" ticket). A source
with a live tier behind its index records a live read when the client is made,
before the call can fail. When it does fail, the card's sentence comes from the
index, so a note card with a failure beside it must not resolve to ``live``.

So the ``fetch`` of every registered adapter that reads a local index is
wrapped for the whole suite. (A source that only makes live calls records them
in ``http.build_client``, which its tests replace, so it is left out.) A call
that returns such a bundle with no observation recorded fails the test during
which it happened. Recorded, not raised, for the reason
``_entity_subtype_guard`` gives: code under test may swallow an exception.
"""

from __future__ import annotations

import functools
import inspect
import sys
from typing import Any

_violations: list[str] = []


def drain() -> list[str]:
    out = list(_violations)
    _violations.clear()
    return out


def _guard(source_id: str, fetch: Any) -> Any:
    from opencheck import degradation, provenance

    @functools.wraps(fetch)
    async def guarded(self: Any, *args: Any, **kwargs: Any) -> Any:
        recorder = provenance.current_recorder()
        if recorder is None:
            with provenance.recording():
                return await guarded(self, *args, **kwargs)
        failures = degradation._CURRENT.get()
        if failures is None:
            with degradation.recording():
                return await guarded(self, *args, **kwargs)
        reads, failed = len(recorder.observations), len(failures)
        bundle = await fetch(self, *args, **kwargs)
        if isinstance(bundle, dict) and bundle.get("not_found") and not bundle.get("is_stub"):
            seen = {o.liveness for o in recorder.observations[reads:]}
            if not seen:
                _violations.append(f"{source_id} (no read recorded)")
            elif seen == {"live"} and any(f.source_id == source_id for f in failures[failed:]):
                _violations.append(f"{source_id} (a failed call reads as live)")
        return bundle

    guarded._provenance_guarded = True  # type: ignore[attr-defined]
    return guarded


def install() -> None:
    from opencheck.sources import REGISTRY

    for source_id, adapter in REGISTRY.items():
        cls = type(adapter)
        if "record_snapshot(" not in inspect.getsource(sys.modules[cls.__module__]):
            continue
        fetch = cls.__dict__.get("fetch")
        if fetch is None or getattr(fetch, "_provenance_guarded", False):
            continue
        cls.fetch = _guard(source_id, fetch)  # type: ignore[method-assign]
