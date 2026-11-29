"""opensanctions_prefilter — a local first pass over OpenSanctions' names,
measured in shadow before it may skip anything.

Option 3 of the OpenSanctions bulk-files ticket (29 Nov 2026). Most of
OpenCheck's API requests are related-party name screens (``/search`` and
``/match`` per name, ``/search/peps`` per person), and most of those names are
on no list. A name none of whose words appears in any OpenSanctions name
cannot be matched by OpenSanctions either, so asking costs a credit for
nothing. The risk is recall: a name dropped here is a sanctions hit missed.
So this module **only measures** (Stephen, 29 Nov 2026: build it in shadow,
switch it on once the counts show it is safe). Every screen still asks the
API; beside each answer the prefilter says, for each candidate rule, whether
it *would* have skipped the name, and ``opensanctionsstats`` counts how often
a would-be skip came back with a hit or a signal. The rule that may one day
skip is chosen from those counts; nothing here reads them.

Things that will be re-derived otherwise:

* **The index is two Bloom filters**, built from the default collection's
  ``names.txt`` (3.2M names, 111 MB on 29 Nov 2026): every word of every name,
  and every unordered pair of words within one name, after
  ``names.normalise_name`` — the fold the screens compare on. A Bloom filter
  can only say "maybe" or "no"; a false "maybe" (≈1 in 10,000 here) costs a
  request, never a hit. 20 MB in memory; no entity data, no name, is kept.
* **Built in a subprocess** (``python -m opencheck.opensanctions_prefilter
  build``): it is ~2 minutes of pure-Python hashing, which in a thread would
  hold the GIL against every request. Rebuilt when OpenSanctions publishes a
  newer export (the ``latest`` link names the version), checked every
  :data:`REFRESH_INTERVAL_S`.
* **A name added after the build is a miss of the index, not of a rule.** The
  status says the index's version and age, so a would-be miss can be read
  against it.
* **Privacy**: the counters take a purpose, a rule and an outcome — never the
  name. The index holds hashed bits only.
"""

from __future__ import annotations

import itertools
import json
import logging
import math
import os
import subprocess
import sys
import threading
import time
import zlib
from collections.abc import Iterable
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

NAMES_URL = "https://data.opensanctions.org/datasets/latest/default/names.txt"

TOKEN_BITS = 1 << 25  # 4 MB
PAIR_BITS = 1 << 27  # 16 MB
HASHES = 7
#: A name with more words than this contributes pairs of its first ones only
#: (sorted), so a 40-word vessel description cannot dominate the filter.
MAX_PAIR_TOKENS = 12
REFRESH_INTERVAL_S = 6 * 3600.0
FORMAT = 1

#: The candidate skip rules, loosest first. Each says when a name would not
#: be sent. A name of one word is judged on that word by every rule.
RULES = (
    "no_token",  # none of the name's words is in any OpenSanctions name
    "no_pair",  # no two of its words appear together in one name
    "half_tokens",  # fewer than half of its words are in any name
    "any_token",  # any one of its words is in no name
)

#: What a shadow check counts, per purpose and rule.
OUTCOMES = (
    "screened",  # the API answered this name (a failure is not counted)
    "would_skip",  # the rule would not have sent it
    "missed_hit",  # …and the API returned at least one candidate
    "missed_signal",  # …and that candidate passed OpenCheck's gates
)


# ---------------------------------------------------------------------------
# Words and the filter
# ---------------------------------------------------------------------------


def words(name: str | None) -> list[str]:
    """The name's distinct words in the screens' comparable form, sorted."""
    from .names import normalise_name

    return sorted(set(normalise_name(name).split()))


def _positions(item: str, bits: int) -> Iterable[int]:
    data = item.encode("utf-8")
    h1 = zlib.crc32(data)
    h2 = zlib.crc32(data, 0x9E3779B9) | 1
    for i in range(HASHES):
        yield (h1 + i * h2) % bits


def _add(arr: bytearray, bits: int, item: str) -> None:
    for x in _positions(item, bits):
        arr[x >> 3] |= 1 << (x & 7)


def _has(arr: bytes | bytearray, bits: int, item: str) -> bool:
    return all(arr[x >> 3] & (1 << (x & 7)) for x in _positions(item, bits))


def _pair(a: str, b: str) -> str:
    return f"{a} {b}" if a <= b else f"{b} {a}"


class Index:
    def __init__(self, tokens: bytes | bytearray, pairs: bytes | bytearray, meta: dict[str, Any]) -> None:
        self.tokens = tokens
        self.pairs = pairs
        self.meta = meta

    def has_word(self, word: str) -> bool:
        return _has(self.tokens, TOKEN_BITS, word)

    def has_pair(self, a: str, b: str) -> bool:
        return _has(self.pairs, PAIR_BITS, _pair(a, b))


def build(lines: Iterable[str]) -> tuple[bytearray, bytearray, int]:
    """The two filters for ``lines`` (one name each), and how many names."""
    tokens = bytearray(TOKEN_BITS // 8)
    pairs = bytearray(PAIR_BITS // 8)
    count = 0
    for line in lines:
        ws = words(line)
        if not ws:
            continue
        count += 1
        for w in ws:
            _add(tokens, TOKEN_BITS, w)
        for a, b in itertools.combinations(ws[:MAX_PAIR_TOKENS], 2):
            _add(pairs, PAIR_BITS, _pair(a, b))
    return tokens, pairs, count


def would_skip(index: Index, name: str) -> dict[str, bool] | None:
    """For each rule in :data:`RULES`, whether it would not send ``name``.
    ``None`` for a name with no words (nothing to judge)."""
    ws = words(name)
    if not ws:
        return None
    present = [index.has_word(w) for w in ws]
    found = sum(present)
    if len(ws) == 1:
        skip = not present[0]
        return {rule: skip for rule in RULES}
    pairs_found = any(
        index.has_pair(a, b) for a, b in itertools.combinations(ws[:MAX_PAIR_TOKENS], 2)
    )
    return {
        "no_token": found == 0,
        "no_pair": not pairs_found,
        "half_tokens": found < math.ceil(len(ws) / 2),
        "any_token": found < len(ws),
    }


# ---------------------------------------------------------------------------
# The file
# ---------------------------------------------------------------------------


def write(path: Path, tokens: bytes | bytearray, pairs: bytes | bytearray, meta: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    header = json.dumps({**meta, "format": FORMAT}, sort_keys=True).encode("utf-8")
    with open(tmp, "wb") as f:
        f.write(header + b"\n")
        f.write(tokens)
        f.write(pairs)
    os.replace(tmp, path)


def read(path: Path) -> Index | None:
    try:
        with open(path, "rb") as f:
            meta = json.loads(f.readline())
            if meta.get("format") != FORMAT:
                return None
            tokens = f.read(TOKEN_BITS // 8)
            pairs = f.read(PAIR_BITS // 8)
    except (OSError, ValueError):
        return None
    if len(tokens) != TOKEN_BITS // 8 or len(pairs) != PAIR_BITS // 8:
        return None
    return Index(tokens, pairs, meta)


def index_path() -> Path | None:
    """On the OpenSanctions cache disk; no disk, no prefilter."""
    from .config import get_settings

    directory = get_settings().opensanctions_cache_dir
    return Path(directory) / "prefilter" / "names.bloom" if directory else None


def mode() -> str:
    from .config import get_settings

    value = (get_settings().opensanctions_prefilter_mode or "off").strip().lower()
    return value if value in ("off", "shadow") else "off"


_lock = threading.Lock()
_loaded: Index | None = None
_loaded_mtime: float | None = None
_last: dict[str, Any] = {}


def get_index() -> Index | None:
    """The filter on the disk, reloaded when the file changes."""
    global _loaded, _loaded_mtime
    if mode() == "off":
        return None
    path = index_path()
    if path is None:
        return None
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return None
    with _lock:
        if _loaded is None or _loaded_mtime != mtime:
            _loaded = read(path)
            _loaded_mtime = mtime if _loaded is not None else None
        return _loaded


def reset_for_tests() -> None:
    global _loaded, _loaded_mtime
    with _lock:
        _loaded = None
        _loaded_mtime = None
        _last.clear()


# ---------------------------------------------------------------------------
# Building and refreshing
# ---------------------------------------------------------------------------


def latest_version(client: Any) -> str | None:
    """The export version the ``latest`` link points at (its redirect names
    ``artifacts/default/<version>/names.txt``)."""
    r = client.head(NAMES_URL, follow_redirects=False, timeout=60.0)
    location = r.headers.get("location") or ""
    parts = [p for p in location.split("/") if p]
    if "default" in parts:
        i = parts.index("default")
        if i + 1 < len(parts) and parts[i + 1] != "names.txt":
            return parts[i + 1]
    return None


def _client() -> Any:
    import httpx

    return httpx.Client(headers={"User-Agent": "OpenCheck name prefilter"})


def _build_from_url(out: Path, version: str | None) -> dict[str, Any]:
    started = time.time()
    with _client() as client:
        with client.stream("GET", NAMES_URL, follow_redirects=True, timeout=1800.0) as r:
            r.raise_for_status()
            tokens, pairs, count = build(r.iter_lines())
    if count < 1_000_000:
        raise RuntimeError(f"names.txt held only {count} names; refusing to build")
    meta = {
        "version": version,
        "names": count,
        "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "build_seconds": round(time.time() - started, 1),
    }
    write(out, tokens, pairs, meta)
    return meta


def sync() -> None:
    """Rebuild the filter when OpenSanctions has published a newer export.
    Never raises; what happened is kept for :func:`status`."""
    if mode() == "off":
        return
    path = index_path()
    if path is None:
        return
    _last["checked_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    try:
        with _client() as client:
            version = latest_version(client)
        current = read(path)
        if current is not None and version and current.meta.get("version") == version:
            _last["result"] = "current"
            return
        cmd = [sys.executable, "-m", "opencheck.opensanctions_prefilter", "build", str(path)]
        if version:
            cmd.append(version)
        done = subprocess.run(cmd, capture_output=True, text=True, timeout=3600)
        if done.returncode != 0:
            _last["result"] = "build_failed"
            log.warning("opensanctions prefilter: build failed: %s", done.stderr[-500:])
            return
        _last["result"] = "built"
        get_index()
    except Exception as exc:  # noqa: BLE001 — the prefilter never breaks the app
        _last["result"] = "failed"
        log.warning("opensanctions prefilter: sync failed: %s", type(exc).__name__)


async def refresh_loop(interval_s: float = REFRESH_INTERVAL_S) -> None:
    """Check for a newer export at boot and then every ``interval_s``."""
    import asyncio

    while True:
        try:
            await asyncio.to_thread(sync)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            log.warning("opensanctions prefilter: refresh failed: %s", exc)
        await asyncio.sleep(interval_s)


# ---------------------------------------------------------------------------
# The shadow check
# ---------------------------------------------------------------------------


def shadow(purpose: str, name: str, *, hits: int, signals: int) -> None:
    """Count what each rule would have done with a name the API has just
    answered. Never raises, never changes the answer."""
    try:
        index = get_index()
        if index is None:
            return
        verdicts = would_skip(index, name)
        if verdicts is None:
            return
        from . import opensanctionsstats

        opensanctionsstats.record_prefilter(purpose, verdicts, hit=hits > 0, signal=signals > 0)
    except Exception as exc:  # noqa: BLE001
        log.debug("opensanctions prefilter shadow failed: %s", exc)


def status() -> dict[str, Any]:
    """The index half of ``/signalstats`` → ``opensanctions`` → ``prefilter``."""
    out: dict[str, Any] = {"mode": mode(), "rules": list(RULES)}
    index = get_index()
    if index is not None:
        out.update(
            {
                "index_version": index.meta.get("version"),
                "index_names": index.meta.get("names"),
                "index_built_at": index.meta.get("built_at"),
                "build_seconds": index.meta.get("build_seconds"),
            }
        )
    out["available"] = index is not None
    out["last_checked_at"] = _last.get("checked_at")
    out["last_result"] = _last.get("result")
    return out


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "build":
        meta = _build_from_url(Path(argv[1]), argv[2] if len(argv) > 2 else None)
        print(json.dumps(meta))
        return 0
    print("usage: python -m opencheck.opensanctions_prefilter build OUT [VERSION]", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
