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
* **``near_name`` is the screen's own test, run locally** (24 Dec 2026). The
  first four rules compare whole words exactly while the screens accept a name
  0.88 similar, so they "missed" near spellings (Jancik / Jančík), most of
  them different people. ``near_name`` skips a name only when no OpenSanctions
  name that shares a word with it (after the spelling folds, ``Daoutov`` =
  ``Dautov``) reaches that similarity. It reads a SQLite file beside the
  filters, ``names.sqlite``: the published names, folded, of the records that
  can raise a signal, and nothing else about them. It is built once a day from
  ``entities.ftm.json``, so a name listed since is a miss of its age. A
  look-up is a few to tens of milliseconds, so it runs in a worker thread,
  never on the event loop.
* **A name counts once a day per purpose**, so one director of a company that
  is looked up often is one miss, not twenty. The day's set is salted hashes in
  memory only. ``missed_same_name`` leaves out misses whose every signal says
  the names differ (``evidence.name_differs``): those are different people.
* **A name added after the build is a miss of the index, not of a rule.** The
  status says the index's version and age, so a would-be miss can be read
  against it.
* **Privacy**: the counters take a purpose, a rule and an outcome — never the
  name. The index holds hashed bits only.
"""

from __future__ import annotations

import concurrent.futures
import functools
import itertools
import json
import logging
import math
import os
import secrets
import sqlite3
import subprocess
import sys
import threading
import time
import zlib
from collections.abc import Iterable, Iterator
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
#: Read for the near-name index: names.txt does not say which names are listed.
ENTITIES_URL = "https://data.opensanctions.org/datasets/latest/default/entities.ftm.json"
NEAR_MAX_AGE_S = 20 * 3600.0
FORMAT = 1

#: The rule that needs ``names.sqlite``; absent from a verdict without it.
NEAR_NAME = "near_name"
#: The rules the word filters answer.
WORD_RULES = ("no_token", "no_pair", "half_tokens", "any_token")

#: The candidate skip rules, loosest first. Each says when a name would not
#: be sent. A name of one word is judged on that word by every rule.
RULES = (
    "no_token",  # none of the name's words is in any OpenSanctions name
    "no_pair",  # no two of its words appear together in one name
    "half_tokens",  # fewer than half of its words are in any name
    "any_token",  # any one of its words is in no name
    NEAR_NAME,  # no name sharing a word with it is similar enough to match
)

#: What a shadow check counts, per purpose and rule.
OUTCOMES = (
    "screened",  # the API answered this name (a failure is not counted)
    "would_skip",  # the rule would not have sent it
    "missed_hit",  # …and the API returned at least one candidate
    "missed_signal",  # …and that candidate passed OpenCheck's gates
    "missed_same_name",  # …and at least one signal's record bears the same name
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
    """For each rule in :data:`WORD_RULES`, whether it would not send ``name``.
    ``None`` for a name with no words (nothing to judge)."""
    ws = words(name)
    if not ws:
        return None
    present = [index.has_word(w) for w in ws]
    found = sum(present)
    if len(ws) == 1:
        skip = not present[0]
        return {rule: skip for rule in WORD_RULES}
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
# The near-name index
# ---------------------------------------------------------------------------

_NEAR_BATCH = 20_000
#: Schemas no person or company screen can match.
NOT_PARTIES = frozenset(
    {"Address", "Airplane", "Asset", "Position", "Security", "Territory", "Vehicle", "Vessel"}
)


@functools.lru_cache(maxsize=200_000)
def _word_key(word: str) -> str:
    from .names import _spelling_key

    return _spelling_key(word)


def near_keys(comparable: str) -> set[str]:
    """The spelling keys a comparable name is filed and looked up under.
    Initials are left out unless they are all there is."""
    tokens = comparable.split()
    return {_word_key(t) for t in ([t for t in tokens if len(t) > 1] or tokens)}


def near_index_path() -> Path | None:
    path = index_path()
    return path.with_name("names.sqlite") if path else None


def _raises_signal(topics: Iterable[str]) -> bool:
    """Whether a record with these topics can become a related-party signal
    (``cross_check._signals_from_os``)."""
    from .risk import _DEBARMENT_TOPICS, _PEP_TOPICS

    return any(
        t in _PEP_TOPICS or t in _DEBARMENT_TOPICS or t.startswith(("sanction", "export"))
        for t in topics
    )


def signal_names(lines: Iterable[bytes]) -> Iterator[str]:
    """Every name the screens would score a party against, from the lines of
    ``entities.ftm.json``: the records that can raise a signal, ships, aircraft
    and other things apart. ``names.txt`` will not do: it also names companies
    on no list, BP's own subsidiaries among them, and sent 70 of BP's 243
    names on where the listed records alone send a handful."""
    from .names import FTM_NAME_PROPS

    for line in lines:
        if b'"topics"' not in line:
            continue
        record = json.loads(line)
        props = record.get("properties") or {}
        if record.get("schema") in NOT_PARTIES or not _raises_signal(props.get("topics") or ()):
            continue
        if record.get("caption"):
            yield str(record["caption"])
        for prop in FTM_NAME_PROPS:
            yield from (str(v) for v in props.get(prop) or ())


def _near_rows(names: Iterable[str]) -> Iterator[tuple[str, int, str]]:
    from .names import normalise_name

    for raw in names:
        name = normalise_name(raw)
        for key in near_keys(name):
            yield key, len(name), name


def build_near(path: Path, names: Iterable[str], version: str | None, *, min_rows: int = 0) -> int:
    """Write ``names.sqlite``: every name under each of its words, clustered by
    word and length so one look-up is one range read. Returns the row count."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".building")
    tmp.unlink(missing_ok=True)
    conn = sqlite3.connect(tmp)
    try:
        conn.executescript(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE;"
            "CREATE TEMP TABLE raw (key TEXT, len INTEGER, name TEXT);"
            "CREATE TABLE near (key TEXT, len INTEGER, name TEXT,"
            " PRIMARY KEY (key, len, name)) WITHOUT ROWID;"
            "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);"
        )
        rows = _near_rows(names)
        while batch := list(itertools.islice(rows, _NEAR_BATCH)):
            conn.executemany("INSERT INTO raw VALUES (?,?,?)", batch)
        count = conn.execute("INSERT INTO near SELECT DISTINCT key, len, name FROM raw ORDER BY 1, 2, 3").rowcount
        conn.execute("INSERT INTO meta VALUES ('version', ?)", (version or "",))
        conn.commit()
    finally:
        conn.close()
    if count < min_rows:
        tmp.unlink(missing_ok=True)
        raise RuntimeError(f"the near-name index held only {count} rows; refusing to use it")
    os.replace(tmp, path)
    return count


def near_version(path: Path | None) -> str | None:
    """The export ``names.sqlite`` was built from; ``None`` when there is none."""
    if path is None or not path.is_file():
        return None
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT value FROM meta WHERE key = 'version'").fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return None
    return str(row[0]) if row else None


def has_near_name(path: Path, name: str) -> bool:
    """Whether an OpenSanctions name that shares a word with ``name`` is
    similar enough for the screens to accept.

    rapidfuzz's ratio is never below ``names.name_similarity``'s (a common
    subsequence is at least as long as difflib's matching blocks, and an edit
    costs it no more), on the written order and on the sorted words alike. So
    among the names read, nothing the screens would accept is lost."""
    from rapidfuzz import fuzz, process

    from .names import NAME_MATCH_THRESHOLD, normalise_name

    comparable = normalise_name(name)
    in_order = " ".join(sorted(comparable.split()))
    cutoff = NAME_MATCH_THRESHOLD * 100 - 0.1
    # The longest and shortest name that can reach the threshold.
    reach = NAME_MATCH_THRESHOLD / (2 - NAME_MATCH_THRESHOLD)
    low, high = math.floor(len(comparable) * reach), math.ceil(len(comparable) / reach)
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        for key in near_keys(comparable):
            rows = conn.execute(
                "SELECT name FROM near WHERE key = ? AND len BETWEEN ? AND ?", (key, low, high)
            )
            while batch := [r[0] for r in rows.fetchmany(_NEAR_BATCH)]:
                if process.extractOne(comparable, batch, scorer=fuzz.ratio, score_cutoff=cutoff):
                    return True
                ordered = [" ".join(sorted(n.split())) for n in batch]
                if process.extractOne(in_order, ordered, scorer=fuzz.ratio, score_cutoff=cutoff):
                    return True
    finally:
        conn.close()
    return False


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
        _seen.clear()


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


def _build_near_from_url(out: Path, version: str | None) -> dict[str, Any]:
    started = time.time()
    with _client() as client:
        with client.stream("GET", ENTITIES_URL, follow_redirects=True, timeout=3600.0) as r:
            r.raise_for_status()
            count = build_near(out, signal_names(_lines(r.iter_bytes())), version, min_rows=1_000_000)
    return {"version": version, "rows": count, "build_seconds": round(time.time() - started, 1)}


def _lines(chunks: Iterable[bytes]) -> Iterator[bytes]:
    """Whole lines of a byte stream. (httpx's ``iter_lines`` also splits on
    characters JSON may hold unescaped, such as U+2028.)"""
    rest = b""
    for chunk in chunks:
        *whole, rest = (rest + chunk).split(b"\n")
        yield from whole
    if rest:
        yield rest


def _near_is_due(path: Path, version: str | None) -> bool:
    """The entities file is 2.6 GB, so its index is rebuilt once a day, not on
    every export."""
    if near_version(path) is None:
        return True
    if near_version(path) == (version or ""):
        return False
    return time.time() - path.stat().st_mtime > NEAR_MAX_AGE_S


def _run_build(kind: str, path: Path, version: str | None) -> bool:
    cmd = [sys.executable, "-m", "opencheck.opensanctions_prefilter", kind, str(path)]
    if version:
        cmd.append(version)
    done = subprocess.run(cmd, capture_output=True, text=True, timeout=3600)
    if done.returncode != 0:
        log.warning("opensanctions prefilter: %s failed: %s", kind, done.stderr[-500:])
    return done.returncode == 0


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
        else:
            _last["result"] = "built" if _run_build("build", path, version) else "build_failed"
            get_index()
        near = near_index_path()
        if near is not None:
            if _near_is_due(near, version):
                built = _run_build("build-near", near, version)
                _last["near_result"] = "built" if built else "build_failed"
            else:
                _last["near_result"] = "current"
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


#: One worker: the look-ups queue behind each other, never beside a request.
_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="os-prefilter")
#: Look-ups waiting past this many are dropped, uncounted.
MAX_WAITING = 500
_waiting = 0
_seen: dict[str, set[int]] = {}
_salt = secrets.token_hex(16)


def _first_today(purpose: str, name: str) -> bool:
    """Whether this process has not yet counted ``name`` for ``purpose``
    today. Keeps salted hashes for the current day only."""
    day = time.strftime("%Y-%m-%d", time.gmtime())
    item = hash((_salt, purpose, *words(name)))
    with _lock:
        if day not in _seen:
            _seen.clear()
        today = _seen.setdefault(day, set())
        if item in today:
            return False
        today.add(item)
        return True


def shadow(
    purpose: str, name: str, *, hits: int, signals: int, same_name: int | None = None
) -> concurrent.futures.Future[None] | None:
    """Count what each rule would have done with a name the API has just
    answered. ``same_name`` is how many of the signals do not say the names
    differ (all of them when not given). Never raises, never changes the
    answer; the returned future is for tests."""
    global _waiting
    try:
        index = get_index()
        if index is None:
            return None
        if _waiting >= MAX_WAITING or not words(name) or not _first_today(purpose, name):
            return None
        same = signals if same_name is None else same_name
        with _lock:
            _waiting += 1
        return _pool.submit(_count, index, near_index_path(), purpose, name, hits, signals, same)
    except Exception as exc:  # noqa: BLE001
        log.debug("opensanctions prefilter shadow failed: %s", type(exc).__name__)
        return None


def _count(
    index: Index, near: Path | None, purpose: str, name: str, hits: int, signals: int, same_name: int
) -> None:
    global _waiting
    try:
        verdicts = would_skip(index, name)
        if verdicts is None:
            return
        if near is not None and near.is_file():
            try:
                verdicts[NEAR_NAME] = not has_near_name(near, name)
            except (sqlite3.Error, ImportError) as exc:
                log.debug("opensanctions near-name look-up failed: %s", type(exc).__name__)
        from . import opensanctionsstats

        opensanctionsstats.record_prefilter(
            purpose, verdicts, hit=hits > 0, signal=signals > 0, same_name=same_name > 0
        )
    except Exception as exc:  # noqa: BLE001
        log.debug("opensanctions prefilter shadow failed: %s", type(exc).__name__)
    finally:
        with _lock:
            _waiting -= 1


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
    out["near_index_version"] = near_version(near_index_path()) if index is not None else None
    out["near_last_result"] = _last.get("near_result")
    out["last_checked_at"] = _last.get("checked_at")
    out["last_result"] = _last.get("result")
    return out


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] in ("build", "build-near"):
        os.nice(10)  # minutes of CPU beside the server: requests go first
        build_index = _build_from_url if argv[0] == "build" else _build_near_from_url
        meta = build_index(Path(argv[1]), argv[2] if len(argv) > 2 else None)
        print(json.dumps(meta))
        return 0
    print("usage: python -m opencheck.opensanctions_prefilter build|build-near OUT [VERSION]", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
