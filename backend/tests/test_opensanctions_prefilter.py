"""Option 3 of the OpenSanctions bulk-files ticket, in shadow: the local name
prefilter (``opensanctions_prefilter``) and its counts
(``opensanctionsstats.record_prefilter``).

What these pin: the candidate rules, the near-name one included; the index file; that the shadow
check changes no answer and counts a would-be skip that came back with a hit
or a signal; that no name reaches a counter; that "off" builds and counts
nothing; and that a refresh rebuilds only for a newer export. No network: the
build is fed lines, the refresh's client and subprocess are stubbed.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest

from opencheck import cross_check
from opencheck import opensanctions_prefilter as pf
from opencheck import opensanctionsstats as oss
from opencheck.config import get_settings
from opencheck.sources import REGISTRY, SearchKind, SourceHit

NAMES = [
    "Vladimir Vladimirovich Putin",
    "Bank Melli Iran",
    "Rosneft Oil Company",
    "Kim Jong Un",
    "Ivan Petrov",
]


def _index(lines: list[str] = NAMES) -> pf.Index:
    tokens, pairs, count = pf.build(lines)
    return pf.Index(tokens, pairs, {"version": "v1", "names": count})


@pytest.fixture
def shadow(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    cache = tmp_path / "os-cache"
    monkeypatch.setenv("OPENCHECK_OPENSANCTIONS_CACHE_DIR", str(cache))
    monkeypatch.setenv("OPENCHECK_OPENSANCTIONS_PREFILTER_MODE", "shadow")
    get_settings.cache_clear()
    pf.reset_for_tests()
    ix = _index()
    path = pf.index_path()
    assert path is not None
    pf.write(path, ix.tokens, ix.pairs, ix.meta)
    near = pf.near_index_path()
    assert near is not None
    pf.build_near(near, NAMES, "v1")
    yield path
    pf.reset_for_tests()
    get_settings.cache_clear()


def _stats() -> dict[str, Any]:
    """The counts, once every look-up queued so far has finished."""
    pf._pool.submit(lambda: None).result(timeout=10)
    return oss.prefilter_stats()


# ---------------------------------------------------------------------------
# The rules
# ---------------------------------------------------------------------------


def test_a_name_on_a_list_is_never_skipped_by_any_rule() -> None:
    ix = _index()
    for name in NAMES + ["PUTIN, Vladimir", "Путин Владимир"]:
        assert not any(pf.would_skip(ix, name).values()), name


def test_the_rules_go_from_loose_to_strict() -> None:
    ix = _index()
    # No word anywhere: every rule skips.
    assert all(pf.would_skip(ix, "Zyxqv Plorth").values())
    # Both words appear, never together: only the pair rule skips.
    v = pf.would_skip(ix, "Ivan Putin")
    assert v == {"no_token": False, "no_pair": True, "half_tokens": False, "any_token": False}
    # One word of three appears: half and any skip, the loosest does not.
    v = pf.would_skip(ix, "Ivan Zyxqv Plorth")
    assert v["no_token"] is False and v["half_tokens"] is True and v["any_token"] is True
    # A one-word name is judged on its word by every rule.
    assert pf.would_skip(ix, "Rosneft") == {r: False for r in pf.WORD_RULES}
    assert pf.would_skip(ix, "Plorth") == {r: True for r in pf.WORD_RULES}
    assert pf.would_skip(ix, "  --  ") is None


def test_the_file_round_trips_and_a_wrong_one_reads_as_absent(tmp_path: Path) -> None:
    ix = _index()
    path = tmp_path / "names.bloom"
    pf.write(path, ix.tokens, ix.pairs, {"version": "v9", "names": 5})
    back = pf.read(path)
    assert back is not None and back.meta["version"] == "v9"
    assert pf.would_skip(back, "Ivan Putin") == pf.would_skip(ix, "Ivan Putin")
    path.write_bytes(path.read_bytes()[:1000])
    assert pf.read(path) is None
    path.write_text('{"format": 99}\n')
    assert pf.read(path) is None
    assert pf.read(tmp_path / "missing") is None


# ---------------------------------------------------------------------------
# The near-name rule
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name",
    ["Vladimir Vladimirovich Putin", "Petrov Ivan", "Ivan Petrow", "Kim Jong-Un", "Rosneft Oil Co. Company"],
)
def test_a_name_the_screens_would_accept_is_near(shadow: Path, name: str) -> None:
    near = pf.near_index_path()
    assert near is not None and pf.has_near_name(near, name)


@pytest.mark.parametrize("name", ["Ivan Putin", "Bank of Ireland", "Zyxqv Plorth", "Kim"])
def test_a_shared_word_alone_is_not_near(shadow: Path, name: str) -> None:
    near = pf.near_index_path()
    assert near is not None and not pf.has_near_name(near, name)


def test_a_spelling_variant_the_word_rules_miss_is_near(tmp_path: Path) -> None:
    """The production misses of 24 Dec 2026: one letter apart, so no word is
    shared exactly."""
    names = ["Peter Jančík", "Firas Dautov"]
    near = tmp_path / "names.sqlite"
    pf.build_near(near, names, "v1")
    ix = _index(names)
    for name in ("Peter Jancik", "Firas Daoutov"):
        assert pf.has_near_name(near, name), name
    assert pf.would_skip(ix, "Firas Daoutov")["any_token"] is True  # type: ignore[index]


def test_the_near_index_holds_only_names_that_can_raise_a_signal() -> None:
    def record(schema: str, topics: list[str], **props: list[str]) -> bytes:
        body = {"caption": props["name"][0], "schema": schema, "properties": {**props, "topics": topics}}
        return json.dumps(body, ensure_ascii=False).encode()

    lines = [
        record("Person", ["role.pep"], name=["Ann Pep"], alias=["Annie Pep"]),
        record("Company", ["debarment"], name=["Barred Ltd"]),
        record("Company", ["export.control"], name=["Export Ltd"]),
        record("Company", ["corp.public"], name=["Listed Nowhere plc"]),
        record("Vessel", ["sanction"], name=["Some Ship"]),
        b'{"caption": "No Topics", "schema": "Company", "properties": {"name": ["No Topics"]}}',
    ]
    chunks = b"\n".join(lines)
    split = [chunks[i : i + 7] for i in range(0, len(chunks), 7)]
    assert set(pf.signal_names(pf._lines(split))) == {"Ann Pep", "Annie Pep", "Barred Ltd", "Export Ltd"}


def test_a_short_entities_file_leaves_the_near_index_alone(shadow: Path) -> None:
    near = pf.near_index_path()
    assert near is not None
    with pytest.raises(RuntimeError, match="refusing"):
        pf.build_near(near, NAMES[:1], "v2", min_rows=1_000)
    assert pf.near_version(near) == "v1"


def test_the_near_rule_is_counted_beside_the_others_and_left_out_without_its_index(shadow: Path) -> None:
    pf.shadow("related_person", "Ivan Putin", hits=1, signals=0)
    near = pf.near_index_path()
    assert near is not None
    assert _stats()["by_rule"]["near_name"]["would_skip"] == 1
    near.unlink()
    pf.shadow("related_person", "Zyxqv Plorth", hits=0, signals=0)
    out = _stats()["by_rule"]
    assert out["near_name"]["screened"] == 1 and out["no_token"]["screened"] == 2


def test_a_name_counts_once_a_day_for_each_purpose(shadow: Path) -> None:
    for _ in range(3):
        pf.shadow("related_person", "Zyxqv Plorth", hits=1, signals=1)
    pf.shadow("related_politician", "Plorth, Zyxqv", hits=0, signals=0)
    out = _stats()["by_purpose"]
    assert out["related_person"]["no_token"]["screened"] == 1
    assert out["related_politician"]["no_token"]["screened"] == 1


def test_a_miss_whose_record_bears_another_name_is_told_apart(shadow: Path) -> None:
    pf.shadow("related_person", "Zyxqv Plorth", hits=1, signals=1, same_name=0)
    pf.shadow("related_person", "Wyxqv Plorth", hits=1, signals=1, same_name=1)
    out = _stats()["by_purpose"]["related_person"]["no_token"]
    assert out["missed_signal"] == 2 and out["missed_same_name"] == 1


# ---------------------------------------------------------------------------
# The shadow counts
# ---------------------------------------------------------------------------


def test_a_would_be_skip_with_a_signal_is_counted_as_a_miss(shadow: Path) -> None:
    pf.shadow("related_person", "Zyxqv Plorth", hits=2, signals=1)
    pf.shadow("related_person", "Ivan Petrov", hits=1, signals=1)
    pf.shadow("related_entity", "Ivan Putin", hits=0, signals=0)
    out = _stats()
    person = out["by_purpose"]["related_person"]
    assert person["no_token"] == {
        "screened": 2,
        "would_skip": 1,
        "missed_hit": 1,
        "missed_signal": 1,
        "missed_same_name": 1,
    }
    entity = out["by_purpose"]["related_entity"]
    assert entity["no_pair"]["would_skip"] == 1 and entity["no_pair"]["missed_hit"] == 0
    assert entity["no_token"]["would_skip"] == 0
    assert out["by_rule"]["no_token"]["screened"] == 3


def test_no_name_reaches_a_counter_or_the_file(shadow: Path, tmp_path: Path) -> None:
    db = tmp_path / "stats.sqlite"
    oss.configure(db)
    pf.shadow("related_person", "Zyxqv Plorth", hits=0, signals=0)
    served = json.dumps({**_stats(), **pf.status()})
    assert "zyxqv" not in served.lower()
    dump = "\n".join(sqlite3.connect(db).iterdump()).lower()
    assert "zyxqv" not in dump and "plorth" not in dump


def test_the_counts_survive_a_restart_and_a_version_one_file_is_migrated(
    shadow: Path, tmp_path: Path
) -> None:
    db = tmp_path / "stats.sqlite"
    # A counter file from options 0–2 (migration 1 only).
    conn = sqlite3.connect(db)
    conn.executescript(
        "CREATE TABLE counts (day TEXT NOT NULL, route TEXT NOT NULL, purpose TEXT NOT NULL,"
        " endpoint TEXT NOT NULL, outcome TEXT NOT NULL, n INTEGER NOT NULL,"
        " PRIMARY KEY (day, route, purpose, endpoint, outcome));"
        "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);"
        "PRAGMA user_version = 1;"
    )
    conn.close()
    assert oss.configure(db)
    pf.shadow("related_politician", "Zyxqv Plorth", hits=0, signals=0)
    _stats()
    oss.reset()
    assert oss.configure(db)
    assert _stats()["by_purpose"]["related_politician"]["any_token"]["would_skip"] == 1


def test_only_the_name_screens_are_counted(shadow: Path) -> None:
    pf.shadow("search", "Zyxqv Plorth", hits=0, signals=0)
    pf.shadow("person_check", "Zyxqv Plorth", hits=0, signals=0)
    assert _stats()["by_rule"] == {}


def test_off_builds_nothing_and_counts_nothing(shadow: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENCHECK_OPENSANCTIONS_PREFILTER_MODE", "off")
    get_settings.cache_clear()
    pf.shadow("related_person", "Zyxqv Plorth", hits=0, signals=0)
    assert _stats()["by_rule"] == {}
    assert pf.status()["available"] is False
    called: list[Any] = []
    monkeypatch.setattr(pf.subprocess, "run", lambda *a, **k: called.append(a))
    pf.sync()
    assert called == []


# ---------------------------------------------------------------------------
# Wired into the screens
# ---------------------------------------------------------------------------


class _OS:
    def __init__(self, hits: list[SourceHit]) -> None:
        self.hits = hits

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        return self.hits


class _EP(_OS):
    pass


class _Broken:
    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        raise RuntimeError("down")


def _hit(source: str = "opensanctions") -> SourceHit:
    return SourceHit(
        source_id=source, hit_id="Q1", kind=SearchKind.PERSON, name="Zyxqv Plorth", summary="", raw={}
    )


async def test_every_name_screen_is_shadowed_and_its_answer_stands(
    shadow: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(REGISTRY, "opensanctions", _OS([_hit()]))
    monkeypatch.setitem(REGISTRY, "everypolitician", _EP([]))
    sentinel = object()
    monkeypatch.setattr(cross_check, "_signals_from_os", lambda hit, target, min_score: [sentinel])
    target = {"name": "Zyxqv Plorth", "kind": "person"}
    signals, failed, _ = await cross_check._check_target(target, min_score=0.88)
    assert signals == [sentinel] and failed == {}
    out = _stats()["by_purpose"]
    assert out["related_person"]["no_token"] == {
        "screened": 1,
        "would_skip": 1,
        "missed_hit": 1,
        "missed_signal": 1,
        "missed_same_name": 1,
    }
    assert out["related_politician"]["no_token"] == {
        "screened": 1,
        "would_skip": 1,
        "missed_hit": 0,
        "missed_signal": 0,
        "missed_same_name": 0,
    }


async def test_a_screen_that_did_not_answer_is_not_counted(
    shadow: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(REGISTRY, "opensanctions", _Broken())
    monkeypatch.setitem(REGISTRY, "everypolitician", _Broken())
    _, failed, _ = await cross_check._check_target(
        {"name": "Ivan Petrov", "kind": "person"}, min_score=0.88
    )
    assert set(failed) == {"opensanctions", "everypolitician"}
    assert _stats()["by_rule"] == {}


async def test_an_entity_and_the_subject_are_counted_under_their_own_purposes(
    shadow: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(REGISTRY, "opensanctions", _OS([]))
    await cross_check._check_target({"name": "Rosneft Oil Company", "kind": "entity"}, min_score=0.88)
    await cross_check._check_target(
        {"name": "Bank Melli Iran", "kind": "entity", "subject": True}, min_score=0.88
    )
    out = _stats()["by_purpose"]
    assert out["related_entity"]["no_pair"] == {
        "screened": 1, "would_skip": 0, "missed_hit": 0, "missed_signal": 0, "missed_same_name": 0,
    }
    assert out["subject_name"]["no_pair"]["screened"] == 1


# ---------------------------------------------------------------------------
# Refreshing the index
# ---------------------------------------------------------------------------


class _Head:
    def __init__(self, location: str) -> None:
        self.headers = {"location": location}


class _HeadClient:
    def __init__(self, location: str) -> None:
        self.location = location

    def __enter__(self) -> _HeadClient:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def head(self, url: str, **_: Any) -> _Head:
        return _Head(self.location)


def test_the_latest_version_is_read_off_the_redirect() -> None:
    loc = "https://data.opensanctions.org/artifacts/default/20261129125440-sox/names.txt"
    assert pf.latest_version(_HeadClient(loc)) == "20261129125440-sox"
    assert pf.latest_version(_HeadClient("")) is None


def test_a_refresh_rebuilds_only_for_a_newer_export(shadow: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    runs: list[list[str]] = []

    def run(cmd: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        runs.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(pf.subprocess, "run", run)
    same = "https://data.opensanctions.org/artifacts/default/v1/names.txt"
    monkeypatch.setattr(pf, "_client", lambda: _HeadClient(same))
    pf.sync()
    assert runs == [] and pf.status()["last_result"] == "current"
    newer = "https://data.opensanctions.org/artifacts/default/v2/names.txt"
    monkeypatch.setattr(pf, "_client", lambda: _HeadClient(newer))
    pf.sync()
    # The near-name index is a day's work, not an export's: v1 is recent enough.
    assert [cmd[-3:] for cmd in runs] == [["build", str(shadow), "v2"]]
    assert pf.status()["last_result"] == "built"
    assert pf.status()["near_last_result"] == "current"
    near = pf.near_index_path()
    assert near is not None
    old = time.time() - pf.NEAR_MAX_AGE_S - 60
    os.utime(near, (old, old))
    runs.clear()
    pf.sync()
    assert ["build-near", str(near), "v2"] in [cmd[-3:] for cmd in runs]
    # None at all, as on the first boot after the rule was added.
    near.unlink()
    runs.clear()
    monkeypatch.setattr(pf, "_client", lambda: _HeadClient(same))
    pf.sync()
    assert [cmd[-3:] for cmd in runs] == [["build-near", str(near), "v1"]]


def test_a_short_names_file_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class _Resp:
        def raise_for_status(self) -> None: ...

        def iter_lines(self) -> list[str]:
            return NAMES

        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *exc: Any) -> None: ...

    class _Client(_HeadClient):
        def stream(self, *a: Any, **k: Any) -> _Resp:
            return _Resp()

    monkeypatch.setattr(pf, "_client", lambda: _Client(""))
    with pytest.raises(RuntimeError, match="refusing"):
        pf._build_from_url(tmp_path / "x.bloom", "v1")
    assert not (tmp_path / "x.bloom").exists()


def test_signalstats_serves_the_prefilter(shadow: Path) -> None:
    from opencheck.signalstats import _opensanctions_stats

    pf.shadow("related_entity", "Zyxqv Plorth", hits=0, signals=0)
    _stats()  # wait for the queued look-up
    out = _opensanctions_stats()["prefilter"]
    assert out["mode"] == "shadow" and out["available"] is True
    assert out["index_version"] == "v1" and out["rules"] == list(pf.RULES)
    assert out["by_rule"]["no_token"]["would_skip"] == 1
