"""Switching sources off, and the instance's name as BODS publisher
(Step 2 of the "OpenCheck Out" ticket, part 2)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from opencheck import instance
from opencheck.bods.annotations import commenting
from opencheck.bods.statements import make_entity_statement
from opencheck.config import get_settings
from opencheck.sources import (
    ALL_SOURCES,
    REGISTRY,
    REQUIRED_SOURCES,
    SWITCHED_OFF,
    SourceSelectionError,
    select_sources,
)

BACKEND = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _fresh_settings() -> Iterator[None]:
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
def named(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("OPENCHECK_INSTANCE_NAME", "Acme Data")
    monkeypatch.setenv("OPENCHECK_FRONTEND_ORIGIN", "https://check.acme.example")
    get_settings.cache_clear()
    yield


# --- select_sources -----------------------------------------------------------

AVAILABLE = ("gleif", "kvk", "wikidata", "opensanctions")


def test_nothing_set_runs_every_source() -> None:
    assert select_sources(AVAILABLE) == frozenset(AVAILABLE)


def test_off_takes_sources_away() -> None:
    assert select_sources(AVAILABLE, off=" kvk , wikidata") == {"gleif", "opensanctions"}


def test_only_keeps_the_named_sources_and_always_gleif() -> None:
    assert select_sources(AVAILABLE, only="kvk") == {"gleif", "kvk"}


def test_only_and_off_together() -> None:
    assert select_sources(AVAILABLE, only="kvk,wikidata", off="wikidata") == {"gleif", "kvk"}


def test_an_unknown_id_stops_start_up() -> None:
    with pytest.raises(SourceSelectionError, match="'kvkk'"):
        select_sources(AVAILABLE, off="kvkk")
    with pytest.raises(SourceSelectionError, match="'nope'"):
        select_sources(AVAILABLE, only="nope")


def test_gleif_cannot_be_switched_off() -> None:
    assert REQUIRED_SOURCES == {"gleif"}
    with pytest.raises(SourceSelectionError, match="GLEIF anchors"):
        select_sources(AVAILABLE, off="gleif")


def test_the_default_instance_runs_everything() -> None:
    assert REGISTRY.keys() == ALL_SOURCES.keys()
    assert SWITCHED_OFF == frozenset()
    assert instance.describe()["sources_switched_off"] == []


def test_an_instance_with_sources_off(tmp_path: Path) -> None:
    """The registry is read at import, so the instance runs in its own process."""
    script = """
import json
from fastapi.testclient import TestClient
from opencheck.app import app
from opencheck import register_hops
from opencheck.routers import lookup
from opencheck.sources import REGISTRY, ALL_SOURCES

client = TestClient(app)
ids = [s["id"] for s in client.get("/sources").json()["sources"]]
inst = client.get("/instance").json()
print(json.dumps({
    "listed": ids,
    "inst": inst,
    "hops": sorted({h.source_id for h in register_hops.hop_schemes().values()}),
    "dispatch": sorted({s.source_id for s in lookup._REGISTRY_SOURCES}),
    "all": len(ALL_SOURCES),
}))
"""
    env = {
        **os.environ,
        "OPENCHECK_SOURCES_OFF": "kvk,wikidata,nz_companies",
        "OPENCHECK_WARM_CACHES_ON_START": "0",
        "OPENCHECK_ALLOW_LIVE": "false",
    }
    out = subprocess.run(
        [sys.executable, "-c", script], cwd=BACKEND, env=env,
        capture_output=True, text=True, timeout=180, check=True,
    )
    got = json.loads(out.stdout.strip().splitlines()[-1])
    off = {"kvk", "wikidata", "nz_companies"}
    assert not off & set(got["listed"])
    assert "gleif" in got["listed"]
    assert [s["id"] for s in got["inst"]["sources_switched_off"]] == sorted(off)
    assert all(s["name"] for s in got["inst"]["sources_switched_off"])
    assert got["inst"]["source_count"] == got["all"] - 3
    assert not off & set(got["hops"])
    assert not off & set(got["dispatch"])


def test_a_bad_setting_stops_the_app() -> None:
    env = {**os.environ, "OPENCHECK_SOURCES_OFF": "gleif"}
    out = subprocess.run(
        [sys.executable, "-c", "import opencheck.sources"], cwd=BACKEND, env=env,
        capture_output=True, text=True, timeout=120,
    )
    assert out.returncode != 0
    assert "GLEIF anchors every lookup" in out.stderr


# --- The publisher ------------------------------------------------------------


def _entity() -> dict:
    return make_entity_statement(source_id="gleif", local_id="X", name="Acme Ltd")


def test_the_reference_instance_publishes_as_opencheck() -> None:
    stmt = _entity()
    assert stmt["publicationDetails"]["publisher"] == {"name": "OpenCheck"}
    assert instance.party() == {"name": "OpenCheck", "uri": "https://opencheck.world"}
    assert commenting("/recordDetails", "A note.")["createdBy"] == instance.party()
    assert instance.published_here(stmt)


def test_a_named_instance_publishes_under_its_own_name(named: None) -> None:
    stmt = _entity()
    assert stmt["publicationDetails"]["publisher"] == {"name": "Acme Data"}
    party = {"name": "Acme Data", "uri": "https://check.acme.example"}
    assert instance.party() == party
    assert commenting("/recordDetails", "A note.")["createdBy"] == party
    assert instance.published_here(stmt)


def test_a_named_instance_never_points_at_opencheck_world(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENCHECK_INSTANCE_NAME", "Acme Data")
    monkeypatch.setenv("OPENCHECK_FRONTEND_ORIGIN", "https://opencheck.world")
    get_settings.cache_clear()
    assert instance.party() == {"name": "Acme Data"}


def test_published_here_tells_this_software_from_other_publishers(named: None) -> None:
    def by(name: str) -> dict:
        return {"publicationDetails": {"publisher": {"name": name}}}

    assert instance.published_here(by("Acme Data"))
    # Written before the copy set its name, or by the reference instance.
    assert instance.published_here(by("OpenCheck"))
    assert not instance.published_here(by("Open Ownership"))
    assert not instance.published_here(by("OECD"))
    assert not instance.published_here({})
