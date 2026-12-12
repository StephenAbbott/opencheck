"""Sources shipped as their own package (Step 4 of the "OpenCheck Out" ticket).

``opencheck/plugins.py`` (the loader), the ``lookup_by_registration`` dispatch,
``opencheck/testing`` (the contract and the pytest plugin), and the example
package in ``docs/examples/opencheck-acme-plugin`` that a provider copies.
The loader is tested in-process with entry points built here; everything that
needs a plugin *installed* runs in a subprocess, because the registry is read
at import and this suite never discovers plugins (conftest).
"""

from __future__ import annotations

import dataclasses
import json
import os
import subprocess
import sys
import textwrap
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any

import pytest

from opencheck import plugins
from opencheck.plugins import PluginError, SourcePlugin
from opencheck.routers.hit_builders import _LookupCtx, registration_key
from opencheck.sources.base import RegistrationKey, parse_registration_local_id
from opencheck.testing import contract

REPO = Path(__file__).resolve().parents[2]
BACKEND = REPO / "backend"
EXAMPLE = REPO / "docs" / "examples" / "opencheck-acme-plugin"


@pytest.fixture
def acme(monkeypatch: pytest.MonkeyPatch) -> SourcePlugin:
    monkeypatch.syspath_prepend(str(EXAMPLE))
    from opencheck_acme import plugin

    return plugin


def _entry_point(name: str, value: str = "opencheck_acme:plugin") -> EntryPoint:
    return EntryPoint(name=name, value=value, group=plugins.ENTRY_POINT_GROUP)


# --- the suite itself ---------------------------------------------------------


def test_this_suite_never_discovers_an_installed_plugin() -> None:
    from opencheck.sources import PLUGIN_SOURCES

    assert os.environ["OPENCHECK_LOAD_PLUGINS"] == "0"
    assert PLUGIN_SOURCES == frozenset()
    assert plugins.discover() == []


@pytest.mark.parametrize(
    ("value", "enabled"),
    [("", True), ("1", True), ("true", True), ("0", False), ("false", False), ("no", False), ("OFF", False)],
)
def test_the_switch(value: str, enabled: bool) -> None:
    assert plugins.plugins_enabled({plugins.ENV_SWITCH: value}) is enabled


# --- the loader -----------------------------------------------------------------


def test_the_example_entry_point_loads(acme: SourcePlugin) -> None:
    loaded = plugins.load_entry_point(_entry_point("acme_registry"), builtin_ids={"gleif"})
    assert loaded.adapter is acme.adapter
    assert loaded.source_id == "acme_registry"
    assert loaded.name == "Acme Registry Data"


def test_an_entry_point_may_name_a_function_returning_the_plugin(
    acme: SourcePlugin, monkeypatch: pytest.MonkeyPatch
) -> None:
    import opencheck_acme

    monkeypatch.setattr(opencheck_acme, "make_plugin", lambda: acme, raising=False)
    loaded = plugins.load_entry_point(_entry_point("acme_registry", "opencheck_acme:make_plugin"))
    assert loaded.adapter is acme.adapter


@pytest.mark.parametrize(
    ("name", "builtin", "words"),
    [
        ("other_name", set(), "names an adapter with id 'acme_registry'"),
        ("acme_registry", {"acme_registry"}, "OpenCheck already has a source with this id"),
    ],
)
def test_an_entry_point_that_cannot_run_stops_the_app(
    acme: SourcePlugin, name: str, builtin: set[str], words: str
) -> None:
    with pytest.raises(PluginError, match=words):
        plugins.load_entry_point(_entry_point(name), builtin_ids=builtin)


def test_a_plugin_that_will_not_import_is_named_and_stops_the_app() -> None:
    with pytest.raises(PluginError, match="'ghost' could not be loaded"):
        plugins.load_entry_point(_entry_point("ghost", "no_such_package_here:plugin"))


def test_check_plugin_names_every_problem(acme: SourcePlugin) -> None:
    assert plugins.check_plugin(acme, name="acme_registry") == []
    no_builder = dataclasses.replace(acme, hit_builder=None)
    assert any("needs a hit_builder" in p for p in plugins.check_plugin(no_builder, name="acme_registry"))
    assert "not a SourcePlugin" in plugins.check_plugin(object(), name="x")[0]
    not_adapter = dataclasses.replace(acme, adapter=object())  # type: ignore[arg-type]
    assert "not a SourceAdapter" in plugins.check_plugin(not_adapter, name="x")[0]


def test_two_packages_declaring_one_source_stop_the_app(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.metadata as md

    monkeypatch.setattr(
        md, "entry_points", lambda group: [_entry_point("acme_registry"), _entry_point("acme_registry")]
    )
    with pytest.raises(PluginError, match="Two installed packages declare the source 'acme_registry'"):
        plugins.discover({plugins.ENV_SWITCH: "1"})


def test_install_names_the_source_and_its_probe(
    acme: SourcePlugin, monkeypatch: pytest.MonkeyPatch
) -> None:
    from opencheck.bods import statements
    from opencheck.sources import probes

    monkeypatch.setattr(plugins, "PLUGINS", {})
    monkeypatch.setattr(statements, "SOURCE_NAMES", dict(statements.SOURCE_NAMES))
    monkeypatch.setattr(statements, "OFFICIAL_REGISTER_SOURCES", statements.OFFICIAL_REGISTER_SOURCES)
    monkeypatch.setattr(probes, "PROBES", dict(probes.PROBES))
    plugins.install({"acme_registry": dataclasses.replace(acme, official_register=True)})
    assert statements.SOURCE_NAMES["acme_registry"] == "Acme Registry Data"
    assert "acme_registry" in statements.OFFICIAL_REGISTER_SOURCES
    assert probes.PROBES["acme_registry"] is acme.probe
    assert plugins.mapper_for("acme_registry") is not None
    assert plugins.hit_builder_for("acme_registry") is acme.hit_builder
    assert plugins.describe()[0]["id"] == "acme_registry"


def test_plugin_setting_reads_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ACME_SOMETHING", "  value ")
    assert plugins.plugin_setting("ACME_SOMETHING") == "value"
    assert plugins.plugin_setting("ACME_NOT_SET_ANYWHERE", "fallback") == "fallback"


# --- the country + number key -------------------------------------------------


def test_the_key_carries_the_country_the_number_and_every_derived_number() -> None:
    ctx = _LookupCtx(
        lei="5493000IBP32UQZ0KL24", legal_name="Example", jurisdiction="GB",
        registered_as="102498", registered_at="RA000585",
        derived={"lei": "5493000IBP32UQZ0KL24", "gb_coh": "00102498"},
    )
    key = registration_key(ctx)
    assert key is not None
    assert (key.country, key.number, key.ra_code, key.local_id) == ("GB", "102498", "RA000585", "GB:102498")
    assert key.derived_value("gb_coh") == "00102498"
    assert key.legal_name == "Example" and key.lei == "5493000IBP32UQZ0KL24"


def test_a_subdivision_is_kept_and_the_country_read_from_it() -> None:
    key = registration_key(_LookupCtx(lei="X", jurisdiction="US-DE", registered_as="1234567"))
    assert key is not None and (key.country, key.subdivision) == ("US", "US-DE")


@pytest.mark.parametrize(
    "ctx",
    [
        _LookupCtx(lei="X", jurisdiction="GB", registered_as=""),
        _LookupCtx(lei="X", jurisdiction="", registered_as="123"),
        _LookupCtx(lei="X", jurisdiction="XKX", registered_as="123"),
    ],
)
def test_no_key_without_a_country_and_a_number(ctx: _LookupCtx) -> None:
    assert registration_key(ctx) is None


def test_a_provider_is_not_asked_for_a_country_it_does_not_cover(acme: SourcePlugin) -> None:
    ctx = _LookupCtx(lei="X", jurisdiction="US-NY", registered_as="123")
    assert registration_key(ctx, acme.adapter) is None
    ctx = _LookupCtx(lei="X", jurisdiction="FR", registered_as="552 032 534")
    assert registration_key(ctx, acme.adapter) is not None


def test_the_local_id_reads_back() -> None:
    assert parse_registration_local_id("gb: 00102498") == ("GB", "00102498")
    assert RegistrationKey(country="FR", number="552032534").local_id == "FR:552032534"
    for bad in ("00102498", "GBR:1", ":1", "GB:"):
        with pytest.raises(ValueError):
            parse_registration_local_id(bad)


# --- the contract -----------------------------------------------------------------


def test_the_example_meets_the_contract(acme: SourcePlugin) -> None:
    assert contract.check_all(acme) == {}


def _broken_mapper(bundle: dict[str, Any]) -> list[dict[str, Any]]:
    if bundle.get("is_stub"):
        return [{"statementId": "x", "recordType": "entity"}]
    return [{
        "statementId": "hand-built",
        "recordId": "hand-built",
        "recordType": "entity",
        "recordDetails": {
            "isComponent": False,
            "entityType": {"type": "registeredEntity"},
            "name": "Example",
            "jurisdiction": {"name": "Somewhere", "code": "Q42"},
            "identifiers": [{"id": "123"}],
        },
        "source": {"type": ["thirdParty"], "description": "Someone else"},
    }]


def test_the_contract_catches_a_hand_built_mapper(acme: SourcePlugin) -> None:
    problems = contract.check_mapper(dataclasses.replace(acme, mapper=_broken_mapper))
    text = "\n".join(problems)
    assert "opencheckSourceId is not 'acme_registry'" in text
    assert "source.description is not 'Acme Registry Data'" in text
    assert "Q42" in text
    assert "scheme" in text


def test_the_contract_catches_a_mapper_that_draws_from_a_stub(acme: SourcePlugin) -> None:
    problems = contract.check_offline_fetch(dataclasses.replace(acme, mapper=_broken_mapper))
    assert any("drew 1 statements from a stub" in p for p in problems)


def test_the_contract_catches_a_card_keyed_on_another_id(acme: SourcePlugin) -> None:
    def builder(result: dict, local_id: str, ctx: Any) -> Any:
        hit = acme.hit_builder(result, local_id, ctx)  # type: ignore[misc]
        return hit.model_copy(update={"hit_id": "something-else", "finding": None})

    problems = contract.check_hit_builder(dataclasses.replace(acme, hit_builder=builder))
    assert any("a re-fetch would ask for another record" in p for p in problems)
    assert any("no finding sentence" in p for p in problems)


def test_the_contract_catches_a_source_that_reaches_the_network_offline(acme: SourcePlugin) -> None:
    class Leaky(type(acme.adapter)):  # type: ignore[misc]
        async def search(self, query: str, kind: Any) -> list[Any]:
            import socket

            socket.getaddrinfo("api.acme.example", 443)
            return []

    problems = contract.check_offline_search(dataclasses.replace(acme, adapter=Leaky()))
    assert problems and "api.acme.example" in problems[0]


def test_the_contract_catches_a_registration_source_whose_fetch_takes_no_key(acme: SourcePlugin) -> None:
    class NoKey(type(acme.adapter)):  # type: ignore[misc]
        async def fetch(self, hit_id: str) -> dict[str, Any]:  # type: ignore[override]
            return {"is_stub": True}

    problems = contract.check_registration(
        dataclasses.replace(acme, adapter=NoKey(), sample_local_id="00102498")
    )
    assert "fetch takes no registration= keyword" in problems
    assert any("is not <country>:<number>" in p for p in problems)


def test_the_offline_scope_puts_the_world_back() -> None:
    import socket

    from opencheck.config import get_settings

    before = (socket.socket.connect, socket.getaddrinfo, os.environ.get("OPENCHECK_ALLOW_LIVE"))
    with contract.offline():
        assert get_settings().allow_live is False
    assert (socket.socket.connect, socket.getaddrinfo, os.environ.get("OPENCHECK_ALLOW_LIVE")) == before


# --- installed, in a subprocess ---------------------------------------------------


def _site(tmp_path: Path, entry_points: str) -> Path:
    """A folder that makes ``importlib.metadata`` see the example installed."""
    site = tmp_path / "site"
    dist = site / "opencheck_acme_plugin-0.1.0.dist-info"
    dist.mkdir(parents=True)
    (dist / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: opencheck-acme-plugin\nVersion: 0.1.0\n", "utf-8"
    )
    (dist / "entry_points.txt").write_text(entry_points, "utf-8")
    return site


_ACME_ENTRY = "[opencheck.sources]\nacme_registry = opencheck_acme:plugin\n"


def _run(tmp_path: Path, code: str, *, entry: str = _ACME_ENTRY, env: dict[str, str] | None = None,
         args: list[str] | None = None, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    site = _site(tmp_path, entry)
    environ = {
        k: v for k, v in os.environ.items()
        if not k.startswith(("PYTEST_", "OPENCHECK_LOAD_PLUGINS"))
    }
    environ.update({
        "PYTHONPATH": os.pathsep.join([str(site), str(EXAMPLE), str(BACKEND)]),
        "OPENCHECK_DISABLE_DOTENV": "1",
        "OPENCHECK_WARM_CACHES_ON_START": "0",
        "OPENCHECK_DATA_ROOT": str(tmp_path / "data"),
        **(env or {}),
    })
    command = args if args is not None else ["-c", textwrap.dedent(code)]
    return subprocess.run(
        [sys.executable, *command], cwd=cwd or BACKEND, env=environ,
        capture_output=True, text=True, timeout=300,
    )


_INSTALLED = """
    import asyncio, json
    from fastapi.testclient import TestClient
    from opencheck.app import app
    from opencheck.sources import REGISTRY, PLUGIN_SOURCES
    from opencheck.routers import lookup as L
    from opencheck_acme import plugin

    out = {"plugins": sorted(PLUGIN_SOURCES)}
    with TestClient(app) as client:
        out["listed"] = "acme_registry" in [s["id"] for s in client.get("/sources").json()["sources"]]
        out["instance"] = client.get("/instance").json()["source_plugins"]

    ctx = L._LookupCtx(lei="5493000IBP32UQZ0KL24", legal_name="Example Holdings Limited",
                       jurisdiction="GB", registered_as="102498")
    L._build_derived(ctx, "RA000585")
    seen = {}
    async def fetch(hit_id, *, registration=None, legal_name=""):
        seen.update(hit_id=hit_id, gb_coh=registration.derived_value("gb_coh"), name=legal_name)
        return plugin.sample_bundle()
    REGISTRY["acme_registry"].fetch = fetch
    tasks = dict(L._dispatch(ctx))
    result = asyncio.run(tasks["acme_registry"])
    hit = L._build_result_hit("acme_registry", result, ctx)
    from opencheck.provenance import mapping_provenance
    with mapping_provenance(None):
        statements = list(L._mapper_for("acme_registry")(result))
    out.update(seen=seen, hit=[hit.hit_id, hit.finding],
               statements=len(statements),
               described=statements[0]["source"]["description"],
               deepened="acme_registry" in L._PERSON_CAPABLE_SOURCES)
    us = L._LookupCtx(lei="X", jurisdiction="US-NY", registered_as="1")
    out["us_dispatched"] = "acme_registry" in dict(L._dispatch(us))
    print("RESULT" + json.dumps(out))
"""


def _result(proc: subprocess.CompletedProcess[str]) -> dict[str, Any]:
    assert proc.returncode == 0, proc.stderr[-3000:]
    line = next(x for x in proc.stdout.splitlines() if x.startswith("RESULT"))
    return json.loads(line[len("RESULT"):])


def test_an_installed_plugin_runs_beside_the_built_in_sources(tmp_path: Path) -> None:
    got = _result(_run(tmp_path, _INSTALLED))
    assert got["plugins"] == ["acme_registry"]
    assert got["listed"] is True
    assert got["instance"] == [
        {
            "id": "acme_registry",
            "name": "Acme Registry Data",
            "package": "opencheck-acme-plugin==0.1.0",
            "opencheck_api": "1.0",
        }
    ]
    assert got["seen"] == {"hit_id": "GB:102498", "gb_coh": "102498", "name": "Example Holdings Limited"}
    assert got["hit"] == ["GB:102498", "Recorded as active, 2 shareholders on file."]
    assert got["statements"] == 5 and got["described"] == "Acme Registry Data"
    assert got["deepened"] is True
    assert got["us_dispatched"] is False


def test_an_installed_plugin_can_be_switched_off(tmp_path: Path) -> None:
    proc = _run(
        tmp_path,
        "from opencheck.sources import REGISTRY, SWITCHED_OFF; "
        "print('RESULT' + __import__('json').dumps(['acme_registry' in REGISTRY, sorted(SWITCHED_OFF)]))",
        env={"OPENCHECK_SOURCES_OFF": "acme_registry"},
    )
    assert _result(proc) == [False, ["acme_registry"]]


def test_a_plugin_reusing_a_built_in_id_stops_the_app(tmp_path: Path) -> None:
    proc = _run(
        tmp_path, "import opencheck.sources",
        entry="[opencheck.sources]\ngleif = opencheck_acme:plugin\n",
    )
    assert proc.returncode != 0
    assert "PluginError" in proc.stderr and "'gleif'" in proc.stderr


def test_the_switch_turns_discovery_off(tmp_path: Path) -> None:
    proc = _run(
        tmp_path,
        "from opencheck.sources import PLUGIN_SOURCES; print('RESULT' + repr(sorted(PLUGIN_SOURCES)).replace(\"'\", '\"'))",
        env={"OPENCHECK_LOAD_PLUGINS": "0"},
    )
    assert _result(proc) == []


def test_the_pytest_plugin_runs_the_contract_for_every_installed_plugin(tmp_path: Path) -> None:
    empty = tmp_path / "work"
    empty.mkdir()
    proc = _run(
        tmp_path, "", cwd=empty,
        args=["-m", "pytest", "-p", "no:cacheprovider", "-q", "--opencheck-contract"],
    )
    assert proc.returncode == 0, proc.stdout[-3000:] + proc.stderr[-2000:]
    assert f"{len(contract.CONTRACT_CHECKS)} passed" in proc.stdout


def test_the_pytest_plugin_refuses_an_id_nobody_installed(tmp_path: Path) -> None:
    empty = tmp_path / "work"
    empty.mkdir()
    proc = _run(
        tmp_path, "", cwd=empty,
        args=["-m", "pytest", "-p", "no:cacheprovider", "-q", "--opencheck-source", "nope"],
    )
    assert proc.returncode != 0
    assert "No installed source plugin has the id 'nope'" in proc.stdout + proc.stderr


def test_the_example_package_passes_its_own_tests(tmp_path: Path) -> None:
    proc = _run(
        tmp_path, "", cwd=EXAMPLE,
        args=["-m", "pytest", "-p", "no:cacheprovider", "-q", "tests"],
        env={"OPENCHECK_LOAD_PLUGINS": "0"},
    )
    assert proc.returncode == 0, proc.stdout[-3000:] + proc.stderr[-2000:]
    assert " passed" in proc.stdout and "failed" not in proc.stdout
