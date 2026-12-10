"""OpenCheck packaged as an Agent Plugin (``plugins/opencheck/``).

The Agent Plugins 1.0.0 format (agent-plugins.org, Google, Aug 2026) is a
folder: ``plugin.json``, ``mcp.json`` and ``skills/<name>/SKILL.md``. The
folder is a copy of things that live elsewhere — the skills the MCP server
serves (``opencheck/mcp/skills``) and the server address ``server.json``
publishes to the MCP Registry — so this file fails when either drifts, and
validates both manifests against the format's own JSON schemas, vendored in
``tests/fixtures/agent_plugins/`` so the check runs offline.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from opencheck.mcp.skills import SKILLS_DIR

ROOT = Path(__file__).resolve().parents[2]
PLUGIN = ROOT / "plugins" / "opencheck"
SCHEMAS = Path(__file__).parent / "fixtures" / "agent_plugins"

#: The format's name rule (spec §3): 1–64 of a-z 0-9 - ., alphanumeric at
#: both ends, no "--" or "..".
_NAME = re.compile(r"^[a-z0-9](?:[a-z0-9.-]{0,62}[a-z0-9])?$")


def _json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


@pytest.mark.parametrize("component", ["plugin", "mcp"])
def test_each_manifest_meets_the_format_schema(component: str) -> None:
    jsonschema = pytest.importorskip("jsonschema")
    schema = _json(SCHEMAS / f"{component}.schema.json")
    jsonschema.Draft202012Validator(schema).validate(_json(PLUGIN / f"{component}.json"))


def test_the_manifests_name_one_format_version() -> None:
    plugin = _json(PLUGIN / "plugin.json")["$schema"]
    mcp = _json(PLUGIN / "mcp.json")["$schema"]
    assert plugin.rsplit("/", 2)[-2] == mcp.rsplit("/", 2)[-2] == "1.0.0"


def test_the_plugin_name_follows_the_format_rule() -> None:
    name = _json(PLUGIN / "plugin.json")["name"]
    assert _NAME.match(name) and "--" not in name and ".." not in name


def test_the_mcp_server_is_the_one_the_registry_lists() -> None:
    servers = _json(PLUGIN / "mcp.json")["mcpServers"]
    remotes = _json(ROOT / "server.json")["remotes"]
    assert [(s["type"], s["url"]) for s in servers.values()] == [
        (r["type"], r["url"]) for r in remotes
    ]
    # No credential travels in the package: the server needs none.
    assert all("headers" not in s for s in servers.values())


def test_the_skills_are_the_servers_skills_byte_for_byte() -> None:
    served = {p.parent.name: p.read_bytes() for p in SKILLS_DIR.glob("*/SKILL.md")}
    packaged = {p.parent.name: p.read_bytes() for p in (PLUGIN / "skills").glob("*/SKILL.md")}
    assert sorted(packaged) == sorted(served)
    for name, body in served.items():
        assert packaged[name] == body, (
            f"plugins/opencheck/skills/{name}/SKILL.md differs from the served skill; "
            "copy it from backend/opencheck/mcp/skills"
        )


def test_skills_hold_nothing_but_their_skill_file() -> None:
    # The served skills are one file each; a stray file here would ship in
    # the plugin and not over MCP.
    for directory in (PLUGIN / "skills").iterdir():
        assert [p.name for p in directory.iterdir()] == ["SKILL.md"]
