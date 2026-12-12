"""Step 7 of the "OpenCheck Out" ticket: the source contract has a version,
and the names a plugin relies on cannot change without it
(``opencheck/testing/surface.py``, ``plugins.SOURCE_API_VERSION``)."""

from __future__ import annotations

import pytest

from opencheck import plugins
from opencheck.testing import surface as S


def test_the_recorded_surface_is_the_running_one() -> None:
    snap = S.read_snapshot()
    added, removed = S.differences(snap["surface"], S.current_surface())
    assert not (added or removed), (
        "The source contract changed: "
        + "; ".join([*(f"added {a}" for a in added), *(f"removed {r}" for r in removed)])
        + ". Bump plugins.SOURCE_API_VERSION (minor for added names, major for removed "
        "or renamed ones), run `uv run python scripts/contract_surface.py --update`, and "
        "add a reuser: line to the changeset saying what changed."
    )
    assert snap["version"] == plugins.SOURCE_API_VERSION


def test_the_surface_names_what_a_provider_uses() -> None:
    surface = S.current_surface()
    assert {"fetch", "info", "proprietary", "on_demand", "call_budget"} <= set(surface["SourceAdapter"])
    assert "opencheck_api" in surface["SourcePlugin"]
    assert {"charge", "OrderPending", "CallBudgetSpent"} <= set(surface["opencheck.paid_sources"])
    assert "make_entity_statement" in surface["opencheck.bods.statements"]
    assert {"budget_spent", "pending"} <= set(surface["degradation reasons"])


@pytest.mark.parametrize(
    "added, removed, needed",
    [([], [], None), (["a: x"], [], "minor"), (["a: x"], ["a: y"], "major"), ([], ["a: y"], "major")],
)
def test_the_bump_a_change_needs(added: list[str], removed: list[str], needed: str | None) -> None:
    assert S.required_bump(added, removed) == needed


@pytest.mark.parametrize(
    "old, new, needed, ok",
    [
        ("1.0", "1.0", None, True),
        ("1.0", "1.1", None, False),
        ("1.0", "1.1", "minor", True),
        ("1.0", "2.0", "minor", True),
        ("1.0", "1.0", "minor", False),
        ("1.3", "2.0", "major", True),
        ("1.3", "1.4", "major", False),
        ("1.3", "3.0", "major", False),
    ],
)
def test_a_version_bump_is_checked(old: str, new: str, needed: str | None, ok: bool) -> None:
    assert S.bump_is_enough(old, new, needed) is ok


@pytest.mark.parametrize(
    "declared, problem",
    [("", False), ("1", False), ("1.0", False), ("1.1", True), ("2", True), ("0.9", True), ("one", True)],
)
def test_a_plugin_built_for_another_contract_is_refused(declared: str, problem: bool) -> None:
    assert (plugins.api_mismatch(declared, "1.0") is not None) is problem


def test_a_later_minor_runs_a_plugin_built_for_an_earlier_one() -> None:
    assert plugins.api_mismatch("1.0", "1.2") is None
    assert "built for source contract 2" in (plugins.api_mismatch("2", "1.2") or "")


def test_the_example_plugin_declares_the_contract() -> None:
    import importlib.util
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[2] / "docs" / "examples" / "opencheck-acme-plugin"
    sys.path.insert(0, str(root))
    try:
        spec = importlib.util.find_spec("opencheck_acme")
        assert spec is not None
        mod = importlib.import_module("opencheck_acme")
        assert mod.plugin.opencheck_api == plugins.SOURCE_API_VERSION
        assert plugins.check_plugin(mod.plugin, name="acme_registry") == []
    finally:
        sys.path.remove(str(root))


def test_check_plugin_names_a_contract_mismatch() -> None:
    import dataclasses
    import importlib
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[2] / "docs" / "examples" / "opencheck-acme-plugin"
    sys.path.insert(0, str(root))
    try:
        mod = importlib.import_module("opencheck_acme")
        wrong = dataclasses.replace(mod.plugin, opencheck_api="2.0")
        [problem] = plugins.check_plugin(wrong, name="acme_registry")
        assert "built for source contract 2.0" in problem
    finally:
        sys.path.remove(str(root))
