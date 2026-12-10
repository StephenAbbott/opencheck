"""The contract tests for every installed source plugin.

Collected by ``pytest --opencheck-contract`` (the pytest plugin adds this
file), or ``pytest --pyargs opencheck.testing.contract_suite``. One test per
plugin per check, named ``test_contract[<source id>-<check>]``.
"""

from __future__ import annotations

from typing import Any

import pytest

from opencheck.testing.contract import CONTRACT_CHECKS


def _installed(config: Any) -> list[Any]:
    from opencheck import plugins
    from opencheck.sources import PLUGIN_SOURCES  # noqa: F401  (loads plugins)

    wanted = set(config.getoption("--opencheck-source", None) or [])
    found = dict(plugins.PLUGINS)
    if not found:
        # Discovery may be off in this process (OPENCHECK_LOAD_PLUGINS=0);
        # the contract still reads what is installed.
        from opencheck.sources import ALL_SOURCES

        found = plugins.load_plugins(
            frozenset(ALL_SOURCES), environ={plugins.ENV_SWITCH: "1"}
        )
    unknown = sorted(wanted - set(found))
    if unknown:
        raise pytest.UsageError(
            "No installed source plugin has the id " + ", ".join(map(repr, unknown))
        )
    return [p for sid, p in sorted(found.items()) if not wanted or sid in wanted]


def pytest_generate_tests(metafunc: Any) -> None:
    if "contract_case" not in metafunc.fixturenames:
        return
    plugins = _installed(metafunc.config)
    cases: list[Any] = [(p, name) for p in plugins for name in CONTRACT_CHECKS]
    metafunc.parametrize(
        "contract_case",
        cases or [pytest.param(None, marks=pytest.mark.skip(reason="no source plugin installed"))],
        ids=[f"{p.source_id}-{name}" for p, name in cases] or ["none"],
    )


@pytest.mark.opencheck_contract
def test_contract(contract_case: Any) -> None:
    plugin, name = contract_case
    problems = CONTRACT_CHECKS[name](plugin)
    assert not problems, "\n".join(problems)
