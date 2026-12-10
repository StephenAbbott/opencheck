"""OpenCheck's pytest plugin (entry point ``pytest11``, name ``opencheck``).

Installed with OpenCheck, so a provider's test run has it without a line of
configuration:

* ``pytest --opencheck-contract`` adds the contract tests
  (:mod:`opencheck.testing.contract_suite`) for every installed source plugin,
  or only those named with ``--opencheck-source=<id>`` (repeatable);
* ``SourceContract`` (:mod:`opencheck.testing.contract`) does the same for one
  plugin inside the provider's own test file.

Nothing here imports OpenCheck's sources at import time: a conftest that sets
the environment first must still be able to.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

_SUITE = Path(__file__).with_name("contract_suite.py")


def pytest_addoption(parser: Any) -> None:
    group = parser.getgroup("opencheck", "OpenCheck source plugins")
    group.addoption(
        "--opencheck-contract",
        action="store_true",
        default=False,
        help="Run OpenCheck's contract tests for every installed source plugin.",
    )
    group.addoption(
        "--opencheck-source",
        action="append",
        default=[],
        metavar="ID",
        help="Only check this source plugin (repeatable). Implies --opencheck-contract.",
    )


def pytest_configure(config: Any) -> None:
    config.addinivalue_line(
        "markers", "opencheck_contract: a contract test of an OpenCheck source plugin"
    )
    wanted = config.getoption("--opencheck-contract", False) or config.getoption(
        "--opencheck-source", []
    )
    if not wanted or str(_SUITE) in [str(a) for a in config.args]:
        return
    # With no paths on the command line, run the contract alone rather than
    # every test under the current folder; with paths, run both.
    source = getattr(config, "args_source", None)
    explicit = source is not None and source.name == "ARGS"
    if explicit:
        config.args.append(str(_SUITE))
    else:
        config.args[:] = [str(_SUITE)]
