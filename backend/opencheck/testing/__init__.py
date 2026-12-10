"""What a source plugin is checked against (Step 4 of the "OpenCheck Out"
ticket).

``contract`` holds the checks, each a function returning what is wrong;
``SourceContract`` turns them into pytest tests a provider runs in its own
suite; ``pytest_plugin`` is the pytest plugin OpenCheck installs (entry point
``pytest11``) that gives them an offline setting and the ``--opencheck-source``
option. ``docs/source-plugins.md`` is the reader's page.
"""

from __future__ import annotations

from typing import Any

__all__ = ["CONTRACT_CHECKS", "SourceContract", "check_all"]


def __getattr__(name: str) -> Any:
    # Lazy: the pytest plugin in this package is imported when pytest starts,
    # before a conftest has set the environment OpenCheck reads at import.
    if name in __all__:
        from . import contract

        return getattr(contract, name)
    raise AttributeError(name)
