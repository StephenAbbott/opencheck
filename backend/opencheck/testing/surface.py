"""The source contract's public surface, and its version (Step 7 of the
"OpenCheck Out" ticket).

A provider's source runs against these names: ``SourceAdapter`` and its class
attributes, ``SourceInfo`` / ``SourceHit``, ``SourcePlugin``, the BODS
statement factories, ``opencheck.paid_sources``, ``opencheck.proprietary``,
``opencheck.testing`` and the degradation reasons. :func:`current_surface`
lists them; ``contract_surface.json`` beside this file is the list as
``plugins.SOURCE_API_VERSION`` names it. ``tests/test_contract_surface.py``
fails when the two differ, and ``scripts/contract_surface.py --update`` will
only write a new list with the version moved on: a minor bump for names
added, a major one for names removed or renamed. So no change to what a
plugin may rely on reaches a release without a version that says so.
"""

from __future__ import annotations

import dataclasses
import importlib
import inspect
import json
from pathlib import Path
from typing import Any

SNAPSHOT = Path(__file__).with_name("contract_surface.json")

#: Modules whose own public functions, classes and constants are the contract.
_MODULES = (
    "opencheck.paid_sources",
    "opencheck.proprietary",
    "opencheck.plugins",
)


def _own_public(module_name: str) -> list[str]:
    mod = importlib.import_module(module_name)
    names = []
    for name, obj in vars(mod).items():
        if name.startswith("_"):
            continue
        if inspect.isfunction(obj) or inspect.isclass(obj):
            if getattr(obj, "__module__", "") == module_name:
                names.append(name)
        elif name.isupper():
            names.append(name)
    return sorted(names)


def current_surface() -> dict[str, list[str]]:
    """Every name a source may rely on, grouped by where it lives."""
    from .. import risk
    from ..bods import statements
    from ..plugins import SourcePlugin
    from ..sources.base import (
        LookupDeriver,
        RegistrationKey,
        SearchKind,
        SourceAdapter,
        SourceHit,
        SourceInfo,
    )
    from . import __all__ as testing_all

    def fields(cls: Any) -> list[str]:
        return sorted(f.name for f in dataclasses.fields(cls))

    surface = {
        "SourceAdapter": sorted(n for n in vars(SourceAdapter) if not n.startswith("_")),
        "SourceInfo": sorted(SourceInfo.model_fields),
        "SourceHit": sorted(SourceHit.model_fields),
        "SearchKind": sorted(k.value for k in SearchKind),
        "LookupDeriver": fields(LookupDeriver),
        "RegistrationKey": fields(RegistrationKey),
        "SourcePlugin": fields(SourcePlugin),
        "opencheck.bods.statements": sorted(
            n for n in vars(statements) if n.startswith("make_") and callable(getattr(statements, n))
        ),
        "opencheck.testing": sorted(testing_all),
        "degradation reasons": sorted(
            str(v) for k, v in vars(risk).items() if k.startswith("DEGRADED_") and isinstance(v, str)
        ),
    }
    for module_name in _MODULES:
        surface[module_name] = _own_public(module_name)
    return surface


def read_snapshot(path: Path = SNAPSHOT) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def differences(
    old: dict[str, list[str]], new: dict[str, list[str]]
) -> tuple[list[str], list[str]]:
    """``(added, removed)`` as ``"group: name"`` strings."""
    added, removed = [], []
    for group in sorted(set(old) | set(new)):
        before, after = set(old.get(group, [])), set(new.get(group, []))
        added += [f"{group}: {n}" for n in sorted(after - before)]
        removed += [f"{group}: {n}" for n in sorted(before - after)]
    return added, removed


def parse_version(text: str) -> tuple[int, int]:
    major, _, minor = text.strip().partition(".")
    return int(major), int(minor or 0)


def required_bump(added: list[str], removed: list[str]) -> str | None:
    """``"major"``, ``"minor"`` or ``None`` for a surface change."""
    if removed:
        return "major"
    if added:
        return "minor"
    return None


def bump_is_enough(old: str, new: str, needed: str | None) -> bool:
    o, n = parse_version(old), parse_version(new)
    if needed is None:
        return n == o
    if needed == "major":
        return n[0] == o[0] + 1 and n[1] == 0
    return (n[0] == o[0] and n[1] == o[1] + 1) or (n[0] == o[0] + 1 and n[1] == 0)
