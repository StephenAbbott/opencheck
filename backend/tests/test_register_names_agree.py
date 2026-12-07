"""One name gate for the register adapters (codebase review, 20 Nov 2026).

Eight adapters kept their own copy of the same four-step check
(comparable form, despaced form, distinctive tokens, similarity). They now
call ``names.register_names_agree``; this pins what it accepts and fails if
an adapter grows a private copy again.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

import opencheck
from opencheck import names

_SOURCES = Path(opencheck.__file__).parent / "sources"


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("Moody's Corporation", "MOODY'S CORP"),  # legal-form words set aside
        ("Tech Data Co Ltd", "TECHDATA CO LTD"),  # spaces removed
        ("Acme Widgets Holdings Inc", "ACME WIDGETS INC"),  # distinctive tokens
    ],
)
def test_the_same_company_agrees(a, b):
    assert names.register_names_agree(a, b)


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("American Foreign Policy Council", "CONNIE-19 STREET LLC"),
        ("38 Town Line Road LP", "River Ridge Apartments LP"),
        ("", "ACME INC"),
        ("ACME INC", None),
    ],
)
def test_different_or_missing_names_do_not_agree(a, b):
    assert not names.register_names_agree(a, b)


def test_the_threshold_is_the_product_wide_one():
    a, b = "Northwind Trading Limited", "Northwind Tradeing Ltd"
    score = names.name_similarity(a, b)
    assert names.register_names_agree(a, b, threshold=score)
    assert not names.register_names_agree(
        "Alpha Beta Gamma", "Delta Epsilon Zeta", threshold=1.0
    )


def _private_copies(tree: ast.AST) -> bool:
    """A function that calls all of org_comparable_name, despace and
    name_similarity is a re-implementation of the shared gate."""
    for fn in ast.walk(tree):
        if not isinstance(fn, ast.FunctionDef):
            continue
        called = {
            n.func.attr
            for n in ast.walk(fn)
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
        }
        if {"org_comparable_name", "despace", "name_similarity"} <= called:
            return True
    return False


def test_no_adapter_keeps_its_own_copy_of_the_gate():
    offenders = [
        p.name
        for p in sorted(_SOURCES.glob("*.py"))
        if _private_copies(ast.parse(p.read_text(encoding="utf-8")))
    ]
    assert not offenders, (
        "call names.register_names_agree instead of re-implementing it: "
        + ", ".join(offenders)
    )


#: The names a register adapter gives its name gate. Each must reach
#: ``names.register_names_agree``.
_GATE_NAMES = frozenset({"names_agree", "name_check"})

#: Gates kept apart on purpose, with the reason. Adding one needs a reason
#: here, never a quiet exemption.
_OWN_GATE_ALLOWED = {
    # A 16-character prefix on the folded form, measured on the ONRC sample
    # (1,532 of 1,545 direct matches); it exists to catch a wrong company,
    # and the shared gate's similarity step would accept GLEIF's former names
    # it means to surface.
    "onrc_romania.py",
}


def _calls(fn: ast.AST) -> set[str]:
    out: set[str] = set()
    for n in ast.walk(fn):
        if isinstance(n, ast.Call):
            if isinstance(n.func, ast.Attribute):
                out.add(n.func.attr)
            elif isinstance(n.func, ast.Name):
                out.add(n.func.id)
    return out


def _gates_off_the_shared_one(tree: ast.Module) -> list[str]:
    """Name-gate functions that never reach ``register_names_agree``,
    directly or through a function of the same module."""
    fns = {
        n.name: n
        for n in ast.walk(tree)
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
    }

    def reaches(name: str, seen: set[str]) -> bool:
        called = _calls(fns[name])
        if "register_names_agree" in called:
            return True
        return any(
            c in fns and c not in seen and reaches(c, seen | {c}) for c in called
        )

    return [name for name in fns if name in _GATE_NAMES and not reaches(name, {name})]


def test_every_name_gate_uses_the_shared_gate():
    """The 7 Dec 2026 audit found ``registro_sociedades_argentina`` gating on
    a private token-subset check that the copy detector above could not see,
    because it called none of the three helpers. A function named as a gate
    must reach the shared one, whatever it does inside."""
    offenders = []
    for p in sorted(_SOURCES.glob("*.py")):
        if p.name in _OWN_GATE_ALLOWED:
            continue
        for fn in _gates_off_the_shared_one(ast.parse(p.read_text(encoding="utf-8"))):
            offenders.append(f"{p.name}:{fn}")
    assert not offenders, (
        "a register name gate must call names.register_names_agree: "
        + ", ".join(offenders)
    )


def test_the_gate_guard_catches_a_token_subset_copy():
    tree = ast.parse(
        "def name_key(n):\n    return frozenset(n.split())\n"
        "def names_agree(a, b):\n"
        "    ka, kb = name_key(a), name_key(b)\n"
        "    return ka <= kb or kb <= ka\n"
    )
    assert _gates_off_the_shared_one(tree) == ["names_agree"]
    assert not _private_copies(tree)  # the old detector alone missed it


def test_the_allowed_own_gates_still_exist():
    for name in _OWN_GATE_ALLOWED:
        tree = ast.parse((_SOURCES / name).read_text(encoding="utf-8"))
        assert _gates_off_the_shared_one(tree), f"{name} now uses the shared gate: drop it from the allowlist"
