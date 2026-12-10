"""``scripts/new_source.py``: the scaffold a provider runs to add its own API.

Three things are pinned:

* the committed worked example (``docs/examples/acme_data/``) is exactly what
  the scaffold writes, so the guide never describes code the scaffold no
  longer produces;
* the scaffold refuses what would break the registry, and writes nothing
  when it refuses;
* a source written by it passes its own tests and the registry-wide tests,
  run on a copy of the repository with the scaffold applied (two shapes:
  LEI-keyed, and keyed on a register number another source derives).
"""

from __future__ import annotations

import importlib.util
import os
import shutil
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
REPO = BACKEND.parent

_spec = importlib.util.spec_from_file_location("new_source", BACKEND / "scripts" / "new_source.py")
assert _spec and _spec.loader
ns = importlib.util.module_from_spec(_spec)
sys.modules["new_source"] = ns
_spec.loader.exec_module(ns)


def _spec_for(**kw):
    return replace(ns.EXAMPLE_SPEC, **kw)


def test_every_template_renders_with_no_placeholder_left() -> None:
    for spec in (
        ns.EXAMPLE_SPEC,
        _spec_for(
            source_id="acme_gb",
            name="Acme UK",
            key_env="ACME_GB_API_KEY",
            lookup="gb_coh",
            country="GB",
            official_register=True,
        ),
    ):
        for path, text in ns.new_files(spec).items():
            assert "__" not in "".join(
                w for w in text.split() if w.isupper() and w.startswith("__")
            ), path
            if path.endswith(".py"):
                compile(text, path, "exec")


def test_the_committed_example_is_what_the_scaffold_writes() -> None:
    base = REPO / ns.EXAMPLE_DIR
    expected = ns.example_files()
    committed = {
        str(p.relative_to(base)): p.read_text(encoding="utf-8")
        for p in base.rglob("*")
        if p.is_file() and p.name != "README.md"
    }
    assert set(committed) == set(expected), "run: python3 scripts/new_source.py --write-example"
    for rel, text in expected.items():
        assert committed[rel] == text, (
            f"{ns.EXAMPLE_DIR}/{rel} is stale — run: python3 scripts/new_source.py --write-example"
        )


@pytest.mark.parametrize(
    ("changes", "needle"),
    [
        ({"source_id": "Acme"}, "is not a source id"),
        ({"source_id": "gleif"}, "already"),
        ({"source_id": "schemas"}, ""),
        ({"name": 'Acme "Data"'}, ""),
        ({"key_env": "acme-key"}, ""),
        ({"lookup": "gb_coh"}, "country"),
        ({"lookup": "no_such_key", "country": "GB"}, ""),
        ({"ra_codes": ("RA000585",)}, ""),
        ({"lookup": "zz_number", "country": "ZZ", "ra_codes": ("RA12",)}, ""),
    ],
)
def test_the_scaffold_refuses(changes: dict, needle: str, tmp_path: Path) -> None:
    spec = _spec_for(**changes)
    with pytest.raises(ns.ScaffoldError) as err:
        ns.check_spec(spec, REPO)
    assert needle in str(err.value)


def test_a_refusal_writes_nothing(tmp_path: Path) -> None:
    before = (BACKEND / "opencheck" / "sources" / "__init__.py").read_text(encoding="utf-8")
    assert ns.main(["gleif", "--name", "Clash", "--root", str(REPO)]) == 2
    after = (BACKEND / "opencheck" / "sources" / "__init__.py").read_text(encoding="utf-8")
    assert before == after


def test_dry_run_writes_nothing(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = ["acme_data", "--name", "Acme Company Data", "--root", str(REPO), "--dry-run"]
    assert ns.main(args) == 0
    assert not (BACKEND / "opencheck" / "sources" / "acme_data.py").exists()
    assert "Would write" in capsys.readouterr().out


# --- a scaffolded source passes the registry's tests ---------------------------

#: Copied into the scratch repository: what the scaffold edits and what the
#: chosen tests read.
_COPY = (
    "backend/opencheck",
    "backend/tests",
    "backend/scripts",
    "backend/pyproject.toml",
    "frontend/src",
    "data",
    "docs",
    "okf",
    ".env.example",
)

#: Registry-wide tests a new source must pass, beside its own.
_REGISTRY_TESTS = (
    "tests/test_sources.py",
    "tests/test_lookup_pipeline.py",
    "tests/test_mapper_modules.py",
    "tests/test_field_sources.py",
    "tests/test_raw_codes_on_screen.py",
    "tests/test_source_probes.py",
    "tests/test_credentials.py",
    "tests/test_lineage.py",
    "tests/test_app.py",
)


def _scratch_repo(root: Path) -> Path:
    ignore = shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache", "node_modules")
    for rel in _COPY:
        src = REPO / rel
        dst = root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        if src.is_dir():
            shutil.copytree(src, dst, ignore=ignore, symlinks=True)
        else:
            shutil.copy2(src, dst)
    return root


@pytest.mark.parametrize(
    "args",
    [
        ["acme_data", "--name", "Acme Company Data"],
        ["acme_gb", "--name", "Acme UK", "--lookup", "gb_coh", "--country", "GB"],
    ],
    ids=["lei", "register-number"],
)
def test_a_scaffolded_source_passes_the_registry_tests(args: list[str], tmp_path: Path) -> None:
    root = _scratch_repo(tmp_path / "repo")
    backend = root / "backend"
    assert ns.main([*args, "--root", str(root)]) == 0
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PYTEST", "OPENCHECK_"))}
    env["PYTHONPATH"] = str(backend)
    # The generated pages the scaffold's NEXT_STEPS tell a provider to refresh.
    for script in ("generate_setup_docs.py", "gen_lineage.py", "generate_field_sources_doc.py"):
        done = subprocess.run(
            [sys.executable, f"scripts/{script}"],
            cwd=backend,
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
        )
        assert done.returncode == 0, done.stderr[-2000:]
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:cacheprovider",
            f"tests/test_{args[0]}.py",
            *_REGISTRY_TESTS,
        ],
        cwd=backend,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
