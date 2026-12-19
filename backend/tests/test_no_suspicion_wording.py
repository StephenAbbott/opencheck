"""No OpenCheck surface calls a signal a suspicion.

AMLA's draft Guidelines on risk factors (consultation paper, 18 December 2026)
say that risk factors "do not, in themselves, establish suspicion" (Part I,
paragraph 13) and warn against indicators used as "a rule-based approach
triggering detection of suspicion" (Part IV, paragraph 3). OpenCheck's signals
are risk factors or context, never a suspicion, and the only way the word may
appear is in saying so ("not a suspicion"). The wording audit of
18 December 2026 found every surface already clean; this file keeps it so.

It reads the text a person or an agent meets: the modules that write signal
sentences, verdicts and glossary entries, the MCP instructions, ``/llms.txt``,
every served and plugin skill, the glossary page and the frontend's own copy.
A module that lists the words in order to ban them (``knowability``,
``lei_registration``, ``lei_successor``) and the narrative prompt, which tells
the model not to say "is suspicious", are deliberately not read.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from opencheck import glossary, site_markdown
from opencheck.app import app
from opencheck.mcp import server as mcp_server
from opencheck.mcp.skills import SKILLS_DIR

REPO = Path(__file__).resolve().parents[2]
PACKAGE = REPO / "backend" / "opencheck"
FRONTEND_SRC = REPO / "frontend" / "src"

#: "suspicion", "suspicious", "suspect", "red flag", "red-flagged".
BANNED = re.compile(r"\bsuspic\w*|\bsuspect\w*|\bred[- ]flag\w*", re.IGNORECASE)

#: The modules whose string literals become what a reader sees about a signal.
SIGNAL_TEXT_MODULES = (
    "risk.py",
    "cross_check.py",
    "verdict.py",
    "signal_tally.py",
    "sanctions_ownership.py",
    "sanction_dates.py",
    "debarment.py",
    "pep_merge.py",
    "integrated_ownership.py",
    "glossary.py",
)


def _string_literals(path: Path) -> list[str]:
    """Every string constant in a module, docstrings left out."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    docstrings: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = node.body
            if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
                docstrings.add(id(body[0].value))
    return [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings
    ]


#: The one way the word may appear: saying a signal is *not* one.
NEGATED = re.compile(r"\bnot (?:a |an )?suspic\w*", re.IGNORECASE)


def _hits(text: str) -> list[str]:
    return [m.group(0) for m in BANNED.finditer(NEGATED.sub("", text))]


@pytest.mark.parametrize("module", SIGNAL_TEXT_MODULES)
def test_no_signal_sentence_names_a_suspicion(module: str) -> None:
    path = PACKAGE / module
    assert path.exists(), f"{module} moved: update SIGNAL_TEXT_MODULES"
    found = [s for s in _string_literals(path) if _hits(s)]
    assert found == [], f"{module} writes suspicion wording: {found[:3]}"


def test_the_mcp_instructions_do_not() -> None:
    assert _hits(mcp_server._INSTRUCTIONS) == []


def test_llms_txt_and_the_glossary_page_do_not() -> None:
    with TestClient(app) as client:
        assert _hits(client.get("/llms.txt").text) == []
    page = site_markdown.page_markdown("/glossary", "https://opencheck.world", "https://api.opencheck.world")
    assert page is not None
    assert _hits(page) == []
    assert _hits(glossary.render_markdown()) == []


def _skill_files() -> list[Path]:
    roots = (SKILLS_DIR, REPO / "plugins" / "opencheck" / "skills", REPO / "skills")
    return sorted(p for root in roots for p in root.glob("*/SKILL.md"))


@pytest.mark.parametrize("path", _skill_files(), ids=lambda p: str(p.relative_to(REPO)))
def test_no_skill_does(path: Path) -> None:
    assert _hits(path.read_text(encoding="utf-8")) == []


def test_the_frontend_copy_does_not() -> None:
    offenders = []
    for path in sorted(FRONTEND_SRC.rglob("*")):
        if path.suffix not in {".ts", ".tsx", ".json"} or ".test." in path.name:
            continue
        if path.name == "statusMarkdown.json":  # the development history, not copy
            continue
        if _hits(path.read_text(encoding="utf-8")):
            offenders.append(str(path.relative_to(REPO)))
    assert offenders == []


def test_the_risk_signal_reading_rule_says_it() -> None:
    assert "not a suspicion" in glossary.rule("risk-signal")
    assert "risk-signal" in glossary.READING_RULES
