"""The glossary: each definition written once, and every copy tied to it.

``opencheck/glossary.py`` is the one place a definition lives (the glossary
ticket, 16 Dec 2026). What is generated from it (``okf/glossary.md``, the
site's ``/glossary`` page data) is checked for drift by ``generate_okf.py
--check``; this file pins what cannot be generated:

* the signal table names every code the backend can emit, with the ``kind``
  the engine gives it where the code is constructed;
* each signal's label is the one the results page shows (``RiskChip.tsx``);
* the reading rules appear word for word in the MCP instructions, ``/llms.txt``
  and the results-reading skill, and in its plugin copy.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from opencheck import consistency, data_dictionary, disclosure, glossary, integrated_ownership, site_markdown
from opencheck.app import app
from opencheck.mcp import server as mcp_server
from opencheck.mcp.skills import SKILLS_DIR

from .test_signal_label_coverage import _backend_codes

REPO = Path(__file__).resolve().parents[2]
PACKAGE = REPO / "backend" / "opencheck"
RISK_CHIP = REPO / "frontend" / "src" / "components" / "risk" / "RiskChip.tsx"
READING_SKILL = "reading-opencheck-results"


def test_the_tables_are_sound() -> None:
    assert glossary.problems() == []


def test_term_ids_are_stable_anchors() -> None:
    """A published anchor is linked to. Renaming one breaks those links, so a
    change here is deliberate: add the new id, keep or redirect the old."""
    ids = {t.id for t in glossary.TERMS}
    assert {
        "risk-signal",
        "context-signal",
        "possible-name-match",
        "degraded-source",
        "coverage",
        "disclosure-status",
        "knowability",
        "integrated-ownership",
        "records-compared",
        "discrepancy-note",
        "statement-date",
        "retrieved-at",
        "ended-relationship",
        "undated-relationship",
        "declaration-subject",
        "check-mode",
        "beneficial-owner",
        "ubo",
        "psc",
        "rle",
        "lei",
        "nominee",
    } <= ids


# --- definitions read from code, never retyped ---------------------------------


def test_integrated_ownership_is_the_method_description() -> None:
    assert glossary.term("integrated-ownership").definition == integrated_ownership.METHOD_DESCRIPTION


def test_disclosure_status_lists_the_values_in_the_code() -> None:
    definition = glossary.term("disclosure-status").definition
    for value in disclosure.VALUES:
        assert disclosure.VALUE_WORDS[value] in definition


def test_the_data_dictionary_reads_the_two_kinds_here() -> None:
    rendered = data_dictionary.render_markdown()
    assert glossary.KIND_RISK in rendered
    assert glossary.KIND_CONTEXT in rendered


# --- the signal table ---------------------------------------------------------


def _engine_codes() -> set[str]:
    return _backend_codes() | {consistency.RECORD_CONSISTENCY}


def test_the_signal_table_names_every_code_the_backend_can_emit() -> None:
    assert {s.code for s in glossary.SIGNALS} == _engine_codes()


def _constructed_kinds() -> dict[str, set[str]]:
    """``code -> kinds`` for every ``RiskSignal(code=CONSTANT, …)`` in the package.

    ``kind`` defaults to ``risk``. A construction whose code or kind is not a
    literal (a variable, a lookup) cannot be read this way and is skipped.
    """
    found: dict[str, set[str]] = {}
    for path in PACKAGE.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "id", getattr(node.func, "attr", ""))
            if name != "RiskSignal":
                continue
            keywords = {k.arg: k.value for k in node.keywords}
            code = keywords.get("code")
            if isinstance(code, ast.Name):
                code_name = code.id
            elif isinstance(code, ast.Attribute):
                code_name = code.attr
            else:
                continue
            if not code_name.isupper():
                continue
            kind = keywords.get("kind")
            if kind is None:
                found.setdefault(code_name, set()).add("risk")
            elif isinstance(kind, ast.Constant):
                found.setdefault(code_name, set()).add(str(kind.value))
    return found


def test_each_signal_has_the_kind_the_engine_gives_it() -> None:
    """The drift this ticket found: a skill called ownership layers, a trust
    and state control "context" while the engine emits all three as risk."""
    constructed = _constructed_kinds()
    assert len(constructed) >= 20, "the scan stopped finding RiskSignal constructions"
    by_code = {s.code: s.kind for s in glossary.SIGNALS}
    for code, kinds in constructed.items():
        assert kinds == {by_code[code]}, code
    assert by_code[consistency.RECORD_CONSISTENCY] == "context"


def _chip_labels() -> dict[str, str]:
    text = RISK_CHIP.read_text(encoding="utf-8")
    return dict(re.findall(r'^\s{2}([A-Z][A-Z0-9_]+):\s*\{\s*(?://[^\n]*\s*)*label:\s*"([^"]+)"', text, re.M))


@pytest.mark.skipif(not RISK_CHIP.is_file(), reason="frontend sources not present")
def test_each_signal_label_is_the_results_pages_own() -> None:
    labels = _chip_labels()
    assert len(labels) >= 40
    for s in glossary.SIGNALS:
        assert labels.get(s.code) == s.label, s.code


# --- the reading rules, wherever an agent meets them ---------------------------


def test_the_mcp_instructions_give_the_rules_word_for_word() -> None:
    for rule in glossary.reading_rules():
        assert rule in mcp_server._INSTRUCTIONS
    assert glossary.rule("accounting-consolidation").rstrip(".") in mcp_server._INSTRUCTIONS
    assert "@@" not in mcp_server._INSTRUCTIONS


def test_llms_txt_gives_the_rules_and_links_the_glossary() -> None:
    with TestClient(app) as client:
        text = client.get("/llms.txt").text
    for rule in glossary.reading_rules():
        assert f"- {rule}" in text
    assert "/glossary#degraded-source" in text


@pytest.mark.parametrize(
    "path",
    [
        SKILLS_DIR / READING_SKILL / "SKILL.md",
        REPO / "plugins" / "opencheck" / "skills" / READING_SKILL / "SKILL.md",
    ],
    ids=["served", "plugin"],
)
def test_the_results_skill_states_each_rule_word_for_word(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    rules = [*glossary.reading_rules(), glossary.rule("accounting-consolidation")]
    for rule in rules:
        assert f"- {rule}" in text
    assert glossary.SITE_URL in text


# --- the page ----------------------------------------------------------------


def test_the_site_page_defines_every_term() -> None:
    markdown = site_markdown.page_markdown("/glossary", "https://opencheck.world", "https://api.opencheck.world")
    assert markdown is not None
    for t in glossary.TERMS:
        assert f"**{t.term}**" in markdown
        assert t.definition in markdown
    for s in glossary.SIGNALS:
        assert f"`{s.code}`" in markdown
    assert "<a id=" not in markdown  # the site renderer drops raw HTML


def test_the_page_is_served_as_markdown_and_as_structured_data() -> None:
    with TestClient(app) as client:
        md = client.get("/glossary.md")
        assert md.status_code == 200
        assert glossary.term("degraded-source").definition in md.text
    (doc,) = site_markdown.json_ld("/glossary", "https://opencheck.world", "https://api.opencheck.world")
    (term_set,) = [n for n in doc["@graph"] if n["@type"] == "DefinedTermSet"]
    assert len(term_set["hasDefinedTerm"]) == len(glossary.TERMS)
    assert term_set["hasDefinedTerm"][0]["@id"].startswith("https://opencheck.world/glossary#")


def test_the_okf_concept_cites_an_authority_for_every_term() -> None:
    body = glossary.render_markdown(cite=True)
    for t in glossary.TERMS:
        assert f"{t.definition}[^{t.authority}]" in body
    assert {a.id for a in glossary.used_authorities()} == {t.authority for t in glossary.TERMS} | {
        glossary.SIGNALS_AUTHORITY
    }
