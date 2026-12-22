"""The PDF diagram and the on-screen graph draw edges the same way (Phase 221).

``opencheck/reporting/diagram.py`` renders the exported PDF / HTML diagram in
Python; the canvas is Cytoscape, styled from ``frontend/src/lib/graphStyle.ts``
and labelled by ``frontend/src/lib/bodsGraph.ts``. They cannot share a file, so
from Phase 124 to Phase 220 each carried a comment saying it must move with the
other and nothing pinned them. They drifted: the canvas moved control to orange
and dotted, and the PDF kept drawing every non-ownership edge purple and solid
(seen on production, BANK SADERAT PLC, UK Companies House figure).

This file parses the TypeScript, the way ``test_ra_codes.py`` parses
``raCodes.ts``, and fails when either side changes alone.
"""

from __future__ import annotations

import re
from pathlib import Path

from opencheck.reporting import diagram

_LIB = Path(__file__).resolve().parents[2] / "frontend" / "src" / "lib"


def _read(name: str) -> str:
    # bodsGraph.ts carries a stray NUL byte, which makes grep call it binary.
    return (_LIB / name).read_bytes().decode("utf-8", errors="replace").replace("\x00", "")


def _block(source: str, start: str) -> str:
    """The text from ``start`` to the first line that is just ``};`` or ``}``."""
    i = source.index(start)
    m = re.compile(r"^\}(;)?\s*$", re.M).search(source, i)
    assert m, f"no end for {start!r}"
    return source[i:m.end()]


def _ts_edge_styles() -> dict[str, dict[str, str]]:
    body = _block(_read("graphStyle.ts"), "export const EDGE_STYLE")
    out: dict[str, dict[str, str]] = {}
    for kind, entry in re.findall(r"^\s{2}(\w+): \{(.*?)^\s{2}\},", body, re.M | re.S):
        out[kind] = dict(re.findall(r'(\w+): "([^"]*)"', entry))
    return out


def test_every_relationship_edge_kind_matches_graph_style():
    ts = _ts_edge_styles()
    # possiblySame is a canvas-only suggestion edge; every other kind is drawn.
    assert set(ts) - {"possiblySame"} == set(diagram.EDGE_STYLE)
    for kind, py in diagram.EDGE_STYLE.items():
        assert (py.color, py.text_color, py.dash, py.name, py.ended_color) == (
            ts[kind]["color"], ts[kind]["textColor"], ts[kind]["dash"], ts[kind]["name"],
            ts[kind]["endedColor"],
        ), f"{kind} differs between diagram.py and graphStyle.ts"


def test_every_dash_pattern_has_an_svg_form():
    assert {s.dash for s in diagram.EDGE_STYLE.values()} <= set(diagram._DASH_ATTRS)


def test_ended_mark_matches_graph_style():
    body = _block(_read("graphStyle.ts"), "export const ENDED_EDGE")
    fill = re.search(r'arrowFill:\s*"(\w+)"', body)
    floor = re.search(r"minContrast:\s*([\d.]+)", body)
    assert fill and fill.group(1) == diagram._ENDED_ARROW_FILL
    assert floor and float(floor.group(1)) == diagram._ENDED_MIN_CONTRAST


def _contrast_on_white(hex_colour: str) -> float:
    def channel(c: int) -> float:
        v = c / 255
        return v / 12.92 if v <= 0.03928 else ((v + 0.055) / 1.055) ** 2.4

    h = hex_colour.lstrip("#")
    r, g, b = (channel(int(h[i:i + 2], 16)) for i in (0, 2, 4))
    lum = 0.2126 * r + 0.7152 * g + 0.0722 * b
    return 1.05 / (lum + 0.05)


def test_every_ended_colour_keeps_three_to_one_on_white():
    """WCAG 1.4.11 (Phase 243): Phase 219's 0.5 opacity measured 1.75–2.26:1."""
    for kind, st in diagram.EDGE_STYLE.items():
        ended = _contrast_on_white(st.ended_color)
        assert ended >= diagram._ENDED_MIN_CONTRAST, kind
        assert ended <= _contrast_on_white(st.color), f"{kind}: ended is darker than current"


def test_interest_labels_match_bods_graph():
    body = _block(_read("bodsGraph.ts"), "const INTEREST_LABELS")
    ts = dict(re.findall(r'^\s+(\w+): "([^"]*)",', body, re.M))
    assert ts == diagram.INTEREST_LABELS


def test_edge_categories_match_bods_graph_categorise():
    body = _block(_read("bodsGraph.ts"), "function categorise(")
    # Each `return "<kind>"` is decided by the `i.type === "..."` tests above it.
    pieces = re.split(r'return "(\w+)";', body)  # [seg, kind, seg, kind, …, tail]
    ts = [
        (kind, frozenset(re.findall(r'i\.type === "(\w+)"', segment)))
        for segment, kind in zip(pieces[0:-1:2], pieces[1::2], strict=True)
    ]
    assert ts[-1] == ("unknown", frozenset()), "categorise() should fall through to unknown"
    assert tuple(ts[:-1]) == diagram.EDGE_CATEGORY_TYPES


def test_label_line_cap_matches_build_edge_label():
    body = _block(_read("bodsGraph.ts"), "export function buildEdgeLabel(")
    m = re.search(r"labels\s*\.slice\(0, (\d+)\)", body)
    assert m and int(m.group(1)) == diagram.MAX_INTEREST_LINES


def test_officer_marker_matches_bods_graph():
    """An officer appointment is a role on the canvas and in the PDF/MCP
    diagram alike (the ownership-map fixes): one key, one label rule, and the
    canvas's categorise() reads the interest through asCategorised()."""
    from opencheck.bods.officer_roles import OFFICER_POSITION_KEY

    src = _read("bodsGraph.ts")
    assert f'export const OFFICER_POSITION_KEY = "{OFFICER_POSITION_KEY}";' in src
    assert f"{OFFICER_POSITION_KEY}?: string;" in src
    assert "pooled.map(asCategorised)" in _block(src, "function categorise(")
    assert 'type: "seniorManagingOfficial"' in _block(src, "function asCategorised(")
    assert "officerLabel(position)" in _block(src, "export function interestLabel(")


def test_consolidation_is_recognised_the_same_way():
    """GLEIF Level 2 is read from ``details`` on both sides: the same patterns,
    the same clause, the same withheld reasons and the same words."""
    from opencheck.bods import consolidation as c

    src = _read("bodsGraph.ts")
    assert f"/{c.CONSOLIDATION_PATTERN}/" in src
    assert f"/{c.EXCEPTION_PATTERN}/" in src
    assert f'ALSO_ULTIMATE = "{c.ALSO_ULTIMATE}"' in src
    assert f'CONSOLIDATES_LABEL = "{diagram.CONSOLIDATES_LABEL}"' in src
    reasons = re.search(r"UNDISCLOSED_REASONS = new Set\(\[(.*?)\]\)", src, re.S)
    assert reasons and set(re.findall(r'"(\w+)"', reasons[1])) == c.GLEIF_UNDISCLOSED_REASONS


def test_a_gleif_parent_is_labelled_as_consolidation_in_the_pdf_figure():
    def rel(details, direct="direct"):
        return {"recordType": "relationship", "recordDetails": {"interests": [{
            "type": "otherInfluenceOrControl", "directOrIndirect": direct,
            "startDate": "2017-01-01", "details": details}]}}

    assert diagram._edge_label(rel("GLEIF Level 2 ultimate-parent (accounting consolidation)")) == (
        [["Consolidates (accounting)"], ["ultimate parent", "from 2017"]], "consolidation")
    assert diagram._edge_label(rel("GLEIF reporting exception NO_KNOWN_PERSON: nobody")) == (
        [["Controls"], ["from 2017"]], "control")


def test_the_graph_database_export_keeps_consolidation_as_control():
    """Its ``category`` is the BODS reading; ``notOwnership`` marks GLEIF."""
    from opencheck.bods.neo4j import edge_properties

    props = edge_properties({
        "recordType": "relationship", "statementId": "r", "recordId": "r",
        "source": {"description": "GLEIF", "opencheckSourceId": "gleif"},
        "recordDetails": {"interests": [{
            "type": "otherInfluenceOrControl",
            "details": "GLEIF Level 2 direct-parent (accounting consolidation)"}]}})
    assert props["category"] == "control" and props["notOwnership"] is True
