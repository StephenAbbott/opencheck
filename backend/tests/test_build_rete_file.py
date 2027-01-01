"""The Rete (.rete) release builder and the dataset card: what they read from a
release's manifest, what makes the builder refuse, and a round trip from a
BODS bundle through the RDF export into a .rete file.

From the ticket "Investigate Rete for RDF" (Stephen's decisions, 3 Dec 2026).
The full build needs the ``rete`` CLI and runs in ``publish-rete-file.yml``;
here the CLI is a stand-in script, and the round trip uses ``rete-graph``'s
in-memory builder (a dev dependency).
"""

from __future__ import annotations

import gzip
import importlib.util
import json
import stat
import sys
from pathlib import Path

import pytest

from opencheck.bods import make_entity_statement, make_person_statement, to_rdf
from opencheck.bods.statements import make_relationship_statement

CH_TERMS = (
    "https://www.gov.uk/government/publications/"
    "companies-house-accreditation-to-information-fair-traders-scheme/"
    "public-task-copyright-and-crown-copyright"
)
_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"_{name}", _SCRIPTS / f"{name}.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[f"_{name}"] = mod
    spec.loader.exec_module(mod)
    return mod


card = _load("build_dataset_card")
brf = _load("build_rete_file")
demo = _load("rete_demo_queries")

#: The two manifest shapes, trimmed from the published releases.
ESTONIA = {
    "dataset": "estonia-2026-10-25",
    "generated": "2026-10-26T08:04:45+00:00",
    "licence": "CC-BY-4.0 (combined; GLEIF layer CC0-1.0, e-Business Register layer CC-BY-4.0)",
    "statement_counts": {"entity": 74069, "person": 88349, "relationship": 186376},
    "total_statements": 348794,
    "sources": {"gleif": {"watermark": "2026-10-26"}, "ariregister": {"cut": "2026-10-25"}},
}
LAUNDROMAT = {
    "dataset": "azerbaijani-laundromat",
    "stamp": "2026-10-06",
    "generated_at": "2026-10-06T09:00:00+00:00",
    "bods_statement_count": 5056,
    "node_counts": {"relationship": 2546, "entity": 1677, "person": 833},
    "licensing": {
        "headline": "NOT for commercial use — a non-commercial source is included.",
        "commercial_use": "no",
        "warnings": ["Not for commercial use"],
        "per_source": [{"source_id": "gleif", "name": "GLEIF", "license": "CC0-1.0",
                        "terms": {"url": "https://creativecommons.org/publicdomain/zero/1.0/",
                                  "commercial_use": "yes"}}],
    },
    "artefacts": {"rdf": {"file": "azerbaijani-laundromat-2026-10-06.nq.gz",
                          "description": "RDF N-Quads", "quads": 246277}},
}


# ── the dataset card ─────────────────────────────────────────────────────────


def test_both_manifest_shapes_give_the_same_facts() -> None:
    e = card.release_facts(ESTONIA, "dataset-estonia-2026-10-25")
    assert e["title"] == "OpenCheck Estonia dataset"
    assert e["date"] == "2026-10-25"
    assert e["statements"] == 348794
    assert e["licence"] == {"summary": ESTONIA["licence"]}
    assert e["source_dates"] == {"gleif": "2026-10-26", "ariregister": "2026-10-25"}

    lm = card.release_facts(LAUNDROMAT, "dataset-azerbaijani-laundromat-2026-10-06")
    assert lm["dataset"] == "azerbaijani-laundromat"
    assert lm["statements"] == 5056
    assert lm["statements_by_kind"]["person"] == 833
    assert lm["licence"]["commercial_use"] == "no"
    assert lm["licence"]["per_source"][0]["license"] == "CC0-1.0"


def test_the_card_lists_every_asset_and_offers_queries_for_what_is_there() -> None:
    tag = "dataset-azerbaijani-laundromat-2026-10-06"
    base = "azerbaijani-laundromat-2026-10-06"
    c = card.build_card(LAUNDROMAT, tag=tag, assets=[
        f"{base}.bods.jsonl.gz", f"{base}.nq.gz", f"{base}.rete", f"{base}.rete.json",
        "manifest.json", "LICENSES.md", "dataset-card.json",
    ])
    files = {f["name"]: f for f in c["files"]}
    assert files[f"{base}.bods.jsonl.gz"]["record"] is True
    assert not any(f.get("record") for n, f in files.items() if not n.endswith(".bods.jsonl.gz"))
    assert files[f"{base}.nq.gz"]["quads"] == 246277
    assert files[f"{base}.rete"]["url"].endswith(f"/releases/download/{tag}/{base}.rete")
    assert c["licence"]["file"].endswith("/LICENSES.md")
    assert set(c["starter_queries"]) == {"sparql", "sql"}  # no Neo4j or Relate file here
    assert base + ".bods.jsonl.gz" in c["starter_queries"]["sql"][0]["query"]
    assert all(q["query"].startswith("PREFIX bods:") for q in c["starter_queries"]["sparql"])


def test_no_rdf_file_means_no_sparql() -> None:
    c = card.build_card(ESTONIA, tag="dataset-estonia-2026-10-25",
                        assets=["estonia-2026-10-25.jsonl.gz", "estonia-2026-10-25-neo4j.zip"])
    assert set(c["starter_queries"]) == {"cypher", "sql"}


# ── the .rete builder ────────────────────────────────────────────────────────


def test_the_embedded_card_is_read_from_the_manifest() -> None:
    facts = card.release_facts(LAUNDROMAT, "dataset-azerbaijani-laundromat-2026-10-06")
    cf = brf.card_file(facts, source_url="https://x/a.nq.gz", release_url="https://x/tag")
    assert cf["derived_from"] == ["https://x/a.nq.gz"]  # Rete wants a list
    assert cf["license"] == LAUNDROMAT["licensing"]["headline"]
    assert cf["source_date"] == "2026-10-06"
    assert all(isinstance(q, str) for q in cf["example_queries"])  # strings, not objects
    assert "union default graph" in cf["description"]
    assert "experimental" in cf["description"]


def test_rete_info_is_parsed() -> None:
    text = (
        "format version: 0x08\n"
        "format 0x08 — 234264359 bytes, content hash 40925f9b457584f4bb164b731624e5d7\n"
        "  counts       :\n    quad_count: 13873703\n    term_count: 3959008\n"
        "    graph_count: 348794\n"
    )
    assert brf.parse_info(text) == {
        "quad_count": 13873703, "term_count": 3959008, "graph_count": 348794,
        "content_hash": "40925f9b457584f4bb164b731624e5d7", "format_version": "0x08",
    }


def test_quads_are_counted_without_blank_or_comment_lines(tmp_path: Path) -> None:
    p = tmp_path / "x.nq.gz"
    with gzip.open(p, "wt", encoding="utf-8") as fh:
        fh.write("# a comment\n<a> <b> <c> <g> .\n\n<a> <b> <d> <g> .\n")
    assert brf.count_quads(p) == 2


def _fake_rete(tmp_path: Path, quad_count: int) -> str:
    """A stand-in for the CLI: `build` writes a file, `info` reports the count
    given, `sparql` answers one row."""
    one_row = json.dumps({"head": {"vars": ["n"]}, "results": {"bindings": [
        {"n": {"type": "literal", "value": "1"}}]}})
    script = tmp_path / "rete"
    script.write_text(f"""#!/bin/sh
case "$1" in
  --version) echo "rete 0.0.0-test" ;;
  build) while [ "$1" != "-o" ]; do shift; done; echo built > "$2" ;;
  verify) echo ok ;;
  info) printf 'format version: 0x08\\ncontent hash abc123\\n    quad_count: {quad_count}\\n' ;;
  sparql) echo '{one_row}' ;;
esac
""", encoding="utf-8")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return str(script)


def _source(tmp_path: Path) -> Path:
    p = tmp_path / "ds-2026-10-06.nq.gz"
    with gzip.open(p, "wt", encoding="utf-8") as fh:
        fh.write("<a> <b> <c> <g> .\n<a> <b> <d> <g> .\n")
    return p


def test_a_build_writes_the_file_and_its_manifest(tmp_path: Path) -> None:
    out = tmp_path / "ds-2026-10-06.rete"
    m = brf.build(_source(tmp_path), out, manifest=LAUNDROMAT, tag="dataset-ds-2026-10-06",
                  rete=_fake_rete(tmp_path, 2))
    assert out.exists() and not out.with_name(out.name + ".partial").exists()
    written = json.loads((tmp_path / "ds-2026-10-06.rete.json").read_text())
    assert written == m
    assert m["quads"] == 2 and m["rete_version"] == "0.0.0-test"
    assert m["content_hash"] == "abc123"
    assert m["source_url"].endswith("/dataset-ds-2026-10-06/ds-2026-10-06.nq.gz")
    assert len(m["starter_queries"]) == len(card.STARTER_SPARQL)


def test_a_quad_count_that_differs_writes_nothing(tmp_path: Path) -> None:
    out = tmp_path / "ds-2026-10-06.rete"
    with pytest.raises(SystemExit, match="1 quads; the source has 2"):
        brf.build(_source(tmp_path), out, manifest=LAUNDROMAT, tag="dataset-ds-2026-10-06",
                  rete=_fake_rete(tmp_path, 1))
    assert not out.exists()
    assert not out.with_name(out.name + ".partial").exists()
    assert not (tmp_path / "ds-2026-10-06.rete.json").exists()


# ── the round trip ───────────────────────────────────────────────────────────


def _bundle() -> list[dict]:
    a = make_entity_statement(source_id="companies_house", local_id="A", name="A LIMITED")
    b = make_entity_statement(source_id="companies_house", local_id="B", name="B LIMITED")
    p = make_person_statement(source_id="companies_house", local_id="P", full_name="Jane Doe")
    owns = make_relationship_statement(
        source_id="companies_house", local_id="b-owns-a", subject_statement_id=a["recordId"],
        interested_party_statement_id=b["recordId"], interested_party_type="entity",
        interests=[{"type": "shareholding", "directOrIndirect": "direct",
                    "beneficialOwnershipOrControl": False, "share": {"exact": 100}}])
    bo = make_relationship_statement(
        source_id="companies_house", local_id="p-owns-b", subject_statement_id=b["recordId"],
        interested_party_statement_id=p["recordId"],
        interests=[{"type": "shareholding", "directOrIndirect": "direct",
                    "beneficialOwnershipOrControl": True, "share": {"exact": 60}}])
    return [a, b, p, owns, bo]


def test_a_bundle_survives_the_trip_into_a_rete_file(tmp_path: Path) -> None:
    rete = pytest.importorskip("rete_graph")
    bundle = _bundle()
    nq = to_rdf(bundle, fmt="nquads")
    lines = [ln for ln in nq.splitlines() if ln.strip() and not ln.startswith("#")]
    path = tmp_path / "t.rete"
    path.write_bytes(rete.build(nq, "nq"))
    g = rete.open(str(path))
    assert g.stats()["fileLength"] == path.stat().st_size
    runner = demo.Runner(g)

    # Every quad, in one graph per statement.
    (n,) = runner.rows("SELECT (COUNT(*) AS ?n) WHERE { GRAPH ?g { ?s ?p ?o } }")
    assert n["n"] == len(lines)
    graphs = runner.rows("SELECT (COUNT(DISTINCT ?g) AS ?n) WHERE { GRAPH ?g { ?s ?p ?o } }")
    assert graphs[0]["n"] == len(bundle)

    # The licence travels with each statement (Companies House: Crown copyright).
    lic = runner.rows("SELECT ?l (COUNT(*) AS ?n) WHERE { GRAPH ?g { ?s bods:license ?l } }"
                      " GROUP BY ?l")
    assert lic == [{"l": CH_TERMS, "n": len(bundle)}]

    # The starter queries the card ships answer on it.
    for q in card.STARTER_SPARQL:
        assert g.query(q["query"]), q["title"]

    # A chain across statements needs the union default graph, and finds Jane
    # Doe two levels above A LIMITED.
    chain = """
        SELECT ?name WHERE {
          ?a bods:name/bods:fullName "A LIMITED" .
          ?a (^bods:subject/bods:interestedParty)+ ?party .
          ?party a bods:Person ; bods:name/bods:fullName ?name }"""
    assert runner.rows(chain, union=True) == [{"name": "Jane Doe"}]
    assert runner.rows(chain) == []  # standard SPARQL: the default graph is empty
