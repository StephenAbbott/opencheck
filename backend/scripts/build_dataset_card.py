"""Write ``dataset-card.json`` for a bulk dataset release.

    python3 build_dataset_card.py MANIFEST.json --tag TAG --assets NAME [NAME ...] \
        [--repo OWNER/NAME] [--out dataset-card.json]

A small, machine-readable description of one dataset release (the Estonia
dataset, the Azerbaijani Laundromat): what is in it, the licence of each
source, how many statements, the date of the data, every file the release
holds, and starter queries in SPARQL, Cypher and SQL. A reader or an agent can
pick it up in one small download before deciding which file to fetch.

From the ticket "Investigate Rete for RDF" (idea 2, Stephen's decision of
3 Dec 2026: in the same change as the ``.rete`` file, generated from the
release's ``manifest.json`` so the two cannot disagree). Every count and every
licence here is read from the manifest; nothing is typed by hand, and a field
the manifest does not carry is left out rather than guessed.

The same facts and the same SPARQL starter queries are embedded in the
``.rete`` file's own Dataset Card by ``build_rete_file.py``, which imports this
module. Standard library only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

CARD_FORMAT = "opencheck-dataset-card"
CARD_FORMAT_VERSION = 1
DEFAULT_REPO = "StephenAbbott/opencheck"

#: A release's title by dataset family (the tag after ``dataset-``, without
#: its date). A family not listed is titled by its name.
TITLES = {
    "estonia": "OpenCheck Estonia dataset",
    "azerbaijani-laundromat": "OpenCheck Azerbaijani Laundromat dataset",
}

_DATE = re.compile(r"(\d{4}-\d{2}-\d{2})$")

#: What each file in a release is, by name ending. ``record`` marks the
#: canonical file; every other file is a convenience derived from it.
FILE_KINDS: tuple[tuple[str, str, str, bool], ...] = (
    (".bods.jsonl.gz", "BODS v0.4 JSON Lines",
     "Every statement, newline-delimited JSON, gzipped. The record.", True),
    (".jsonl.gz", "BODS v0.4 JSON Lines",
     "Every statement, newline-delimited JSON, gzipped. The record.", True),
    (".nq.gz", "N-Quads (BODS RDF)",
     "The same statements as RDF: one named graph per statement, bods:license on every "
     "statement.", False),
    (".rete.json", "JSON",
     "The .rete file's manifest: Rete version, counts, content hash, SHA-256 of the "
     "source N-Quads.", False),
    (".rete", "Rete graph file",
     "The N-Quads as one .rete file, queryable with SPARQL in place over HTTP range "
     "requests (pip install rete-graph). Experimental: the format may change before "
     "Rete 1.0.", False),
    (".rl.json", "JSON", "The .rl file's manifest: Relate and bods-neo4j versions, counts.",
     False),
    (".rl.gz", "Relate graph file, gzipped",
     "The Neo4j graph as one embedded Relate file; gunzip, then relate.connect(path).", False),
    ("-neo4j.zip", "Neo4j CSV",
     "Node and edge CSVs with import.cypher (bods-neo4j layout, needs APOC).", False),
    (".neo4j.zip", "Neo4j CSV",
     "Node and edge CSVs with import.cypher (bods-neo4j layout, needs APOC).", False),
    (".ftm.jsonl.gz", "FollowTheMoney JSON Lines", "FollowTheMoney entities (bods-ftm).", False),
    (".senzing.jsonl.gz", "Senzing JSON Lines",
     "Senzing entity records, each with its source and licence.", False),
    (".signals.jsonl", "JSON Lines", "OpenCheck's risk and context signals, per subject.", False),
    (".subjects.csv", "CSV", "One row per seed subject, with coverage flags.", False),
    ("register-missing.csv", "CSV",
     "LEI holders whose registry code the register's open data does not hold.", False),
    ("manifest.json", "JSON", "How the release was built, with its counts.", False),
    ("LICENSES.md", "Markdown", "The licence of every source in the release.", False),
    ("LICENCES.md", "Markdown", "The licence of every source in the release.", False),
    ("dataset-card.json", "JSON", "This card.", False),
)

_BODS = "PREFIX bods: <https://vocab.openownership.org/terms#>\n"

#: SPARQL starter queries, standard SPARQL 1.1. Every BODS statement is its
#: own named graph, so each pattern sits inside ``GRAPH``. They answer on any
#: OpenCheck release, in any triple store and on the .rete file; the first
#: comment line is the title (Rete's convention for its Dataset Card).
STARTER_SPARQL: tuple[dict[str, str], ...] = (
    {
        "title": "Statements per licence",
        "question": "Under which licence was each statement published?",
        "query": _BODS + (
            "# Statements per licence\n"
            "SELECT ?licence (COUNT(*) AS ?statements)\n"
            "WHERE { GRAPH ?g { ?statement bods:license ?licence } }\n"
            "GROUP BY ?licence ORDER BY DESC(?statements)"
        ),
    },
    {
        "title": "Statements per source",
        "question": "Which source published each statement?",
        "query": _BODS + (
            "# Statements per source\n"
            "SELECT ?source (COUNT(*) AS ?statements)\n"
            "WHERE { GRAPH ?g { ?statement bods:source/bods:description ?source } }\n"
            "GROUP BY ?source ORDER BY DESC(?statements)"
        ),
    },
    {
        "title": "Records by kind",
        "question": "How many entities, people and relationships does the release hold?",
        "query": _BODS + (
            "# Records by kind\n"
            "SELECT ?kind (COUNT(*) AS ?records)\n"
            "WHERE { GRAPH ?g { ?statement bods:recordDetails ?record . ?record a ?kind .\n"
            "  VALUES ?kind { bods:Entity bods:Person bods:Relationship } } }\n"
            "GROUP BY ?kind ORDER BY DESC(?records)"
        ),
    },
    {
        "title": "People most often named as beneficial owners",
        "question": "Which people are recorded as a beneficial owner of the most companies?",
        "query": _BODS + (
            "# People most often named as beneficial owners\n"
            "SELECT ?name (COUNT(DISTINCT ?company) AS ?companies)\n"
            "WHERE {\n"
            "  GRAPH ?g { ?rel bods:interestedParty ?person ; bods:subject ?company ;\n"
            "                  bods:interest ?i . ?i bods:beneficialOwnershipOrControl true }\n"
            "  GRAPH ?h { ?person a bods:Person ; bods:name/bods:fullName ?name }\n"
            "}\n"
            "GROUP BY ?name ORDER BY DESC(?companies) ?name LIMIT 10"
        ),
    },
)

#: A query that only answers with Rete's union-default-graph mode (or a
#: store's equivalent: Jena's tdb:unionDefaultGraph, GraphDB, Virtuoso). In
#: standard SPARQL a property path stays inside one named graph, and every
#: BODS statement is its own graph, so an ownership chain is invisible to it.
#: Not put in the .rete card: a card query runs without the mode.
UNION_MODE_SPARQL: dict[str, str] = {
    "title": "Ownership and control chains (union-default-graph mode only)",
    "question": "How many pairs of parties are linked by a chain of relationships?",
    "query": _BODS + (
        "# Ownership and control chains (union-default-graph mode only)\n"
        "SELECT (COUNT(*) AS ?pairs)\n"
        "WHERE { ?company (^bods:subject/bods:interestedParty)+ ?party }"
    ),
    "note": (
        "Not standard SPARQL: run it with union_default_graph=True (Python), "
        "--union-default-graph (rete CLI) or the Playground's All graphs toggle. "
        "Under the mode a triple held in several graphs counts once."
    ),
}

STARTER_CYPHER: tuple[dict[str, str], ...] = (
    {"title": "Nodes by label",
     "query": "MATCH (n) RETURN labels(n)[0] AS label, count(*) AS n ORDER BY n DESC"},
    {"title": "Edges by type",
     "query": "MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS n ORDER BY n DESC"},
    {"title": "People most often named as beneficial owners",
     "query": ("MATCH (p:Person)-[r:OWNS|CONTROLS]->(e:Entity) "
               "WHERE r.beneficialOwnershipOrControl = true "
               "RETURN p.name AS name, count(DISTINCT e) AS companies "
               "ORDER BY companies DESC, name LIMIT 10")},
)


def starter_sql(bods_file: str) -> list[dict[str, str]]:
    """DuckDB queries over the release's BODS JSON Lines file, as named."""
    src = f"read_json('{bods_file}', format = 'newline_delimited', union_by_name = true)"
    return [
        {"title": "Statements by record type",
         "query": f"SELECT recordType, count(*) AS n FROM {src} GROUP BY 1 ORDER BY 2 DESC"},
        {"title": "Statements per source",
         "query": (f"SELECT source.description AS source, count(*) AS n FROM {src} "
                   "GROUP BY 1 ORDER BY 2 DESC")},
    ]


def _family(dataset: str) -> str:
    return _DATE.sub("", dataset).rstrip("-")


def _date_of(tag: str, manifest: dict[str, Any]) -> str | None:
    if m := _DATE.search(tag):
        return m[1]
    stamp = manifest.get("stamp")
    return stamp if isinstance(stamp, str) else None


def release_facts(manifest: dict[str, Any], tag: str) -> dict[str, Any]:
    """What a card says about a release, read from its manifest. Both manifest
    shapes are read: the Estonia sweep's (``licence``, ``statement_counts``,
    ``total_statements``) and the Laundromat build's (``licensing``,
    ``node_counts``, ``bods_statement_count``)."""
    dataset = str(manifest.get("dataset") or tag.removeprefix("dataset-"))
    family = _family(dataset)
    facts: dict[str, Any] = {
        "dataset": family,
        "title": TITLES.get(family, family),
        "release": tag,
        "date": _date_of(tag, manifest),
        "generated_at": manifest.get("generated_at") or manifest.get("generated"),
    }
    total = manifest.get("total_statements", manifest.get("bods_statement_count"))
    by_kind = manifest.get("statement_counts") or manifest.get("node_counts")
    if total is not None:
        facts["statements"] = total
    if by_kind:
        facts["statements_by_kind"] = dict(by_kind)
    if by_source := manifest.get("statements_by_source"):
        facts["statements_by_source"] = dict(by_source)

    licensing = manifest.get("licensing")
    licence: dict[str, Any] = {}
    if isinstance(licensing, dict):
        licence["summary"] = licensing.get("headline")
        for key in ("commercial_use", "attribution_required", "share_alike"):
            if key in licensing:
                licence[key] = licensing[key]
        if warnings := licensing.get("warnings"):
            licence["warnings"] = list(warnings)
        licence["per_source"] = [
            {k: v for k, v in (
                ("source_id", p.get("source_id")), ("name", p.get("name")),
                ("license", p.get("license")),
                ("url", (p.get("terms") or {}).get("url")),
                ("commercial_use", (p.get("terms") or {}).get("commercial_use")),
            ) if v is not None}
            for p in licensing.get("per_source") or []
        ]
    elif isinstance(manifest.get("licence"), str):
        licence["summary"] = manifest["licence"]
    if licence.get("summary") is None:
        licence.pop("summary", None)
    facts["licence"] = licence

    cuts = {
        name: src.get("cut") or src.get("watermark")
        for name, src in (manifest.get("sources") or {}).items()
        if isinstance(src, dict) and (src.get("cut") or src.get("watermark"))
    }
    if cuts:
        facts["source_dates"] = cuts
    return facts


def _artefacts(manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The manifest's own file descriptions (the Laundromat's ``artefacts``),
    by file name."""
    out: dict[str, dict[str, Any]] = {}
    for art in (manifest.get("artefacts") or {}).values():
        if isinstance(art, dict) and art.get("file"):
            out[str(art["file"])] = art
    return out


def describe_file(name: str) -> tuple[str, str, bool] | None:
    for suffix, fmt, what, record in FILE_KINDS:
        if name == suffix or name.endswith(suffix):
            return fmt, what, record
    return None


def files(names: Iterable[str], manifest: dict[str, Any], base_url: str) -> list[dict[str, Any]]:
    arts = _artefacts(manifest)
    out = []
    for name in sorted(set(names)):
        kind = describe_file(name)
        entry: dict[str, Any] = {"name": name, "url": f"{base_url}/{name}"}
        if kind:
            entry["format"], entry["description"], record = kind
            if record:
                entry["record"] = True
        if art := arts.get(name):
            if art.get("description"):
                entry["description"] = art["description"]
            for key in ("bytes", "sha256", "quads"):
                if key in art:
                    entry[key] = art[key]
        out.append(entry)
    return out


def build_card(
    manifest: dict[str, Any], *, tag: str, assets: Iterable[str],
    repo: str = DEFAULT_REPO, manifest_sha256: str | None = None,
) -> dict[str, Any]:
    assets = [a for a in assets if a]
    facts = release_facts(manifest, tag)
    base = f"https://github.com/{repo}/releases/download/{tag}"
    listed = files(assets, manifest, base)
    licence_file = next((a for a in assets if a in ("LICENSES.md", "LICENCES.md")), None)
    if licence_file:
        facts["licence"]["file"] = f"{base}/{licence_file}"
    bods = next((f["name"] for f in listed if f.get("record")), None)
    has_rdf = any(a.endswith(".nq.gz") for a in assets)
    has_rete = any(a.endswith(".rete") for a in assets)
    queries: dict[str, Any] = {}
    if has_rdf or has_rete:
        queries["sparql"] = [
            {"title": q["title"], "question": q["question"], "query": q["query"]}
            for q in STARTER_SPARQL
        ] + [dict(UNION_MODE_SPARQL)]
    if any(a.endswith("neo4j.zip") or a.endswith(".rl.gz") for a in assets):
        queries["cypher"] = [dict(q) for q in STARTER_CYPHER]
    if bods:
        queries["sql"] = starter_sql(bods)
    card: dict[str, Any] = {
        "format": CARD_FORMAT,
        "format_version": CARD_FORMAT_VERSION,
        **facts,
        "release_url": f"https://github.com/{repo}/releases/tag/{tag}",
        "files": listed,
        "starter_queries": queries,
        "generated_from": {"file": "manifest.json", "url": f"{base}/manifest.json"},
        "card_built_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "note": (
            "Generated from the release's manifest.json by "
            "backend/scripts/build_dataset_card.py; nothing here is typed by hand. The "
            "BODS JSON Lines file is the record; every other file is derived from it. "
            "Licences: read the licence file before reuse."
        ),
    }
    if manifest_sha256:
        card["generated_from"]["sha256"] = manifest_sha256
    return card


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("manifest", type=Path, help="the release's manifest.json")
    ap.add_argument("--tag", required=True, help="release tag, e.g. dataset-estonia-2026-10-25")
    ap.add_argument("--assets", nargs="+", required=True, help="every asset name on the release")
    ap.add_argument("--repo", default=DEFAULT_REPO)
    ap.add_argument("--out", type=Path, default=Path("dataset-card.json"))
    args = ap.parse_args(argv)
    raw = args.manifest.read_bytes()
    card = build_card(
        json.loads(raw), tag=args.tag, assets=[*args.assets, "dataset-card.json"],
        repo=args.repo, manifest_sha256=hashlib.sha256(raw).hexdigest(),
    )
    args.out.write_text(json.dumps(card, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"{args.out}: {len(card['files'])} files, "
          f"{sum(len(v) for v in card['starter_queries'].values())} starter queries")


if __name__ == "__main__":
    main()
