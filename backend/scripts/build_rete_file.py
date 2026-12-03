"""Build a Rete ``.rete`` RDF file from a dataset release's N-Quads.

    python3 build_rete_file.py SOURCE.nq.gz OUT.rete --manifest manifest.json \
        --tag dataset-estonia-2026-10-25 [--rete PATH] [--memory-budget-mb 4096]

A convenience beside the release's canonical files: one immutable file that
Rete (https://github.com/caviri/rete, Apache-2.0) queries in SPARQL with no
server, locally or over HTTP range requests straight from the GitHub release.
From the ticket "Investigate Rete for RDF"; Stephen's decisions (3 Dec 2026):
host it as a release asset beside the ``.nq.gz``, build the Estonia and
Azerbaijani Laundromat datasets only, and on a format change before Rete 1.0
rebuild only the current release. The ``.nq.gz`` stays the RDF record and the
BODS JSON Lines file the record of everything; Rete calls itself highly
experimental until 1.0.

How it is built, so the file holds exactly the N-Quads it came from:

1. The source's quads are counted (every line that is not blank or a comment)
   and its SHA-256 taken.
2. ``rete build`` runs with a memory budget and an embedded Dataset Card: the
   title, licence, date and starter queries come from the release's
   ``manifest.json`` through ``build_dataset_card``, so the file's card and the
   release's ``dataset-card.json`` say the same thing.
3. ``rete verify`` checks the content hash and every section digest, and
   ``rete info``'s quad count must equal the line count. Every starter query
   must return a row. Any failure writes nothing.
4. ``OUT.json`` beside it records the Rete version, the content hash, the
   counts, the source's SHA-256 and the ``.rete``'s own.

Measured on 3 Dec 2026 with rete 0.7.10: the Estonia release (13,873,703 quads
in 348,794 named graphs) builds in about 2 minutes to 234 MB, peaking at
3.0 GiB of RAM under a 4,096 MiB budget.

Needs the ``rete`` CLI (``--rete`` or ``RETE_BIN``); it is not a backend
dependency. Standard library only.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location(
    "_build_dataset_card", _HERE / "build_dataset_card.py"
)
assert _spec and _spec.loader
card_mod = importlib.util.module_from_spec(_spec)
sys.modules.setdefault("_build_dataset_card", card_mod)
_spec.loader.exec_module(card_mod)

#: Rete's own description of itself, said on every file and manifest.
EXPERIMENTAL = (
    "Rete calls itself highly experimental until version 1.0: its file format "
    "may change, and a file built by one version may need rebuilding for another."
)
UNION_CAVEAT = (
    "Every BODS statement is its own named graph. To follow a chain across "
    "statements, ask Rete for its union default graph (rete sparql "
    "--union-default-graph, or union_default_graph=True in Python): it is Rete's "
    "own option, not standard SPARQL, and it counts a triple found in two graphs once."
)

_INFO_COUNT = re.compile(r"^\s*(quad_count|term_count|graph_count):\s*(\d+)\s*$", re.M)
_INFO_HASH = re.compile(r"content hash ([0-9a-f]+)")
_INFO_FORMAT = re.compile(r"format version:\s*(\S+)")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def count_quads(path: Path) -> int:
    """Statements in an N-Quads file: every line that is not blank or a comment."""
    opener = gzip.open if path.suffix == ".gz" else open
    n = 0
    with opener(path, "rb") as fh:  # type: ignore[operator]
        for line in fh:
            s = line.strip()
            if s and not s.startswith(b"#"):
                n += 1
    return n


def parse_info(text: str) -> dict[str, Any]:
    """The counts, content hash and format version ``rete info`` prints."""
    out: dict[str, Any] = {k: int(v) for k, v in _INFO_COUNT.findall(text)}
    if m := _INFO_HASH.search(text):
        out["content_hash"] = m[1]
    if m := _INFO_FORMAT.search(text):
        out["format_version"] = m[1]
    return out


def card_file(facts: dict[str, Any], *, source_url: str, release_url: str) -> dict[str, Any]:
    """The Dataset Card embedded in the ``.rete``, in Rete's ``--card-file``
    shape. Every fact is the manifest's, through ``release_facts``."""
    licence = facts.get("licence") or {}
    description = "\n\n".join(p for p in (
        f"{facts['title']}: beneficial ownership statements in BODS v0.4 as RDF, "
        "one named graph per statement, from OpenCheck (https://opencheck.world).",
        "Derived from the release's N-Quads file, which is the RDF record; the BODS "
        "JSON Lines file is the record of everything. Read the release's licence "
        "file before reuse.",
        UNION_CAVEAT,
        EXPERIMENTAL,
    ) if p)
    card: dict[str, Any] = {
        "title": facts["title"],
        "description": description,
        "source": release_url,
        "derived_from": [source_url],
        "canonical_url": release_url,
        "publisher": {"name": "OpenCheck"},
        "keywords": ["beneficial ownership", "BODS", "company ownership", facts["dataset"]],
        "example_queries": [q["query"] for q in card_mod.STARTER_SPARQL],
    }
    if licence.get("summary"):
        card["license"] = licence["summary"]
    if facts.get("date"):
        card["source_date"] = card["version"] = facts["date"]
    return card


def _run(args: list[str], what: str) -> str:
    done = subprocess.run(args, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        print(done.stdout[-2000:], done.stderr[-2000:], file=sys.stderr)
        raise SystemExit(f"rete {what} failed ({done.returncode})")
    return done.stdout


def starter_rows(rete: str, path: Path, tmp: Path) -> list[dict[str, Any]]:
    """Run every starter query; each must answer with at least one row."""
    out = []
    for i, q in enumerate(card_mod.STARTER_SPARQL):
        qf = tmp / f"starter-{i}.rq"
        qf.write_text(q["query"], encoding="utf-8")
        started = time.monotonic()
        body = json.loads(_run([rete, "sparql", "--json", "--query-file", str(qf), str(path)],
                               f"sparql ({q['title']})"))
        rows = len(body.get("results", {}).get("bindings", []))
        if rows == 0:
            raise SystemExit(f"starter query {q['title']!r} returned no rows")
        out.append({"title": q["title"], "rows": rows,
                    "seconds": round(time.monotonic() - started, 2)})
    return out


def build(
    source: Path, out: Path, *, manifest: dict[str, Any], tag: str,
    repo: str = card_mod.DEFAULT_REPO, rete: str = "rete", memory_budget_mb: int = 4096,
) -> dict[str, Any]:
    """Build ``out`` from ``source`` and write ``out``'s manifest beside it.
    Raises ``SystemExit`` on any failure, leaving no output behind."""
    facts = card_mod.release_facts(manifest, tag)
    base = f"https://github.com/{repo}/releases/download/{tag}"
    release_url = f"https://github.com/{repo}/releases/tag/{tag}"
    source_url = f"{base}/{source.name}"
    version = _run([rete, "--version"], "--version").strip().removeprefix("rete ").strip()

    quads = count_quads(source)
    partial = out.with_name(out.name + ".partial")
    partial.unlink(missing_ok=True)
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        cf = tmp / "card.json"
        cf.write_text(json.dumps(card_file(facts, source_url=source_url, release_url=release_url),
                                 ensure_ascii=False), encoding="utf-8")
        started = time.monotonic()
        try:
            _run([rete, "build", str(source), "-o", str(partial),
                  "--memory-budget-mb", str(memory_budget_mb), "--card-file", str(cf),
                  "--tmp-dir", str(tmp), "--progress", "plain"], "build")
            build_s = time.monotonic() - started
            _run([rete, "verify", str(partial)], "verify")
            info = parse_info(_run([rete, "info", str(partial)], "info"))
            if info.get("quad_count") != quads:
                raise SystemExit(
                    f"the .rete holds {info.get('quad_count')} quads; the source has {quads} lines"
                )
            starters = starter_rows(rete, partial, tmp)
        except BaseException:
            partial.unlink(missing_ok=True)
            raise
    partial.replace(out)

    manifest_out: dict[str, Any] = {
        "file": out.name,
        "url": f"{base}/{out.name}",
        "format": "Rete RDF file (.rete): query in place with the rete CLI or rete-graph (Python)",
        "rete_version": version,
        "rete_format_version": info.get("format_version"),
        "content_hash": info.get("content_hash"),
        "built_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "build_seconds": round(build_s),
        "memory_budget_mb": memory_budget_mb,
        "dataset": facts["dataset"],
        "release": tag,
        "source_file": source.name,
        "source_url": source_url,
        "source_sha256": sha256(source),
        "quads": quads,
        "graphs": info.get("graph_count"),
        "terms": info.get("term_count"),
        "bytes": out.stat().st_size,
        "sha256": sha256(out),
        "starter_queries": starters,
        "union_default_graph": UNION_CAVEAT,
        "note": (
            "A convenience copy of the release's N-Quads file, which is the RDF record; "
            "the BODS JSON Lines file is the record of everything. Licences: see the "
            f"release's licence file, which applies to this file unchanged. {EXPERIMENTAL}"
        ),
    }
    out.with_name(out.name.removesuffix(".rete") + ".rete.json").write_text(
        json.dumps(manifest_out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    return manifest_out


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("source", type=Path, help="the release's N-Quads file (.nq or .nq.gz)")
    ap.add_argument("out", type=Path, help="the .rete to write")
    ap.add_argument("--manifest", type=Path, required=True, help="the release's manifest.json")
    ap.add_argument("--tag", required=True, help="release tag, e.g. dataset-estonia-2026-10-25")
    ap.add_argument("--repo", default=card_mod.DEFAULT_REPO)
    ap.add_argument("--rete", default=os.environ.get("RETE_BIN", "rete"), help="the rete CLI")
    ap.add_argument("--memory-budget-mb", type=int, default=4096)
    args = ap.parse_args(argv)
    if not args.out.name.endswith(".rete"):
        ap.error("OUT must end .rete")
    m = build(args.source, args.out, manifest=json.loads(args.manifest.read_text("utf-8")),
              tag=args.tag, repo=args.repo, rete=args.rete,
              memory_budget_mb=args.memory_budget_mb)
    print(f"{m['file']}: {m['quads']:,} quads in {m['graphs']:,} graphs, {m['bytes']:,} bytes, "
          f"built in {m['build_seconds']} s (rete {m['rete_version']})")


if __name__ == "__main__":
    main()
