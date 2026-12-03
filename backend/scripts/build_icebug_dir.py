"""Build an icebug-disk graph directory from a BODS dataset release.

    python3 build_icebug_dir.py SOURCE.jsonl[.gz] OUT.icebug.zip [--as-of YYYY-MM-DD]

An experimental output beside the release's canonical files (the BODS JSON
Lines, the Neo4j CSV zip, the Relate file): the ownership network as
`icebug-disk <https://github.com/Ladybug-Memory/icebug-format>`_ — ordinary
Parquet files holding a CSR adjacency (``indices_*`` / ``indptr_*``) plus a
``schema.cypher`` — which Icebug (the NetworKit fork), DuckDB, pandas or any
Parquet reader opens, and LadybugDB mounts. From the ticket "Investigate
Icebug for graph analysis"; Stephen's decisions (3 Dec 2026):

* **A node is one BODS record**, never OpenCheck's reconciliation, so the file
  is the graph the Neo4j zip holds. ``referent_id`` names the record's
  referent group (``integrated_ownership.lookup_canon``: entity statements
  that share a strong identifier), so a reader can collapse records when they
  choose. People are never merged.
* **One node table, ``party``**, holding entities, people and the placeholder
  ``UnspecifiedParty`` nodes bods-neo4j draws for a party BODS cannot name, so
  every edge family shares one dense ``node_id`` space (CSR row ``i`` is node
  ``i``). ``node_id`` is dense because icebug-disk needs integer ids;
  ``key`` keeps bods-neo4j's node key (the statementId).
* **One edge table per bods-neo4j family** (``owns``, ``controls``,
  ``manages``, ``is_party_to``, ``has_other_interest``), one row per interest,
  read from ``bods-neo4j to-csv`` so the families are the Neo4j zip's. Interest
  types are a plain string column: icebug-format writes a list column into
  ``schema.cypher`` as ``STRING``, which does not match.
* An export target, never something OpenCheck runs on (CLAUDE.md, 7 June
  2026): ``icebug-format`` and ``bods-neo4j`` are pinned in the publish
  workflow and are not backend dependencies.

It refuses — and writes nothing — when an edge names a node the node table
lacks (icebug-format drops such edges silently), or when any family's edge
count in the CSR differs from bods-neo4j's row count.

Address, Identifier and Country nodes are left out: they are attributes of a
party, not parties, and would only add spokes to every centrality measure.
The manifest says so.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import zipfile
from collections.abc import Iterator
from datetime import UTC, datetime
from importlib import metadata
from pathlib import Path
from typing import Any

_BACKEND = Path(__file__).resolve().parents[1]
if str(_BACKEND) not in sys.path:
    sys.path.insert(0, str(_BACKEND))

csv.field_size_limit(sys.maxsize)

#: The bods-neo4j node CSVs that hold parties, and the label each carries.
NODE_FILES: dict[str, str] = {
    "entity.csv": "Entity",
    "person.csv": "Person",
    "unspecified_party.csv": "UnspecifiedParty",
}

#: The bods-neo4j relationship families, in the order the tables are written.
FAMILIES: tuple[str, ...] = ("owns", "controls", "manages", "is_party_to", "has_other_interest")

#: The edge columns after ``source`` / ``target``, with their Arrow type
#: names (pinned so a column that is empty in one family keeps its type).
EDGE_COLUMN_TYPES: tuple[tuple[str, str], ...] = (
    ("statement_id", "string"), ("record_id", "string"), ("interest_index", "int64"),
    ("interest_type", "string"), ("family", "string"), ("direct_or_indirect", "string"),
    ("beneficial_ownership_or_control", "bool"), ("share_exact", "float64"),
    ("share_min", "float64"), ("share_min_exclusive", "bool"),
    ("share_max", "float64"), ("share_max_exclusive", "bool"),
    ("start_date", "string"), ("end_date", "string"), ("ended", "bool"),
    ("interest_ended", "bool"), ("officer_position", "string"),
    ("source_id", "string"), ("not_ownership", "bool"),
)

#: The node table's name. Every edge table runs from it to it.
NODE_TABLE = "party"

NOTE = (
    "An experimental copy of the ownership network in the release's BODS file, "
    "as icebug-disk Parquet (CSR). One node per BODS record (referent_id groups "
    "records OpenCheck reconciles); one edge per interest, typed as in the "
    "release's Neo4j zip. Addresses, identifiers and countries are left out. "
    "The BODS JSON Lines file is the canonical record. Network measures computed "
    "from this file describe the shape of the data and are never evidence of "
    "wrongdoing. Licences: see the release's licence file, which applies to this "
    "file unchanged."
)


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def read_bods(path: Path) -> list[dict[str, Any]]:
    opener = gzip.open if path.suffix == ".gz" else open
    out: list[dict[str, Any]] = []
    with opener(path, "rt", encoding="utf-8") as fh:  # type: ignore[operator]
        for line in fh:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def _rows(path: Path) -> Iterator[dict[str, str]]:
    if not path.exists():
        return
    with path.open(encoding="utf-8", newline="") as fh:
        yield from csv.DictReader(fh)


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _float(value: str | None) -> float | None:
    try:
        return float(value) if value not in (None, "") else None
    except ValueError:
        return None


def _bool(value: str | None) -> bool | None:
    if value in ("true", "True"):
        return True
    if value in ("false", "False"):
        return False
    return None


def _num(value: Any) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


def _share_columns(share: dict[str, Any], row: dict[str, str]) -> dict[str, Any]:
    """The interest's share: exact, and its lower and upper bounds with
    whether each is exclusive — from the BODS interest, else bods-neo4j's
    columns."""
    if not share:
        share = {
            "exact": _float(row.get("shareExact")),
            "minimum": _float(row.get("shareMinimum")),
            "maximum": _float(row.get("shareMaximum")),
            "exclusiveMinimum": _float(row.get("shareExclusiveMin")),
            "exclusiveMaximum": _float(row.get("shareExclusiveMax")),
        }
    lo, lo_x = _num(share.get("minimum")), False
    if lo is None and _num(share.get("exclusiveMinimum")) is not None:
        lo, lo_x = _num(share.get("exclusiveMinimum")), True
    hi, hi_x = _num(share.get("maximum")), False
    if hi is None and _num(share.get("exclusiveMaximum")) is not None:
        hi, hi_x = _num(share.get("exclusiveMaximum")), True
    return {
        "share_exact": _num(share.get("exact")),
        "share_min": lo, "share_min_exclusive": lo_x,
        "share_max": hi, "share_max_exclusive": hi_x,
    }


def _party_kind(stmt: dict[str, Any]) -> str | None:
    rd = stmt.get("recordDetails") or {}
    if stmt.get("recordType") == "entity":
        et = rd.get("entityType") or {}
        return _text(et.get("type")) if isinstance(et, dict) else None
    if stmt.get("recordType") == "person":
        return _text(rd.get("personType"))
    return None


def _party_name(stmt: dict[str, Any]) -> str | None:
    rd = stmt.get("recordDetails") or {}
    if stmt.get("recordType") == "entity":
        return _text(rd.get("name"))
    for n in rd.get("names") or []:
        if isinstance(n, dict) and _text(n.get("fullName")):
            return n["fullName"]
    return None


def _jurisdiction(stmt: dict[str, Any]) -> str | None:
    from opencheck.bods import jurisdiction

    j = jurisdiction.read(stmt)
    if isinstance(j, dict):
        return _text(j.get("code")) or _text(j.get("name"))
    return None


def register_identifiers_only(bods: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Entity statements with only their LEIs and register numbers, for the
    referent grouping. A tax number is not one per company: Estonian VAT
    groups file one KMKR number for every member (AS LHV Pank and AS LHV
    Finance share EE100530247), and the reconciler's merge keys take any
    scheme, so on the Estonia release they chained sixteen LHV and Everaus
    companies into one group. Copies; the input is untouched."""
    from opencheck.consistency import _is_register_scheme
    from opencheck.identifiers import classify_lei

    out: list[dict[str, Any]] = []
    for stmt in bods:
        if stmt.get("recordType") != "entity":
            continue
        rd = stmt.get("recordDetails") or {}
        kept = [
            i for i in rd.get("identifiers") or []
            if isinstance(i, dict) and (
                classify_lei(str(i.get("id") or "").strip().upper())
                or ("scheme" in i and _is_register_scheme(str(i.get("scheme") or "")))
            )
        ]
        out.append({**stmt, "recordDetails": {**rd, "identifiers": kept}})
    return out


def node_rows(
    csv_dir: Path, by_id: dict[str, dict[str, Any]], canon: dict[str, str]
) -> list[dict[str, Any]]:
    """The ``party`` table, in ``node_id`` order (the order bods-neo4j wrote
    the node files in: entities, people, unspecified parties)."""
    from opencheck.bods.source_ids import source_id_of

    rows: list[dict[str, Any]] = []
    for name, label in NODE_FILES.items():
        for r in _rows(csv_dir / name):
            # bods-neo4j keys a party on its recordId (one node per record).
            key = r.get("uid") or r.get("recordId") or r.get("statementId") or ""
            stmt = by_id.get(r.get("statementId") or "") if label != "UnspecifiedParty" else None
            sid = (stmt or {}).get("statementId") or (r.get("statementId") if label != "UnspecifiedParty" else None)
            row: dict[str, Any] = {
                "node_id": len(rows),
                "key": key,
                "label": label,
                "statement_id": sid,
                "record_id": (stmt or {}).get("recordId") or r.get("recordId") or None,
                # A placeholder is its own group; a person is never merged.
                "referent_id": canon.get(sid, sid) if label == "Entity" and sid else key,
                "name": _party_name(stmt) if stmt else None,
                "kind": _party_kind(stmt) if stmt else None,
                "jurisdiction": _jurisdiction(stmt) if stmt and label == "Entity" else None,
                "source_id": source_id_of(stmt) if stmt else None,
            }
            if label == "UnspecifiedParty":
                try:
                    extras = json.loads(r.get("extrasJson") or "{}")
                except ValueError:
                    extras = {}
                row["kind"] = _text(extras.get("reason"))
                row["name"] = _text(extras.get("description"))
            rows.append(row)
    return rows


def edge_rows(
    csv_dir: Path, family: str, by_id: dict[str, dict[str, Any]], as_of: str
) -> list[dict[str, Any]]:
    """One family's edges, one row per interest, owner → owned (``source`` /
    ``target`` hold node keys until :func:`build` maps them)."""
    from opencheck.bods.lifecycle import _iso_day, interest_ended, record_closed, statement_lifecycle
    from opencheck.bods.neo4j import NOT_OWNERSHIP_BASIS
    from opencheck.bods.officer_roles import officer_position
    from opencheck.bods.source_ids import source_id_of

    out: list[dict[str, Any]] = []
    life_cache: dict[str, Any] = {}
    for r in _rows(csv_dir / f"{family}.csv"):
        sid = r.get("statementId") or ""
        stmt = by_id.get(sid) or {}
        interests = [i for i in (stmt.get("recordDetails") or {}).get("interests") or []
                     if isinstance(i, dict)]
        try:
            idx = int(r.get("interestIndex") or 0)
        except ValueError:
            idx = 0
        interest = interests[idx] if 0 <= idx < len(interests) and not _bool(r.get("synthetic")) else {}
        if sid not in life_cache:
            life_cache[sid] = statement_lifecycle(stmt, as_of) if stmt else None
        life = life_cache[sid]
        source_id = source_id_of(stmt) if stmt else None
        share = interest.get("share") if isinstance(interest.get("share"), dict) else {}
        out.append({
            "source": r.get("start_key") or "",
            "target": r.get("end_key") or "",
            "statement_id": sid or None,
            "record_id": r.get("recordId") or None,
            "interest_index": idx,
            "interest_type": r.get("bodsInterestType") or None,
            "family": r.get("family") or family.upper(),
            "direct_or_indirect": r.get("directOrIndirect") or None,
            "beneficial_ownership_or_control": _bool(r.get("beneficialOwnershipOrControl")),
            **_share_columns(share, r),
            "start_date": _iso_day(interest.get("startDate")) or _iso_day(r.get("startDate")),
            "end_date": _iso_day(interest.get("endDate")) or _iso_day(r.get("endDate")),
            # The relationship has ended (the graph's rule, Phase 219) …
            "ended": bool(life.ended) if life else False,
            # … or this one interest has, inside a current relationship.
            "interest_ended": bool(interest) and interest_ended(interest, record_closed(stmt), as_of),
            "officer_position": officer_position(interest) if interest else None,
            "source_id": source_id,
            "not_ownership": (source_id or "") in NOT_OWNERSHIP_BASIS,
        })
    return out


def _schema_cypher(families: list[str], tables: dict[str, Any], nodes: Any) -> str:
    from icebug_format.convert_parquet import _arrow_type_to_cypher

    cols = ", ".join(f"{f.name} {_arrow_type_to_cypher(f.type)}" for f in nodes.schema)
    lines = [
        f"CREATE NODE TABLE {NODE_TABLE}({cols}, PRIMARY KEY(node_id)) "
        "WITH (storage = '.', format = 'icebug-disk');"
    ]
    for fam in families:
        props = [f"{f.name} {_arrow_type_to_cypher(f.type)}"
                 for f in tables[fam].schema if f.name != "target"]
        props_str = (", " + ", ".join(props)) if props else ""
        lines.append(
            f"CREATE REL TABLE {fam}(FROM {NODE_TABLE} TO {NODE_TABLE}{props_str}) "
            "WITH (storage = '.', format = 'icebug-disk');"
        )
    return "\n".join(lines) + "\n"


def write_dir(
    out_dir: Path, nodes: list[dict[str, Any]], edges: dict[str, list[dict[str, Any]]]
) -> dict[str, Any]:
    """Write the icebug-disk directory and return the counts. Raises
    ``SystemExit`` when an edge would be dropped."""
    import pyarrow as pa
    from icebug_format import IcebugMemGraph

    EDGE_COLUMNS = [(name, pa.type_for_alias(typ)) for name, typ in EDGE_COLUMN_TYPES]
    from icebug_format.convert_parquet import ICEBUG_DISK_VERSION

    def write(table: pa.Table, path: Path) -> None:
        import pyarrow.parquet as pq

        table = table.replace_schema_metadata({"icebug_disk_version": ICEBUG_DISK_VERSION})
        pq.write_table(table, path, compression="zstd")

    index = {n["key"]: n["node_id"] for n in nodes}
    EDGE_SCHEMA = pa.schema([("source", pa.int64()), ("target", pa.int64()),
                             *[(name, typ) for name, typ in EDGE_COLUMNS]])
    node_table = pa.Table.from_pylist(nodes, schema=pa.schema([
        ("node_id", pa.int64()), ("key", pa.string()), ("label", pa.string()),
        ("statement_id", pa.string()), ("record_id", pa.string()),
        ("referent_id", pa.string()), ("name", pa.string()), ("kind", pa.string()),
        ("jurisdiction", pa.string()), ("source_id", pa.string()),
    ]))
    out_dir.mkdir(parents=True, exist_ok=True)
    write(node_table, out_dir / f"nodes_{NODE_TABLE}.parquet")

    missing: list[str] = []
    written: dict[str, Any] = {}
    counts: dict[str, int] = {}
    for fam, rows in edges.items():
        if not rows:
            continue
        for r in rows:
            for side in ("source", "target"):
                if r[side] not in index:
                    missing.append(f"{fam}: {side} {r[side]!r} (statement {r['statement_id']})")
        if missing:
            continue
        mapped = [{**r, "source": index[r["source"]], "target": index[r["target"]]} for r in rows]
        rel = pa.Table.from_pylist(mapped, schema=EDGE_SCHEMA)
        graph = IcebugMemGraph.from_arrow_tables(node_table, rel, input_sorted=True)
        if graph.indices.num_rows != len(rows):
            raise SystemExit(
                f"{fam}: icebug-format kept {graph.indices.num_rows:,} of {len(rows):,} edges"
            )
        write(graph.indices, out_dir / f"indices_{fam}.parquet")
        write(graph.indptr, out_dir / f"indptr_{fam}.parquet")
        written[fam] = graph.indices
        counts[fam] = graph.indices.num_rows
    if missing:
        raise SystemExit(
            f"{len(missing)} edge(s) name a node the node table lacks, e.g. "
            + "; ".join(missing[:5])
        )
    (out_dir / "schema.cypher").write_text(
        _schema_cypher(list(written), written, node_table), encoding="utf-8"
    )
    return counts


def _bods_neo4j() -> str | None:
    for candidate in (
        Path(sys.executable).parent / "bods-neo4j",
        _BACKEND / ".venv" / "bin" / "bods-neo4j",
    ):
        if candidate.exists():
            return str(candidate)
    return shutil.which("bods-neo4j")


def _version(dist: str) -> str | None:
    try:
        return metadata.version(dist)
    except metadata.PackageNotFoundError:
        return None


def build(source: Path, out: Path, *, as_of: str | None = None,
          csv_dir: Path | None = None) -> dict[str, Any]:
    """Build ``out`` (an ``.icebug.zip``) from ``source`` and write the
    manifest beside it (``.icebug.json``). ``csv_dir`` reuses a ``bods-neo4j
    to-csv`` output already on disk (tests); otherwise the tool is run."""
    from opencheck.bods.lifecycle import today_iso
    from opencheck.integrated_ownership import lookup_canon

    try:
        import icebug_format  # noqa: F401
    except ImportError:
        print("icebug-format is not installed: pip install icebug-format==1.1.0", file=sys.stderr)
        raise SystemExit(2) from None
    as_of = as_of or today_iso()

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        if csv_dir is None:
            cli = _bods_neo4j()
            if cli is None:
                print("bods-neo4j is not installed: pip install "
                      "git+https://github.com/StephenAbbott/bods-neo4j.git", file=sys.stderr)
                raise SystemExit(2)
            jsonl = source
            if source.suffix == ".gz":
                jsonl = tmp / source.stem
                with gzip.open(source, "rb") as src, jsonl.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
            csv_dir = tmp / "csv"
            done = subprocess.run([cli, "to-csv", str(jsonl), "-o", str(csv_dir)],
                                  capture_output=True, text=True, check=False)
            if done.returncode != 0:
                print(done.stdout[-2000:], done.stderr[-2000:], file=sys.stderr)
                raise SystemExit(f"bods-neo4j to-csv failed ({done.returncode})")

        bods = read_bods(source)
        by_id = {s["statementId"]: s for s in bods if isinstance(s.get("statementId"), str)}
        canon = lookup_canon(register_identifiers_only(bods))
        nodes = node_rows(csv_dir, by_id, canon)
        want = {fam: sum(1 for _ in _rows(csv_dir / f"{fam}.csv")) for fam in FAMILIES}
        edges = {fam: edge_rows(csv_dir, fam, by_id, as_of) for fam in FAMILIES}
        graph_dir = tmp / "icebug"
        got = write_dir(graph_dir, nodes, edges)
        bad = [f"{fam}: bods-neo4j {want[fam]:,}, icebug {got.get(fam, 0):,}"
               for fam in FAMILIES if want[fam] != got.get(fam, 0)]
        if bad:
            raise SystemExit("edge counts differ: " + "; ".join(bad))

        out.parent.mkdir(parents=True, exist_ok=True)
        part = out.with_name(out.name + ".part")
        with zipfile.ZipFile(part, "w", zipfile.ZIP_STORED) as zf:  # Parquet is compressed
            for f in sorted(graph_dir.iterdir()):
                zf.write(f, f"{out.name.removesuffix('.zip')}/{f.name}")
        part.replace(out)

    labels: dict[str, int] = {}
    for n in nodes:
        labels[n["label"]] = labels.get(n["label"], 0) + 1
    groups = {n["referent_id"] for n in nodes}
    manifest = {
        "file": out.name,
        "format": "icebug-disk v1 (Parquet CSR + schema.cypher), zipped",
        "icebug_format_version": _version("icebug-format"),
        "bods_neo4j_version": _version("bods-neo4j"),
        "built_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
        "ended_as_of": as_of,
        "source_file": source.name,
        "source_sha256": sha256(source),
        "nodes": len(nodes),
        "nodes_by_label": labels,
        "referent_groups": len(groups),
        "edges": sum(got.values()),
        "edges_by_family": {fam: got[fam] for fam in FAMILIES if fam in got},
        "left_out": "Address, Identifier and Country nodes and their edges",
        "bytes": out.stat().st_size,
        "sha256": sha256(out),
        "note": NOTE,
    }
    out.with_name(out.name.removesuffix(".zip") + ".json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    return manifest


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("source", type=Path, help="the release's BODS JSON Lines file (.jsonl[.gz])")
    ap.add_argument("out", type=Path, help="the .icebug.zip to write")
    ap.add_argument("--as-of", help="the day 'ended' is judged on (default: today, UTC)")
    args = ap.parse_args(argv)
    if not args.out.name.endswith(".icebug.zip"):
        ap.error("OUT must end .icebug.zip")
    manifest = build(args.source, args.out, as_of=args.as_of)
    print(json.dumps({k: v for k, v in manifest.items() if k != "note"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
