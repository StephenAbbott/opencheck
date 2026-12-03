"""Whole-network measures over an icebug-disk graph built by
``build_icebug_dir.py``.

    python3 bods_network_measures.py GRAPH.icebug.zip|DIR [--json OUT.json] [--top 10]

Loads the graph into Icebug (the NetworKit fork) through its CSR arrays and
reports, for each named variant and each node mode, the connected
components, how far ownership chains reach, the parties in ownership cycles,
and the most central parties by PageRank and betweenness. From the ticket
"Investigate Icebug for graph analysis"; Stephen's decisions (3 Dec 2026):

* **The headline counts OWNS + CONTROLS edges that are current** — neither
  the relationship nor the interest has ended — and leaves out an
  officer-marked interest (a secretary or agent typed
  ``otherInfluenceOrControl``, which bods-neo4j files under CONTROLS but
  OpenCheck reads as a role). The named variants add officers (MANAGES),
  add ended edges, or drop GLEIF Level 2 / MEIP edges (accounting
  consolidation and group membership, not ownership).
* **Two node modes**: ``record`` (one node per BODS record, the file as
  published) and ``referent`` (records OpenCheck reconciles collapsed on
  ``referent_id``). A company two sources describe splits its centrality in
  the first and not the second; both are reported.
* **Context, never a signal.** A central party is one many records pass
  through — a group holding company, a nominee service, a register's
  consolidation hub. Nothing here is evidence of wrongdoing; nothing here
  reaches ``risk.py``, the verdict or a narrative, and a test pins that
  nothing in the package imports this script.

Needs ``icebug`` (``pip install icebug==13.6``) and ``pyarrow``; neither is a
backend dependency. A directed graph built from out-edges alone crashes
NetworKit's PageRank, so both CSR directions are built here.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

#: What every report says first.
CONTEXT_NOTE = (
    "These measures describe the shape of the published data, not the conduct of "
    "anyone in it. A central party is one that many records pass through: a group "
    "holding company, a nominee or corporate-services provider, or a register's "
    "consolidation hub. Centrality is never evidence of wrongdoing, and OpenCheck "
    "does not use these figures as risk signals."
)

#: What the centrality tables say before their counts.
CONSOLIDATION_NOTE = (
    "Each central party's neighbours are counted in two kinds. Ownership or control "
    "is a shareholding, voting right or other control interest a source states. "
    "Consolidation is GLEIF Level 2 (a parent consolidates the company in its "
    "accounts) or OECD-UNSD MEIP group membership: neither says the parent owns "
    "the company. A pair joined by both kinds counts as ownership or control."
)


@dataclass(frozen=True)
class Variant:
    name: str
    description: str
    families: tuple[str, ...]
    include_ended: bool = False
    include_officers: bool = False
    exclude_not_ownership: bool = False


VARIANTS: tuple[Variant, ...] = (
    Variant("headline", "Current ownership and control (OWNS + CONTROLS), officers left out",
            ("owns", "controls")),
    Variant("with_officers", "The headline plus current officer and board roles (MANAGES)",
            ("owns", "controls", "manages"), include_officers=True),
    Variant("with_ended", "The headline plus ownership and control that has ended",
            ("owns", "controls"), include_ended=True),
    Variant("without_consolidation",
            "The headline without GLEIF Level 2 consolidation and MEIP group membership",
            ("owns", "controls"), exclude_not_ownership=True),
)

MODES: tuple[str, ...] = ("record", "referent")


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------


def graph_dir(path: Path, tmp: Path) -> Path:
    """The directory holding ``nodes_party.parquet``: ``path`` itself, a
    child of it, or the zip unpacked into ``tmp``."""
    if path.is_file():
        with zipfile.ZipFile(path) as zf:
            zf.extractall(tmp)
        path = tmp
    if (path / "nodes_party.parquet").exists():
        return path
    found = sorted(path.glob("*/nodes_party.parquet"))
    if len(found) != 1:
        raise SystemExit(f"no single nodes_party.parquet under {path}")
    return found[0].parent


def load(directory: Path) -> tuple[dict[str, list[Any]], dict[str, dict[str, Any]]]:
    """``(nodes, edges)``: node columns as lists in ``node_id`` order, and per
    family the CSR expanded to ``src`` / ``dst`` arrays plus the edge
    columns the variants read."""
    import numpy as np
    import pyarrow.parquet as pq

    nodes = pq.read_table(directory / "nodes_party.parquet").to_pydict()
    if nodes["node_id"] != list(range(len(nodes["node_id"]))):
        raise SystemExit("node_id is not dense and in order")
    edges: dict[str, dict[str, Any]] = {}
    for indices in sorted(directory.glob("indices_*.parquet")):
        fam = indices.stem.removeprefix("indices_")
        ind = pq.read_table(indices)
        ptr = np.asarray(pq.read_table(directory / f"indptr_{fam}.parquet").column(0), dtype=np.int64)
        src = np.repeat(np.arange(len(ptr) - 1, dtype=np.int64), np.diff(ptr))
        cols = {c: ind.column(c).to_pylist() for c in
                ("ended", "interest_ended", "officer_position", "not_ownership") if c in ind.column_names}
        edges[fam] = {"src": src, "dst": np.asarray(ind.column("target"), dtype=np.int64), **cols}
    return nodes, edges


def select(edges: dict[str, dict[str, Any]], variant: Variant) -> tuple[Any, Any, Any]:
    """The variant's edges as ``(src, dst, consolidation)`` arrays over record
    node ids, ``consolidation`` true on an edge marked ``not_ownership``
    (GLEIF Level 2 accounting consolidation, MEIP group membership)."""
    import numpy as np

    srcs, dsts, cons = [], [], []
    for fam in variant.families:
        e = edges.get(fam)
        if e is None:
            continue
        keep = np.ones(len(e["src"]), dtype=bool)
        if not variant.include_ended:
            keep &= ~np.asarray([bool(x) for x in e.get("ended", [False] * len(keep))])
            keep &= ~np.asarray([bool(x) for x in e.get("interest_ended", [False] * len(keep))])
        if not variant.include_officers:
            keep &= np.asarray([not x for x in e.get("officer_position", [None] * len(keep))])
        not_ownership = np.asarray([bool(x) for x in e.get("not_ownership", [False] * len(keep))],
                                   dtype=bool)
        if variant.exclude_not_ownership:
            keep &= ~not_ownership
        srcs.append(e["src"][keep])
        dsts.append(e["dst"][keep])
        cons.append(not_ownership[keep])
    if not srcs:
        return np.zeros(0, dtype=np.int64), np.zeros(0, dtype=np.int64), np.zeros(0, dtype=bool)
    return np.concatenate(srcs), np.concatenate(dsts), np.concatenate(cons)


def edge_pairs(n: int, src: Any, dst: Any, consolidation: Any) -> tuple[Any, Any, Any, int]:
    """``(src, dst, consolidation_only, self_loops)``: the distinct
    party → party pairs with self-loops left out, and for each pair whether
    every edge behind it is consolidation or group membership. A pair that
    also carries an ownership or control interest is not consolidation-only."""
    import numpy as np

    loops = int((src == dst).sum())
    keep = src != dst
    key = src[keep].astype(np.int64) * n + dst[keep].astype(np.int64)
    pairs = np.unique(key)
    owned = np.unique(key[~consolidation[keep]])
    only = ~np.isin(pairs, owned)
    return pairs // n, pairs % n, only, loops


def neighbour_counts(i: int, src: Any, dst: Any, consolidation_only: Any) -> dict[str, int]:
    """The parties directly above and below party ``i``, split by what
    joins them. GLEIF Level 2 says a parent *consolidates* a child, never
    that it owns it, so a consolidation pair is never counted as an owner or
    a holding (the ticket "Network measures label GLEIF consolidation as
    owners and holdings", 3 Dec 2026)."""
    above, below = dst == i, src == i
    return {
        "above_ownership_or_control": int((above & ~consolidation_only).sum()),
        "above_consolidation": int((above & consolidation_only).sum()),
        "below_ownership_or_control": int((below & ~consolidation_only).sum()),
        "below_consolidation": int((below & consolidation_only).sum()),
    }


def collapse(nodes: dict[str, list[Any]], mode: str) -> tuple[Any, list[int]]:
    """``(mapping, members)``: each record node's id in the mode's graph,
    and for each graph node the record ids it holds (sorted)."""
    import numpy as np

    n = len(nodes["node_id"])
    if mode == "record":
        return np.arange(n, dtype=np.int64), [[i] for i in range(n)]
    ids: dict[str, int] = {}
    mapping = np.empty(n, dtype=np.int64)
    members: list[list[int]] = []
    for i, ref in enumerate(nodes["referent_id"]):
        key = ref or nodes["key"][i]
        if key not in ids:
            ids[key] = len(members)
            members.append([])
        mapping[i] = ids[key]
        members[ids[key]].append(i)
    return mapping, members


# ---------------------------------------------------------------------------
# Measures
# ---------------------------------------------------------------------------


def csr_graph(n: int, src: Any, dst: Any) -> Any:
    """A directed NetworKit graph over ``n`` nodes with both CSR directions
    (out-edges alone segfault PageRank)."""
    import networkit as nk
    import numpy as np
    import pyarrow as pa

    def csr(a: Any, b: Any) -> tuple[Any, Any]:
        order = np.lexsort((b, a))
        counts = np.bincount(a, minlength=n)
        indptr = np.concatenate([[0], np.cumsum(counts)]).astype(np.uint64)
        return pa.array(b[order].astype(np.uint64)), pa.array(indptr)

    out_ind, out_ptr = csr(src, dst)
    in_ind, in_ptr = csr(dst, src)
    return nk.graph.Graph.fromCSR(n, True, out_ind, out_ptr, in_ind, in_ptr)


def _scc(n: int, src: Any, dst: Any) -> Any:
    """Strongly connected component label per node (iterative Tarjan)."""
    import numpy as np

    order = np.argsort(src, kind="stable")
    s_sorted, d_sorted = src[order], dst[order]
    starts = np.searchsorted(s_sorted, np.arange(n + 1))
    index = np.full(n, -1, dtype=np.int64)
    low = np.zeros(n, dtype=np.int64)
    on_stack = np.zeros(n, dtype=bool)
    comp = np.full(n, -1, dtype=np.int64)
    stack: list[int] = []
    counter = 0
    ncomp = 0
    for root in range(n):
        if index[root] != -1:
            continue
        work = [(root, int(starts[root]))]
        index[root] = low[root] = counter
        counter += 1
        stack.append(root)
        on_stack[root] = True
        while work:
            v, pos = work[-1]
            end = int(starts[v + 1])
            if pos < end:
                work[-1] = (v, pos + 1)
                w = int(d_sorted[pos])
                if index[w] == -1:
                    index[w] = low[w] = counter
                    counter += 1
                    stack.append(w)
                    on_stack[w] = True
                    work.append((w, int(starts[w])))
                elif on_stack[w]:
                    low[v] = min(low[v], index[w])
                continue
            work.pop()
            if work:
                u = work[-1][0]
                low[u] = min(low[u], low[v])
            if low[v] == index[v]:
                while True:
                    w = stack.pop()
                    on_stack[w] = False
                    comp[w] = ncomp
                    if w == v:
                        break
                ncomp += 1
    return comp


def depths(n: int, src: Any, dst: Any) -> tuple[Any, Any]:
    """``(depth, cycle_size)`` per node: the most ownership hops above it
    (owner → owned edges followed backwards, a cycle counted as one step),
    and the size of the cycle it sits in (1 when it is in none)."""
    import numpy as np

    comp = _scc(n, src, dst)
    ncomp = int(comp.max()) + 1 if n else 0
    size = np.bincount(comp, minlength=ncomp)
    cs, cd = comp[src], comp[dst]
    keep = cs != cd
    pairs = np.unique(np.stack([cs[keep], cd[keep]], axis=1), axis=0) if keep.any() else np.zeros((0, 2), dtype=np.int64)
    indeg = np.bincount(pairs[:, 1], minlength=ncomp) if len(pairs) else np.zeros(ncomp, dtype=np.int64)
    order = np.argsort(pairs[:, 0], kind="stable") if len(pairs) else np.zeros(0, dtype=np.int64)
    ps, pd = (pairs[order, 0], pairs[order, 1]) if len(pairs) else (pairs[:, 0], pairs[:, 1])
    starts = np.searchsorted(ps, np.arange(ncomp + 1))
    depth_c = np.zeros(ncomp, dtype=np.int64)
    queue = [c for c in range(ncomp) if indeg[c] == 0]
    indeg = indeg.copy()
    while queue:
        c = queue.pop()
        for k in range(int(starts[c]), int(starts[c + 1])):
            t = int(pd[k])
            if depth_c[c] + 1 > depth_c[t]:
                depth_c[t] = depth_c[c] + 1
            indeg[t] -= 1
            if indeg[t] == 0:
                queue.append(t)
    return depth_c[comp], size[comp]


def measure(nodes: dict[str, list[Any]], edges: dict[str, dict[str, Any]],
            variant: Variant, mode: str, top: int) -> dict[str, Any]:
    import networkit as nk
    import numpy as np

    started = time.monotonic()
    mapping, members = collapse(nodes, mode)
    n = len(members)
    rs, rd, rc = select(edges, variant)
    src, dst, cons_only, loops = edge_pairs(n, mapping[rs], mapping[rd], rc)
    touched = np.zeros(n, dtype=bool)
    touched[src] = True
    touched[dst] = True

    g = csr_graph(n, src, dst)
    wcc = nk.components.WeaklyConnectedComponents(g)
    wcc.run()
    comp = np.asarray(wcc.getPartition().getVector(), dtype=np.int64)
    sizes = np.bincount(comp[touched]) if touched.any() else np.zeros(0, dtype=np.int64)
    sizes = sizes[sizes > 0]
    pr = nk.centrality.PageRank(g, tol=1e-9)
    pr.run()
    pagerank = np.asarray(pr.scores())
    bc = (nk.centrality.Betweenness(g, normalized=True) if n <= 400_000
          else nk.centrality.ApproxBetweenness(g, epsilon=0.01))
    bc.run()
    between = np.asarray(bc.scores())
    depth, cycle = depths(n, src, dst)

    def describe(i: int) -> dict[str, Any]:
        recs = members[i]
        first = recs[0]
        return {
            "name": nodes["name"][first],
            "label": nodes["label"][first],
            "jurisdiction": next((nodes["jurisdiction"][r] for r in recs if nodes["jurisdiction"][r]), None),
            "records": len(recs),
            "sources": sorted({s for s in (nodes["source_id"][r] for r in recs) if s}),
            "statement_ids": [nodes["statement_id"][r] for r in recs][:5],
        }

    def ranked(scores: Any) -> list[dict[str, Any]]:
        idx = [i for i in np.argsort(-scores, kind="stable")[: top * 3] if touched[i]][:top]
        return [{**describe(int(i)), "score": float(f"{float(scores[i]):.4g}"),
                 **neighbour_counts(int(i), src, dst, cons_only)}
                for i in idx]

    d = depth[touched]
    return {
        "variant": variant.name,
        "mode": mode,
        "nodes_in_graph": int(n),
        "nodes_with_an_edge": int(touched.sum()),
        "edges": int(len(src)),
        "consolidation_only_edges": int(cons_only.sum()),
        "self_loops_left_out": loops,
        "components": int(len(sizes)),
        "largest_component": int(sizes.max()) if len(sizes) else 0,
        "components_of_two": int((sizes == 2).sum()),
        "longest_chain_hops": int(d.max()) if len(d) else 0,
        "parties_with_3_or_more_hops_above": int((d >= 3).sum()),
        "chain_hops_histogram": {str(k): int(v) for k, v in
                                 zip(*np.unique(d, return_counts=True), strict=True)} if len(d) else {},
        "parties_in_ownership_cycles": int((cycle[touched] > 1).sum()),
        "top_pagerank": ranked(pagerank),
        "top_betweenness": ranked(between),
        "betweenness": "exact" if n <= 400_000 else "approximate (epsilon 0.01)",
        "seconds": round(time.monotonic() - started, 2),
    }


def report(path: Path, top: int = 10) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as td:
        directory = graph_dir(path, Path(td))
        nodes, edges = load(directory)
    results = [measure(nodes, edges, v, m, top) for v in VARIANTS for m in MODES]
    return {
        "graph": path.name,
        "context": CONTEXT_NOTE,
        "variants": {v.name: v.description for v in VARIANTS},
        "modes": {
            "record": "one node per BODS record, as published",
            "referent": "records OpenCheck reconciles (referent_id) collapsed into one node",
        },
        "results": results,
    }


def markdown(rep: dict[str, Any]) -> str:
    lines = [f"# Network measures: {rep['graph']}", "", f"> {rep['context']}", ""]
    lines += ["| Variant | Mode | Parties | Edges | Components | Largest | Longest chain | 3+ hops | In cycles |",
              "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for r in rep["results"]:
        lines.append(
            f"| {r['variant']} | {r['mode']} | {r['nodes_with_an_edge']:,} | {r['edges']:,} | "
            f"{r['components']:,} | {r['largest_component']:,} | {r['longest_chain_hops']} | "
            f"{r['parties_with_3_or_more_hops_above']:,} | {r['parties_in_ownership_cycles']:,} |"
        )
    lines += ["", f"> {CONSOLIDATION_NOTE}"]
    for r in rep["results"]:
        if r["variant"] != "headline":
            continue
        for key, title in (("top_pagerank", "PageRank"), ("top_betweenness", "betweenness")):
            lines += ["", f"## Most central by {title} (headline, {r['mode']})", "",
                      "| Party | Records | Sources | Above: ownership or control "
                      "| Above: consolidation | Below: ownership or control "
                      "| Below: consolidation | Score |",
                      "|---|---:|---|---:|---:|---:|---:|---:|"]
            for t in r[key]:
                name = (t["name"] or f"({t['label']})").replace("|", "\\|")
                lines.append(f"| {name} | {t['records']} | {', '.join(t['sources'])} | "
                             f"{t['above_ownership_or_control']} | {t['above_consolidation']} | "
                             f"{t['below_ownership_or_control']} | {t['below_consolidation']} | "
                             f"{t['score']} |")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("graph", type=Path, help="an .icebug.zip or its unpacked directory")
    ap.add_argument("--json", type=Path, help="write the full report as JSON here")
    ap.add_argument("--top", type=int, default=10)
    args = ap.parse_args(argv)
    try:
        import networkit  # noqa: F401
    except ImportError:
        print("icebug is not installed: pip install icebug==13.6", file=sys.stderr)
        return 2
    rep = report(args.graph, args.top)
    if args.json:
        args.json.write_text(json.dumps(rep, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(markdown(rep))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
