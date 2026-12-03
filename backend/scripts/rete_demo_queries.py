"""OpenCheck Estonia RDF demo queries in SPARQL, over a Rete ``.rete`` file.

The SPARQL twin of ``scripts/rdf_demo_queries.py`` (SQL over the N-Quads in
DuckDB) and of ``scripts/estonia_demo_queries.cypher`` (Neo4j): the same
sixteen questions with the same expected numbers, asked of the Estonia
release's ``.rete`` file with no server and no load step. From the ticket
"Investigate Rete for RDF" (step 3).

Usage (from backend/; needs ``pip install rete-graph``, not a backend dependency):

    python3 scripts/rete_demo_queries.py estonia-2026-10-25.rete
    python3 scripts/rete_demo_queries.py \\
        https://github.com/StephenAbbott/opencheck/releases/download/dataset-estonia-2026-10-25/estonia-2026-10-25.rete

A URL is read over HTTP range requests (where the server answers them); each
query prints the bytes and requests it cost, from ``rete-graph``'s own
counters, so the script also measures what querying the hosted file costs.

Every BODS statement is its own named graph, so most queries name the graph
they read (``GRAPH ?g { … }``: standard SPARQL). Two cannot: a chain of
ownership crosses statements, so query 5 fetches the company-to-company
shareholding edges and walks them here, and the benchmark B asks Rete for its
**union default graph** (``union_default_graph=True``), Rete's own option and
not standard SPARQL, under which a triple found in several graphs counts once.

Counting as the SQL does: a Neo4j ``OWNS`` / ``CONTROLS`` / ``MANAGES`` edge
is one interest kind on one relationship statement, so the queries count
distinct (statement, relationship, interest kind) rows and the families are
summed here from the kinds, with the SQL script's family table.

Keeping the three in step: when the dataset is re-issued, re-measure the
Cypher, then change the ``expect=`` values here and in the SQL script in the
same commit.
"""

from __future__ import annotations

import argparse
import sys
import time
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Any

_HERE = Path(__file__).resolve().parent


def _sql_twin() -> Any:
    """``rdf_demo_queries`` for its family tables and names (it imports duckdb
    at the top, so read its constants without running it)."""
    src = (_HERE / "rdf_demo_queries.py").read_text(encoding="utf-8")
    ns: dict[str, Any] = {}
    for name in ("B", "OWNS", "CONTROLS", "MANAGES", "REGISTER", "EXCEPTION_SUFFIX"):
        start = src.index(f"\n{name} = ") + 1
        end = src.index("\n\n", start)
        exec(compile(src[start:end], "rdf_demo_queries.py", "exec"), ns)  # noqa: S102
    return type("Twin", (), ns)


TWIN = _sql_twin()
B = TWIN.B
REGISTER = TWIN.REGISTER
EXCEPTION_SUFFIX = TWIN.EXCEPTION_SUFFIX
FAMILY = {**{k: "OWNS" for k in TWIN.OWNS}, **{k: "CONTROLS" for k in TWIN.CONTROLS},
          **{k: "MANAGES" for k in TWIN.MANAGES}}

PREFIX = f"PREFIX bods: <{B}>\nPREFIX cl: <https://vocab.openownership.org/codelists#>\n"
_INTEGER = "http://www.w3.org/2001/XMLSchema#integer"
_XSD = "http://www.w3.org/2001/XMLSchema#"
_DECIMALS = {_XSD + "decimal", _XSD + "double", _XSD + "float"}


def _kinds(family: str) -> str:
    return " ".join(f"bods:{k}" for k, f in FAMILY.items() if f == family)


def value(term: Any) -> Any:
    """A result term as Python: integers and decimals as numbers, a vocabulary
    IRI as its local name, anything else as its text; unbound as None."""
    if term is None:
        return None
    v = term.value
    if term.kind == "iri":
        return v.rsplit("#", 1)[-1] if "#" in v else v
    if term.datatype == _INTEGER:
        return int(v)
    if term.datatype in _DECIMALS:
        return float(v)
    return v


class Runner:
    def __init__(self, graph: Any) -> None:
        self.g = graph

    def rows(self, sparql: str, *, union: bool = False) -> list[dict[str, Any]]:
        res = self.g.query(PREFIX + sparql, union_default_graph=union)
        return [{k: value(v) for k, v in row.items()} for row in res]

    def timed(
        self, title: str, run: Callable[[], list[tuple[Any, ...]]], *,
        expect: list[tuple[Any, ...]] | None = None,
        check: Callable[[list[tuple[Any, ...]]], bool] | None = None,
    ) -> list[tuple[Any, ...]]:
        before = self.g.stats()
        t0 = time.monotonic()
        rows = run()
        ms = (time.monotonic() - t0) * 1000
        after = self.g.stats()
        read = after["bytes"] - before["bytes"]
        reqs = after["requests"] - before["requests"]
        print(f"\n── {title}  ({ms:,.0f} ms, {read / 1e6:,.1f} MB in {reqs:,} reads)")
        for row in rows[:10]:
            print("  ", row)
        if expect is not None:
            assert rows == expect, f"expected {expect}, got {rows}"
        if check is not None:
            assert check(rows), f"check failed for {title}: {rows[:3]}"
        return rows


# Patterns the queries share. A record's class, source and status are read off
# the statement graph that carries it.
def _record(var: str, cls: str, graph: str, source: str | None = None) -> str:
    src = f' ; bods:source/bods:description "{source}"' if source else ""
    stmt = f"?{graph[1:]}_s"
    return f"GRAPH {graph} {{ {stmt} bods:recordDetails ?{var}{src} . ?{var} a bods:{cls} }}"


_INTEREST_ROWS = """
    GRAPH ?g { ?gs bods:recordDetails ?rel . ?rel a bods:Relationship ;
               bods:subject ?child ; bods:interestedParty ?party ; bods:interest ?i .
               ?i a ?kind . %s }
"""
_CURRENT = "FILTER NOT EXISTS { ?gs a bods:Closed }"
_CLOSED = "?gs a bods:Closed ."

#: GLEIF's record of a company joined to the register's record of it, on the
#: registry code both carry (query 1's join, reused by 2 and 3).
_JOINED = f"""
    GRAPH ?jg {{ ?jgs bods:recordDetails ?grec ; bods:source/bods:description "GLEIF" .
                ?grec a bods:Entity ; bods:identifier ?gi .
                ?gi bods:scheme "EE-ARIREGISTER" ; bods:idString ?code }}
    GRAPH ?ja {{ ?jas bods:recordDetails ?arec ; bods:source/bods:description "{REGISTER}" .
                ?arec a bods:Entity ; bods:identifier ?ai .
                ?ai bods:scheme "EE-ARIREGISTER" ; bods:idString ?code }}
"""

#: The register record ?arec names ?bo, a person, as a beneficial owner.
_NAMED_BO = f"""
    GRAPH ?bg {{ ?bgs bods:recordDetails ?brel . ?brel bods:subject ?arec ;
                bods:interestedParty ?bo ; bods:interest ?bi .
                ?bi a ?bkind ; bods:beneficialOwnershipOrControl true .
                VALUES ?bkind {{ {_kinds("OWNS")} {_kinds("CONTROLS")} }} }}
    GRAPH ?bp {{ ?bps bods:recordDetails ?bo . ?bo a bods:Person }}
"""


def _by_family(rows: list[dict[str, Any]], key: str = "kind") -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        out[FAMILY.get(r[key], r[key])].append(r)
    return out


def _owns_current(q: Runner) -> list[dict[str, Any]]:
    """Current shareholding-family interests into entities: one row per
    (statement, relationship, kind), shares as the SQL reads them."""
    return q.rows(f"""
        SELECT ?g ?rel ?party ?child ?kind (MAX(?ex) AS ?exact) (MAX(?mn) AS ?min)
               (MAX(?mx) AS ?max) WHERE {{
          {_INTEREST_ROWS % _CURRENT}
          VALUES ?kind {{ {_kinds("OWNS")} }}
          OPTIONAL {{ GRAPH ?g {{ ?i bods:shareExact ?ex }} }}
          OPTIONAL {{ GRAPH ?g {{ ?i bods:shareMinimum ?mn }} }}
          OPTIONAL {{ GRAPH ?g {{ ?i bods:shareMaximum ?mx }} }}
          {_record("child", "Entity", "?cg")}
        }} GROUP BY ?g ?rel ?party ?child ?kind""")


def _bounds(r: dict[str, Any]) -> tuple[float | None, float | None]:
    # An unbound variable is absent from Rete's row, not None.
    ex = r.get("exact")
    lo = ex if ex is not None else r.get("min")
    hi = ex if ex is not None else r.get("max")
    return (None if lo is None else float(lo)), (None if hi is None else float(hi))


def _deepest_chains(q: Runner) -> list[tuple[Any, ...]]:
    """Query 5: the SQL's recursive walk, over edges fetched in SPARQL."""
    edges = q.rows(f"""
        SELECT DISTINCT ?party ?child WHERE {{
          {_INTEREST_ROWS % _CURRENT}
          VALUES ?kind {{ {_kinds("OWNS")} }}
          {_record("child", "Entity", "?cg")}
          {_record("party", "Entity", "?pg")}
          FILTER (?party != ?child)
        }}""")
    owned = {r["child"] for r in q.rows(f"""
        SELECT DISTINCT ?child WHERE {{
          {_INTEREST_ROWS % ""}
          VALUES ?kind {{ {_kinds("OWNS")} }}
          {_record("party", "Entity", "?pg")}
        }}""")}
    down: dict[str, list[str]] = defaultdict(list)
    for e in edges:
        down[e["party"]].append(e["child"])
    found: list[tuple[int, list[str]]] = []

    def walk(chain: list[str]) -> None:
        depth = len(chain) - 1
        if depth >= 3:
            found.append((depth, chain))
        if depth >= 10:
            return
        for nxt in down.get(chain[-1], ()):
            if nxt not in chain:
                walk([*chain, nxt])

    sys.setrecursionlimit(max(sys.getrecursionlimit(), 100))
    for top in [p for p in down if p not in owned]:
        for child in down[top]:
            walk([top, child])
    found.sort(key=lambda d: -d[0])
    top5 = found[:5]
    ids = sorted({x for _, chain in top5 for x in chain})
    names = {r["rec"]: r["name"] for r in q.rows(f"""
        SELECT ?rec (MIN(?n) AS ?name) WHERE {{
          VALUES ?rec {{ {" ".join(f"<{x}>" for x in ids)} }}
          GRAPH ?ng {{ ?rec bods:name/bods:fullName ?n }}
        }} GROUP BY ?rec""")} if ids else {}
    return [([names.get(x, x) for x in chain], depth) for depth, chain in top5]


def run_all(q: Runner) -> None:
    # 0. Sanity counts — the records, and the edges as Neo4j counts them.
    q.timed("0a. record counts (expect Entity 74,069; Person 88,349; Relationship 186,376)",
            lambda: [(r["cls"], r["n"]) for r in q.rows("""
        SELECT ?cls (COUNT(*) AS ?n) WHERE {
          GRAPH ?g { ?s bods:recordDetails ?r . ?r a ?cls }
          VALUES ?cls { bods:Entity bods:Person bods:Relationship }
        } GROUP BY ?cls ORDER BY DESC(?n)""")],
            expect=[("Relationship", 186376), ("Person", 88349), ("Entity", 74069)])

    def families() -> list[tuple[Any, ...]]:
        rows = q.rows(f"""
            SELECT ?kind (COUNT(*) AS ?n) WHERE {{
              SELECT DISTINCT ?g ?rel ?kind WHERE {{ {_INTEREST_ROWS % ""} }}
            }} GROUP BY ?kind""")
        totals = {f: sum(r["n"] for r in rs) for f, rs in _by_family(rows).items()}
        return sorted(totals.items(), key=lambda kv: -kv[1])

    q.timed("0b. edges by family (expect OWNS 81,910; CONTROLS 59,007; MANAGES 45,459)",
            families, expect=[("OWNS", 81910), ("CONTROLS", 59007), ("MANAGES", 45459)])

    # 1. The join: GLEIF record ↔ the register's own record, on the registry code.
    def joined() -> list[tuple[Any, ...]]:
        (a,) = q.rows(f"SELECT (COUNT(DISTINCT ?grec) AS ?n) WHERE {{ {_JOINED} }}")
        (b,) = q.rows("""
            SELECT (COUNT(*) AS ?n) WHERE {
              GRAPH ?g { ?s bods:recordDetails ?r ; bods:source/bods:description "GLEIF" .
                         ?r a bods:Entity ; bods:jurisdiction/bods:code "EE" } }""")
        return [(a["n"], b["n"])]

    q.timed("1. LEI companies joined to a register twin (expect 28,729 of 29,246)",
            joined, expect=[(28729, 29246)])

    # 2. Beneficial-owner coverage: a register twin naming at least one BO.
    q.timed("2. LEI companies whose register record names a beneficial owner (expect 25,370)",
            lambda: [(r["n"],) for r in q.rows(
                f"SELECT (COUNT(DISTINCT ?grec) AS ?n) WHERE {{ {_JOINED} {_NAMED_BO} }}")],
            expect=[(25370,)])

    # 3. NATURAL_PERSONS reporting exceptions, and how many the register names an owner for.
    np_exception = f"""
          GRAPH ?g {{ ?rel bods:subject ?grec ; bods:interestedParty ?np ; bods:interest ?i }}
          GRAPH ?ng {{ ?np bods:name/bods:fullName "Natural person(s) {EXCEPTION_SUFFIX}" }}"""

    def natural_persons() -> list[tuple[Any, ...]]:
        (a,) = q.rows(f"SELECT (COUNT(DISTINCT ?grec) AS ?n) WHERE {{ {np_exception} {_JOINED} }}")
        (b,) = q.rows(f"SELECT (COUNT(DISTINCT ?grec) AS ?n) WHERE {{ {np_exception} {_JOINED} "
                      f"{_NAMED_BO} }}")
        return [(a["n"], b["n"])]

    q.timed("3. natural-person exceptions joined to the register / with a named BO "
            "(expect 15,497 / 13,662)", natural_persons, expect=[(15497, 13662)])

    # 4. Where GLEIF's knowledge ends: reporting exceptions by reason.
    q.timed("4. GLEIF reporting exceptions by reason "
            "(expect 31,350 / 14,469 / 11,115 / 527 / 278)", lambda: [
                (r["name"], r["n"]) for r in q.rows(f"""
        SELECT ?name (COUNT(*) AS ?n) WHERE {{
          SELECT DISTINCT ?g ?rel ?kind ?name WHERE {{
            {_INTEREST_ROWS % ""}
            GRAPH ?pg {{ ?pgs bods:recordDetails ?party ; bods:source/bods:description "GLEIF" .
                        ?party bods:name/bods:fullName ?name }}
            FILTER (STRENDS(?name, "{EXCEPTION_SUFFIX}"))
          }} }} GROUP BY ?name ORDER BY DESC(?n)""")],
        expect=[(f"Natural person(s) {EXCEPTION_SUFFIX}", 31350),
                (f"No known controlling person {EXCEPTION_SUFFIX}", 14469),
                (f"Non-consolidating parent {EXCEPTION_SUFFIX}", 11115),
                (f"Parent without an LEI {EXCEPTION_SUFFIX}", 527),
                (f"Undisclosed parent {EXCEPTION_SUFFIX}", 278)])

    # 5. Deepest current shareholding chains between companies.
    q.timed("5. deepest current shareholding chains "
            "(expect several of 7 levels, e.g. … → aktsiaselts TOFTAN)",
            lambda: _deepest_chains(q),
            check=lambda rows: bool(rows) and rows[0][1] == 7
            and any("TOFTAN" in str(r[0][-1]).upper() for r in rows))

    # 6. Cross-border GLEIF consolidation edges (a reporting-exception bridge has
    #    no jurisdiction, and is left out by the join, as in the SQL).
    def cross_border() -> list[tuple[Any, ...]]:
        rows = q.rows(f"""
            SELECT DISTINCT ?g ?rel ?kind ?doi WHERE {{
              {_INTEREST_ROWS % "?i bods:directOrIndirect ?doi ."}
              VALUES ?kind {{ {_kinds("CONTROLS")} }}
              {_record("party", "Entity", "?pg", "GLEIF")}
              {_record("child", "Entity", "?cg", "GLEIF")}
              GRAPH ?pg {{ ?party bods:jurisdiction/bods:code ?pc }}
              GRAPH ?cg {{ ?child bods:jurisdiction/bods:code ?cc }}
              FILTER ((?pc = "EE") != (?cc = "EE"))
            }}""")
        counts: dict[str, int] = defaultdict(int)
        for r in rows:
            counts[str(r["doi"]).lower()] += 1
        return sorted(counts.items())

    q.timed("6. cross-border GLEIF CONTROLS edges by kind (expect direct 156, indirect 169)",
            cross_border, expect=[("direct", 156), ("indirect", 169)])

    # 7. Busiest people on the register's current lists.
    q.timed("7. busiest register people (expect De Silvestri 50, Madissoon 27, Saarepere 21)",
            lambda: [(r["name"], r["n"]) for r in q.rows(f"""
        SELECT ?name (COUNT(DISTINCT ?child) AS ?n) WHERE {{
          {_INTEREST_ROWS % _CURRENT}
          {_record("party", "Person", "?pg", REGISTER)}
          {_record("child", "Entity", "?cg")}
          {{ SELECT ?party (MIN(?fn) AS ?name) WHERE {{
              GRAPH ?ng {{ ?party a bods:Person ; bods:name/bods:fullName ?fn }} }}
            GROUP BY ?party }}
        }} GROUP BY ?name ORDER BY DESC(?n) ?name LIMIT 3""")],
            expect=[("Roberto De Silvestri", 50), ("Annika Madissoon", 27),
                    ("Rando Saarepere", 21)])

    owns: list[dict[str, Any]] = []

    def share_kinds() -> list[tuple[Any, ...]]:
        owns[:] = _owns_current(q)
        groups: dict[str, list[float | None]] = defaultdict(list)
        for r in owns:
            lo, hi = _bounds(r)
            kind = ("no stated share" if lo is None and hi is None
                    else "exact" if lo == hi else "band")
            groups[kind].append((lo + hi) / 2 if lo is not None and hi is not None else None)
        out = []
        for kind, mids in sorted(groups.items(), key=lambda kv: -len(kv[1])):
            known = [m for m in mids if m is not None]
            out.append((kind, len(mids), round(sum(known) / len(known), 1) if known else None))
        return out

    # 9. Share bands → one weight (the Estonian register files exact figures).
    q.timed("9. share kinds on current OWNS edges "
            "(expect exact 41,228, mean ≈ 73.4; no stated share 32,113)", share_kinds,
            expect=[("exact", 41228, 73.4), ("no stated share", 32113, None)])

    # 10. The same holders, two answers — lower and upper bound at 25% and 50%.
    def thresholds() -> list[tuple[Any, ...]]:
        out = []
        for t in (25, 50):
            b = [_bounds(r) for r in owns]
            out.append((t, sum(1 for lo, _ in b if lo is not None and lo >= t),
                        sum(1 for _, hi in b if hi is not None and hi >= t),
                        sum(1 for lo, hi in b if lo is None and hi is None)))
        return out

    q.timed("10. holders at a threshold, lower / upper bound "
            "(expect 25%: 35,042; 50%: 32,364; no gap; from 9's rows)", thresholds,
            expect=[(25, 35042, 35042, 32113), (50, 32364, 32364, 32113)])

    # 11. Ownership history the files do carry: founders no longer holding shares.
    q.timed("11. former founders — closed OWNS edges (expect 8,569 on 6,843 companies)",
            lambda: [(r["n"], r["c"]) for r in q.rows(f"""
        SELECT (COUNT(*) AS ?n) (COUNT(DISTINCT ?child) AS ?c) WHERE {{
          SELECT DISTINCT ?g ?rel ?child ?kind WHERE {{
            {_INTEREST_ROWS % _CLOSED}
            VALUES ?kind {{ {_kinds("OWNS")} }} }} }}""")],
            expect=[(8569, 6843)])

    # RDF-only: the licence travelling with every statement.
    q.timed("R1. statements per licence "
            "(RDF-only; expect CC-BY 203,175 + CC0 145,619 = every statement)",
            lambda: [(r["l"], r["n"]) for r in q.rows("""
        SELECT ?l (COUNT(*) AS ?n) WHERE { GRAPH ?g { ?s bods:license ?l } }
        GROUP BY ?l ORDER BY DESC(?n)""")],
            expect=[("https://creativecommons.org/licenses/by/4.0/", 203175),
                    ("https://creativecommons.org/publicdomain/zero/1.0/", 145619)])

    # RDF-only: named-graph provenance on one deep-chain edge.
    q.timed("R2. provenance of the TOFTAN edge from its named graph (RDF-only)",
            lambda: [(r["source"], r["licence"], r["retrieved"]) for r in q.rows(f"""
        SELECT DISTINCT ?source ?licence ?retrieved WHERE {{
          {_INTEREST_ROWS % _CURRENT}
          VALUES ?kind {{ {_kinds("OWNS")} }}
          GRAPH ?cg {{ ?child bods:name/bods:fullName "aktsiaselts TOFTAN" }}
          GRAPH ?g {{ ?gs bods:license ?licence ;
                         bods:source [ bods:description ?source ; bods:retrievedAt ?retrieved ] }}
        }} LIMIT 3""")],
            check=lambda rows: bool(rows) and all(all(r) for r in rows))

    # Benchmark: a 3-hop upward traversal from every LEI company at once, over
    # ownership and control. Hops cross statements, so this one asks for the
    # union default graph (Rete's option, not standard SPARQL).
    hop = (f"?{{c}} ^bods:subject ?r{{n}} . ?r{{n}} bods:interestedParty ?{{p}} ; "
           f"bods:interest ?i{{n}} . ?i{{n}} a ?k{{n}} . "
           f"VALUES ?k{{n}} {{{{ {_kinds('OWNS')} {_kinds('CONTROLS')} }}}}")
    q.timed("B. 3-hop upward traversal from ALL LEI companies (union default graph)",
            lambda: [(r["n"],) for r in q.rows(f"""
        SELECT (COUNT(*) AS ?n) WHERE {{
          ?start a bods:Entity ; bods:identifier/bods:scheme "XI-LEI" .
          {hop.format(c="start", n=1, p="h1")}
          {hop.format(c="h1", n=2, p="h2")}
          {hop.format(c="h2", n=3, p="h3")}
        }}""", union=True)],
            check=lambda rows: rows[0][0] > 0)

    print("\nall checks passed")


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("rete", help="the .rete file: a local path or an https:// URL")
    args = ap.parse_args(argv)
    try:
        import rete_graph  # type: ignore[import-not-found]
    except ImportError:
        print("rete-graph is not installed: pip install rete-graph", file=sys.stderr)
        raise SystemExit(2) from None
    t0 = time.monotonic()
    graph = rete_graph.open(args.rete)
    print(f"opened {args.rete} in {time.monotonic() - t0:.1f}s")
    run_all(Runner(graph))


if __name__ == "__main__":
    main()
