# The icebug-disk graph file (experimental)

A dataset release (Estonia, the Azerbaijani Laundromat — see
[datasets.md](datasets.md)) can carry a copy of its ownership network in the
**icebug-disk** format: Parquet files laid out as compressed sparse rows
(CSR), which [Icebug](https://pypi.org/project/icebug/) (a NetworKit fork)
loads without a rebuild and which DuckDB, Polars or pandas read as ordinary
tables. It exists for whole-network analysis — components, chain lengths,
cycles, centrality — that is awkward in a graph database and impossible one
lookup at a time.

It is **experimental and a convenience, never the record.** The BODS JSON
Lines file in the same release is canonical, and the release's licence file
covers this file unchanged (the Laundromat release is non-commercial).

From the ticket "Investigate Icebug for graph analysis"; Stephen's decisions
of 3 December 2026 are in the sections below.

## What is in it

`<release>.icebug.zip` unpacks to one folder, `<release>.icebug/`:

| File | Contents |
|---|---|
| `nodes_party.parquet` | One row per **BODS record** — entity, person or unspecified party — with a dense `node_id` (0…N−1, the CSR row), the record's `key` (its `recordId`, as in the release's Neo4j CSV), `label` (Entity / Person / UnspecifiedParty), `statement_id`, `record_id`, `referent_id`, `name`, `kind` (entity or person type, or an unspecified party's reason), `jurisdiction` and `source_id` |
| `indptr_<family>.parquet` | One `ptr` column of N+1 offsets: node *i*'s edges are rows `ptr[i]` to `ptr[i+1]` of the indices file |
| `indices_<family>.parquet` | One row per **interest**, sorted by source node: `target` (a `node_id`), plus `statement_id`, `record_id`, `interest_index`, `interest_type`, `family`, `direct_or_indirect`, `beneficial_ownership_or_control`, `share_exact` / `share_min` / `share_max` and their `_exclusive` flags, `start_date`, `end_date`, `ended`, `interest_ended`, `officer_position`, `source_id` and `not_ownership` |
| `schema.cypher` | The node and relationship tables, for a reader that loads icebug-disk by schema |

An edge runs **from the interested party to the subject** — owner → company,
officer → company — and the families are the release's Neo4j relationship
types: `owns`, `controls`, `manages`, `is_party_to`, `has_other_interest` (a
family with no edges in the release is left out). Addresses, identifiers and
countries are not nodes here; they stay in the BODS file and the Neo4j zip.

Beside the zip, `<release>.icebug.json` records the icebug-format and
bods-neo4j versions, the day ended edges were judged against
(`ended_as_of`), the source file's SHA-256, counts by label and family, the
number of referent groups, and the zip's own SHA-256.

### One node per record, with `referent_id`

A node is one BODS record, so the file is faithful to what was published: a
company GLEIF and the register both describe is two nodes. `referent_id`
groups the records OpenCheck reconciles as one entity (`node_id`s sharing a
`referent_id`), so an analysis can collapse them. Only the LEI and register
numbers join records here: a VAT number is shared by every company in an
Estonian VAT group and would merge different companies (the rule every
OpenCheck merge follows since 3 December 2026 — see
[which identifiers join two records](identifiers.md#which-identifiers-join-two-records)). People are never
merged; a person's `referent_id` is their own `key`.

### What an edge says

- `ended` is true when the relationship record is closed or every interest
  has ended by `ended_as_of`; `interest_ended` is the one interest's own end.
- `officer_position` names a secretary, agent or representative that a
  register types `otherInfluenceOrControl` — a role, not control, though
  bods-neo4j files it under `controls`. Releases built before an adapter
  marked its officers (the Laundromat release of 6 Oct 2026 predates the
  OpenCorporates marking) count them as `controls` with no position.
- `not_ownership` marks GLEIF Level 2 (accounting consolidation) and MEIP
  (group membership) edges, which also sit under `controls`.

## Reading it

With DuckDB, expanding one family's CSR into (source, target) rows:

```python
import duckdb, zipfile, pathlib, tempfile

d = pathlib.Path(tempfile.mkdtemp())
zipfile.ZipFile("estonia-2026-10-25.icebug.zip").extractall(d)
g = next(d.glob("*.icebug"))

edges = duckdb.sql(f"""
  with ptr as (select file_row_number as src, ptr,
                      lead(ptr) over (order by file_row_number) as next
               from read_parquet('{g}/indptr_owns.parquet', file_row_number = true)),
       idx as (select file_row_number as pos, *
               from read_parquet('{g}/indices_owns.parquet', file_row_number = true))
  select p.src as source, i.target, i.interest_type, i.share_exact, i.ended
  from ptr p join idx i on i.pos >= p.ptr and i.pos < p.next
""")
duckdb.sql(f"""
  select n.name, count(*) as holders
  from edges e join '{g}/nodes_party.parquet' n on n.node_id = e.target
  where not e.ended group by n.name order by holders desc limit 10
""").show()
```

With Icebug (`pip install icebug==13.6`, imported as `networkit`). A directed
graph needs **both** CSR directions — NetworKit's PageRank crashes on a graph
built from out-edges alone:

```python
import networkit as nk, numpy as np, pyarrow as pa, pyarrow.parquet as pq

n = pq.read_table(g / "nodes_party.parquet").num_rows
ptr = pq.read_table(g / "indptr_owns.parquet")["ptr"].to_numpy().astype(np.int64)
tgt = pq.read_table(g / "indices_owns.parquet")["target"].to_numpy().astype(np.int64)
src = np.repeat(np.arange(n), np.diff(ptr))

def csr(a, b):
    order = np.lexsort((b, a))
    offsets = np.concatenate([[0], np.cumsum(np.bincount(a, minlength=n))])
    return pa.array(b[order].astype(np.uint64)), pa.array(offsets.astype(np.uint64))

out_ind, out_ptr = csr(src, tgt)
in_ind, in_ptr = csr(tgt, src)
G = nk.graph.Graph.fromCSR(n, True, out_ind, out_ptr, in_ind, in_ptr)
pr = nk.centrality.PageRank(G); pr.run()
```

## The measures script

`backend/scripts/bods_network_measures.py GRAPH.icebug.zip [--json OUT] [--top 10]`
prints, per variant and per node mode, the parties and edges, weakly
connected components and the largest, the longest ownership chain (hops
above a party, a cycle counted as one step), how many parties sit three or
more hops down, how many sit in ownership cycles, and the most central
parties by PageRank and betweenness with the sources behind each.

- **Headline:** `owns` + `controls`, current edges only, officer-marked
  interests left out.
- **Variants:** `with_officers` (adds `manages`), `with_ended` (adds ended
  edges), `without_consolidation` (drops `not_ownership` edges).
- **Modes:** `record` (one node per record) and `referent` (records
  collapsed on `referent_id`). A company two sources describe splits its
  centrality in the first and not the second.
- **Neighbours of a central party** are counted in two kinds, above and
  below: *ownership or control* (an interest a source states) and
  *consolidation* (an edge marked `not_ownership`: GLEIF Level 2 accounting
  consolidation or MEIP group membership). GLEIF Level 2 says a parent
  consolidates a company, never that it owns it, so a bank consolidating 465
  companies is shown with 465 below it by consolidation and none by
  ownership. A pair joined by both kinds counts as ownership or control. The
  JSON keys are `above_ownership_or_control`, `above_consolidation`,
  `below_ownership_or_control` and `below_consolidation`, and each result
  carries `consolidation_only_edges`.

**These measures describe the shape of the data, never anyone's conduct.** A
central party is one many records pass through — a group holding company, a
nominee or corporate-services provider, a register's consolidation hub. They
are never a risk signal: nothing in OpenCheck's risk engine, verdict, signal
counters or narratives reads them, and a test pins that.

Estonia (25 Oct 2026 release) takes about three and a half minutes,
betweenness being most of it; the Laundromat about a second.

## Publishing

`publish-icebug-file.yml` (run by hand with a release tag and its BODS asset)
builds the file with `backend/scripts/build_icebug_dir.py` and adds the zip,
then the manifest, to the release. The script refuses, and nothing is
uploaded, when an edge names a party with no node or a family's edge count
differs from the bods-neo4j CSV. Icebug and icebug-format are installed in
that job only; neither is ever a dependency of the OpenCheck backend.
