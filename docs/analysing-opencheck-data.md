# Analysing OpenCheck data in other tools

OpenCheck answers one company at a time. To ask a question across a network,
a whole register or an investigation's hundred companies, you take the data
out and load it into a tool built for that kind of question: a graph database,
a graph IDE, a SPARQL store, a notebook or an entity-resolution engine.

This page says which OpenCheck file to take, which tool reads it, and how far
each path has been tested. Two rules hold throughout:

- **The BODS v0.4 statements are the record.** Every other format here is
  derived from them, for convenience. When a derived file and the BODS file
  disagree, the BODS file is right.
- **These tools are for you, not for OpenCheck.** None of them is a
  dependency of the service. Several are commercial, or carry a licence
  OpenCheck would not take on (FalkorDB's server is SSPL). Naming a tool here
  is not an endorsement.

## Where the data comes from

| You want | Take | Where |
|---|---|---|
| One company's ownership network | `GET /export?lei=…&format=…` (or `scheme` + `id` for a company with no LEI), or the Export menu on a report | Any lookup. Formats: `json`, `jsonl`, `zip` (BODS), `xml`, `rdf` (TriG), `cypher`, `csv`, `xlsx`, `gql` (BigQuery), `ftm`, `senzing`, `amlai` |
| The same, from an AI agent | `opencheck_export_bods` on the [MCP server](mcp-server.md) | Returns a download link by default |
| A whole register or investigation | A dataset release | [datasets.md](datasets.md): Estonia (CC BY 4.0 + CC0), the Azerbaijani Laundromat (**non-commercial**) |
| Every LEI and its GLEIF parents, month by month | The BODS series | [bods-series.md](bods-series.md), CC0 |
| What changed today | The daily changes BODS file | [daily-changes.md](daily-changes.md) |

The column-by-column meaning of every export is in the
[data dictionary](data-dictionary.md#exports).

## Choosing a tool by question

| Question | Tool family | File |
|---|---|---|
| Who sits above or below this company, through how many layers? | Property graph database (Cypher) | `cypher` export; a release's `.neo4j.zip` or `.rl.gz` |
| What does the network look like, and how did it change over time? | Graph IDE on top of a graph database | Same as above |
| How connected is the whole register? Where are the cycles, the hubs, the longest chains? | Whole-network analysis | A release's `.icebug.zip` ([icebug.md](icebug.md)) |
| Which statements come from which source, under which licence? | RDF / SPARQL | `rdf` export; a release's `.nq.gz` or `.rete` |
| Are these records the same company or person? | Entity resolution | `senzing` export |
| How do these companies appear in investigative or sanctions data? | FollowTheMoney tools | `ftm` export |
| Anything in a spreadsheet or SQL | Tables | `csv`, `xlsx`; or DuckDB over the BODS JSON Lines |
| Ownership as a property graph in a data warehouse | BigQuery Graph (GQL) | `gql` export |

## Property graph databases (Cypher)

OpenCheck writes two Cypher-shaped graphs, and they differ in shape. The
`cypher` export has one node per party statement and one `OWNS_OR_CONTROLS`
edge per relationship statement, never merged across sources. The release
zips come from [bods-neo4j](https://github.com/StephenAbbott/bods-neo4j) and
have one edge per interest (`OWNS`, `CONTROLS`, `MANAGES`, …) and identifiers
and addresses as nodes. The table comparing them, and the `WHERE` clauses an
honest ownership query needs, are in
[`skills/opencheck-due-diligence/references/graph-queries.md`](../skills/opencheck-due-diligence/references/graph-queries.md).
Read it before writing a query.

| Database | How to load | Tested |
|---|---|---|
| [Neo4j](https://neo4j.com/) 5 | `cypher-shell -f network.cypher`. A release's `import.cypher` needs APOC Core; `bods-neo4j to-cypher` rebuilds it without | The `cypher` export ran as written on Neo4j 5.26 without APOC |
| [Memgraph](https://memgraph.com/) | The `cypher` export with its three `CREATE INDEX` lines removed, or `bods-neo4j to-cypher --dialect memgraph` | A Memgraph pack was built from the Laundromat release in October 2026 |
| [FalkorDB](https://www.falkordb.com/) | The `cypher` export, statement by statement. FalkorDBLite (`pip install falkordblite`) runs it with no server | 2,412 statements of the demo graph loaded with 0 failures in 1.4 s (18 November 2026). FalkorDB's bulk loader against `bods-neo4j to-csv` headers: not yet checked |
| Relate (Neo4j Labs, embedded) | The releases carry a ready `.rl.gz`: gunzip and open | Relate 1.2.0 ran the `cypher` export as written. It sends telemetry by default; turn it off first |
| [LadybugDB](https://ladybugdb.com/) (embedded, file-based) | From a release's `.icebug.zip`: unzip, then in that folder run `lbug -i schema.cypher` (the schema's `storage = '.'` is relative) | **Not yet tested** |

Several of these databases ship an MCP server of their own (FalkorDB's
`query_graph_readonly`, for example). An agent can then use OpenCheck's MCP
server for a sourced lookup on one company, and the database's server for
multi-hop questions over a loaded dataset. OpenCheck's MCP instructions
already point agents at the bulk datasets rather than at looping over
lookups.

## Graph IDEs

A graph IDE does not hold data. It connects to one of the databases above
and adds queries, pictures, dashboards and, increasingly, an AI agent. So the
way into one is the way into its database.

- **[gdotv](https://gdotv.com/)** (commercial; a three-week trial). Version 4.0
  (December 2026) connects to Neo4j, Memgraph, FalkorDB, LadybugDB (as a
  local file), BigQuery Graph, Spanner Graph, Amazon Neptune, JanusGraph and
  others, with Cypher or Gremlin. Two of its features suit ownership data:
  a **timeline** that finds date properties and replays the graph over time,
  which fits the dated statements of the BODS series and the release graphs,
  and a gdotv MCP server for agents. Untested with OpenCheck data so far.
  Whether its timeline reads dates stored as ISO strings, as OpenCheck's
  exports store them, is an open question.
- **Neo4j Browser and Bloom**, **Memgraph Lab** and **the FalkorDB Browser**
  come with their databases.
- **The OpenCheck report itself** draws the ownership graph, with BOVS icons,
  for one company and its expanded network. Use it before reaching for any
  of the above.

## Whole-network analysis

For questions about the shape of a whole register (components, longest
chains, parties in cycles, the most central parties), a database answers
slowly and one lookup at a time does not answer at all. A release's
experimental `.icebug.zip` holds the ownership network as Parquet, and
`backend/scripts/bods_network_measures.py` computes those measures with
[Icebug](https://pypi.org/project/icebug/). The Parquet files also open in
DuckDB, Polars or pandas. See [icebug.md](icebug.md). The measures are
context, never a risk signal.

## RDF and SPARQL

The `rdf` export and a release's `.nq.gz` use Open Ownership's
[BODS RDF vocabulary](https://vocab.openownership.org/). Every statement is
its own named graph, with its licence on it (`bods:license`), and OpenCheck's
signals are annotations in a separate graph. Each company and person also
carries its main name as `rdfs:label`, so viewers that do not follow BODS'
name nodes can show it. A release's `.rete` file runs
SPARQL with no server; see
[datasets.md](datasets.md#query-the-rdf-with-sparql-no-server-rete). Any
triple store that reads N-Quads or TriG takes the same files.

## Entity resolution, investigations and AML systems

- **Senzing** (`senzing`): one JSON record per party, for entity resolution
  against your own data. Each record carries its source's licence.
- **FollowTheMoney** (`ftm`): the data model of OpenSanctions and
  [OpenAleph](https://openaleph.org/), for loading beside investigative
  collections. [bods-ftm](https://github.com/StephenAbbott/bods-ftm)
  converts in both directions.
- **Google AML AI** (`amlai`): AML AI's party tables. Its data model has no
  party-to-party table, so ownership travels as per-party figures and
  synthetic ownership accounts; the zip's README explains the encoding.

## Tables

`csv` (three tables in a zip) and `xlsx` (one sheet per table) carry the
entity, person and ownership-edge tables described in the data dictionary.
For more than one bundle, DuckDB reads the BODS JSON Lines directly, and
Open Ownership's [bodsdata](https://github.com/openownership/bodsdata) tools
flatten BODS into CSV, SQLite, PostgreSQL or Parquet.

### Drawing the tables as a graph: Kineviz.gl

[Kineviz.gl](https://gl.kineviz.com/) is a GPU graph viewer (2D, 3D or on a
map, with a time bar) whose [gl-mcp](https://gl.kineviz.com/docs/manual/gl-mcp/)
server lets an AI assistant build the graph from local CSV files. Add it with
`claude mcp add kineviz-gl -- npx -y @kineviz/gl-mcp` (Node 20+); the canvas
opens at `127.0.0.1:8765` and the rows stay on your machine. Its licence is
**free for non-commercial use only**; any business use needs a written licence
from Kineviz.

The mapping for the three tables of the `csv` export:

```json
{
  "nodes": [
    {"from": "entity_nodes", "id": "record_id", "category": "Entity", "label": "name"},
    {"from": "person_nodes", "id": "record_id", "category": "Person", "label": "name"}
  ],
  "edges": [
    {"from": "ownership_edges", "id": "statement_id",
     "source": {"column": "interested_party"}, "target": {"column": "subject"},
     "relationship": {"column": "interest_types"}, "createMissingNodes": false}
  ]
}
```

- **Key edges on `statement_id`, not `record_id`.** In a bundle of many
  companies one relationship record can appear in more than one statement,
  and gl-mcp drops a row whose id it has already seen.
- **Withheld owners are dropped.** An edge whose `interested_party` is
  `_unspecified_…` has no node row; gl-mcp reports it as an unknown endpoint.
- **Sources are not merged.** GLEIF and the register describe the same
  company under different `record_id`s, so a network can draw as separate
  clusters. That is OpenCheck's rule; gl-mcp's `mergeNodes` can collapse them
  on a key you add, but a merged node keeps one source's values.
- **Dates work as they are.** The time bar reads the ISO strings in
  `interest_start_date` and `interest_end_date`.

Tested 15 December 2026 with gl-mcp 0.19.0: BP p.l.c.'s `csv` export
(`213800LH1BZH3DI6G760`) loaded as 243 nodes and 314 edges, and the three
tables built from the Laundromat release (5,327 statements) as 2,432 nodes and
2,837 edges; centrality measures and the time bar ran on both. The Kineviz
platform (formerly GraphXR) is not yet tested.

## BigQuery Graph (GQL)

The `gql` export is the CSV tables plus a `CREATE PROPERTY GRAPH` statement
and fourteen ISO GQL queries from
[bods-gql](https://github.com/StephenAbbott/bods-gql), written against a
`YOUR_PROJECT.YOUR_DATASET` placeholder. Load the tables into your own Google
Cloud project; OpenCheck holds no credentials for it. A graph IDE that reads
BigQuery Graph (gdotv does) can then draw it.

## What travels with the data

- **Licences.** Each statement names its source, and each export carries the
  licence notes for the sources in it. The Laundromat release and any lookup
  with OpenSanctions or EveryPolitician results are non-commercial (CC BY-NC).
  Pass the notices on, and check them before putting data into a product
  demo.
- **The reading rules.** A graph database applies none of OpenCheck's rules
  for you. Report each source separately and never add shares across
  sources. GLEIF Level 2 is accounting consolidation, not ownership. An ended
  relationship is not current. A name match is not an identity. Each rule has
  to be written into the query; the graph-queries reference shows how.
- **Personal data.** Person statements are personal data. A copy in your own
  database is yours to keep accurate and to delete.
