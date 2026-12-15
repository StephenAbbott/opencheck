# Published datasets

OpenCheck is a lookup tool, but some of what it assembles is worth having in
bulk: a whole register, a whole reference database, or every company in one
investigation, run through the same pipeline and written out in every format
the `/export` route offers. Those live as GitHub release assets on this
repository, not on the API, so a conference room, a notebook or a graph
database can use them without a live server behind them.

| Release | What it is | Formats | Licence |
|---|---|---|---|
| [`dataset-estonia-2026-10-25`](https://github.com/StephenAbbott/opencheck/releases/tag/dataset-estonia-2026-10-25) | Every Estonian LEI holder's GLEIF record joined on the registry code to the e-Business Register's own record of it — 348,794 statements, rebuilt from bulk open data by `sweep_estonia.py` (Phase 383). Supersedes [`dataset-estonia-2026-07-04`](https://github.com/StephenAbbott/opencheck/releases/tag/dataset-estonia-2026-07-04) | BODS JSONL · NQuads (licence per statement) · Neo4j CSV with `demo_queries.cypher` · Relate `.rl.gz` · Rete `.rete` (experimental) · `dataset-card.json`; `backend/scripts/rdf_demo_queries.py` (SQL) and `rete_demo_queries.py` (SPARQL) are its RDF twins | CC-BY-4.0 (register) + CC0 (GLEIF) |
| [`meip-bods-2024`](https://github.com/StephenAbbott/opencheck/releases/tag/meip-bods-2024) | The OECD-UNSD MEIP Global Register (31 Dec 2024) as the OECD's own BODS v0.4, packed as the `meip` source's SQLite (Phase 208) | SQLite | OECD terms (attribution) |
| `dataset-azerbaijani-laundromat-<stamp>` | The companies and banks named in the OCCRP *Azerbaijani Laundromat* wire transfers, as curated in [DerwenAI/azeri_laverie](https://github.com/DerwenAI/azeri_laverie), run through OpenCheck's pipeline (Phase 288) | BODS JSONL · NQuads · FollowTheMoney · Senzing · Neo4j CSV · Relate `.rl.gz` · Rete `.rete` (experimental) · `dataset-card.json` · subjects table · signals | **Non-commercial** — the bundle carries CC-BY-NC sources (OpenSanctions, EveryPolitician); see its `LICENSES.md` |

Which tool reads which of these files, and how far each path has been
tested, is in [analysing-opencheck-data.md](analysing-opencheck-data.md).

Operational assets (`psc-graph-latest`, `entity-pages-latest`, `securities-index`,
`chilecompra-index`, `find-tender-index`, `austender-index`, `mtender-index`, `mtender-harvest`, `prozorro-index`, `prozorro-harvest`, `compras-gov-br-index`, `bg-ppa-index`, `dgcp-dominican-index`, `source-health-latest`, `findings-regression-latest`) are
also release assets, but they are the service's own working files, refreshed by
workflows, not datasets for reuse.

## Query the RDF with SPARQL, no server (Rete)

The Estonia and Azerbaijani Laundromat releases also carry the N-Quads as a
[Rete](https://github.com/caviri/rete) file (`….rete`, Apache-2.0): one
immutable file that answers SPARQL in place, from disk or straight from the
release over HTTP range requests, with no triple store, no load step and no
server. `publish-rete-file.yml` builds it from the release's `.nq.gz` with
`backend/scripts/build_rete_file.py` and adds it with a manifest,
`….rete.json` (the Rete version that wrote it, its content hash, the quad,
graph and term counts, and the SHA-256 of both files). The build refuses, and
uploads nothing, when `rete verify` fails, when the quad count differs from
the N-Quads line count, or when a starter query answers nothing.

**A convenience, never the record.** The `.nq.gz` is the RDF record and the
BODS JSON Lines file the record of everything; the release's licence file
covers the `.rete` unchanged. Rete calls itself highly experimental until
version 1.0: its format may change. When it does, only the current release is
rebuilt; an older `.rete` keeps the version its `.rete.json` names, and the
`.nq.gz` beside it can always be rebuilt from.

```python
# pip install rete-graph   (the CLI: the ghcr.io/caviri/rete-cli image)
import rete_graph as rete

g = rete.open("https://github.com/StephenAbbott/opencheck/releases/download/"
              "dataset-azerbaijani-laundromat-2026-10-06/"
              "azerbaijani-laundromat-2026-10-06.rete")   # or a local path
print(g.card()["title"])
q = """PREFIX bods: <https://vocab.openownership.org/terms#>
SELECT ?licence (COUNT(*) AS ?statements)
WHERE { GRAPH ?g { ?s bods:license ?licence } } GROUP BY ?licence"""
for row in g.query(q):
    print(row["licence"].value, row["statements"].value)
print(g.stats())   # bytes and range requests read so far
```

- **Every BODS statement is its own named graph**, so a query names the graph
  it reads (`GRAPH ?g { … }`), as above. A chain of ownership crosses
  statements: ask Rete for its **union default graph**
  (`g.query(q, union_default_graph=True)`, or `rete sparql
  --union-default-graph`), under which the default graph is every named graph
  merged. That is Rete's own option, not standard SPARQL, and a triple found in
  two graphs counts once.
- **Starter queries** come in the file itself (`g.card()`, `rete card`) and in
  the release's `dataset-card.json`: a small JSON description of the release
  (counts, licences, the date of the data, every file, and SPARQL, Cypher and
  SQL starters), generated from its `manifest.json` by
  `backend/scripts/build_dataset_card.py`, so the two cannot disagree.
- `backend/scripts/rete_demo_queries.py` asks the Estonia demo questions in
  SPARQL with the same expected numbers as the Cypher and the DuckDB SQL, and
  prints the bytes and range requests each query read: run it on a local file
  or on the release URL.
- **Not in a browser.** GitHub serves release assets without CORS headers, so
  Rete's web Playground cannot read them; Python, the CLI and R can.
- Measured on 3 Dec 2026 with rete 0.7.10: the Estonia N-Quads (13,873,703
  quads in 348,794 graphs, 3.1 GB unzipped) build in about two minutes to a
  234 MB file, peaking at 3.0 GiB of RAM under a 4,096 MiB budget; the
  Laundromat's 246,277 quads build in four seconds to 3.8 MB.

## The Azerbaijani Laundromat dataset (Phase 288)

`backend/scripts/build_laundromat_dataset.py` builds it. Two steps:

```
cd backend

# 1. Derive the seed (identifiers, names and Paco's class label — nothing else)
#    from the thesaurus. The result is committed as data/laundromat/seed.json so
#    the build is reproducible without his repository.
uv run python scripts/build_laundromat_dataset.py seed \
    --thesaurus /path/to/azeri_laverie/data/thesaurus.json \
    --thesaurus-commit <sha> --out ../data/laundromat/seed.json

# 2. Run the pipeline over the seed (needs the usual API keys in .env) and
#    write every artefact to the output directory.
OPENCHECK_ALLOW_LIVE=true uv run python scripts/build_laundromat_dataset.py build \
    --seed ../data/laundromat/seed.json --out /tmp/laundromat
```

What the build does, and what the bundle therefore is:

- **LEI subjects** run the full lookup pipeline in-process —
  `routers.lookup._lookup_impl`, the call the MCP `opencheck_lookup` tool and
  `/export` make — and then their GLEIF subsidiary network is folded in, deduplicated
  by `statementId` as `GET /export?subsidiaries=true` does.
- **Register subjects** (`GB-COH` company numbers here) run the Phase 182 register
  hop, `routers.expand._register_one_layer`: the one register that owns the scheme,
  its PSC / officer / related-company walk, and the sanctions and PEP name screen
  over everything it returned. An entity with both an LEI and a company number is
  both kinds of subject, and the hop is anchored on its GLEIF node so the register's
  record stitches onto the same node as FullCheck's "+1 layer" would.
- Entities the thesaurus identifies only by a Russian tax id or an Azerbaijani name
  have no register OpenCheck reads, so they are counted in the seed's `skipped` and
  are not in the bundle. The release notes say so.
- The build runs in **three paced passes**: LEI lookups one at a time
  (`--lei-concurrency 1`, `--lei-pause 5`), then each LEI's subsidiary network, then
  register hops. Everything that touches GLEIF shares one process-wide throttle of
  50 calls a minute (GLEIF allows 60 per address); a lookup's anchor costs about
  eight and a bank's subsidiary network one call per child. The first keyed run
  (5 Oct 2026) fetched subsidiaries inline, two lookups at a time, and 21 of 26 LEI
  subjects failed on the resulting 429s while every register hop succeeded. A
  lookup refused as momentary (GLEIF 429/503, lookup budget) is retried after
  `--retry-wait` (70 s), up to `--retries` (2) times; `--skip-subsidiaries` leaves
  the costliest GLEIF calls out altogether.
- Raw results are cached per subject under `<out>/raw/`, so an interrupted run
  resumes, `--retry-degraded` refetches only the subjects that failed, returned
  nothing or had a screen that did not fully run, the subsidiaries pass covers any
  cached lookup that does not have a network yet, and `--assemble-only` rewrites the
  artefacts without fetching. Register hops run one at a time with
  `--register-pause` (default 3 s) because Companies House allows 600 calls per
  five minutes per key and a hop costs about four plus its PSC walk.
- **Partial subsidiary networks are named, not hidden (Phase 293).** The first
  keyed release showed HSBC Holdings and Deutsche Bank with 0 subsidiary children
  and nothing said why (one a pipeline bug, Phase 289; one the GLEIF throttle). The
  subjects table now carries `subsidiaries_partial` and `subsidiaries_note`: `true`
  when GLEIF refused the direct or the ultimate children list or the fetch errored,
  with the error or the list that was refused. A `0` in `subsidiary_children` with
  `subsidiaries_partial=false` means GLEIF lists no children; with `true` it means
  the network was not obtained, and the count is a floor. A partial network adds
  `subsidiaries:partial` to `degraded_checks` and makes the row `degraded`, so the
  manifest's `degraded` count includes it; the manifest also carries
  `subjects.networks` (`fetched`, `partial`, `errored`, `children_total`) and
  `subjects.partial_networks`, and the release notes name them. A list the Golden
  Copy snapshot stood in for counts as obtained (its rows are real; they are not
  live).
- `--retry-subsidiaries` refetches only the cached networks that came back partial
  or errored, logged as `[subsidiaries retry i/n]`, keeping the statements an
  earlier partial fetch added; `--retry-degraded` includes them too. Inside a
  network the per-child direct-parent calls run one at a time
  (`--subsidiary-concurrency 1`; the Subsidiaries tab keeps four), because the
  throttle's bounded wait is what turns a large network into a partial one. After
  a run, `build … --retry-subsidiaries` and re-reading `manifest.json` should show
  `partial: 0`, or name the networks that are still partial.
- Work started by the script has no HTTP client, so it is never charged to the
  Phase 234 lookup budget; the process-wide GLEIF throttle and every adapter's
  outbound-rate scope still apply, and a capped register degrades rather than fails.

The output directory holds, for stamp `YYYY-MM-DD`:

| File | Contents |
|---|---|
| `azerbaijani-laundromat-<stamp>.bods.jsonl.gz` | The merged BODS v0.4 bundle, LEI subjects first, deduplicated by `statementId` |
| `….nq.gz` | The same as NQuads via `bods/rdf.py` — one named graph per statement, `bods:license` on every statement, OpenCheck's signals as `bods:Annotation` in a separate graph |
| `….ftm.jsonl.gz`, `….senzing.jsonl.gz` | FollowTheMoney entities and Senzing JSON records (`bods/ftm.py`, `bods/senzing.py`) |
| `….neo4j.zip` | `bods-neo4j to-csv` output — CSVs plus `import.cypher`; skipped with a warning when the CLI is not installed. Since bods-neo4j `1775533` the script needs APOC Core (list properties are parsed with `apoc.convert.fromJsonList`) |
| `….rl.gz` + `….rl.json` | A Relate graph file of the same graph, gzipped, and its manifest (Relate and bods-neo4j versions, counts, SHA-256). Not written by this script: `publish-relate-file.yml` builds it from the release's BODS file with `build_relate_file.py` and adds it. A convenience; the BODS file is the record |
| `….rete` + `….rete.json`, `dataset-card.json` | The N-Quads as a Rete file and its manifest, and the release's dataset card. Not written by this script: `publish-rete-file.yml` adds them (see "Query the RDF with SPARQL" above). A convenience; the BODS file is the record |
| `….icebug.zip` + `….icebug.json` | An experimental icebug-disk copy of the ownership network (Parquet CSR: one node per BODS record with a `referent_id`, one edge per interest in the Neo4j relationship families) and its manifest. Not written by this script: `publish-icebug-file.yml` builds it with `build_icebug_dir.py` and adds it. For whole-network analysis with `bods_network_measures.py`; see [icebug.md](icebug.md). A convenience; the BODS file is the record |
| `….subjects.csv` | One row per seed subject: kind, identifiers, Paco's class, status (`done` / `stub` / `failed` / `missing`), legal name, jurisdiction, register status, verdict sentence, risk and context codes, statement count, subsidiary counts, which sources answered, and whether any screening check did not fully run |
| `….signals.jsonl` | Every risk and context signal, with the subject key that raised it |
| `manifest.json` | Counts, per-artefact SHA-256, subject status, seed provenance, BODS shape issues, the licence verdict |
| `LICENSES.md` | The same licence notes `/batch-export` writes, over the union of contributing sources |
| `RELEASE_NOTES.md` | A release description with the numbers filled in, for editing before publishing |

Read the manifest before trusting the bundle: a subject with status `failed` or
`missing` contributed nothing, one with `degraded=true` in the subjects table had a
check that did not fully run, and neither is a clean result. Register subjects carry
a register's record and a name screen, not the full source fan-out an LEI subject
gets.

Publishing follows the Estonia recipe: upload the artefacts to a `dataset-…` release,
paste the edited `RELEASE_NOTES.md` as its description, and verify the checksums in
`manifest.json` against the uploaded files. A reassembled multi-part file goes to a
temporary name, is checksummed, and only then renamed over the destination.
