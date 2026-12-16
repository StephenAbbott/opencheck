/**
 * `/analyse` — which tool reads which OpenCheck file, and how far each path
 * has been tested (the "Docs: analysing OpenCheck data in output formats"
 * ticket, 8 Dec 2026).
 *
 * The page's content lives here, not in `AnalysePage.tsx`, so the
 * logic-only suite can pin what it claims. Two claims matter most:
 *
 * - **"Tested" is said only where a test was run and recorded.** A tool
 *   carries `tested` only when `docs/analysing-opencheck-data.md` records the
 *   test; `untested: true` says so out loud for a tool named here that nobody
 *   has run yet (gdotv, LadybugDB). Everything else says neither.
 *   `analyse.test.ts` pins the list of tested tools, so adding one means
 *   editing a test, not only a string.
 * - **Every export format lands somewhere.** The Download data section links
 *   to `/analyse#<card id>` for the format the reader picked
 *   (`analyseHref`); `cardForFormat` is total over `ExportFormat`.
 *
 * The GitHub copy (`docs/analysing-opencheck-data.md`) is the long version
 * with load commands for every database; this page is the reader's map.
 */

import type { ExportFormat } from "./api";

export const ANALYSE_PATH = "/analyse";

const REPO = "https://github.com/StephenAbbott/opencheck";
export const ANALYSE_DOC_URL = `${REPO}/blob/main/docs/analysing-opencheck-data.md`;
export const DATASETS_DOC_URL = `${REPO}/blob/main/docs/datasets.md`;
export const RELEASES_URL = `${REPO}/releases`;
export const DATA_DICTIONARY_URL = `${REPO}/blob/main/docs/data-dictionary.md#exports`;
export const GRAPH_QUERIES_URL = `${REPO}/blob/main/skills/opencheck-due-diligence/references/graph-queries.md`;

export interface AnalyseTool {
  name: string;
  url?: string;
  /** How to load the file, in one short sentence. */
  how: string;
  /** What was tested, in words, when a test was run and recorded. */
  tested?: string;
  /** Named here but not yet run with OpenCheck data. */
  untested?: true;
}

export interface AnalyseCard {
  /** The anchor: `/analyse#<id>`. */
  id: string;
  title: string;
  /** The export formats this card covers. */
  formats: readonly ExportFormat[];
  summary: string;
  /** The Download data line: "Opens in …". */
  opensIn: string;
  tools: readonly AnalyseTool[];
}

export const ANALYSE_CARDS: readonly AnalyseCard[] = [
  {
    id: "cypher",
    title: "Cypher",
    formats: ["cypher"],
    summary:
      "One node per party statement and one OWNS_OR_CONTROLS edge per relationship statement, never merged across sources.",
    opensIn: "Neo4j, Memgraph, FalkorDB and graph IDEs such as gdotv",
    tools: [
      {
        name: "Neo4j 5",
        url: "https://neo4j.com/",
        how: "Run it with cypher-shell -f network.cypher. No plugins needed.",
        tested: "Tested on Neo4j 5.26, without APOC",
      },
      {
        name: "FalkorDB",
        url: "https://www.falkordb.com/",
        how: "Run it statement by statement. FalkorDBLite (pip install falkordblite) needs no server.",
        tested: "Tested: 2,412 statements, 0 failures, 18 November 2026",
      },
      {
        name: "Memgraph",
        url: "https://memgraph.com/",
        how: "Remove the export's three CREATE INDEX lines, or rebuild it with bods-neo4j to-cypher --dialect memgraph.",
        tested: "Tested with a Laundromat release pack, October 2026",
      },
      {
        name: "Relate",
        how: "Neo4j Labs' embedded database. It sends telemetry by default: turn it off first.",
        tested: "Tested on Relate 1.2.0",
      },
      {
        name: "gdotv",
        url: "https://gdotv.com/",
        how: "A graph IDE over any of the databases above, with a timeline and its own MCP server. Commercial, with a trial.",
        untested: true,
      },
    ],
  },
  {
    id: "rdf",
    title: "RDF (TriG)",
    formats: ["rdf"],
    summary:
      "Open Ownership's BODS RDF vocabulary. Every statement is its own named graph, with its licence on it.",
    opensIn: "any triple store that reads TriG, for SPARQL queries",
    tools: [
      {
        name: "A triple store",
        how: "Any store that reads TriG or N-Quads takes the file as it is.",
      },
      {
        name: "Rete",
        how: "Each dataset release carries a .rete file that runs SPARQL with no server.",
      },
    ],
  },
  {
    id: "tables",
    title: "CSV and Excel",
    formats: ["csv", "xlsx"],
    summary:
      "Three tables: companies, people and the ownership or control edges between them, described column by column in the data dictionary.",
    opensIn: "spreadsheets, DuckDB, pandas, any SQL database and graph viewers such as Kineviz.gl",
    tools: [
      { name: "Spreadsheets", how: "The Excel file has one sheet per table, and every cell is text." },
      {
        name: "Kineviz.gl",
        url: "https://gl.kineviz.com/",
        how: "Its gl-mcp server lets an AI assistant draw the three tables as a graph in your browser, with a time bar and a map. Key edges on statement_id. Free for non-commercial use only.",
        tested: "Tested with a BP export (243 nodes) and the Laundromat tables (2,432 nodes), 15 December 2026",
      },
      { name: "DuckDB", url: "https://duckdb.org/", how: "Reads the CSV tables, or the BODS JSON Lines directly." },
      {
        name: "bodsdata",
        url: "https://github.com/openownership/bodsdata",
        how: "Open Ownership's tools flatten BODS into CSV, SQLite, PostgreSQL or Parquet.",
      },
    ],
  },
  {
    id: "gql",
    title: "BigQuery GQL",
    formats: ["gql"],
    summary:
      "The CSV tables plus a CREATE PROPERTY GRAPH statement and fourteen ISO GQL queries, for your own Google Cloud project.",
    opensIn: "BigQuery Graph, and graph IDEs that read it",
    tools: [
      {
        name: "BigQuery Graph",
        url: "https://github.com/StephenAbbott/bods-gql",
        how: "Load the tables, then replace the YOUR_PROJECT.YOUR_DATASET placeholder. OpenCheck holds no credentials for it.",
      },
    ],
  },
  {
    id: "senzing",
    title: "Senzing JSON",
    formats: ["senzing"],
    summary: "One record per party, each carrying its source's licence.",
    opensIn: "Senzing, for entity resolution against your own data",
    tools: [{ name: "Senzing", url: "https://senzing.com/", how: "Load the records as a data source." }],
  },
  {
    id: "ftm",
    title: "FollowTheMoney",
    formats: ["ftm"],
    summary: "The data model of OpenSanctions and OpenAleph, for loading beside investigative collections.",
    opensIn: "OpenAleph, the ftm command line and OpenSanctions matching",
    tools: [
      { name: "OpenAleph", url: "https://openaleph.org/", how: "Load the entities into a collection." },
      {
        name: "bods-ftm",
        url: "https://github.com/StephenAbbott/bods-ftm",
        how: "Converts between BODS and FollowTheMoney in both directions.",
      },
    ],
  },
  {
    id: "amlai",
    title: "Google AML AI",
    formats: ["amlai"],
    summary:
      "AML AI's party tables. Its data model has no party-to-party table, so ownership travels as per-party figures and synthetic ownership accounts.",
    opensIn: "Google Cloud's AML AI",
    tools: [{ name: "AML AI", how: "The zip's README explains the encoding before you load it." }],
  },
  {
    id: "bods",
    title: "BODS JSON, JSON Lines, XML and the bundle",
    formats: ["json", "jsonl", "xml", "zip"],
    summary:
      "The record itself, in Beneficial Ownership Data Standard v0.4. Every other file on this page is derived from it.",
    opensIn: "BODS tooling, jq and DuckDB",
    tools: [
      { name: "BODS tooling", url: "https://standard.openownership.org/en/0.4.0/", how: "Validators, visualisers and converters read it unchanged." },
      { name: "jq and DuckDB", how: "JSON Lines has one statement per line, for stream processing." },
    ],
  },
];

/** The card that covers a format. Total over `ExportFormat` (a test pins it). */
export function cardForFormat(format: ExportFormat): AnalyseCard {
  const card = ANALYSE_CARDS.find((c) => c.formats.includes(format));
  if (!card) throw new Error(`No analyse card for ${format}`);
  return card;
}

/** Where the Download data link goes for the format on screen. */
export function analyseHref(format: ExportFormat): string {
  return `${ANALYSE_PATH}#${cardForFormat(format).id}`;
}

/** A known card id from a location hash, else null. */
export function analyseIdFromHash(hash: string): string | null {
  const id = hash.replace(/^#/, "");
  return ANALYSE_CARDS.some((c) => c.id === id) ? id : null;
}

export const ANALYSE_RULES: readonly { title: string; body: string }[] = [
  {
    title: "The BODS v0.4 statements are the record",
    body: "Every other format is derived from them, for convenience. When a derived file and the BODS file disagree, the BODS file is right.",
  },
  {
    title: "These tools are for you, not for OpenCheck",
    body: "None is a dependency of the service. Several are commercial, or carry a licence OpenCheck would not take on. Naming a tool here is not an endorsement.",
  },
];

export const ANALYSE_QUESTIONS: readonly { question: string; family: string; card: string | null; file: string }[] = [
  { question: "Who sits above or below this company, through how many layers?", family: "Property graph database", card: "cypher", file: "Cypher" },
  { question: "What does the network look like, and how did it change over time?", family: "Graph IDE", card: "cypher", file: "Cypher" },
  { question: "Which statements come from which source, under which licence?", family: "RDF and SPARQL", card: "rdf", file: "RDF" },
  { question: "Are these records the same company or person?", family: "Entity resolution", card: "senzing", file: "Senzing JSON" },
  { question: "How do these companies appear in investigative or sanctions data?", family: "FollowTheMoney tools", card: "ftm", file: "FollowTheMoney" },
  { question: "Anything in a spreadsheet or SQL", family: "Tables", card: "tables", file: "CSV or Excel" },
  { question: "Ownership as a property graph in a data warehouse", family: "BigQuery Graph", card: "gql", file: "BigQuery GQL" },
  { question: "How connected is a whole register? Where are the cycles and hubs?", family: "Whole-network analysis", card: null, file: "A dataset release" },
];

/** Whole registers: the dataset releases, not one check's export. */
export const WHOLE_REGISTER_TOOLS: readonly AnalyseTool[] = [
  {
    name: "Icebug",
    url: "https://pypi.org/project/icebug/",
    how: "A release's .icebug.zip holds the ownership network as Parquet; bods_network_measures.py computes components, chains, cycles and central parties. The Parquet also opens in DuckDB, Polars or pandas.",
  },
  {
    name: "Neo4j and Relate",
    how: "A release's .neo4j.zip and ready-made .rl.gz load the whole network as a graph.",
  },
  {
    name: "LadybugDB",
    url: "https://ladybugdb.com/",
    how: "An embedded, file-based database: unzip the .icebug.zip and run lbug -i schema.cypher in that folder.",
    untested: true,
  },
];

export const TRAVELS: readonly { title: string; body: string }[] = [
  {
    title: "Licences",
    body: "Each statement names its source, and each export carries the licence notes for the sources in it. Results from OpenSanctions and EveryPolitician, and the Laundromat release, are non-commercial (CC BY-NC). Pass the notices on.",
  },
  {
    title: "The reading rules",
    body: "A database applies none of OpenCheck's rules for you. Report each source separately and never add shares across sources. GLEIF Level 2 is accounting consolidation, not ownership. An ended relationship is not current. A name match is not an identity.",
  },
  {
    title: "Personal data",
    body: "Person statements are personal data. A copy in your own database is yours to keep accurate and to delete.",
  },
];
