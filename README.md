<img width="898" height="331" alt="image" src="https://github.com/user-attachments/assets/cd7bea0c-ff06-4508-84d4-e420dba345fa" />

# OpenCheck

Customer due diligence risk checks powered by the Legal Entity Identifier (LEI), open data and open standards - including the [Beneficial Ownership Data Standard](https://standard.openownership.org/en/0.4.0/) (BODS). 

Try the demo at **https://opencheck.world/**

## What is OpenCheck?

You paste in a [Legal Entity Identifier](https://www.gleif.org/en/about-lei/introducing-the-legal-entity-identifier-lei). OpenCheck queries [GLEIF](https://www.gleif.org/) first, derives every cross-source identifier it can (UK Companies House number, Norwegian organisation number, Irish company registration number, Finnish Y-tunnus, Latvian registration number, Lithuanian entity code, Bulgarian ЕИК, Ukrainian EDRPOU code, Estonian registry code, Czech IČO, Polish KRS number, Austrian Firmenbuchnummer, Slovak IČO, French SIREN, Dutch KvK number, Swedish organisation number, Swiss UID, Canadian corporation number, Belgian enterprise number, Danish CVR number, New York DOS ID, Florida document number, Pennsylvania filing number, Connecticut business ID, Colombian NIT, Mongolian register number, Croatian MBS, Maltese registration number, Moldovan IDNO, Serbian matični broj, Hong Kong Business Registration Number, Taiwanese Unified Business Number, Korean business and corporate registration numbers, Israeli corporate number, Slovenian registration number, English and Welsh charity number, Northern Irish charity number, Japanese corporate number, Spanish register sheet (by name), Argentine CUIT, Peruvian RUC, Chilean RUT, Singapore Unique Entity Number, Brazilian CNPJ, Dominican RNC, New Zealand company number, Australian ACN/ABN (ASIC and ABR), Quebec enterprise number (NEQ), Indian CIN, OpenCorporates ID, Wikidata Q-ID, and more), and uses those bridges to fan out across 90 national and international corporate data sources.

Everything maps into [BODS v0.4](https://standard.openownership.org/en/0.4.0/). Cross-source links and risk signals are computed deterministically, and the whole bundle is one click away from a downloadable export (JSON / JSONL / XML / CSV / Excel / ZIP, plus [Senzing JSON](https://www.senzing.com/docs/entity_specification/) entity records for entity resolution, [FollowTheMoney](https://followthemoney.tech/) entities for OpenSanctions / OpenAleph investigative workflows, a [BigQuery property-graph](https://cloud.google.com/bigquery/docs/property-graphs) package queryable with GQL, [Google AML AI](https://docs.cloud.google.com/financial-services/anti-money-laundering/docs/reference/schemas/aml-input-data-model) input tables, a [Neo4j Cypher](https://neo4j.com/docs/cypher-manual/current/) script, and [BODS RDF](https://vocab.openownership.org/pages/4_convertingdata.html) as TriG for linked-data and SPARQL workflows).

The structural risk signals report the elements due-diligence standards use to judge ownership complexity — intermediate ownership layers *above the subject*, trusts and arrangements on the chain, nominees, and entities in FATF- or EU-listed high-risk jurisdictions — plus an advisory where withheld parties meet layered ownership. They assert no regulatory threshold; [docs/risk-signals.md](docs/risk-signals.md#regulatory-crosswalk) maps them to the EU AMLA customer due diligence standards (final draft, September 2026) and other frameworks.

## Status

**Latest: Phase 890** — The PDF, HTML and Markdown reports now end with "About this check", which gives the time of the check and one row per source asked, with its result, the time it was read, a link and its licence; they also set out the owners each source names side by side and name the related parties that were not screened, and a saved report downloads as one ZIP for your records.

→ [Full development history](docs/status.md)

## Quick start

The backend ships with cache-first dispatch: in stub mode (no API keys, no `OPENCHECK_ALLOW_LIVE`) every adapter returns deterministic placeholder data. Live mode is opt-in per source via env vars.

### Docker

```bash
cp .env.example .env
docker compose up --build
```

- Frontend: <http://localhost:5173>
- Backend: <http://localhost:8000> (OpenAPI docs at `/docs`)

### Local (without Docker)

Backend:

```bash
cd backend
uv sync
uv run uvicorn opencheck.app:app --reload --port 8000
```

Frontend:

```bash
cd frontend
npm install
npm run dev
```

The BOVS icons and country-flag SVGs are committed under `frontend/public/`, so the dev server needs no extra build step.

## Documentation

| Page | Contents |
|------|----------|
| [How it works](docs/how-it-works.md) | Step-by-step lookup flow, per-adapter detail, Open Ownership BODS bundles, API surface, project structure |
| [Dates](docs/dates.md) | The four date clocks, which sources supply a declaration date, how precision is recorded |
| [Sources](docs/sources.md) | Full adapter table — active sources plus inactive bulk-only adapters, license, entry point, description |
| [Output data dictionary](docs/data-dictionary.md) | Every output field, generated from the code: API responses, the BODS extension keys and annotations, signal and degradation objects, export columns (CSV / Excel / Senzing / FtM / AML AI), MCP tool responses |
| [Risk signals](docs/risk-signals.md) | All signal codes: source-derived, structural complexity (with regulatory crosswalk), FATF / EU jurisdiction, state-controlled/SOE, cross-source name match, ICIJ Offshore Leaks |
| [Subsidiary network](docs/subsidiary-network.md) | Lazy GLEIF Level-2 reveal — direct + ultimate children mapped to BODS, graph (small) or table + export (large) |
| [Running your own instance](docs/run-your-own.md) | For a team running its own copy: profiles, keys, bulk files, deployment, naming and licences |
| [A provider's data beside the registers](docs/provider-showcase.md) | Worked examples of a provider's data compared with the register and the open sources, and how a provider sets up its own instance |
| [API keys](docs/api-keys.md) | Every credential, what it unlocks and how to get it, generated from the code |
| [Configuration](docs/configuration.md) | Environment variables, Render deployment, running the test suite |
| [Agent skill](skills/opencheck-due-diligence/) | `opencheck-due-diligence` — a skill for Claude and other agents using the OpenCheck MCP server: the call order, how to read the answer honestly, BODS shapes and the bulk datasets; with evals and a with/without benchmark |
| [Agent plugin](plugins/opencheck/) | OpenCheck in the open [Agent Plugins](https://agent-plugins.org/) format: the MCP server address and the three skills the server serves, in one folder, for clients such as VS Code, Cursor, GitHub Copilot and Google Antigravity. Gemini Enterprise connects to the server directly: [steps](https://opencheck.world/api#gemini-enterprise) |
| [Datasets](docs/datasets.md) | Bulk releases — Estonia, MEIP, the Azerbaijani Laundromat — and how to rebuild them |
| [Development history](docs/status.md) | All phases |

## Licensing

OpenCheck's own code is [MIT-licensed](LICENSE). Data retrieved from third-party sources is licensed under each source's own terms — see [ATTRIBUTIONS.md](ATTRIBUTIONS.md). Downloaded exports include a `LICENSES.md` listing every source that contributed data, with re-use guidance for the most-restrictive licence in the bundle; the RDF export additionally stamps each statement with its source's canonical licence URI (`bods:license`), so the licensing information is machine-readable and travels with the data itself.

The frontend renders ownership graphs with [Cytoscape.js](https://js.cytoscape.org/) (MIT). It re-uses the [Beneficial Ownership Visualisation System](https://www.openownership.org/en/publications/beneficial-ownership-visualisation-system/) design tokens (CC BY 4.0) and the BOVS entity/person icons and country-flag SVGs from Open Ownership's [visualisation library](https://github.com/openownership/visualisation-tool) (Apache 2.0) — both © Open Ownership. The committed assets live under `frontend/public/bods-dagre-images/`, a directory name retained from their original source.

## Roadmap

- **A "complex offshore" demo subject** that fires every structural-complexity chip simultaneously.
- **BODS RDF / SPARQL backbone** via Oxigraph — load the assembled BODS bundle into a triple store, expose `/sparql` for the published Open Ownership red-flag queries.

Open issues and discussion live in the [GitHub repo](https://github.com/StephenAbbott/opencheck).

## Related projects

- [Beneficial Ownership Data Standard (BODS)](https://standard.openownership.org/en/0.4.0/)
- [BODS RDF vocabulary 0.4](https://vocab.openownership.org/) — the `risk.py` rules are designed to be portable to a SPARQL/Oxigraph backbone.
- [GODIN — Global Open Data Integration Network](https://godin.gleif.org/) — the LEI-as-connector vision OpenCheck is built around.
- [AMLA final draft CDD RTS (30 Sep 2026)](https://www.amla.europa.eu/press-release-amla-finalises-key-standards-private-sector_en); the [February 2026 consultation draft](https://www.amla.europa.eu/policy/public-consultations/consultation-draft-rts-customer-due-diligence_en) is superseded.
- [Open Ownership red flags in BODS data](https://www.openownership.org/en/blog/spotting-red-flags-in-beneficial-ownership-datasets/) and [risk-detection across BO + procurement + sanctions](https://www.openownership.org/en/blog/spotting-risks-by-combining-beneficial-ownership-public-procurement-and-sanctions-data/).
