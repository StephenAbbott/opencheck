# OpenCheck — development notes for Claude

## Local commands (macOS)

Use **`python3`**, not `python`, in all documented commands and examples — macOS
ships Python 3 as `python3` and has no bare `python` on the PATH (`python …`
fails with `command not found`). The same applies to any one-off scripts and the
test suite below.

## After every commit: post the local run commands

After making **any** git commit during a session, post (in the chat) the commands
the user needs to bring the stack up locally on the branch just committed to, so
they can test immediately. The workspace is mounted from the user's disk, so the
commits already exist locally — the user **checks out** the branch, they don't
fetch/pull from origin.

Template (fill in `<branch>`):

```
cd ~/code/opencheck
rm -f .git/*.lock 2>/dev/null            # clear any leftover sandbox lock files
git checkout <branch>

# Backend (one terminal):
cd backend && uv sync && uv run uvicorn opencheck.app:app --reload --port 8000

# Frontend (another terminal):
cd frontend && npm install && npm run dev
```

Notes to add when relevant: uvicorn `--reload` picks up backend changes
automatically, but the Vite dev server must be **restarted** to pick up new files
or `vite.config.ts` / `.env.local` changes; `.env.local` already proxies the API
to `http://127.0.0.1:8000`; `uv sync` / `npm install` are only needed when
dependencies changed but are harmless to run otherwise.

---

## Branches, pull requests and the phase number (Phase 347)

Several chats work on this repo at once, one per Notion ticket. The rules that
let them land without colliding:

- **Never choose a phase number.** It is assigned when the pull request merges,
  by `.github/workflows/stamp-phase.yml` running
  `backend/scripts/stamp_phase.py` on `main`. Do not read the highest row of
  `docs/status.md` to pick "the next one", do not name a branch, a commit, a
  test or a docstring after a number that has not been assigned, and do not
  ask whether a number is "taken". Refer to the work by its ticket or slug
  until the stamp lands; afterwards the row on `main` says what number it got.
- **Branch off `origin/main`** (fetch first — the local checkout is routinely a
  stale merged branch), named for the work: `feat/<slug>`, `fix/<slug>`,
  `chore/<slug>`. Never `phase-N-…`.
- **Do not edit `docs/status.md`, `README.md`'s Status section or
  `frontend/src/lib/statusMarkdown.json`.** Instead add **one file** under
  `.phases/pending/` — the title, the README sentence, the test-count deltas
  and the narrative; format in `.phases/pending/README.md`. The stamp writes
  the row (citing the merge commit), bumps the spelled-out count, applies the
  deltas, rewrites the Latest line, regenerates the JSON and deletes the file.
  `python3 backend/scripts/stamp_phase.py --check` validates it;
  `--apply --dry-run` shows the row it will write. The pull-request check
  refuses a branch that both adds a changeset and hand-edits those files.
- **One commit or several — it no longer matters.** The two-commit
  implementation-then-stamp shape, and the never-rebase rule that protected
  the stamp's hash citation, are gone: the row is written after the hash is
  final. Rebase or merge `origin/main` into the branch freely before opening
  the PR.
- **Before opening the PR:** `git fetch origin && git merge origin/main` (or
  rebase), run `uv run pytest -q` **and** `uv run python scripts/mypy_ratchet.py`
  from `backend/`, and the frontend suite where the frontend changed. Then
  `gh pr create`; CI is the gate.
- **The PR body names its Notion ticket** — a line `Notion: <ticket URL>`
  (the `app.notion.com/p/…` link) near the top, when the work has one. The
  release steward (a scheduled Claude task, twice a day) merges green PRs,
  confirms the stamp and the deploy, and then logs the phase number on that
  ticket and moves it to Testing; without the link it has to match on the PR
  title and may not find it. Then **leave the PR alone**: do not watch CI or
  merge it yourself, and never merge another chat's PR. A PR that must not be
  merged yet says so in its title (`WIP`, `DO NOT MERGE`, `hold`) or carries
  the `hold` label.
- Everything else a phase must update stays as it was — `docs/` where the
  phase touched that surface, the OKF bundle, source counts, curated
  narratives.

---

## Architecture overview

- **Backend**: FastAPI, split into `backend/opencheck/routers/` (health, search, lookup, export).
- **Frontend**: React + Tailwind, split into `frontend/src/components/` (icons, risk, export, cdd).
- **Sources**: each adapter lives in `backend/opencheck/sources/<name>.py`, registered in `sources/__init__.py`.
- **BODS mapping**: each adapter has a corresponding `map_<name>()` function in `bods/mappers/<country or source>.py` (Phase 246), re-exported from `bods/mapper.py` and exported from `bods/__init__.py`.

---

## Open Knowledge Format (OKF) bundle — `okf/`

OpenCheck ships an **[OKF v0.1](https://github.com/GoogleCloudPlatform/knowledge-catalog/blob/main/okf/SPEC.md)
knowledge bundle** at `okf/` — a directory of markdown files with YAML
frontmatter that lets humans and AI agents understand the project, its data
sources, the BODS/LEI standards, and the API. OKF is "metadata as code": every
concept has a required `type` field, cross-links are plain markdown links, and
`index.md` / `log.md` are reserved filenames (see the spec §3–§9).

Structure: `overview.md`, `architecture.md`, `glossary.md` (project);
`standards/` (BODS v0.4, LEI/GLEIF anchoring); `api/` (one concept per
endpoint); `sources/` (one **Data Source** concept per registered adapter);
`licensing/matrix.md`.

**Two halves:**

- **Hand-authored** narrative concepts (project / standards / api). Edit these by
  hand.
- **Auto-generated** from the live registry: `sources/*.md`, `sources/index.md`,
  `licensing/matrix.md`, `licensing/index.md`. **Do not hand-edit these** — they
  are produced by the generator below and pull `SourceInfo` + `licensing.classify`.

**Tooling (in `backend/scripts/`):**

- `generate_okf.py` — the "enrichment agent". Regenerates the auto concepts from
  the registry. `--check` validates OKF conformance **and** that the generated
  concepts are in sync with the registry (timestamp lines are ignored in the
  drift comparison). Run it (without `--check`) and commit after adding/changing
  a source.
- `generate_okf_viz.py` — renders the whole bundle to a self-contained
  `okf/viz.html` (Cytoscape graph + rendered markdown; CDN-loaded, no backend).
  Regenerate after editing concepts.

**CI:** `.github/workflows/vendored-enum-drift.yml` has an `okf` job that installs
the backend and runs `generate_okf.py --check`, so a stale bundle (e.g. a new
source not regenerated) fails the build — alongside the vendored-enum drift jobs.

---

## Phase 8 — Licensing & AuraDB deferral (recorded 2026-06-07)

### Demo data licences

The `data/demo/` graph is assembled from two freely-shareable published
BODS v0.4 datasets. The combined graph is freely usable in talks,
blog posts, and derivative works under the most restrictive of the two
licences, OGL v3.0:

| Dataset | Licence |
|---|---|
| UK PSC (Companies House via Open Ownership) | OGL v3.0 |
| GLEIF L1 + L2 (GLEIF via Open Ownership) | CC0 1.0 |

Both licences are permissive and compatible. OGL v3.0 requires
attribution; CC0 does not. Pipeline code
(`bods-uk-psc-pipeline`, `bods-gleif-pipeline`) is AGPL-3.0 but is
**not** included in OpenCheck — OpenCheck only reads their published
BODS output. No AGPL obligations apply to OpenCheck.

Full attribution wording and source URLs: `data/demo/LICENCES.md`.

### AuraDB / hosted Neo4j — explicitly parked

**Decision (2026-06-07):** Do **not** move to a hosted Neo4j AuraDB
instance or adopt any embedded graph DB (Kuzu, Memgraph, MemGQL) as a
dependency of OpenCheck's runtime at this time.

**Rationale:** The demo use-case (curated 9-entity set, one-off
build, slides + local Neo4j Docker) is fully served by the current
stack: SQLite extraction → BODS JSON-Lines → `bods-neo4j` CSV → local
Neo4j. Adding a hosted graph DB introduces cost, network dependency,
and operational complexity before any evidence that DuckDB + the
curated set cannot handle the traversal load.

**Named revisit trigger:** Revisit when either:
1. A user-facing traversal query (multi-hop UBO resolution in the live
   `/lookup` flow) measurably exceeds 2 s median latency on the
   full-entity BODS data **with** DuckDB, **or**
2. The demo set grows beyond ~200 anchor entities and
   `extract_bods_subgraphs.py` + in-memory dedup becomes a bottleneck.

Until one of those triggers fires, the architecture stays: SQLite
source-of-truth → BODS JSON-Lines → Neo4j Docker for demos only.

---

## Current state (Phase 46)

### National ID search (frontend-only, Phase 46)

Three-tab search panel: **Company name** | **National ID** | **Paste an LEI**.

The National ID tab lets users enter a local company registration number and
resolve it to a LEI via GLEIF reverse lookup, then run the full OpenCheck
lookup automatically.

Key files:

| File | Purpose |
|---|---|
| `frontend/src/lib/raCodes.ts` | RA codes, labels, placeholders, format regexes for 21 countries, plus the GB sub-registry rules. Export: `RA_CODES`, `COUNTRY_OPTIONS`, `raCodeFor()`, `validateNationalId()`. Mirrors `backend/opencheck/ra_codes.py`; `backend/tests/test_ra_codes.py` parses this file and fails if they diverge |
| `frontend/src/lib/gleifNationalId.ts` | `searchByNationalId(raCode, id)` — fires three GLEIF filter endpoints in parallel (`registeredAs`, `validatedAs`, `otherValidationAuthorities.validatedAs`), deduplicates by LEI |

How it works:
1. User selects country → country picker resolves to an RA code (e.g. GB → RA000585)
2. User enters registration number → `searchByNationalId()` queries all three GLEIF filter fields scoped to that RA code
3. Single result → auto-navigates to `/lookup-stream`; multiple results → picker; zero results → amber notice with "try by name" fallback

Format validation is advisory (non-blocking). The amber border + warning fires only after `onBlur` (`nationalIdTouched` state) so it doesn't interrupt typing. GLEIF may store IDs in a normalised form that differs from the raw input — always allow submission.

**Pure frontend change — no backend routes added or modified.**

---

## Current state (Phase 45)

**Test suite**: see "Test suite" below — the current totals are in the closing paragraph of `docs/status.md`, not here (a count in this file went stale for two hundred phases).

**Frontend graph renderer**: Cytoscape.js (replaced `@openownership/bods-dagre` in Phase 44). Component: `frontend/src/components/BODSGraph.tsx`. Uses a React HTML overlay layer for BOVS icons and flags — never use Cytoscape's `background-image` for icons (canvas taint from Adobe Illustrator `xmlns:xlink` SVGs). BOVS icons are base64 data URIs in `frontend/src/lib/bovsIcons.ts`. Flags are served from `frontend/public/bods-dagre-images/flags/`. The overlay recomputes on pan/zoom **and node drags** — `syncOverlayWithGraph` in `frontend/src/lib/overlaySync.ts` (a drag fires `position`, never `viewport`). Flag badges are at 45° NE circumference; risk signal badges at 315° NW.

**Risk signal overlays**: BOVS Option C implemented. `buildSignalMap()` in BODSGraph.tsx reads `evidence.statement_id` (SANCTIONED/PEP), `evidence.subject_statement_id` (RELATED_*), `evidence.matches[].statement_id` (TRUST/AMLA), `evidence.jurisdictions[].statement_id` (FATF/NON_EU), `evidence.longest_path[]` (COMPLEX_OWNERSHIP_LAYERS). Single signal → labelled pill at 315° NW; multiple → "N ⚠" stack badge.

**Estonian adapter**: since Phase 330 `ariregister.py` reads a daily SQLite index of RIK's open-data files first and the public print page (`GET ariregister.rik.ee/eng/company/{reg}/company_print_json`) only for a code the index lacks — see "Estonia is an index first, the page second (Phase 330)" below. The previous SOAP/X-Road approach (Phase 37) used `ariregxmlv6.rik.ee` with `ARIREGISTER_USERNAME`/`ARIREGISTER_PASSWORD` credentials from a paid RIK contract that turned out not to grant data access. Do NOT route the lookup through SOAP. Estonia's legitimate-interest access restriction was postponed on its 2026-07-10 start date, so BO data remains available (degradation for the eventual switch is pinned by `_HTML_BO_WITHDRAWN` tests).

**GLEIF RA code for Estonia**: `RA000181` (confirmed from live GLEIF data — the CLAUDE.md table below has a typo: RA000198 is wrong, RA000181 is correct).

---

## Lookup architecture: ONE pipeline drives both /lookup and /lookup-stream (Phase 47)

`routers/lookup.py` has a single async generator, `_lookup_pipeline()`, that
resolves the GLEIF anchor, builds derived identifiers, dispatches adapters,
converts results to SourceHits, deepens and assesses risk. It yields
`(event, payload)` tuples; `/lookup-stream` serialises them as SSE and
`/lookup` collects them into a `LookupResponse`. The endpoints **cannot
diverge** — the old hand-synchronised sync/SSE copies (and the
Corporations Canada regression `603c086` they caused) are gone.

**Adapters are self-describing.** Each national-register adapter declares its
lookup wiring on its own class (see `sources/base.py`):

```python
class BrregAdapter(SourceAdapter):
    id = "brreg"
    lookup_derivers = (
        LookupDeriver(frozenset({NO_RA_CODE}), "no_orgnr", normalise_orgnr),
    )
    lookup_pass_legal_name = True
```

`routers/lookup.py` builds `_RA_DERIVERS` and `_REGISTRY_SOURCES` from the
REGISTRY at import time; an adapter that declares lookup keys without a
matching `_bh_<name>()` hit builder raises at import. Special cases:
`lookup_dispatch_keys` overrides the dispatch key when it is derived
elsewhere (rpvs_slovakia reuses rpo's `sk_ico`; companies_house uses the GB
jurisdiction special case). BODS mappers are found by convention —
`opencheck.bods.map_<source_id>` — there is no `_MAPPERS` dict.

`tests/test_lookup_pipeline.py` enforces all of this (deriver keys must have
dispatch specs, specs must match adapter declarations, mappers must exist,
missing builders fail fast) and pins sync/stream parity.
`tests/test_sources.py` discovers adapter modules from the filesystem — no
hand-maintained expected-source lists anywhere. Deliberately unregistered
bulk/offline adapters are allowlisted in `_DELIBERATELY_UNREGISTERED`.
LEI-keyed sources (opensanctions, openaleph, climatetrace, bods_gleif) and
SEC EDGAR are handled inside `_dispatch()` / `_lookup_pipeline()` directly.

### Related persons are screened through one batched OpenSanctions /match (the batched-/match ticket, 10 Nov 2026)

`cross_check._os_person_batch` sends every related *person* target as a
FollowTheMoney `Person` example (name, birth year, alpha-2 nationalities —
`opensanctions.person_match_example`) in one `POST /match/default`
(`OpenSanctionsAdapter.match_persons`, chunks of `MATCH_BATCH_SIZE` = 100).
Entities, the Phase 290 subject screen and EveryPolitician stay on per-name
`search`. Things that will be re-derived otherwise:

- **Billing does not change**: the hosted API charges `/match` one credit per
  *query* and `/search` one per *request* (metering FAQ, read 10 Nov 2026), so
  25 people cost 25 credits either way. The batch saves round trips and the
  per-key request quota, not credits.
- **OpenSanctions' score orders, never decides.** `cutoff=0.0` (yente drops
  candidates at or below 0.5 by default, before we would see them), `limit=10`
  like `/search`, the `match` flag ignored. The hits go through
  `_signals_from_os` and its gates (0.88, single-token guard, birth-year and
  patronymic conflicts, distinctive tokens) and the Phase 106 ladder unchanged.
- **A failure is per name, never a clean screen**: a failed request is an
  exception for every key in its chunk, a non-200 `status` inside a 200 batch
  one for that key (shaped as `httpx.HTTPStatusError`, so 429 reads
  `rate_limited`); `_check_target` records either as an OpenSanctions failure,
  so the `cross_source_names` degradation reads as it always has.
  `match_persons` never raises.
- **Each query's answer is cached on its own** (`opensanctions/match/Person/
  <params fingerprint>/<example slug>`, 7-day expiry like `/search`).
- **Test doubles that only answer `search`** keep the old per-name path:
  `_os_person_batch` returns `None` when the adapter has no `match_persons`.

### OpenSanctions: counted, cached on the disk, read from the bulk files where it can be (the OpenSanctions bulk-files ticket, 29 Nov 2026)

`opencheck/opensanctionsstats.py`, `opencheck/opensanctions_cache.py`,
`OpenSanctionsAdapter.screen_lei`, `daily_changes.os_leis`. The 200,000-a-month
grant ran out on 11 Nov 2026 and nothing said who spent it. Stephen's
decisions (29 Nov 2026): options 0, 1 and 2 on the ticket in that order; a
search cache of hours, not seven days; **no self-hosted yente**. Things that
will be re-derived otherwise:

- **Every OpenSanctions answer is counted** — the adapters' `_get` and
  `match_persons`, EveryPolitician's `_get` — by route (`gleifstats`'
  contextvar), purpose and endpoint; `/match` charges one query per name in
  the chunk. A new caller of the adapters wraps its call in
  `opensanctionsstats.purpose(<name in PURPOSES>)`, or its requests count as
  `other`. The outer scope wins. Written through to
  `OPENCHECK_OPENSANCTIONS_STATS_DB_FILE`; `/signalstats` → `opensanctions`.
- **The cache is `opensanctions_cache.cache()`**, on
  `OPENCHECK_OPENSANCTIONS_CACHE_DIR`. Before the ticket it was the ephemeral
  data root, wiped by every deploy. Searches and `/match` are trusted
  `search_max_age_days()` (a day); entity reads `entity_max_age_days()` — 30
  while the delta watch is current, else 7. Never lengthen the search window
  to save requests: nothing says when a search's answer changes.
- **The delta watch.** `daily_changes._read_os_delta` collects every id a
  delta line names (its own, and every id-shaped property value, nested
  entities included — `referenced_ids`) and deletes those cached entity
  reads in both namespaces; a baseline (`_seed`) clears them all
  (`restart_watch`); a tick that read every version marks the watch current
  (`mark_current`, 12 h). No FtM schema is used — the `ftm` extra is optional.
- **The LEI subject screen** (`routers.lookup._os_subject_screen`) reads
  `os_leis` → `os_entities` projections, keeps **every** record carrying the
  LEI (risk-topic records first — `/search` on an LEI returns the subject's
  own record whatever its topics: Shell's is only `corp.public`, and the
  findings regression expects it; a topic filter here failed six golden
  subjects on 1 Dec 2026), and builds each hit from the cached `/entities` read
  (`flatten_entity`: nested records become ids, the `/search` shape). A table
  naming no record records its two clocks as a snapshot, never a stub. It is
  the `/search` it was when the store is off, has no baseline, or was not
  current within `OPENCHECK_OPENSANCTIONS_LOCAL_SCREEN_MAX_LAG_HOURS`
  (`daily_changes.OS_CURRENT_META`). Related-party name screens stay on the
  API.
- **The name prefilter (option 3) only measures** (Stephen, 29 Nov 2026:
  shadow first). `opencheck/opensanctions_prefilter.py` keeps two Bloom
  filters of `names.txt` (every word, every word pair within one name, after
  `names.normalise_name`; 20 MB under the cache dir, rebuilt per export in a
  **subprocess** so the ~2-minute hashing never holds the GIL against
  requests). `cross_check._check_target` calls `shadow()` after every answered
  OpenSanctions or EveryPolitician name screen: four candidate rules
  (`RULES`: `no_token`, `no_pair`, `half_tokens`, `any_token`) say whether
  they would have skipped the name, and `opensanctionsstats.record_prefilter`
  counts `screened` / `would_skip` / `missed_hit` / `missed_signal` per
  purpose and rule (`/signalstats` → `opensanctions` → `prefilter`). **Nothing
  is ever skipped.** A rule may skip only after its `missed_signal` has stayed
  0 over a long enough window, and that is a separate change with its own
  decision. `OPENCHECK_OPENSANCTIONS_PREFILTER_MODE` is `off` by default
  (tests, local) and `shadow` in `render.yaml`. Counters take no name.

### Risk-signal instrumentation (Phase 110)

`opencheck/signalstats.py` counts risk signals per `(code, source_id)`,
`degraded_sources` per `(source_id, check, reason)`, and completed pipeline
runs — exposed at `GET /signalstats`, modelled on the `memwatch` → `/memstats`
pair (public, unauthenticated, `no-store`, no rate limit, aggregate only).
It answers "which sources actually contribute which signals" without the
client-side sweep that alternative would require — a sweep loads a free-tier
instance, risks rate limits whose degraded results read as "signal absent",
pulls CC BY-NC data at volume for analytics, and samples whichever LEIs were
picked.

Three things to know before touching it:

- **Counting lives inside `_merge_signals`**, so "count after dedup" is true
  by construction — the rules deciding what a distinct signal *is* are in
  that function, and related-party paths emit several signals per hit, so
  pre-dedup numbers overstate.
- **`record_as` is opt-in (`None` by default).** `_merge_signals` has two
  callers: the pipeline (counted, `record_as="lookup"`) and `/report`, a
  hand-run debugging endpoint (not counted). Counting `/report` would
  inflate the per-lookup denominator with debugging traffic. A new caller
  therefore cannot skew the numbers merely by existing.
- **`lookups` counts pipeline runs, not sessions.** Replayed runs are served
  from the replay cache and never reach the pipeline.

Privacy is structural, not policed: the recorders read only `code` /
`source_id` / `check` / `reason` — never `summary`, `hit_id`, `evidence` or a
degradation's free-text `detail` — so names and LEIs cannot reach a counter.
`test_signalstats.py` enforces that with names stuffed into every free-text
field, and end-to-end through a real lookup. Counters are in-process and
reset on deploy and Render spin-down; making them durable means scraping the
endpoint periodically, which is a separate decision.

### Source health on the sources page (Phase 161)

The weekly sweep (`scripts/source_health.py`, `.github/workflows/source-health.yml`)
publishes `source-health.json`, `source-health.md` and a rolling
`source-health-history.json` to the `source-health-latest` GitHub release —
the entity-pages arrangement, a URL an ephemeral-filesystem host reads
without a rebuild. `opencheck/source_health.py` reads them back for
`GET /source-health` (hourly refresh, stale-and-say-so on error,
`available: false` when nothing has been published) and *shapes* the report:
statuses, reasons, known gaps, liveness, latency, statement totals and the
last eight statuses per source; never `observed_fields` or `result_size`.
`frontend/src/lib/sourceHealth.ts` words it (`ok` → Healthy in the ok tone,
`degraded` → Degraded in the *context* tone, `fail` → Failed in the *warn*
tone, `skipped` → Not tested in neutral — never healthy, never omitted) and
`components/SourcesPage.tsx` renders it. Nothing at request time probes a
source: the page shows the last sweep's verdict and says when it was reached.
`OPENCHECK_SOURCE_HEALTH_FILE` points a developer at a local sweep.

### Findings regression (Phase 277)

The source-health sweep asserts each source is *alive*; the findings
regression asserts what the engine *finds*. `.github/workflows/findings-regression.yml`
(Mondays 08:30 UTC + Run workflow) runs `scripts/findings_regression.py`
against the **deployed** API — `/lookup?refresh=true`, then the MCP
`opencheck_lookup` replay of the same run — for the golden set in
`backend/findings_golden/` (four curated examples, BP, Equinor, Eli Lilly, Shell, Maersk, Bank
Saderat PLC, ASDA Stores, Regulatory DataCorp, Persia International Bank, two clean controls, and
METASTAR INVEST LLP — a company with no LEI, whose file's `lei` is `GB-COH:OC346224` and which is
read from `/lookup-register` and `opencheck_register_lookup`). Rules that keep it honest:

- **Golden files are lower bounds and shapes, never snapshots.** A genuine
  upstream change is fixed by editing the subject's file in a reviewed PR.
- **A curated golden file and an `EXAMPLE_LEIS` card exist together or not at
  all** — `test_curated_golden_files_are_exactly_the_homepage_cards`. When you
  change a card, the weekly run checks it against production (`card_drift`);
  when you add or drop a curated example, add or drop its golden file.
- **Every finding names its failure class** (`kind_mismatch`,
  `structural_repeated`, `degraded_reads_clean`, `placeholder_badge`,
  `card_drift`, …; full table in `docs/findings-regression.md`). Label-map
  coverage is *not* here — `tests/test_signal_label_coverage.py` does it
  offline on every PR.
- **The diff is against the last published report** (`findings-regression-latest`
  release), not the last successful run, and codes whose rules moved between
  two reports are labelled "(rule change)" from the watchlist's
  `VERDICT_TEMPLATE` / `SIGNAL_RULES` stamps. When a phase changes what a rule
  emits, bump those stamps as the watchlist already requires, and the weekly
  diff will say so instead of reporting drift.
- **A hand-built signal dict must carry `kind`.** Consumers default a missing
  one to risk, which hides the gap; the regression reports it as
  `kind_mismatch` (it caught `SANCTIONED_SECURITY`).

### Cold start & per-source time budgets (Phase 47)

- The FastAPI lifespan kicks off `climatetrace.warm_caches()` (and, since, the
  other bulk-index warm-ups in `app._warm_caches_background`) in a
  background thread at startup — unless `OPENCHECK_WARM_CACHES_ON_START=0`,
  which the test suite sets (Phase 266) — so Render cold starts pre-download/parse
  the GEM CSVs, GLEIF GEM↔LEI mapping and GEOT artifact before the first
  lookup. Warm-up failures are logged and non-fatal (lazy fallback).
  The climatetrace adapter's index builds run via `asyncio.to_thread` —
  never on the event loop.
- Every adapter has a `lookup_timeout_s` wall-clock budget (default 30 s,
  declared on the class). The pipeline cancels and emits a
  `source_error` with `error_type: "timeout"` when exceeded. Overrides:
  cvr_denmark 90 s (Datafordeler is slow by design), openaleph 60 s
  (strategy cascade). Budgets are capped sanity-tested in
  `tests/test_lookup_pipeline.py` (must be ≤ 120 s).

### Name search never holds the event loop (the search-speed ticket, 1 Dec 2026)

`sources/base.py` (`index_search`, `run_index_read`, `search_timeout_s`),
`sources/index_conn.py`, `opencheck/searchstats.py`, `routers/search.py`.
`/search`, `/stream` and the MCP `opencheck_search` start every adapter's
search together, and each runs to its first `await` before the loop can do
anything else — so twenty index adapters' synchronous SQLite reads were added
end to end (production, 1 Dec 2026: the first source answered at ~18 s on a
cold disk, ~2 s warm). Things that will be re-derived otherwise:

- **An index search is a plain `def search` under `@index_search`** (or an
  `await run_index_read(fn, …)` inside an async one). `test_search_off_loop.py`
  fails on an `async def search` / `search_filtered` that calls
  `_shared_conn()`, `.execute()`, `search_index()` or a fetch.
- **One SQLite connection per thread.** Python's `sqlite3` is not safe on one
  connection from two threads at once (three concurrent `LIMIT 10` queries
  returned 13 rows and an `InterfaceError`), whatever `check_same_thread`
  says. Each index module's `_SHARED` is an `index_conn.PerThreadConnections`:
  the loop thread keeps its connection, a search's worker thread opens its own
  and closes it when the search ends (`ephemeral_connections`), and `pop`
  (`reset_connection`) retires every thread's. A new index module uses it too.
- **Every search has a budget**, `search_timeout_s` (10 s by default): past it
  the search is cancelled and reported as a `SearchTimeoutError` (stream
  `error_type: "timeout"`), never as "no results".
- **The Companies House → GLEIF bridge** on `/stream` asks GLEIF for every
  company together (`_ch_gleif_bridge`); it ran one lookup after another.
- **`/signalstats` → `search`**: per source p50/p90/max in ms and
  `answered`/`timeout`/`error`; per run the first answer and `loop_lag` (how
  late a 50 ms timer woke). Loop lag above ~100 ms means something blocks the
  loop again; a slow source shows as its own figure. Source ids only.
  Per source `held_loop_p90_ms` / `held_loop_max_ms` is the longest step its
  search ran on the loop without yielding (`HeldLoopTimer`), and
  `sources_holding_the_loop` names any past 50 ms — read it before guessing
  what causes `loop_lag`, which also counts other requests and threads.
- **Ukraine** has a contentless `entity_fts` name index (`NAME_FTS` in
  `build_edr_ukraine_index.py`, +~40 MB, built after the `VACUUM` because it is
  keyed on `entity`'s rowid). An index built before it still answers by
  `LIKE` scan, off the loop. Ten other index searches still scan with
  `LIKE '%…%'` (`jar_lithuania`, `onrc_romania`, `cyprus_drcor`, …); off the
  loop they cost wall time, not the loop — fix each with its next rebuild.

### A register name search for companies with no LEI (the no-LEI search ticket, Step 1, 1 Dec 2026)

`opencheck/register_search.py`, `routers/register_search.py`,
`opencheck/gleif_local_ids.py`. `GET /search/registers?q=` asks the
registers alone. Things that will be re-derived otherwise:

- **Two tiers, two lists, nothing else** (Stephen, 1 Dec 2026):
  `INDEX_SOURCES` (local indexes, `INDEX_BUDGET_S` 1.5 s) and
  `LIVE_SOURCES` (fast register APIs, `LIVE_BUDGET_S` 6 s, behind
  `LIVE_QUOTA` 30/minute per address; a query under three characters asks
  none). Never KvK, OpenCorporates or a non-register; `borme`,
  `onrc_romania` and `oece_rnp` are left out on purpose. Every listed source
  must own a register hop (`test_every_listed_source_is_a_register_with_a_hop`).
- **A row is a next step**: its `register.scheme` / `register.id` are the
  hop's scheme and the hop's own normalised number, so `/lookup-register`
  takes them as given. A stub, a `fuzzy` match or a hit no hop follows is
  dropped; rows naming one `(scheme, id)` fold.
- **The LEI bridge is a file beside the mirror**, `gleif_local_ids.sqlite`
  — not a mirror table: the mirror's full build is stdlib-only and the hop
  normalisers live in the adapters. Built in a **subprocess** at boot when
  missing or when the mirror's `meta.built_at` moved (a 3.4M-row scan in a
  thread would hold the GIL), kept current by `mirror_refresh.apply_delta`
  (`on_delta`). Only numbers a hop follows are stored. No file → `leis_for`
  is `None` → `lei_checked: false`, never "no LEI"; several LEIs on one
  number → `lei_candidates`, never a choice.
- **The web page (Steps 2 and 3).** `lib/registerSearch.ts` +
  `components/RegisterResults.tsx`: a name search streams the registers
  beside GLEIF; rows with no LEI and no `lei_candidates` sit under GLEIF's
  results, "On national registers (no LEI)", as links to `/?scheme=&id=`.
  `lib/registerSubject.ts` is the one place the page tells a register subject
  (`SCHEME:id`, carried in `streamingLei` where an LEI run carries the LEI)
  from an LEI — never by the string's length. Offered: QuickCheck, FullCheck,
  BackgroundCheck (`REGISTER_MODES`), exports, saved reports. Not offered,
  said in `NO_LEI_SENTENCE`: watchlist, live share card, AI summary (also
  securities, per-source retry, the GLEIF subsidiary network). The backend
  takes `scheme` + `id` on `/saved-reports`, `/export`, `/export/pdf|markdown`;
  a saved report keeps `SCHEME:id` in its `lei` column and serves `lei: null`
  with `scheme`/`id`. Report wording reads `reporting/subject.py`. The
  National ID tab's "check it on the register" sends `REG-<country>`;
  `NO_REGISTER_CHECK` (CA, NL) is pinned by `test_register_reports.py`.

### OpenAleph: FtM /match step, percolation + mentions enrichment

- The OpenAleph strategy cascade is: leiCode → OC URL → registration
  numbers → **FtM `POST /api/2/match`** → **percolate name
  (`POST /api/2/beta/percolate`)** → free-text `q=` name fallback.
  The match step converts the subject to an FtM Company via
  `opencheck/ftm.py` — bods-ftm's `entity_statement_to_ftm()` when
  installed (the `ftm` extra; Docker + CI ship the ICU toolchain
  g++/libicu-dev/pkg-config that followthemoney → pyicu needs), else a
  built-in converter with parity-tested identical output. **Requires
  `OPENALEPH_API_KEY`** — the flagship edge 405s anonymous POSTs to
  /match even though the app route allows them; without the key the step
  is skipped silently.
- Match-acceptance gating in `match_entity()`: hits whose own properties
  corroborate a subject identifier (leiCode / registrationNumber /
  opencorporatesUrl) are always kept, flagged
  `raw["identifier_corroborated"]` and ranked first; others survive only
  at ≥ 25% of the top hit's score (relative — FtM/BM25 scores vary with
  name length/rarity, so never use absolute thresholds).
- Text-based percolation (OpenAleph 5.3.1, Phase 96 — the endpoint
  OpenCheck requested in [openaleph/openaleph#105](https://github.com/openaleph/openaleph/issues/105)):
  `percolate_text()` POSTs arbitrary text to `/api/2/beta/percolate`
  (beta-namespaced upstream; path lives in `_PERCOLATE_PATH`) and returns
  the stored entities whose name-percolator queries fire on it, each with
  `percolator_match` / `surface_forms` / `score`. **`None` ≠ `[]`**:
  `None` = screen could not run (no key — the edge 405s anonymous POSTs
  like /match — or 404 pre-5.3.1, or HTTP failure); `[]` = ran, nothing
  matched. `fetch_by_name_percolate()` uses it as the subject-name
  strategy (schema=LegalEntity, `_bears_name`-gated — percolation matches
  partial names, slop 2); the name goes as raw JSON body text, **never**
  through the Lucene query_string parser, so the reserved-syntax bug
  class (quotes / `A/S` / dangling `+`) can't occur on this path. The
  `q=` fallback stays for keyless deployments. Hard-won live findings
  (2026-08-13): always pass a selective filter — unfiltered/LegalEntity
  percolation over famous names drowns in near-duplicate registry
  records, while `filter:schema=Person` is high-precision; latency ~1.8 s
  unfiltered on the 2.1M-entity flagship vs ~10 ms topic-scoped.
- **A name-only record is shown, never mapped** (Stephen, 17 Nov 2026,
  option 3 on the ticket "OpenAleph records of Equinor that join no referent
  group"). `_openaleph_strategies` flags a hit a name step (match,
  percolation, `q=`) found with no identifier beyond its OpenAleph id and no
  identifier corroboration (`raw["name_only_match"]`); the pipeline keeps its
  row but neither deepens nor counts it. Mapped, it joined no referent group
  and became the source's second subject (the BODS quality sweep's
  `declaration_subject_not_subject`, every week from 26 Oct).
- Mentions enrichment (OpenAleph 5.3 `/entities/{id}/mentions`): fetched
  once per distinct normalised *name* (two fetches max, Phase 158) and
  applied to every hit carrying that name — "· mentioned in N documents" +
  `raw.openaleph_mentions` (title/collection/category/url per doc). Mentions
  are name-derived, so same-name records share them; enriching by *hit*
  left a third same-name record without the line and it could not group
  with the two above it. Informational only — never identifier
  corroboration.
- Related-party graph screening (`opencheck/openaleph_check.py`, Phase 97):
  `assess_openaleph_names(bods, degraded=, screening=)` runs in the risk
  stage alongside `assess_cross_source_names` / `assess_icij_names` (same
  `asyncio.gather`). ALL related-party names → **two** percolation calls:
  persons broad (`filter:schema=Person` — measured high-precision), entities
  topic-scoped (`_WATCHLIST_TOPICS` — unfiltered entity percolation drowns
  in registry-record noise). `surface_forms` → `names.normalise_name` →
  `subject_statement_id` attribution; then the cross_check gates (0.88
  similarity vs the hit's own names, single-token person guard, birth-year)
  and the cross_check topic ladder → `RELATED_*` signals with
  `source_id="openaleph"` (graph badges work unchanged). Gated matches with
  no signal-mapping topic (poi, corp.disqual, leak/court collections) go to
  the `screening` out-collector → `openaleph_screening` on the
  `risk_signals` event / LookupResponse / ReportResponse → the "Archive
  matches — OpenAleph" section in `components/cdd/QuickCheckPanel.tsx`. Informational, never identifier
  corroboration. No key / HTTP failure → `DegradedSource` records
  (issue #50) — never a silent clean screen. OS+OA duplicate signals for
  the same node are deliberately kept (dedupe keys include source_id) —
  **except `RELATED_PEP`**, merged per upstream record since Phase 247
  (see "PEP signals" below).

### Replay cache, shareable URLs, per-source retry (Phase 47)

- Completed pipeline runs are cached in memory for 15 min
  (`_REPLAY_CACHE`, keyed `LEI:deepen_top`, 64 entries max) and replayed by
  both endpoints; `?refresh=true` bypasses. Only runs that reach `done` are
  cached. Tests must not leak cache entries across fixtures — a conftest.py
  autouse fixture clears it around every test.
- `GET /lookup-source?lei=&source_id=` re-runs one source (per-source retry
  in the UI) via `_resolve_ctx()` + `_dispatch(ctx, only=...)`, and
  invalidates the replay cache for that LEI.
- Frontend: lookups are addressable via `?lei=` (pushState + popstate
  handling in App.tsx — query param, not a path, so no static-host rewrite
  rules needed). A mid-stream connection drop after `gleif_done` keeps
  partial results and shows a "Resume lookup" banner; failed source cards
  get a "Retry source" button wired to `/lookup-source`.

### Checklist for a new adapter

`backend/scripts/new_source.py <id> --name "<Name>"` writes the adapter,
schema, mapper, hit builder, tests and fixture from
`scripts/source_template/` and makes the registration edits below (registry,
exports, `SOURCE_NAMES`, config, credentials, `.env.example`, probe,
`field_sources.NOT_IN_TABLE` when no country, `FALLBACK_SOURCE_COUNT`).
Reader's guide `docs/adding-a-source.md`; the committed output for a fictional
source is `docs/examples/acme_data/`, pinned to the templates by
`tests/test_new_source_scaffold.py` — change a template, regenerate the
example (`python3 scripts/new_source.py --write-example`). Use it for a
provider's source; a source of OpenCheck's own still needs every item below.

- [ ] `sources/<name>.py` — adapter class with `lookup_derivers` /
      `lookup_pass_legal_name` declared on the class
- [ ] `sources/schemas/<name>.py` — Pydantic bundle schema
- [ ] `sources/__init__.py` — import + REGISTRY entry
- [ ] `bods/mappers/<country>.py` — `map_<name>()` in its own module (a new
      country, or the existing module for that country), re-exported from
      `bods/mapper.py` (+ `bods/__init__.py` export). **Not in `mapper.py`
      itself** — Phase 246 moved every per-source section out and
      `tests/test_mapper_modules.py` fails on a new `map_*` defined there. A
      module imports from `..statements` and its siblings, never from
      `..mapper` (a cycle; the same test checks it). Phase 168 moved the shared
      statement factories to `bods/statements.py`.
      The register's own entity-type wording ("Local Company", "Public")
      goes to `entityType.details` via `make_entity_statement(entity_details=…)`,
      **never** `entityType.subtype` — a closed v0.4 codelist. A registry-wide
      guard in `tests/conftest.py` fails any test whose mapper emits an
      invalid subtype (Phase 214)
      The same guard (Phase 239) fails a test whose mapper emits a
      `jurisdiction.code` / `nationalities[].code` that is not ISO 3166, an
      identifier with an `id` and no `scheme`, or v0.3's
      `incorporatedInJurisdiction` — see "The risk engine's input contract"
- [ ] `routers/hit_builders.py` — `_bh_<name>()` hit builder (only this).
      Moved out of `routers/lookup.py` in Phase 168 and re-exported from it
- [ ] `tests/test_<name>.py` — adapter + mapper tests
- [ ] `.env` — API key if required (never committed)
- [ ] `README.md` + `ATTRIBUTIONS.md` — document the source
- [ ] `docs/sources.md` — add the adapter row (keep it in sync with `REGISTRY`;
      the active table = `REGISTRY` minus env-gated bulk-only adapters), and
      refresh the source counts in `README.md` (intro paragraph + adapter-table
      pointer line) and the social card `docs/social/opencheck-social-b.html`
- [ ] **Frontend homepage source count** — read from `GET /instance`
      (`source_count`, the REGISTRY's length) by `lib/instance.ts` since Step 2
      of the "OpenCheck Out" ticket; the hero subline in `App.tsx` and How it
      works in `HomePanels.tsx` both call `sourceCount()`. Only the fallback
      `FALLBACK_SOURCE_COUNT` in `lib/instance.ts` is hard-coded: keep it equal
      to the registry so the first paint matches. `og_image.py` needs no edit —
      `_source_count()` reads the REGISTRY.
- [ ] **Regenerate the OKF bundle** — run `python3 backend/scripts/generate_okf.py`
      and `python3 backend/scripts/generate_okf_viz.py`, then commit the resulting
      `okf/` changes **in the same commit as the adapter**. The CI `okf` job runs
      `generate_okf.py --check` and fails on drift, so a new/changed source that
      isn't regenerated breaks the build (this is what broke the four commits after
      `malta_mbr`). `--check` ignores the `timestamp:` line, so restore the
      timestamp on otherwise-unchanged source concepts to avoid committing pure
      churn — only `sources/<name>.md` (new), `sources/index.md`,
      `licensing/matrix.md` and `viz.html` should carry real changes.

---

## Available skills

Two Cowork skills are available and should be used proactively:

- **`/beneficial-ownership-data`** — use for any questions about beneficial ownership data, policy, registers, the BODS standard, FATF, EU AML, GLEIF→BODS mapping, OpenOwnership, or BO data in procurement/extractives.
- **`/gleif-data`** — use for any questions about LEIs, the GLEIF registry, LEI issuers (LOUs), registration authorities, ownership relationships in GLEIF, or LEI statistics. Has live access to the GLEIF API and Statistics MCP servers.

---

## Identifier corroboration rule for `SourceHit.identifiers`

When building a `SourceHit` in `routers/lookup.py`, only include an identifier in `identifiers` if the source **independently publishes or validates** that identifier. The reconciler (`reconcile.py`) uses the presence of an identifier across multiple hits to assert cross-source corroboration — putting a borrowed identifier on a hit that doesn't actually contain it creates a false confirmation in the UI.

Specific rules:

- **`wikidata_qid`** — only on the **Wikidata** hit. Companies House and GLEIF do not publish Wikidata mappings; omitting it from their hits was fixed in commits `3454a36` and `fbc458e`.
- **`lei`** — only on hits from sources that independently publish or validate LEIs (e.g. GLEIF; OpenCorporates only where its own record carries the LEI — `opencorporates.publishes_lei`). Do not propagate `lei` from the derived dict to registry adapters (CH, KvK, etc.) that received it as a lookup key rather than asserting it themselves.
- When in doubt: if the source's own data payload doesn't contain the identifier, don't put it in `identifiers`.

---

## `docs/status.md` and the README Status section

**Since Phase 347 a branch does not edit either file.** It adds a changeset
under `.phases/pending/` and the stamp workflow writes the row, the count and
the README line on `main` when the PR merges — see "Branches, pull requests
and the phase number" above. The rules below are what the stamp implements
(`backend/scripts/stamp_phase.py` asserts them after every change); they still
apply to any hand edit of the files, which should now be rare.

### `docs/status.md` is ONE unbroken markdown table

- **Never insert a blank line between phase rows.** A blank line terminates
  the table on GitHub: every row after it renders as raw pipe-text outside
  the table, which is how new phases have silently stopped appearing
  (cleaned up in `7e9f69e`).
- One row per phase, one line per row — `| 137 | <headline> |`. No wrapping,
  no hard line breaks inside a headline (they run to several hundred
  characters, and that is correct). Escape a literal `|` as `\|`.
- Rows are **appended in ascending phase order**, directly under the previous
  row. Never re-sort, never split the table, never put a sub-heading between
  rows. Inject a new row with an append / `awk`, never with an editor step or
  a heredoc that re-emits surrounding lines — that is what has introduced the
  blank lines.
- **Every row must end with a commit citation** — `Commit \`hash\`.` or
  `Commits \`a\`, \`b\`.` (short hashes in backticks). The `/changelog` page
  derives its GitHub links from exactly this clause (`extractCommits` in
  `frontend/src/lib/changelog.ts`); a row without it renders on the changelog
  with no link. Phases 68–70 dropped the convention and lost their links
  (restored in `6ecc723`).
- The whole file contains exactly **three** blank lines: after the H1, after
  the intro sentence, and before the closing test-suite paragraph.
  `grep -c '^$' docs/status.md` returning anything but `3` means the table is
  broken.
- Bump the spelled-out phase count in the intro sentence in the same edit
  ("OpenCheck has shipped through one hundred and thirty-eight phases"). It
  goes stale silently.

### README Status section — one phase, one line

```markdown
## Status

**Latest: Phase N** — one-line summary of the main change in that phase.

→ [Full development history](docs/status.md)
```

The summary is a single sentence of plain prose, with no commit hash and no
PR number — a compressed version of the status.md row's opening clause.
Replace the Latest line each phase; do not accumulate `Previous:` / `Earlier:`
tiers beneath it.

### Verify on GitHub, not in the app

`parseStatusMarkdown` walks status.md line by line and skips anything that
isn't a row, so **the `/changelog` page renders perfectly even when the GitHub
table is broken**. A clean changelog is not evidence. Look at the rendered
`docs/status.md` and `README.md` on GitHub, or run the `grep -c` above.

---

## A failure is never cached as "no record" (Phase 262)

`Cache.put_absent(key)` is the only way to remember that an upstream has no
record, and only for a **definitive** answer — HTTP 404, or 402/403 for an
endpoint the account's tier lacks. `Cache.get_payload` stops honouring a
cached absence after `cache.ABSENT_TTL_DAYS` (7), whatever `max_age_days`
says. A 5xx, a 429, a network error or an unreadable body is **never
cached**: record a `degradation` (`reason_for_failure("HTTP 503")` etc.) and
return. Until Phase 262 ARES cached any VR `HTTPStatusError` as `None` and
then cached the bundle built from it, and OpenCorporates' `_get_optional`
cached `None` on any exception — neither expired, so one outage made a
company read "found, nothing filed" until the next deploy. A bundle built
while a part was absent or failed must not be cached either (ARES caches its
bundle, under `ares/bundle-v3/`, only when VR returned data).
`tests/test_cache_hygiene.py` pins both.

## Other conventions

- **CI (Phase 266).** `tests.yml` and the drift checks run on a pull request
  and on a push to `main` — once per change, not twice — and a newer push to a
  PR cancels the run it supersedes. Every job has `timeout-minutes`. Every
  action is pinned to a commit SHA with its tag in a comment (Dependabot,
  `.github/dependabot.yml`, proposes the updates); add a new action the same
  way. Workflows are `contents: read` at the top, and only the job that uploads
  a release asset asks for `contents: write`, with `persist-credentials: false`
  on its checkout (uploads use `GH_TOKEN`). **One workflow pushes:**
  `stamp-phase.yml`'s `stamp` job commits the phase row to `main` (Phase 347)
  with the default token; if `main` ever gains a protection rule that blocks
  `GITHUB_TOKEN`, that job needs a token with bypass permission.
  **A second pushes since the Medium-feed ticket (20 Nov 2026):**
  `import-medium-feed.yml` commits new blog posts to `main` (data/blog only,
  `[skip ci]`), after the blog tests pass on them.
  `dependency-audit.yml` runs pip-audit over the locked runtime dependencies
  when `pyproject.toml` / `uv.lock` change and weekly. `openaleph-client` was
  removed — nothing imported it, and it held urllib3 at 1.x; the OpenAleph
  User-Agent version it supplied is now the constant `_OA_VERSION`.
- API keys go in `.env` only — never committed to the repo.
- **Never put `str(exc)` or `f"{exc}"` into a response, an SSE event or anything
  stored** — use `opencheck.secret_scrub.describe_exception(exc)` (or
  `safe_message(exc)` without the type prefix). httpx puts the full request URL
  in every `HTTPStatusError`, and CVR (`?apiKey=`) and OpenCorporates
  (`?api_token=`) authenticate in the query string, so a 401 used to carry the
  key into `source_error`, the replay cache and saved reports (Phase 233). A
  status error becomes `HTTPStatusError: HTTP 401 Unauthorized from <host>`;
  anything else is scrubbed of configured secret values, credential-named query
  parameters and URL userinfo. `tests/test_secret_scrub.py` pins every sink.
- Schema files use `extra="allow"` via `_Base` so unknown API fields don't break validation.
- `validate_raw()` is called at the end of `fetch()` on the fully-assembled bundle, before returning.
- BODS interest type for **directors/managing officials** is `seniorManagingOfficial`, not `appointmentOfBoard`.
- `appointmentOfBoard` is for right-to-appoint-and-remove style ownership interests.

---

## Deployment

- Backend is deployed on **Render** (https://api.opencheck.world). Environment variables (API keys, etc.) must be set in the Render dashboard as well as in `.env` for local development.
- **The frontend is served by the same service** (the Phase 88 single-service cutover): `opencheck.world` and `api.opencheck.world` both point at `opencheck-api`, which serves the built SPA from `/app/frontend_dist` (`OPENCHECK_FRONTEND_DIST`, `app.py`'s `spa_fallback`). The CORS origin is `OPENCHECK_CORS_ORIGIN`.
- **The `server: cloudflare` / `cf-cache-status` headers are Render's edge**, not a Cloudflare zone of ours: DNS is at GoDaddy. Render **Edge Caching** is on at "Common static files" (a dashboard setting, not in `render.yaml`; every deploy purges it). What it may keep is decided by our `Cache-Control` headers — `static_cache.py`: hashed `assets/*` a year, the HTML shell, `version.json`, `robots.txt` and `sitemap.xml` never, other static files an hour; a file download with no header of its own is `no-store`. Never choose "All files": JSON answers without a `Cache-Control` would be held for two hours.
- **First-load size is measured**: `frontend/scripts/measure-cold-load.mjs` (cold load, unthrottled and slow 4G). The "Speed up first load" ticket has the before/after tables.

---

## A provider's own instance names itself (the "OpenCheck Out" ticket, Step 2)

`opencheck/instance.py`, `GET /instance`, `frontend/src/lib/instance.ts`;
reader's page `docs/run-your-own.md`. Stephen's decisions (9 Dec 2026): a
reuser never calls its instance OpenCheck; "<name>, powered by OpenCheck" is
the form. Things that will be re-derived otherwise:

- **`OPENCHECK_INSTANCE_NAME` blank or "OpenCheck" is opencheck.world**, and
  every default keeps production exactly as it was. Never branch on the
  hostname; read `instance.is_reference()` / `useInstance().reference`.
- **The name replaces "OpenCheck" only where it is a brand**: titles,
  `og:site_name` / `og:title` / `twitter:title`, the header and footer
  wordmark, the share card, report titles. Prose about the software keeps
  "OpenCheck". Server HTML is rebranded on the way out by
  `InstanceBrandMiddleware` (`rebrand_html`), so the parity-pinned title
  templates (`site_pages.PAGES` ↔ `views.ts`, the `/entity` template) stay
  as they are in code; the SPA uses `brandTitle()`.
- **The blog and the GoatCounter default stay with opencheck.world**
  (`blog_enabled()`, `analytics_endpoint()`): a named instance would
  otherwise republish Stephen's blog and count its pages on opencheck.world's
  analytics. A new page or list that links `/blog` checks `blog_enabled()`.
- **The homepage source count is `GET /instance` → `source_count`**, with
  `FALLBACK_SOURCE_COUNT` until it answers.
- **Switching sources off** (`OPENCHECK_SOURCES_ONLY` / `OPENCHECK_SOURCES_OFF`,
  `sources.select_sources`). `REGISTRY` holds only the sources this instance
  runs; `ALL_SOURCES` holds every adapter, and `SWITCHED_OFF` the difference
  (named on `GET /instance` and on the Sources page). Everything that reads
  the registry leaves a switched-off source out by construction. **Read a
  source with `REGISTRY.get(id)` and handle `None`**; `REGISTRY[id]` is safe
  for GLEIF only (`REQUIRED_SOURCES`). The History tab drops a switched-off
  register's number in `timeline.service._unpack` (`_NUMBER_SOURCES`). An
  unknown id or `gleif` switched off stops the app at start-up. A test of a
  switched-off instance runs in a subprocess (`test_instance_sources.py`):
  the registry is read at import.
- **The BODS publisher is the instance** (Stephen, 10 Dec 2026):
  `instance.publisher()` for `publicationDetails.publisher`, `instance.party()`
  for `createdBy` / `assertedBy` (a named instance's uri is its own
  `OPENCHECK_FRONTEND_ORIGIN`, never opencheck.world). "Is this one of ours,
  not Open Ownership's or the OECD's" is `instance.published_here(stmt)` —
  never `publisher.name.startswith("OpenCheck")` again.

## A provider's sources can be their own package (the "OpenCheck Out" ticket, Step 4)

`opencheck/plugins.py`, `opencheck/testing/` (contract checks + the pytest
plugin `opencheck.testing.pytest_plugin`, registered under `pytest11`),
`RegistrationKey` / `lookup_by_registration` in `sources/base.py`,
`registration_key` + `_REGISTRATION_SOURCES` in `routers/hit_builders.py`;
reader's page `docs/source-plugins.md`, example package
`docs/examples/opencheck-acme-plugin/`. Things that will be re-derived
otherwise:

- **Entry-point group `opencheck.sources`**, name = source id, value a
  `SourcePlugin` (or a callable returning one). Loaded in `sources/__init__.py`
  after the REGISTRY literal and before `select_sources`, so
  `OPENCHECK_SOURCES_OFF` works on a plugin. `install()` adds the name to
  `SOURCE_NAMES`, reassigns `OFFICIAL_REGISTER_SOURCES` and adds the probe.
  `_mapper_for` and the hit-builder collection fall back to the plugin's.
- **A plugin that cannot load stops the app**; so does an id clash with a
  built-in or between two packages. Failures are scrubbed.
- **The suite never loads plugins**: `conftest.py` sets
  `OPENCHECK_LOAD_PLUGINS=0` (assignment, not setdefault). Tests of an
  installed plugin run in a subprocess with a fake dist-info on the path
  (`test_source_plugins.py`).
- **Country + number for every covered country**: `lookup_by_registration`
  + `registration_countries`. The key is built from the anchor's
  `registered_as` and jurisdiction (subdivision kept), local id
  `<COUNTRY>:<number as GLEIF files it>`, `derived` = every derived number.
  `fetch` must also work from the local id alone (deepen, retry).
- **`SourceHit.is_stub` defaults to True** — a plugin's card and search hits
  set it False; the contract's `hit_builder` check fails otherwise.
- Contract checks run offline (`testing.contract.offline()` patches
  `socket.connect` / `getaddrinfo`); asserts in an installed package are not
  rewritten, so every check returns problem strings with their own message.
- Not yet: register-anchored lookups don't call plugins; proprietary
  licences are Step 5.

## The blog is Markdown files served by the backend (the blog ticket, 20 Nov 2026)

`data/blog/posts/*.md` + `data/blog/media/`, `opencheck/blog.py`,
`routers/blog.py`, `scripts/import_medium.py`; reader's page `docs/blog.md`.
Stephen's decisions (20 Nov 2026) and the things that will be re-derived
otherwise:

- **opencheck.world is the original copy**: each post's `rel=canonical` is its
  own `/blog/<slug>`; the Medium story is credited ("First on Medium"), and its
  canonical link is changed by hand in Medium's story settings.
- **Server-rendered, like the entity pages** — registered before the SPA
  fallback; the header and footer link with a plain `href={BLOG_PATH}`, never
  a view; the Vite dev server proxies `/blog`. Look B "Ledger" (mockups on
  the Notion ticket): the date is said in words *and* as `publicationDate`.
- **The importer reads Medium's export zip** for the archive, and the author
  RSS feed (latest ten only) daily for new posts — `--feed`, run by
  `import-medium-feed.yml`, which writes only OpenCheck-tagged posts it does
  not hold (matched on `medium_id`) and never rewrites one. Story pages answer
  403 to scripts. It imports posts tagged `opencheck`, stores
  images as WebP and rewrites links between imported posts to `/blog/<slug>`.
  A post edited here is re-imported only with `--keep-existing` off on purpose.
  The zip holds personal data: `/blog/` at the repo root is gitignored.
- **Raw HTML in a post is escaped** (markdown-it `html: False`); `media_path`
  accepts only the importer's `NN.ext` names, so no path outside the folder is
  reachable. `data/blog` is in `tests/_data_root.py`'s `TRACKED_FALLBACK`.

---

## Frontend: BODSGraph (Cytoscape.js)

**Do not use `@openownership/bods-dagre`** — it was removed in Phase 44. The graph is now pure Cytoscape.js + `cytoscape-dagre`.

**Icon rendering**: BOVS entity/person icons are in `frontend/src/lib/bovsIcons.ts` as base64 data URIs (9 icons). They are rendered in a React HTML overlay (`position: absolute, pointerEvents: none`) above the Cytoscape canvas. The canvas background-image approach does NOT work for these SVGs because Adobe Illustrator export includes `xmlns:xlink` which causes browsers to silently refuse drawing on a tainted canvas.

**Flag rendering**: Country flags served from `/bods-dagre-images/flags/{code}.svg`. Applied in the same HTML overlay as icons. Flag badge position: 45° NE circumference — `(cx + r·cos45°, cy − r·sin45°)`. Badge size: proportional to node radius (0.75r × 0.50r).

**Signal badge rendering**: BOVS Option C risk overlays at 315° NW circumference — `(cx − r·cos45°, cy − r·sin45°)`. Single signal: labelled pill. Multiple signals: stack badge "N ⚠" in worst-severity colour. Signal→statementId mapping via `buildSignalMap()` which reads evidence fields.

**Overlay update**: `syncOverlayWithGraph(cy, updateOverlays)` (`lib/overlaySync.ts`) — synchronously on `viewport` (pan/zoom) and, coalesced to one per animation frame, on node `position` (a drag, a re-layout). Listening to `viewport` alone left a dragged node's icon and flag behind until the next pan. Never subscribe the overlay to `viewport` only. All coordinates computed in screen-space pixels.

**Edge styling**: All styled clones (`.own`/`.control`) from bods-dagre were removed. Arrowheads injected via custom SVG marker `#oc-bovs-arrow` in SVG `<defs>`.

**BOVS arrowhead marker**: injected after draw() — `<marker id="oc-bovs-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerUnits="strokeWidth" markerWidth="8" markerHeight="6" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" fill="#333"/></marker>`. Applied to all `g.edgePath path` elements.

**Edge categories** (Phase 122 palette): `ownership` (**#3b82f6** = `oo.node.blue`, the FullCheck accent), `control` (orange #e65100, dotted), `role` (**#7c3aed** = `oo.node.purple`, the BackgroundCheck accent, dashed), `unknown` (grey #888). Ownership and role deliberately share the mode-badge node colours: the network mode's accent *is* the ownership edge, and roles are held by people, which is what the people mode screens. Control keeps its orange — the node tier has none, and control must stay distinguishable from both. Edge **label** text is darkened for WCAG 4.5:1 (#1d4ed8 ownership, #9a3412 control, #6d28d9 role, #595959 unknown); the line colours themselves do not reach it at text sizes. These values live in **`frontend/src/lib/graphStyle.ts`** (Phase 124), not in
`BODSGraph.tsx`: the Cytoscape stylesheet and the generated legend both read
`EDGE_STYLE` from there, so a colour change moves the diagram and its key
together. `backend/opencheck/reporting/diagram.py` draws the exported PDF/HTML
diagram with **copies** of `EDGE_STYLE` (all four relationship kinds: colour,
label colour, dash, legend name, `endedColor`), `ENDED_EDGE.arrowFill` /
`minContrast`, and `bodsGraph.ts`'s
`INTEREST_LABELS`, `categorise()` type sets and `buildEdgeLabel`'s two-line cap.
Since Phase 221 **`backend/tests/test_reporting_diagram_parity.py` parses the
TypeScript and fails when either side moves alone** — change both in one
commit. Before that nothing pinned them and the PDF drew every non-ownership
edge purple and solid while the canvas drew control orange and dotted.
PDF edge labels use the canvas's words ("Owns 75–100%", "Controls"), never the
register's raw `details` (that stays in the table under each figure), and are
placed by `_place_label`: centred on the edge nearer its fanned end, wrapped
to the horizontal room there, slid along the edge until clear of nodes and
other labels.

---

## Frontend: Risk signal system

**`frontend/src/components/risk/RiskChip.tsx`**: `RISK_PRESENTATION` maps signal codes to `{label, classes}`. `CONFIDENCE_DOT`: `high`=`●`, `medium`=`◐`, `low`=`○`.

**Signal codes and colours** (bg / text):
- `SANCTIONED`, `RELATED_SANCTIONED` → rose (#ffe4e6 / #be123c)
- `SANCTIONS_CONTROLLED`, `RELATED_SANCTIONS_CONTROLLED` → deep rose (#ffe4e6 / #9f1239) — OpenSanctions `sanction.control`; deliberately the same rose family as SANCTIONED one shade darker, **not** the red of `FATF_BLACK_LIST` (#fee2e2 / #991b1b): an earlier red-50/red-800 pass was indistinguishable from FATF on the rendered share card. Sits between SANCTIONED and SANCTIONS_LINKED in both colour and `SIGNAL_STYLE.severity` (7 / **6** / 3). Chip label mirrors OpenSanctions' own display name, "Sanction ownership or control"; `og_image.py` carries the shorter "Sanction control" because the long form truncates in the share card's fixed-width pill
- `SANCTIONS_OWNERSHIP_TEST` (Phase 342) → the deep sanction-control rose (`SANCTION_CONTROL_CLASSES`, shared with `SANCTIONS_CONTROLLED`), graph severity 6, mark "50"; `SANCTIONS_OWNERSHIP_TEST_POSSIBLE` → slate context palette, severity 0, mark "50?". Labels name a test ("Sanctions 50% test met" / "…: may meet"), never "Sanctioned"
- `SANCTIONS_LINKED`, `RELATED_SANCTIONS_LINKED` → amber (#fef3c7 / #b45309)
- `EXPORT_CONTROLLED`, `RELATED_EXPORT_CONTROLLED` → deep rose (#ffe4e6 / #9f1239), severity **5** — a listing of the party itself, above DEBARMENT (4), below SANCTIONS_CONTROLLED (6). `EXPORT_CONTROL_LINKED` (+related) → amber, severity 3; `EXPORT_RISK` (+related, upstream label "Trade risk") → orange, severity 2. No suppression within the export family — upstream declares no superset relationship (Phase 118)
- `COUNTER_SANCTIONED`, `RELATED_COUNTER_SANCTIONED` → slate (#f1f5f9 / #334155) — OpenSanctions `sanction.counter`. Deliberately **outside** the rose/amber sanctions ramp, not merely a lighter rose: the Phase 105 failure was a counter-designation by a non-democratic regime reading as a shade of "Sanctioned", and any red or amber reproduces it. Graph `SIGNAL_STYLE.severity` is **2** — below `SANCTIONS_LINKED` (3), inverting the structural ranking on purpose, since the graph stacks worst-severity-wins and a counter-listing must never outrank a signal with an actual compliance consequence. `RiskChip.test.ts` fails the build if either chip's classes match `/rose/` or `/amber/`
- `FATF_BLACK_LIST` → red (#fee2e2 / #991b1b)
- `PEP`, `RELATED_PEP` → violet (#f5f3ff / #6d28d9)
- `COMPLEX_CORPORATE_STRUCTURE` → retired Phase 272; slate context palette for stored reports only
- `FATF_GREY_LIST` → orange dark (#fff7ed / #9a3412)
- `EU_TAX_NON_COOPERATIVE` (Phase 319) → cyan, the `oo.taxlist` token tier (#ecfeff / #155e75), graph severity 1 — Annex I of the EU tax list; a tax-governance list with no AML EDD obligation, so deliberately outside the rose/red/orange AML ramp. Annex II is not read. See `docs/risk-signals.md`
- `NON_EU_JURISDICTION` → slate context palette (orange on the og share card)
- `OFFSHORE_LEAKS` → amber (#fef3c7 / #92400e)
- `TRUST_OR_ARRANGEMENT` → indigo (#eef2ff / #4338ca)
- `COMPLEX_OWNERSHIP_LAYERS` → sky (#f0f9ff / #0369a1)

**Signal→BODS node mapping** (evidence fields) — owned by `frontend/src/lib/signalScope.ts`, **not** by `BODSGraph.tsx`. Add a new evidence shape there and every consumer picks it up:
- `SANCTIONED`, `PEP` → `evidence.statement_id` (added in Phase 45 via `_bods_stable_id(source_id, hit_id)` in `risk.py`)
- `RELATED_SANCTIONED`, `RELATED_PEP`, and a related party's `OFFSHORE_LEAKS` (icij) → `evidence.subject_statement_id`, plus `evidence.subject_statement_ids[]` when the party spans several statements. Since Phase 282 a related-party screen emits **one signal per party per upstream record** naming every statement of the deduped party (`related_targets.attach_to_party`), never one copy per statement — a consumer that needs "which statements" reads the list, and anything counting signals counts parties
- `TRUST_OR_ARRANGEMENT`, `NOMINEE`, `STATE_CONTROLLED` (Phase 240) → `evidence.matches[].statement_id`
- `NON_EU_JURISDICTION`, `FATF_BLACK_LIST`, `FATF_GREY_LIST`, `EU_HIGH_RISK_THIRD_COUNTRY`, `EU_TAX_NON_COOPERATIVE` (Phase 319), `SUBSIDIARY_LISTED_JURISDICTION` (Phase 273) → `evidence.jurisdictions[].statement_id`. Since Phase 273 the list signals hold only the subject and its owners (`position`: `subject` / `above`); subsidiaries are in the slate context note
- `COMPLEX_OWNERSHIP_LAYERS` → `evidence.longest_path[]` (array of statementIds, subject first — the chain runs upwards from it) plus `evidence.subject_statement_id`

**Signal scoping across render sites (Phase 109)** — `RELATED_*` signals are assessed against the **merged** bundle late in `_lookup_pipeline` and ride on the top-level `risk_signals` event; a `/deepen` response carries only that source's own findings. So the three `BodsGraphExplorer` render sites see different lists, and the two per-bundle ones saw no cross-source signals at all: a node the risk panel called sanctions-linked rendered unbadged, i.e. as "checked and clean".

`lib/signalScope.ts` closes that gap. `scopeCrossSourceSignals(signals, statements)` keeps a signal only when its code starts with `RELATED_` **and** `signalStatementIds()` intersects the bundle's `statementId`s; `buildSignalMap()` (moved here from `BODSGraph.tsx`) is built on the same mapping, so the filter and the badge renderer cannot drift — that drift was the bug. Wiring: `App.tsx` → `QuickCheckPanel` → `SourceBucketCard subjectSignals` → `HitRow` → `DeepenBlock` (merged with `detail.risk_signals` via `mergeSignals`, plus a caption naming the count); `FullCheckPanel` → `SubsidiaryNetwork signals`. `EsgPanel`'s `DeepenBlock` defaults to `[]` — deliberate, it has no subject-level list.

Scoping is **RELATED_\* only, on purpose**. Subject-level codes stay out because their evidence is computed over the merged graph: a source bundle usually holds only a fragment of a `longest_path`, so badging `COMPLEX_OWNERSHIP_LAYERS` there would assert something untrue of the graph on screen (same for `FATF_*` via `jurisdictions[]`). `signalScope.test.ts` pins that exclusion — widening it should require editing a test, not relaxing a predicate.

**"As filed" annotations (Phase 108)** — `frontend/src/lib/annotations.ts` holds the pure logic plus a **module-scoped** toggle store (`getAsFiled` / `setAsFiled` / `subscribeAsFiled`, read in components via `useSyncExternalStore`). Deliberately not per-card React state: a lookup renders many source cards and they must switch together. Default is OpenCheck's reading, and the toggle only renders when `annotatedFieldCount(statements) > 0`. `annotationsAt()` matches the RFC6901 pointer **exactly** — never a prefix — so an annotation on `/recordDetails/interests/0/type` cannot be attributed to interest 1 or to the whole interest. Unescape `~1` before `~0` or a field named `a~1b` addresses `a/b`. Wired into `PersonStatementCard` (birthDate) and `RelationshipStatementCard` (interest types); add new call sites by passing the annotation array to `<AnnotatedValue>`.

---

## Design system: the primitives (Phase 122)

`frontend/src/components/ui/` — `Button`, `Chip`, `SectionLabel` /
`SectionHeading`, `Icon`, exported from `ui/index.tsx` (named exports, no
default, mirroring `icons/index.tsx`). **Use these rather than restyling a
`<button>` or a `<span>` in place.** They exist because the audit found the
same meaning wearing nine button styles, twelve chip families and eight
eyebrow variants — the drift came from every component styling its own.

- **`Button`** — `primary | secondary | ghost | warn | danger`, sizes `md`
  (44px, the default) and `sm` (36px, pointer-dense rows only). `warn` is
  "incomplete, not failed" (the re-run affordance); `danger` is reserved for
  a failure the user must act on, **never** for an empty result. Export
  `buttonClasses()` for an `<a>` that must look like a button — a second
  implementation is how they diverged the first time.
- **`Chip`** — tone chosen by what the chip *asserts*, never by how alarming
  it should look: `risk | context | warn | ok | neutral | accent`. Pass
  `confidence` to get the ●/◐/○ glyph **plus** its screen-reader label; v1
  marked the glyph `aria-hidden` and named the level nowhere else.
- **`Icon`** — one stroke set on a 24 grid, `currentColor`, `aria-hidden`
  unless it is the only content of its control. The four mode glyphs are
  the shipped v1 mode-card paths, copied coordinate-for-coordinate.

**Tokens added:** `oo.soft` / `oo.softBorder` (the `#eef1fb` / `#cfd6f5`
pair, previously hardcoded 24×), semantic `oo.warn.*` / `oo.ok.*` /
`oo.info.*`, the `oo.graph.*` relation palette, `oo.node.teal`, and an
eight-step named type scale (`text-oo-meta` 12 → `text-oo-display` 26).
The 520 existing `text-[NNpx]` arbitrary values migrate component by
component — new code uses the named steps.

---

## The six check modes (Phase 122/123, 185, 190)

`quick | full | background | subsidiaries | history | esg`, owned by
`frontend/src/lib/checkMode.ts` (pure, so it is testable — the frontend suite
is logic-only). The mode is the report's top-level structure: a tablist under
the subject and verdict, which stay put across a switch. `MODE_ACCENT` there
is the token file for the six accents (allowlisted for hex like
`lib/features.ts`); `TOPIC_MODES` names the three that sit after the divider.

- **The mode is in the URL** (`?mode=`), and QuickCheck deliberately writes
  no parameter — a shared QuickCheck link keeps the short form it has always
  had. `documentTitleFor` keeps QuickCheck's title byte-identical to the
  server-rendered `/entity` template (`NAME - OpenCheck`, hyphen not
  em-dash); only a non-default mode appends a segment.
- **`selectMode` is the single entry point.** It writes the URL, fires the
  analytics event once per actual change, and moves focus into
  `#panel-<mode>` — switching unmounts most of the page, and v1 left focus
  on `<body>`.
- **Climate & ESG is a tab, not a section.** It used to render inside
  QuickCheck, reachable by scrolling and by nothing else. It sits after a
  divider because it is a different question, not a fourth depth of check.
- **Subsidiaries (Phase 185) is the second topic tab**, before ESG: what the
  company owns, from every list OpenCheck holds — GLEIF Level 2 (moved from
  the bottom of FullCheck), OECD-UNSD MEIP (moved from the bottom of
  QuickCheck), EITI's declared list (moved out of the ESG card) and GEM's
  directly owned entities (never rendered before). The non-GLEIF lists come
  from `GET /subsidiaries/declared` (`opencheck/subsidiaries_declared.py`),
  which is **UI-only**: the documented API, `/export` and MCP stay on the
  GLEIF network. Lists are kept apart per source and never merged — they
  disagree because they measure different things, and the tab says so. An
  LEI is attached only where a source's own data carries one; a name match to
  another list is offered with a match chip, never asserted
  (`lib/subsidiariesMode.ts`). The phone tab strip is a 2-column grid, so an
  odd tab count spans the last cell.
- **History (Phase 190) is the third topic tab**, between Subsidiaries and
  ESG: how this company's records changed, merged across every register that
  keeps a change log. The merge was not new — `timeline/assemble.py` has
  clustered cross-source identity changes in a 400-day window and ranked their
  dates (effective > recorded > snapshot) since Phase 146, across **five**
  sources, not the two its docstrings claimed. What was new is that it has a
  home. Before this it rendered behind a "Changes over time" button on each of
  the five source cards whose source emits history, and **every one of them
  mounted the same entity-wide, all-source timeline** — up to five identical
  copies per report, each captioned by a source that contributed part of it,
  none addressable. If you are tempted to put a merged artifact behind a
  per-source affordance again, this is the phase that says don't.
  `lib/historyMode.ts` is the values layer (labels incl. the `cvr_denmark` one
  that was missing, `recordUrl` for all five registers, the coverage sentence,
  the 10-row cap); `/history` gained `registry_numbers` so a New Zealand,
  Estonian or Danish row can link back to its record — before it, only GLEIF
  and Companies House could. The tab states the scarcity: five registers keep
  a change log and the rest answer only about now, so a thin timeline is a
  record-keeping fact, not a fact about the company. **Phase 263 made it six**:
  the New York Department of State (`timeline/ny_dos.py`), reconstructed from
  the rows `ny_dos`'s ordinary fetch returns — see "New York DOS" below.
  Connecticut joined it from the Filing History (`timeline/ct_sots.py`) — see
  "Connecticut is a live read of data.ct.gov" below.
- Entity-scoped sections (risk signals, structural context, cross-source
  identifiers, possibly-same) are guarded `mode === "quick"`. They were
  `mode !== "background"`, which silently included the new ESG tab.

---

## Source findings: the sentence on a hit row (Phase 123)

`SourceHit.finding` is **a sentence**; `SourceHit.summary` is the identifier
fragment it has always been (`"GB · registered entity"`), consumed by the
search-result rows, the share card and `og_image.py`. **Do not repurpose
`summary`** — a dozen call sites depend on its shape.

Templates live in `backend/opencheck/findings.py`; its module docstring
carries the ten rules, and every template is built from `clauses_to_sentence`
so a missing field shortens the sentence rather than emitting `None` or a
dangling `at %`. The two rules that matter most: **assert nothing about risk
or corroboration** (that is the signals layer, with its own confidence
model), and **state absence in the same voice as presence** — silence reads
as "nothing to see".

**Twenty-four** adapters have templates (`inpi` for its not-in-the-RNE row only): `gleif`, `bods_gleif`, `opensanctions`,
`companies_house`, `opencorporates`, `openaleph`, `ted_eu`, `wikidata`,
`everypolitician`, `gemi_greece`, `climatetrace`, `eiti_assessment`,
`eiti_soe`, `cr_hongkong`, `acra_singapore`, `meip`, `dlcp_dc`, `ny_dos`, `jar_lithuania`, `ariregister`, `brreg`, `gcis_taiwan`, `estma`, `nta_japan`. Adding one means **two** edits — the template here *and*
`finding=finding_<name>(r)` in that adapter's `_bh_<name>()`; a template
nobody passes is dead code, and nothing fails to warn you. The
frontend falls back `finding → summary → nothing`
(`frontend/src/lib/sourceFinding.ts`), so an adapter without one renders
exactly as it did before. **When you add a template, check what the adapter
actually parses first** — the first seven turned up six cases where the
obvious sentence was not supportable: the GLEIF Parquet extract has no
percentages or parent names, OpenSanctions' dataset slugs cannot be widened
into regime names without inference, OpenCorporates has `gb` and not
"England and Wales". Say less rather than more.

**Two GLEIF templates, one vocabulary.** `finding_gleif()` reads the live
`GleifAdapter.fetch` bundle — the source every lookup shows;
`finding_bods_gleif()` reads Open Ownership's Parquet extract, which is in
`_DELIBERATELY_UNREGISTERED` and serves only the three curated
`bulkBods: true` examples. **Check which one you are editing** — the first
pass put the template on the curated path only, so the live GLEIF row had no
sentence at all.

Both say **"consolidated by"** and never "owns", "holds", "shareholder" or a
percentage, because GLEIF Level 2 is *accounting consolidation*
(`IS_DIRECTLY/ULTIMATELY_CONSOLIDATED_BY`) — a consolidating parent need not
be a shareholder, and GLEIF publishes no percentage anywhere in Level 2.
`test_findings.py` runs three parametrized guards over every producible GLEIF
sentence and fails the build on a `%`, on an ownership verb, or on a missing
`consolidat`. A missing parent is a **reporting exception** — a permitted
filing defined by the LEI ROC policy, worded as such and never as a refusal
to disclose; `_GLEIF_EXCEPTION_PHRASES` maps the five reasons `NON_PUBLIC`
absorbed in Reporting Exceptions Format 2.1 to the same wording as the code
that replaced them, and an unrecognised code still reports that an exception
was filed rather than guessing at its meaning. Exception reasons are read
from both `exceptionReason` (live API, OO dump) and `reason`, as
`mapper.py:1935` does. "Direct subsidiaries" is only said where the data says
direct: the live count comes from GLEIF's `/direct-children` endpoint, while
the Parquet relationship table holds ultimate links too.

---

## Brand: Check-mode badges (QuickCheck / FullCheck / BackgroundCheck)

Reusable circular badges for social-media overlays, one per check mode —
generated 2026-07-23, shipped as transparent PNG (1280×1280, 2x) + SVG in
`outputs/mode-badges/`. Regenerate via the Cowork skill `checkmode-badges`
(delivered as a `.skill` file to Stephen) rather than hand-editing the PNGs
— needed again for a 4th mode or any re-brand.

**Palette — reused from the shipped design system, nothing invented.** The
hex values already existed hardcoded in `frontend/public/logo.svg` and
`OpenCheckIcon` (`components/icons/index.tsx`); this pass formalised them
as named tokens (`oo.mark.*` / `oo.node.*` in `tailwind.config.js`,
mirrored as `--oo-mark-*` / `--oo-node-*` in `index.css`):

| Token | Hex | Source | Badge |
|---|---|---|---|
| `oo.mark.navy` | `#0d1b3e` | logo.svg mark navy | badge background (all 3) |
| `oo.mark.line` | `#93c5fd` | logo.svg network-edge colour | FullCheck glyph edges |
| `oo.mark.checkBlue` | `#2563eb` | logo.svg "Check" wordmark colour | — |
| `oo.node.green` | `#22c55e` | logo.svg / `OpenCheckIcon` network node | **QuickCheck** accent |
| `oo.node.blue` | `#3b82f6` | logo.svg / `OpenCheckIcon` network node | **FullCheck** accent |
| `oo.node.purple` | `#7c3aed` | logo.svg / `OpenCheckIcon` network node | **BackgroundCheck** accent (near-matches the PEP/RELATED_PEP violet `#6d28d9` in the risk-signal system above — fitting for a people-screening mode) |
| `oo.node.teal` | `#0d9488` | **invented, Phase 122** | **Climate & ESG** accent — the fourth mode. The one colour in the badge set not lifted from `logo.svg`: three modes had three logo nodes, a fourth has none. The alternative, reusing `oo.green` `#25cb55`, sits three hex values from QuickCheck's `#22c55e` and was indistinguishable from it in the mode tab strip |
| `oo.graph.same` | `#b45309` | possibly-same edge colour | **History** accent (Phase 190) — the palette's one warm, archival value, and already what the /features card for this feature wore, so the tab arrived in the colour the feature had all along. Tab glyph = the existing `history` in `ui/Icon.tsx` (a clock rewound), the same glyph the removed "Changes over time" button drew inline |
| `oo.graph.control` | `#e65100` | graph control-edge colour | **Subsidiaries** accent (Phase 185) — the fifth mode lists what a company *controls*, as FullCheck wears the ownership-edge blue. Nothing invented; glyph `#fdba74`. Tab glyph = `subsidiaries` in `ui/Icon.tsx` (one parent over three children on a bus) |

**Note this is a brand-mark tier, deliberately distinct from the UI's
`oo.navy` (`#191d23`) / `oo.blue` (`#3d30d4`)** — the logo has always
shipped with its own darker navy and a different blue than the app chrome;
that split already existed in production, this just names it rather than
introducing a new one.

**Badge construction (per mode):** `oo.mark.navy` circle, 640×640 CSS px
(2x device scale factor → 1280×1280 PNG output), double stroke ring in the
mode's `oo.node.*` accent (10px solid + 1.5px/50%-opacity hairline
inside it), drop shadow tinted `rgba(61,48,212,0.38)` — same hue as the
`oo-card` shadow token, just stronger, so the badge still reads as a stamp
over an arbitrary photo background. Centred icon, "Bitter" 700 white
wordmark below it, short accent-coloured underline rule.

Icons: QuickCheck = ⚡ (Noto Color Emoji), BackgroundCheck = 👤 (Noto Color
Emoji), FullCheck = the network image with linked nodes as shown in the
OpenCheck logo — literally the same 3-node triangle from `logo.svg` /
`OpenCheckIcon` (identical node/edge coordinates, not a redrawn shape).
**Gotcha:** the triangle's outer nodes sit at the SVG viewBox edges (x=0,
y=0, y=72 with r=11) — pad the viewBox by the node radius on every side or
the outer nodes render as clipped half-circles.

Fonts: Bitter (headings) + DM Sans (body), matching the app exactly —
self-hosted as base64-embedded `woff2` in the generation script rather
than a live Google Fonts fetch, since headless-Chromium screenshot
generation shouldn't depend on network access being available at render
time.

Files: `outputs/mode-badges/{quickcheck,fullcheck,backgroundcheck}-badge.png`
+ `fullcheck-badge.svg` and `esg-badge.svg` (fully vector, no emoji-font
dependency, safe to recolour/edit by hand). **`outputs/` is gitignored**, so
the badges live on Stephen's disk only and are delivered as files, never
committed. `esg-badge.svg` ships vector-only: its PNG must come from the
`checkmode-badges` skill, which embeds Bitter as base64 woff2 — a headless
render without that font substitutes the wordmark face silently. The ESG
glyph is the same leaf path as the mode tab (`components/ui/Icon.tsx`, name
`esg`), copied rather than redrawn, for the same reason FullCheck's glyph is
the literal logo triangle. Dated per-post share cards (e.g.
`outputs/backgroundcheck-share-2026-07-23.png`) drop the relevant badge
into a 1200×630 layout following the existing `opencheck-social-*.html`
convention — OpenCheck logo top-left, Bitter headline, accent-coloured
top/bottom bars, `opencheck.world` in `oo.blue`.

---

## A relationship names its parties by recordId — resolve, never compare (Phase 210)

BODS v0.4: `subject` / `interestedParty` hold the party's **recordId**. Every
OpenCheck mapper sets `statementId == recordId` for entities and people, so for
207 phases every consumer keyed its lookups on `statementId` and happened to
work. The OECD's MEIP statements (Phase 208) are the first with a hash
`statementId`, a `meip-entity-N` `recordId` and — on **every** statement — a
`declarationSubject` naming the group *head*. First production lookup: A/S
Norske Shell and SHELL PLC drew as two unlinked nodes.

- **One resolver each side:** `backend/opencheck/bods/refs.py`
  (`party_ref`, `statement_index`, `resolver`) and `frontend/src/lib/bodsRefs.ts`
  (`partyRef`, `refIndex`, `resolveRef`). They map any spelling — statementId,
  recordId, bare string or legacy `describedBy*` wrapper — to the
  **statementId** every index in the codebase is keyed on. Unknown references
  come back unchanged so a dangling edge still reads as dangling. **Never
  compare a relationship reference against a statementId set directly** —
  resolve it first.
- **Tier order is strict and matters:** statementId > recordId, and nothing
  else. Until the declaration-subject phase `declarationSubject` was a third
  tier — it names *another* statement (the network's subject), so in a bundle
  without the subject's own statement it pointed the subject's id at whichever
  party came first. See "declarationSubject names the network's subject" below.
- Wired into: `risk.py` (`_relationship_endpoints(stmt, resolve)` — all four
  loops build `_resolve = _refs_resolver(bods)`), the PDF/Markdown report
  `by_id`, `narrative/packet.py`, the Senzing / Neo4j / FtM exports, and on the
  frontend `bodsGraph.ts` (graph + tree), `reconcile.ts`, `backgroundCheck.ts`
  and `SourceBucketCard`'s statement lookup. `bods/rdf.py` was already right
  (it links on recordId, as the standard does) and `bods/validator.py` already
  accepted both. Regression: `tests/test_bods_refs.py` and
  `src/lib/bodsRefs.test.ts`, both on a bundle in the OECD's exact shape.

---

## `declarationSubject` names the network's subject (the declaration-subject phase)

BODS v0.4: `declarationSubject` is "a recordId value for the subject of a
beneficial ownership network", and every statement about a declared network
"MUST contain the subject's recordId as its declarationSubject". Until this
phase every OpenCheck entity and person statement carried **its own**
recordId there and a relationship its *immediate* subject's — the Ørsted
lookup of 22 Oct 2026 showed a Wikidata party with `statementId == recordId
== declarationSubject`. Stephen's decision (23 Oct 2026): **per source** —
each source bundle's statements name *that source's own* subject record, so a
bundle read alone is a declared network in its own right. Things that will be
re-derived otherwise:

- **The factories still default to self.** `make_entity_statement` /
  `make_person_statement` write the party's own recordId, a relationship its
  immediate subject's; the value is stamped *after* mapping by
  `bods/declaration.py`, never by a mapper. A new mapper needs nothing.
- **Two passes, one rule.** `stamp_bundle` runs where one source's bundle is
  mapped — `/deepen`, `_safe_deepen`, the FullCheck register hop
  (`routers/expand.py`), the subsidiary network — and finds the subject by
  `find_subject`: the lookup's subject reference (`_safe_deepen(subject=…)`,
  an LEI or Phase 290's `SCHEME:id`) → an entity statement carrying the
  adapter's `hit_id` as an identifier (a register bundle carries no LEI, and
  `/deepen` knows only the hit id) → the only entity in the bundle → the one
  entity every relationship names as its subject, itself no interested party
  (`relationships` — an LEI-keyed bundle that asserts no LEI: `cac_nigeria`,
  `eiti_bo`, `eiti_soe` on `/deepen`) → nothing.
  `stamp_merged` then runs over the merged lookup bundle, where
  `subject_statements`' referent group names every source's subject at once,
  and restamps each source's statements to its own member. Both work on
  copies and leave another publisher's statements alone (`VERBATIM_SOURCES`,
  Open Ownership's stored bundles).
- **A miss is loud, never invented.** An unresolved bundle keeps the factory
  default and is counted on `/signalstats` → `declaration_subject` by
  `source_id|outcome` (`bods.declaration.OUTCOMES`: `ref`, `hit_id`,
  `single`, `relationships`, `unresolved`). The weekly BODS quality sweep fails
  `declaration_subject_not_subject` on a value naming no party, a source whose
  statements name more than one subject, or a subject that does not name
  itself.
- **The merged pass reaches the response through an event** (26 Oct 2026,
  the BODS quality sweep). `/lookup`, the exports and saved reports are folded
  from `deepen_result` payloads, which carry the first pass only; until this
  fix `stamp_merged`'s output stayed inside the pipeline. The pipeline yields
  `declaration_subjects` (`network_subjects`: source key → subject
  `recordId`) and `fold_lookup_events` applies it with
  `apply_network_subjects`; a run recorded before the event folds as it did.
  Anything new that changes statements after the deepen pass needs its own
  event, the listing / integrated-ownership pattern.
- **The resolver has no `declarationSubject` tier.** Nothing references a
  party by it (v0.4 references by recordId; OpenCheck's own by statementId,
  equal for now). `test_frontend_parity.py` pins two tiers.
- **The frontend's `reconcileBods`** carries the members' declaration onto a
  merged statement and remaps every party's to the subject's canonical id.
- **The resolver keeps two tiers and no `declarationSubject` alias**
  (Stephen, 23 Oct 2026, after a challenge): the BODS MUST is about what a
  statement *contains*, which the stamp satisfies; a lookup path by
  `declarationSubject` would point a chain's middle company at the subject.
- **A source's several records of the subject fold onto one** (the
  one-subject-per-source follow-up, 24 Oct 2026). OpenAleph returned three
  PSC-derived records of Ørsted, each its own bundle; `stamp_merged` only
  folds members of the subject's referent group, and `REG-DK 36213728`
  never joined GLEIF's `DK-CVR 36213728`. `reconcile._identifier_keys` /
  `identKeys` now give a `REG-<country>` identifier the `JUR:<country>:`
  key (the statement's own jurisdiction, where present, must agree) — the
  reading `subject_keys` has had since Phase 290. A source naming more than
  one subject in a merged bundle is a referent-join gap, not a sweep rule to
  relax.

## A `statementId` names its content; a `recordId` names the record (the content-addressed phase)

Phase B of the record-id ticket. BODS v0.4: a `statementId` is unique per
statement, a `recordId` stable across a record's versions. Until this phase
every OpenCheck entity and person had the two equal, so a changed record kept
its id. Stephen's decisions (23 Oct 2026): hash `recordDetails` +
`recordStatus`; exclude annotations, `statementDate` and `retrievedAt`;
relationships-by-recordId first as its own PR; the minimal FullCheck remap
(the structured one is its own ticket); one curated-narrative regeneration
after deploy. Things that will be re-derived otherwise:

- **`recordId` is unchanged** — `_stable_id(source, kind, local_id)` — so
  every key in the codebase still works. **`statementId` =
  `content_statement_id(recordId, recordDetails, recordStatus)`** =
  `_stable_id(recordId, "content", sha256[:16])`; `publicListing` is left
  out of the digest because the listing is stamped after the sources settle
  and the node must keep its id. A relationship's id follows the same rule
  (the old closed-variant salt is gone). `refresh_statement_id(stmt)`
  recomputes it in place; `stale_statement_id(stmt)` says whether it needs
  to. Another publisher's statements (no `opencheck-` recordId: MEIP, Open
  Ownership's bundles, `_oo_republish`) are never touched.
- **Every `map_*` is `@content_addressed`** (`bods/statements.py`). A mapper
  that edits a statement after the factory — `apply_register_status`, a
  legal-form label, an industry code, the Estonian prefix strip — would
  leave a stale id, so the decorator recomputes it as each statement leaves
  the mapper; generators stay generators (the Phase 314 scope rule holds).
  A new mapper takes the decorator on its `def map_<source>` line;
  `test_content_addressed_statement_id.py` fails on a registered one without
  it. `apply_register_status` and `classify_government_entities` refresh in
  place too, for callers outside a mapper.
- **Three guards**: the conftest mapper guard (`_entity_subtype_guard`)
  fails a yielded statement whose id is stale; the weekly BODS quality sweep
  has `stale_statement_id`; `unique_statements` dedupes entities and people
  on `recordId` (the later reading of one record wins) and relationships on
  `statementId` (a closed version beside an open one is two statements).
- **References are recordIds, everywhere.** Every mapper passes
  `x["recordId"]` to `make_relationship_statement`; the risk engine's
  predicted ids (`risk.py`'s FtM subject-level signals via `_ftm_record_id`,
  the GLEIF exception bridges, `expand.py`'s GLEIF subject) are recordIds.
  **`bods/refs.py::resolve_signal_references`** maps every evidence reference
  (`SIGNAL_REFERENCE_FIELDS`: `statement_id`, `subject_statement_id(s)`,
  `matches[]`, `jurisdictions[]`, `longest_path`,
  `ended_relationship_statement_ids`, and since 25 Oct 2026
  `RECORD_CONSISTENCY`'s `subject_statements` and the GLEIF exception
  signals' `exceptions[]` — both found by a production sweep of every
  id-bearing evidence key; name a new one here) to statementIds through the Phase 210
  resolver. It runs inside `_merge_signals(..., bods=)` — both lookup
  pipelines, `/report`, the FullCheck hop — and on `/deepen`. A signal
  built elsewhere must go through it before a consumer keys on it. Before
  this phase the FtM path predicted `_stable_id(source, hit_id)`, a two-part
  id no mapper wrote, so SANCTIONED/PEP evidence never found its node.
- **A test that compares two mappings of one record compares minus
  `statementId`** when their content differs (the GLEIF mirror-vs-live test:
  trimmed identifiers move the id). A test that keys the engine's output —
  `former_party_ids`, `officer_only_entity_ids`, `check_unreferenced_entities`
  — reads statementIds; a test that builds a reference passes a recordId.
- **FullCheck's `_anchor_replacements` rewrites both ids** of each subject
  statement onto the anchor (a statementId on the canvas); the hop's edges
  carry recordIds, the node is keyed on the statementId. The table is applied
  **field by field** since the structured-remap phase (24 Oct 2026):
  `refs.remap_statement_references` (`STATEMENT_REFERENCE_FIELDS` —
  `statementId`, `recordId`, `declarationSubject`, the party references in
  either spelling, `componentRecords`) and `refs.remap_signal_references`
  (the `SIGNAL_REFERENCE_FIELDS` **plus** any `statement_id` /
  `…statement_ids` key at any depth of `evidence` — the risk engine nests
  ids in `state_holdings[].parties[]` and `elements[].statement_ids`). Free
  text — an annotation sentence, `details`, a signal `summary` — is never
  read; the `json.dumps().replace()` it replaced rewrote every occurrence. A
  new evidence shape that holds ids under some other key name needs a name
  in `SIGNAL_REFERENCE_FIELDS`; `test_expand_structured_remap.py` pins both
  lists. The collapsed statement's `recordId` is rewritten to the anchor's
  *statementId* on purpose (Stephen): the resolver takes it at tier 1 and
  the canvas drops the statement as a duplicate of the anchor's.
- **After deploy**: Ørsted's QuickCheck shows `statementId ≠ recordId` on
  every OpenCheck statement and badges on OpenSanctions subject nodes;
  regenerate the six curated narratives once.

## OECD-UNSD MEIP is a source, as the OECD's own BODS (Phase 208)

From Phase 69 to 207 MEIP was a *signpost*: a card at the bottom of QuickCheck
(later the head of the Subsidiaries band) fed by its own `meip` SSE event, with
no statements and no graph nodes. In September 2026 the OECD published the
Global Register in **BODS v0.4** and Phase 208 reversed the July 2026 decision:
`sources/meip.py` is a registered, LEI-keyed adapter; `map_meip` is a
**passthrough** (`bods_statements` are the OECD's statements, verbatim — do not
"improve" them, the point is to show what the OECD published beside GLEIF); the
`meip` SSE event, `ReportResponse.meip`, `MeipSignpost.tsx` and the `MeipMatch`
types are gone. One code path.

- **The store is `data/meip.sqlite`** (66 MB; 29 MB gzipped), packed by
  `backend/scripts/build_meip.py` from the OECD's JSONL **and** the Global
  Register XLSX (`data/globalregister2024.xlsx`) — the spreadsheet supplies each
  member's immediate parent, which the BODS file omits (every edge runs straight
  to the group head). Published as the `meip-bods-2024` release asset
  (`OPENCHECK_MEIP_DB_URL` default) and downloaded at boot by `warm_meip_db()`,
  the PSC-graph boot rule; on Render it lives at `/var/data/meip.sqlite`
  (`OPENCHECK_MEIP_DB_FILE`). Without the file `covers_lei` is False for every
  LEI and the source is never announced. The Phase 69 JSON tables stay only as
  the Subsidiaries tab's fallback (`context.complete: false`).
- **Say "listed in the X group", never "owned by".** MEIP records group
  membership under a statistical methodology; every relationship is
  `unknownInterest` / `directOrIndirect: unknown`. `finding_meip` and the tab's
  `meipContextLine` both keep that vocabulary and `test_meip` fails on an
  ownership verb. `risk.py` excludes `meip` from the `COMPLEX_OWNERSHIP_LAYERS`
  count (`_LAYER_COUNT_EXCLUDED`) — one hop to the head is not a layer count.
- **Carried through as published, by decision (Stephen, 15 Sept 2026):** ~4% of
  head rows carry the LEI of a different entity in the group (Munich Re's head
  is a UK pension trustee); 113 LEIs sit in two groups and **both** memberships
  are shown; the `lei` on the hit is asserted because the OECD publishes it.
  A head's subsidiaries are the Subsidiaries tab's list, never graph nodes.
- **Build on a Mac, not on the mount:** SQLite cannot write on the connected
  folder ("disk I/O error") — `build_meip.py` writes to `/tmp` and copies.
  Inputs (`meip_bods.jsonl`, the XLSX, the sqlite and its gz) are gitignored.
- A scheduled check of the OECD page for the next edition fires in March 2027.
- **One added key (Phase 267):** `map_meip` copies each statement and adds
  `source.opencheckSourceId: "meip"`, so the licence lookups can name it. The
  OECD's values and ids are untouched and the store's objects are never
  mutated; `test_meip` compares everything else verbatim.

---

## Nigeria CAC BOR (cac_nigeria) — the v1 API (Phase 213)

The register's site was redesigned in September 2026 (Angular, `/api/v1`). The
August harvest's `POST /api/bor-search/get_psc` endpoints now answer **404**.
`scripts/build_cac_nigeria_index.py harvest` uses the new ones; every item here
cost debugging time.

- **Not BODS.** The homepage advertises "BODS-JSON" exports and shows a sample
  that is not valid BODS in any version (`statementID`, `shareValue`). The API
  returns CAC's own JSON; `report.json` is the printable report as JSON. Do not
  look for a BODS endpoint without re-reading the front-end bundle first.
- **Search is a substring match.** `searchTerm=771` returns 2,553 companies,
  `size` caps at 100, and `rcNumber` is `"RC 2457"` for some companies and bare
  digits for others. Search `"RC <n>"`, then the name; accept only an exact
  digits-only RC.
- **`/companies/{id}/psc` returns email, phone, full date of birth and ID
  number to anonymous callers.** The harvester copies `_PSC_FIELDS` — an
  **allowlist**. Never switch it to a denylist; `test_raw_harvest_holds_no_personal_contact_or_identity_fields` pins it.
- **Flag → CAMA condition** (confirmed row-by-row against `report.json`):
  `pscHoldsSharesOrInterest` 1, `pscVotingRights` 2, `pscRightToAppoint` 3,
  `pscSignificantInfluence` 4 (company), `pscExerciseSignificantInfluence` 5
  (trust or firm). `null` reads as NO.
- **Row `status` is history.** ACTIVE is current; INACTIVE rows are earlier
  filings (Dangote Cement: 8 INACTIVE + 1 ACTIVE). `map_cac_nigeria` builds a
  current owner's relationship from ACTIVE rows only and closes an owner with
  none — `recordStatus: closed`, **no `endDate`** (none is published).
- **Corporate owners' names are not in v1.** Only `surname`/`firstname`/
  `otherName` exist; a corporate PSC whose name CAC stores elsewhere is blank
  (NNPC's MOPI/MOFI rows — named by the August API — read "N/A (Not Provided)"
  even in CAC's PDF). Blank rows carry `governingLaw`/`register` and no
  nationality. They map to `unknownEntity` "Unnamed corporate owner", one party
  per row — **never `anonymousEntity`**, which would fire the opaque-ownership
  signal against a company that withheld nothing.
- Some filings now name an executive holding the parent's stake (MTN Nigeria:
  Ralph Mupita 73.39%). Carried as filed.

---

## New York DOS (ny_dos) — the All Filings family (Phase 263)

`sources/ny_dos.py`, `bods/mappers/us_ny.py`, `timeline/ny_dos.py`. Stephen's
decisions (29 Sept 2026): the weekly **All Filings** family, not the monthly
Active Corporations snapshot; the CEO as a person, **name and role only**;
History in the same phase; a wrong DOS ID is a **note card**. Things that will
be re-derived otherwise:

- **Four SODA queries per entity**, together, on `corpid_num` (the DOS ID):
  `63wc-4exh` All Filings, `3gg2-jgnp` status history, `ekwr-p59j` name
  history, `2tms-hftb` addresses — `addr_type` 3 (CEO) and 4 (principal
  executive office) only. Cached together on the DOS ID alone and only when
  all four answered (Phases 228 and 262); the name gate runs over the cache.
- **Assumed-name filings are not the entity's.** They sit in All Filings under
  a separate sequential numbering that collides with DOS IDs (`293750` MILK AND
  HONEY PRODUCTIONS, `293751` JUSTALK…; Corning's `49779` carries a 1983
  "ASSUMED NAME CORP INITIAL FILING" for J & M COFFEE SHOP).
  `entity_filings_of()` drops them; every reader goes through it or through
  `summarise()`, the one reading of the rows.
- **The Active Corporations snapshot drops dissolved companies**, which is why
  it was rejected: LENTOR CAPITAL LLC (`5810913`) dissolved on 24 July 2026
  with an ISSUED LEI and is in the status history, not the snapshot.
- **Foreign entities.** A foreign entity DOS records as Inactive only lost its
  authority in New York: not terminal, no `dissolutionDate`, and its
  `foundingDate` is `for_inc_date` (home incorporation), never the New York
  authority date. DOS's two-letter `juris` codes include non-ISO ones (`EN`,
  `EW`, `WL`, `QU`); `jurisdiction_of()` returns None for them and the code
  goes to `entityType.details` in words.
- **The CEO** is `seniorManagingOfficial`, no `beneficialOwnershipOrControl`
  (no BO regime, so no `bo_regimes.py` entry). A trailing comma-clause made
  only of title words is removed ("CHAN KENG LOKE, PRESIDENT"); placeholders
  ("VACANT VACANT", "THE CORPORATION") are no one. On History, CEO changes
  are the Tier-4 board stream dated `SNAPSHOT_WINDOW` between two statements
  (DOS publishes no appointment date) — the tab words it "approximate".
  `ny_ceo_statement_id` is shared by the mapper and the emitter.
- **The bucket is per event loop** (`_bucket()`): the four reads contend for
  it, and an `asyncio.Lock` that has been waited on binds to its loop.
- `SOCRATA_APP_TOKEN` (optional) goes in the `X-App-Token` header, never the
  URL. Licence `OPEN-NY-Terms` — commercial use yes, attribution not required
  (given anyway).

---

## Lithuania JAR is a weekly index built off-datacentre (Phase 325)

`sources/jar_lithuania.py`, `scripts/build_jar_lithuania_index.py`,
`scripts/refresh_jar_lithuania_index.sh`, `bods/mappers/lithuania.py`.
Things that will be re-derived otherwise:

- **No datacentre can read JAR.** The register's site *and* its open-data
  files (`registrucentras.lt/aduomenys/?byla=…`) are behind a Cloudflare
  JavaScript challenge (`403`, `cf-mitigated: challenge`) on every datacentre
  address — Render, GitHub Actions, the cloud — with any User-Agent. The
  national portal's copy (`data.gov.lt`, `get.data.gov.lt`, the Spinta API) is
  FortiWeb geo-fenced to Lithuania (`Attack ID 20000018`), refused even to a
  UK residential browser. A home connection is not challenged. So the index is
  built off-datacentre by `refresh_jar_lithuania_index.sh` (plain `python3`,
  standard library only; `gh` to upload) and shipped as the
  `jar-lithuania-index` release asset; `warm_index()` downloads it at boot. It
  cannot be a GitHub workflow.
- **The whole register, not an LEI slice** (550,828 entities, 58 MB, 17.6 MB
  gz): `LT-JAR` is a FullCheck register hop and `opencheck_register_lookup`
  reaches LEI-less Lithuanian companies.
- **A wrong `?byla=` name answers HTTP 200 with the SPA's HTML shell.** The
  builder checks `text/plain` and the header row; it also refuses records ≠
  physical lines − 1 (the ONRC quote trap), short files, two cut dates and
  repeated or malformed codes, and writes nothing when it refuses.
- **The register withholds names by form**: in the open data the name column
  holds the form name for every `810/811` sole proprietorship and `210/211/
  220/221` partnership (170,258 entities). The builder stores NULL where name
  == form name (the data's rule, not a list); the bundle uses GLEIF's legal
  name, `name_withheld: true`, and the mapper adds a `transformation`
  annotation on `/recordDetails/name`.
- **No name gate** on the code join — mismatches are GLEIF holding an old
  name (the ONRC CUI precedent).
- **Status by `stat_kodas`** (`STATUSES`): 0 live; liquidation / bankruptcy /
  being reorganised, merged or divided out pending; the deregistered file
  terminal with `isreg_data` as `dissolutionDate`; the rest `unknown`.
  `stateBody` only for budget-funded forms (`STATE_BODY_FORMS`); state
  enterprises stay `registeredEntity` (Phase 240).
- **273 entities are deregistered before their registration date** in the
  register's own data. The mapper keeps `dissolutionDate`, drops
  `foundingDate`, and says so in an annotation (libcove
  `statement_entity_dissolution_before_founding_date`).
- Nothing touches the response `Cache`: a miss belongs to one build of the
  index. The pre-325 scraper cached its 403 card as the answer (fixed in the
  first commit of the phase, before the scraper was retired).

---

## Belgium is a monthly index of the KBO Open Data full file (the Belgium wiring, 29 Oct 2026)

`sources/bce_belgium.py`, `scripts/build_bce_belgium_index.py`,
`.github/workflows/refresh-bce-belgium-index.yml`, `bods/mappers/belgium.py`.
Phase 35 built the adapter against a hand-built local file and left it
env-gated; this rebuilt it in the `jar_lithuania` shape. Things that will be
re-derived otherwise:

- **One full ZIP a month behind a free login.** `KboOpenData_<n>_<yyyy>_<mm>_Full.zip`
  (~240 MB; `enterprise`, `denomination`, `address`, `code`, `meta` are read)
  at `kbopub.economie.fgov.be/kbo-open-data/affiliation/xml/?files`, behind
  `j_spring_security_check` — a plain form, and the portal answers a
  datacentre address, so the builder runs as a GitHub workflow on the 8th with
  the `KBO_OPEN_DATA_USERNAME` / `KBO_OPEN_DATA_PASSWORD` secrets. The
  interim update files are not read. The file holds **active entities
  only**: a stopped enterprise is a note card (`COVERAGE_NOT_IN_INDEX`),
  never "dissolved".
- **The identifier is dotted** (`0202.239.951`): GLEIF files 41,351 ISSUED
  Belgian LEIs under RA000025 that way (197 of 200 sampled), and it is the
  register's spelling. `normalise_enterprise_number` gives the ten digits
  that key the index and the deriver; `format_enterprise_number` the dotted
  form the mapper writes under `BE-BCE_KBO`. Phase 35 wrote the digits and
  the GLEIF and register statements never corroborated.
- **Codes are glossed from `code.csv`**, never hardcoded: `code_label(category,
  code, *languages)` reads the register's wording, English first, then NL /
  FR / DE. `JuridicalSituation` other than the normal one ("Bankruptcy
  opened") is the status annotation's raw text and leads the finding; KBO's
  `Status` (AC / ST) decides liveness.
- **Natural-person enterprises are in the index and out of name search.**
  `TypeOfEnterprise` 1 is a sole trader whose enterprise name is the
  person's; GLEIF can file an LEI for one, so the row is kept and mapped
  (`entityType.details` "natural-person enterprise"), but the FTS5 table is
  built over legal persons only. An establishment unit's names and
  addresses (numbers starting 2–8) are skipped; the registered office is
  `TypeOfAddress` `REGO` with no `DateStrikingOff`.
- `cut` is KBO's `SnapshotDate` (day-first in `meta.csv`, stored ISO);
  KBO's own meta rides as `kbo_*` keys. Nothing touches the response
  `Cache` (the Phase 325 rule).
## Ukraine's ЄДР is an index tier with beneficial owners (the EDR wiring, 29 Oct 2026)

`sources/edr_ukraine.py`, `scripts/build_edr_ukraine_index.py`,
`scripts/refresh_edr_ukraine_index.sh`, `bods/mappers/ukraine.py`. Phase 206
built the adapter and left it unregistered because "a 967 MB index cannot live
on Render"; Phase 180's persistent disk made that false, and the source is now
wired in the `jar_lithuania` shape. Things that will be re-derived otherwise:

- **data.gov.ua refuses the download from every datacentre address** (HTTP
  403, Cloudflare — the cloud and a GitHub runner alike; a ranged GET from a
  home connection answers 206), while its CKAN API answers everywhere. So the
  index is built by hand with `refresh_edr_ukraine_index.sh` (download →
  build `--gzip` → `replace_release_asset.sh`) and shipped as the
  `edr-ukraine-index` asset; `warm_index` downloads it at boot when absent or
  changed (`EDR_UKRAINE_DB_URL`), onto `/var/data`. It cannot be a workflow.
- **The index is the ownership graph, not the register** (`--tier graph`):
  live entities with a BO record, a corporate founder or a state authority,
  plus every founder target — ~800,000 of 2.0M, ~1 GB. A code outside it is a
  **note card** (`not_found`, `COVERAGE_NOT_IN_INDEX` says what the index
  holds), never a degradation; a `sqlite3.Error` is a `source_read`
  degradation; no index is `covers_lei` False and the source is not announced.
  The reader requires `meta.schema_version == INDEX_SCHEMA_VERSION` ("1").
- **Three authorities file the EDRPOU** — `UA_RA_CODES` (RA000567, RA001026,
  RA001027), one `LookupDeriver` over the set; `RA_BY_COUNTRY["UA"]` is
  RA000567 and the picker's UA entry names the other two as
  `sameNumberAuthorities`, which `GleifAdapter.search_by_local_id` widens to
  (the French arrangement). `UA-EDR` is a FullCheck register hop by
  construction.
- **A founder row naming a class of people is an unspecified party.**
  "ФІЗИЧНІ ОСОБИ", "НЕВІДОМІ ОСОБИ", "ПРИВАТНІ ОСОБИ В КІЛЬКОСТІ 112 ОСІБ",
  "АКЦІОНЕРИ", "ІНШІ АКЦІОНЕРИ", "НЕВИЗНАЧЕНА ОСОБА", "ЗАГАЛЬНА КІЛЬКІСТЬ
  АКЦІОНЕРІВ …", "ТРИ ФІЗИЧНІ ОСОБИ"… (3,086 of the 1,029,088 codeless
  founder rows on 27 Oct 2026) → `interestedParty.unspecified` with
  `informationUnknownToPublisher` and the register's words (the Phase 199
  GEM placeholder rule), never a person statement — a phantom person would
  reach the graph and the related-party screens. `founder_is_placeholder`
  is the one place that decides it.
- **A codeless founder named by its legal form is an entity.** The register
  types no founder; a foreign company ("КЛАРІКС КЕПІТАЛ ЛІМІТЕД", 261 rows;
  "… ЛТД", "… B.V.") carries no EDRPOU and until the wiring was emitted as a
  **person** — 17,212 rows on the related-party screens. `founder_is_organisation`
  matches whole legal-form tokens (`_UA_ORG_TOKENS`, Cyrillic transliterations
  and Latin forms; "РАДА" and "СПІЛКА" left out — they are also names) and
  makes it an entity with no identifier and **no jurisdiction** (the register
  files no country; Phase 295). Measured: no three-word person-shaped name
  is flagged.
- **Nothing here reconstructs a withheld field** (addresses, locations, KVED
  — Law 4576-IX). The pre-2022 Open Ownership Ukraine data carries BO
  addresses and must never be joined in to fill them.
- **Cross-source name matching is weaker for Ukrainian persons**: the BO
  string carries name, citizenship, influence and percentage — no birth
  date, so the `cross_check` birth-year corroboration can never fire. The
  patronymic gate (the ЄДР name-gate ticket, 31 Oct 2026) is the answer:
  `cross_check._patronymic_compatible` drops a person match only when both
  names carry a patronymic and none of the record's names or its
  `fatherName` names the same father, after `names._father_key` folds the
  Ukrainian and Russian spellings of one given name together (Stephen:
  reject *clear* conflicts only — OpenSanctions spells many Ukrainian
  patronymics in Russian, and a strict string rule would drop true sanctions
  matches). Every person target, on the OpenSanctions, EveryPolitician and
  OpenAleph screens; `person_token_agreement` (ICIJ) folds the same
  spellings. Agreement is never corroboration — still "name match only".
- **An annotation's pointer comes first.** `transformation(target,
  description)` takes the pointer first and both are strings; the two
  founder-share notes had them swapped (and built the pointer from a joined
  path, which `pointer()` escaped to `/~1recordDetails~1…`) until the ЄДР
  percentage-note fix. Pass both by keyword. The conftest mapper guard and
  the BODS quality sweep (`annotation_pointer_invalid`) now fail any
  annotation whose `statementPointerTarget` does not resolve on its own
  statement — lib-cove-bods checks entity statements only.
- The `bo_regimes` entry is `verified` (Stephen, 29 Oct 2026); founders
  `omit` the flag and are emitted (a percentage only where the hryvnia
  holdings reconcile to the declared capital within 1 %, annotated as
  OpenCheck's arithmetic); `EXECUTIVE_POWER` → `stateBody` +
  `controlByLegalFramework` → `STATE_CONTROLLED`.

---
## Taiwan is a live read of the MOEA GCIS open data (the Taiwan GCIS ticket, 29 Oct 2026)

`sources/gcis_taiwan.py`, `bods/mappers/taiwan.py`, `finding_gcis_taiwan`,
`_bh_gcis_taiwan`. Measured against all 504 ISSUED `RA000551` LEIs on
29 Oct 2026; Stephen's decisions A–H are on the Notion ticket. Things that
will be re-derived otherwise:

- **Two reads per lookup, a third on a miss.** 公司登記基本資料-應用一
  (`5F64D864-…`) and 公司登記董監事資料集 (`4E5F7653-…`) in parallel; only
  when the company read is empty does 統編查是否為公司、分公司及商業
  (`673F0FC0-…`) say what the number is (a branch, a sole-trader business, a
  limited partnership on a separate register) for the note card. **No record
  is HTTP 200 with an empty body** — not `[]` — and a malformed number gets
  the same answer, so `normalise_ubn` checks the check digit before anything
  is sent. No bulk directors file exists (the 566-item catalogue has none), so
  there is no index tier.
- **The platform refuses in Chinese on a 200**: 非授權介接之IP (the caller's
  IP is not on its whitelist), 超出… / 介接服務達上限 (per-user or platform
  caps). Each is a degradation, never cached, and the detail never quotes the
  body (it can carry the IP). The developer guide asks API users to file a
  使用告知書 to opendata.gcis@gmail.com and whitelists the IP; not enforced on
  29 Oct 2026. Pacing: `host_throttle` `GCIS_TAIWAN_HOST`, 60/min.
- **TLS on Python 3.13**: the TWCA chain has an intermediate with no Subject
  Key Identifier, which `VERIFY_X509_STRICT` (3.13's default) refuses.
  `gcis_ssl_context()` is httpx's default context with that one flag cleared,
  passed as `build_client(verify=…)` — the only caller that passes it
  (`test_the_relaxed_context_is_used_for_gcis_and_nowhere_else`). Production
  is 3.11, which accepts the chain anyway.
- **The holding is ownership data in two units** (Company Act art. 393 makes
  it public): a share count for a 股份有限公司 (denominator `Equity_Amt`,
  the issued shares — returned but absent from the Swagger schema) and a
  capital contribution in NT$ for a 有限公司 (denominator
  `Capital_Stock_Amount`). It is a `shareholding` with a percentage OpenCheck
  computes and annotates (decision A); none when there is no denominator (a
  foreign company's Taiwan registration) or the filed holdings exceed it.
  Always "directors' and supervisors' holdings", never "the shareholders" or
  ownership; `beneficialOwnershipOrControl` is never set.
- **`Juristic_Person_Name` set = the legal person holds the seat** (62% of
  rows). Decision B: an entity statement (`legalEntity`, jurisdiction only from
  a nationality prefix such as 丹麥商) with one interest per seat and **one**
  shareholding — the register repeats its holding on every representative's
  row, so `tw_holders` takes the largest reading, never a sum. Each
  representative is a person with one officer-marked interest naming the
  legal person. Supervisors (監察人), a foreign company's representative in
  Taiwan and its litigation agent are officer-marked `otherInfluenceOrControl`,
  never `boardMember` (decision C). State holders stay `legalEntity`
  (decision E, the Phase 240 rule).
- **Names**: the register publishes Chinese only, and GLEIF's English and
  pinyin names stay on GLEIF's own statement (the two merge on `TW-CR`). Name
  search converts simplified to traditional, but OpenCC writes 台 as 臺 under
  every profile while the register uses both (台灣積體電路製造, 臺北市政府):
  `search_spellings` keeps the query's 台 and tries 臺 second. **No name gate**
  on the UBN join (decision H).
- **Dates are ROC calendar** `YYYMMDD` (+1911). `Change_Of_Approval_Data` is
  the statements' `statementDate` (a record-level last change, Phase 315).
- Status: the 33 wordings of `/od/cmpStatusCodeData` plus 核准登記 (foreign
  companies' registrations, missing from the table); a dissolution,
  revocation or bankruptcy is pending (the liquidation follows), a completed
  liquidation, merger or division is terminal. A test pins the 33.
- **A vacant seat (缺額) is no one** (the vacant-seat ticket, 11 Nov 2026).
  `tw_vacant_seat` decides it (缺額 in any brackets, plus 出缺 / 懸缺 / 從缺 /
  空缺): no party, no relationship, no holding; a `commenting` note on the
  company lists the vacant seats and the finding says "N seats vacant". A
  legal person's row with a vacant representative keeps the legal person's
  seat and draws no representative.
- **Not in v1**: key managers (經理人, in no open API), branch records, limited
  partnerships and History.
- **A legal-person holder's UBN (the Taiwan GCIS v2 ticket, 4 Nov 2026).**
  `_resolve_holders` in the adapter, `tw_resolved_holder` /
  `tw_holder_ubn_note` in the mapper. The keyword dataset (`6BBA2268-…`) has
  **no exact operator** — `like` and `eq` on `Company_Name` are both a token
  search (`eq 台灣積體電路` returns TSMC) — answers nothing without a
  `Company_Status` filter (`ne` is ignored), folds width and case but not
  台/臺, breaks on a space in the value, and cuts answers at `$top`. So the
  match is ours: `fold_name` (NFKC, casefold, whitespace, 臺→台) equal on
  the rows returned. Stephen's decisions: only a name ending 公司, with no
  whitespace and no foreign prefix, is sent (`holder_is_resolvable` — state
  bodies, funds and foundations never end 公司, so the Phase 240 rule holds
  by construction; decision D keeps out even a foreign registration written
  in Chinese); live companies (status 01) only (C); several matches are
  refused silently (A); a search that did not answer, a `$top` answer, the
  15-holder cap (`HOLDER_RESOLVE_CAP`) or the 12 s phase budget
  (`HOLDER_PHASE_BUDGET_S`, so a slow search never costs the company card)
  is `not_read` and **one** `source_read` degradation for the lot (B, via
  `_query(record=False)`); the finding is unchanged (E). Cached per folded
  name for 7 days (`gcis_taiwan/holder-ubn-v1/…`); a definitive none is
  `put_absent`; `not_read` is never cached. The holder gets `TW-CR`, TW
  jurisdiction and a `transformation` note on `/recordDetails/identifiers/0`;
  its `recordId` does not move, and the company's own number is refused.
  Measured over the 503 ISSUED RA000551 LEIs: 563 holders, 365 resolve, 0
  several, 42 none, 156 foreign. `TW_FOREIGN_PREFIXES` gained 荷商,
  英屬安吉拉商 and 英屬蓋曼群島商 / 蓋曼群島商, spellings the register files.

## Canada is an index first, the API second (the Canada index-tier ticket, 9 Nov 2026)

`sources/corporations_canada.py`, `scripts/build_corporations_canada_index.py`,
`.github/workflows/refresh-corporations-canada-index.yml`,
`bods/mappers/canada.py`. Stephen's seven decisions are on the Notion ticket.
Things that will be re-derived otherwise:

- **Four daily CSVs, no key** (open.canada.ca "Federal Corporations", served
  from CloudFront, one `Last-Modified` ≈ 11:06 UTC = the cut; the builder
  refuses files more than a day apart). The **whole register**, dissolved
  included: 1,578,206 corporations on 8 Nov 2026, ~366 MB. The files carry no
  dissolution date, successor, name history or directors.
- **The corporation number includes its check digit** and has no leading
  zero: GLEIF's `035818-5` is `358185`. `normalise_corp_id` drops the hyphen
  **and leading zeros** (the old adapter kept the zero and missed). 4–8 digits
  are all valid — `register_links` used to demand 8.
- **A BN filed under RA000072** (`123456789RC0001`, 9 records) becomes
  `BN<9 digits>`: `resolve_bn` answers the one corporation with that BN, else
  the one active one, else refuses (`COVERAGE_BN_UNRESOLVED`, a note card).
  16,351 BNs are shared, at most one active. The GLEIF hit never asserts
  `ca_corp_id` for a BN filing. **No name gate** (45 mismatches, all renames).
- **On an index hit the API is still called** — the record for dated
  activities (1-day cache), directors on the gateway only (key required, 7-day
  cache, a 404 is `put_absent`). With no key the record comes from the keyless
  legacy endpoint (`ised-isde.canada.ca/cc/lgcy/api`, same body, no
  directors); a failed gateway call falls back to it. An API failure beside an
  index record is a `source_read` degradation; with no index record either it
  is `source_fetch` and a stub. **A failure is never a stub card or a cached
  absence.** A code in neither is a note card (`COVERAGE_NOT_FOUND`).
- **Status in the register's words** (`Status Detail` first): `status_class`
  reads "Dissolution Pending" / "Discontinuance Pending" as pending, an
  "Intent to Dissolve Filed" as live, dissolved / amalgamated / discontinued as
  terminal. An amalgamated record carries no amalgamation activity, so no
  date is invented. Amalgamation partners are not mapped (follow-up).
- **Not on the persistent disk** (it was full on 4 Nov 2026): the default
  data-root path, re-downloaded at boot. Nothing touches the response `Cache`
  for the index (the Phase 325 rule); the API record and directors do.

## ESTMA is a weekly index of Statistics Canada's file (the Canadian extractives ticket, 10 Nov 2026)

`sources/estma.py`, `scripts/build_estma_index.py`,
`.github/workflows/refresh-estma-index.yml`, `bods/mappers/estma.py`,
`components/cdd/EstmaCard.tsx`, `lib/estma.ts`. Payments to governments under
Canada's Extractive Sector Transparency Measures Act, on the Climate & ESG tab.
SEDAR+ was ruled out by its terms of use. Things that will be re-derived
otherwise:

- **One keyless SDMX-CSV, rebuilt weekly** (`STC_DF_ESTMA-eng.csv`, 114,623
  rows on 5 Nov 2026; 1,141 entities, 828 reporting). The builder refuses a
  changed header, a non-CAD unit or multiplier, a malformed ESTMA ID or a
  short file. IDs are `E` + six digits, and 36 carry a suffix (`E425485_1`).
  Licence: the Statistics Canada Open Licence (`statcan-open-licence`).
- **One payment, two views.** Each payment is filed by payee and again by
  project. A report's total is the sum of its payee lines, said as
  OpenCheck's sum; the project lines are shown as "the same payments" and
  never added. Sub-lines of one payee are summed. Two reports for one year
  (a stub period, a refiled report) are never added together.
- **"Filed in another entity's report" is not "paid nothing" and not
  ownership.** A row with no values and `PARENT` set is an entity included in
  another's report. It is a reporting arrangement under the Act: a
  `commenting` annotation, never a BODS relationship, never a subsidiary list.
- **The file carries no LEI or business number.** The LEI comes from the
  committed, hand-reviewed `data/estma_lei_crosswalk.csv` (only
  `decision == accepted` rows are read; 704 on 10 Nov 2026, five confirmed
  by Stephen). The card grades it a medium match; the hit asserts only
  `ca_estma_id` (BODS scheme `CA-ESTMA`) and the LEI is an `identifying`
  annotation. One LEI can name several ESTMA IDs (Minto: before and after a
  rename). Extending the crosswalk means another reviewed pass, never a
  fuzzy match at request time.
- **The card never adds ESTMA to EITI**: `estmaAndEitiNote` says so once
  when both are present (different reports, currencies and periods).
- The index is the default data-root path, re-downloaded at boot
  (`warm_index`); nothing touches the response `Cache` (the Phase 325 rule).
  After merge, run the workflow once by hand: until the asset exists
  `covers_lei` is False and the source is never announced.

## Colombia is a live read of RUES on datos.gov.co (the Colombia RUES ticket, 10 Nov 2026)

`sources/rues_colombia.py`, `bods/mappers/colombia.py`, `finding_rues_colombia`,
`_bh_rues_colombia`, `identifiers.colombian_nit`. Measured on the 583 ISSUED
LEIs with a Colombian legal address (10 Nov 2026); Stephen chose to ship under
the dataset's licence, flagged share-alike. Things that will be re-derived
otherwise:

- **One Socrata dataset, `c82u-588k`** (Confecámaras, 9.47M rows, monthly,
  **CC BY-SA 4.0** — `licensing` has a `cc-by-sa-4.0` row; the pattern
  fallback would have read it as not share-alike). One row = one matrícula at
  one chamber. A NIT query answers in under half a second, so there is no
  index tier.
- **Personal data is never asked for.** `_SELECT` names columns and leaves out
  `num_identificacion_representante_legal`, `numero_identificacion` and the
  natural persons' name columns; rows are filtered to the legal-person
  category; `RuesColombiaBundle` refuses either kind. The legal representative
  is a name and a role (`seniorManagingOfficial`, no BO flag); an entity when
  `clase_identificacion_rl` is `NIT`, with no identifier.
- **GLEIF files a NIT or a matrícula under the same RA codes** (RA000093 the
  RUE, RA000094–RA000150 the chambers, RA000848 the Superintendencia
  Financiera). A NIT with a valid DIAN check digit (`colombian_nit`, every
  spelling: `900.396.759 - 5`, `00000900396759 - 5`, `9003967595`) is written
  `CO-RUE` `900396759-5` by the GLEIF mapper and RUES alike — value-schemed
  (`_GLEIF_VALUE_SCHEMED_RA`, the Chile rule); anything else keeps the RA code
  as its scheme. `CO-RUE` is an explicit register hop (the RA table never
  names it). **No name gate on a NIT** (37 of 440 differ, all the same
  company).
- **A matrícula is searched across every chamber and name-gated**: the
  chamber the RA names is unreliable (FIBRATECH files Bogotá's RA with
  Barranquilla's matrícula) and each chamber numbers its own. One agreeing
  company or a note card (`name_mismatch`, `ambiguous`). Medellín writes
  `21-075155-12` for `7515512`; Bogotá pads with zeros.
- **The razón social lists alternative names** ("BANCOLOMBIA S.A, ADEMÁS
  PODRÁ GIRAR BAJO…"): the name is cut there (`legal_name`) and the full text
  kept in a `transformation` annotation. `foundingDate` is the earliest
  matrícula date, annotated. A move between chambers cancels the old
  matrícula "POR TRASLADO" — not terminal; `current_row` prefers ACTIVA.
- **Not in RUES**: funds, patrimonios autónomos, universities, the Banco de la
  República (~31 of 583) — a note card. CO has no row in the knowability
  table yet.

## Connecticut is a live read of data.ct.gov (the Connecticut SOTS ticket, 12 Nov 2026)

`sources/ct_sots.py`, `bods/mappers/us_ct.py`, `finding_ct_sots`,
`_bh_ct_sots`. Measured on the 684 ISSUED `RA000600` LEIs (12 Nov 2026).
Things that will be re-derived otherwise:

- **Three Socrata datasets, three calls**: Business Master `n7gp-d28j` by
  `accountnumber` (the business ID, seven digits zero-padded — GLEIF files it
  padded), then Principals `ka36-64k6` and Name Change History `enwv-52we`
  together by the Master row's 18-character `id`. Cached a day only when all
  three answered; a business the Master lacks is cached as an answer (a note
  card). No index tier: a query answers in under a second.
- **Allowlisted `$select`**: never a principal's `residence*` /
  `business_street*` / e-mail / phone, the business e-mail or the mailing
  address; the Agents dataset (`qh2m-n44y`, e-mails and residences) is not
  read. `CtSotsBundle`'s row schemas refuse those columns.
- **Principals are name and designation only.** Director → `boardMember`,
  Officer → `seniorManagingOfficial`; a blank designation (84% of rows: an
  LLC's members and managers or a partnership's partners — the register does
  not say which) is `seniorManagingOfficial` worded `UNDESIGNATED_DETAILS`,
  never ownership, never `beneficialOwnershipOrControl`. A principal with no
  first or last name and a legal-form token is an entity with no identifier
  and no jurisdiction (Phase 295). Repeated rows (one person at two
  addresses) merge and their designations union.
- **Name gate** against the current name and every recorded old/new name
  (`names_agree`); a mismatch (`0637799`: GLEIF 38 TOWN LINE ROAD LP, the
  register RIVER RIDGE APARTMENTS LP) is a note card. `RA000600` also sits on
  foreign businesses registered in Connecticut (UBS AG, CH), so the deriver
  keys on the RA code.
- **Status**: domestic Dissolved / Forfeited / Revoked / Merged /
  Consolidation / Cancelled / Converted Out are terminal, dated by
  `dissolution_date`; a foreign business's ended registration is never
  terminal (unknown liveness; the finding says it ended in Connecticut), and
  its CT registration date is not a `foundingDate`. A two-letter
  `formation_place` is read as a US state only (`country_code("DE")` is
  Germany).
- **Licence `CT-Open-Data`**: all three datasets are Public Domain on
  data.ct.gov — Principals and Name Change History since 20 Nov 2026, when the
  Secretary of the State set them in answer to Stephen's request. Filing
  History (`ah3s-bes7`) carries no licence field and is treated as Public
  Domain (Stephen, 20 Nov 2026, without asking again); Agents (`qh2m-n44y`)
  carries none and is not read.
- **History tab** (the Connecticut History ticket, 20 Nov 2026):
  `fetch_timeline_data` is the lookup's cached bundle plus the Filing History
  on `account` = Master `id`, read for the tab only (never the lookup), cached
  a day under `ct_sots/filings-v1/<id>` when it answered; a failure is
  `filings_unavailable` → `registers_unavailable["ct_sots"]`, and the renames
  still show. Organizer and incorporator columns are never selected (the
  schema refuses them). `timeline/ct_sots.py`: renames from Name Change
  History, with an amendment filed or effective that day folded in; ending,
  restoring and moving filings Tier 2 (foreign businesses worded as ending
  only their Connecticut registration); a merger certificate is
  `SUCCESSION` only on a domestic business the Master records as Merged or
  Consolidation (it never names the other business), and such a business
  with no certificate on its own record (it was filed on the survivor's)
  still gets one `SUCCESSION` row from the Master, dated by
  `dissolution_date` or left undated; a Notice of Intent to
  Dissolve is Tier 3; **annual reports are one grouped row** (Stephen); the
  rest Tier 3. Filing types are mapped on the pair (category, type) with the
  category as fallback; the "\ufffd" categories and literal "None" are
  cleaned. `_registration_numbers` carries the business ID tenth;
  `_unpack` pads a shorter tuple.
- Scheme `US-CT`; in `register_hops._NO_COUNTRY_ALIAS`; not in
  `RA_BY_COUNTRY`. No record link (service.ct.gov has no per-business
  address); `source.url` is the SODA query. Optional `SOCRATA_APP_TOKEN`
  (header).

## Peru is a monthly index of the RNP suppliers' declared make-up (the Peru RNP ticket, 12 Nov 2026)

`sources/oece_rnp.py`, `scripts/build_oece_rnp_index.py`,
`.github/workflows/refresh-oece-rnp-index.yml`, `bods/mappers/peru.py`.
Stephen's decisions are on the Notion ticket (ODC-By from the publisher's
metadata document; the RNP mapping; procurement from the OCP registry mirror,
a later step). Things that will be re-derived otherwise:

- **A supplier's self-declaration to a procurement regulator**, not a company
  or BO register. Every statement carries `PE_SELF_DECLARATION_NOTE`;
  `beneficialOwnershipOrControl` is never true; a partner or shareholder is a
  `shareholding` with **no `share`** (only in `SHARE_FORMS`; elsewhere
  `otherInfluenceOrControl`), a representative `seniorManagingOfficial`, a
  governing-body member `boardMember`. `FECHA_INICIO_VIGENCIA` is when the
  entry took effect in the RNP (mostly 2016–17, the system's start): details
  only, never `startDate`.
- **The file names no supplier and gives no status.** The company's name is
  GLEIF's (`lookup_pass_legal_name`); with none the mapper draws nothing and
  the adapter records a `source_read` degradation. Liveness is not read.
- **No person's document number, ever** (Ley 29733; an 8-digit DNI is
  enumerable, so no hash either). The builder drops the column; a natural
  person's `10…` RUC goes too; `OeceRnpBundle` refuses a document key. A
  person is one node per supplier (folded name), never merged across.
- **`TIPO_DOCUMENTO` does not say person or company** (Henkel under a carnet de
  extranjería). `classify_party`: a valid non-`10` RUC starting 20/15/17 →
  entity with `PE-RUC`; legal-form words anywhere (`ORG_TOKENS`) or a legal
  form abbreviation as the **last** word (`SUFFIX_TOKENS` — "LUIS EDUARDO SAC
  ALARCON" is a person) → entity; "SUCESIÓN DE …" / "SOCIEDAD CONYUGAL …" →
  `arrangement`; "OTROS ACCIONISTAS" (`PLACEHOLDER_NAMES`) → unspecified
  party. 2 Nov 2026 cut: 1,493,464 rows, 368,732 suppliers; E 10,431, A ~270,
  U 75.
- **GLEIF files the RUC bare under four RAs** (`PE_RA_CODES`: SUNAT RA000689,
  SUNARP RA000482, SMV RA000979, SBS RA000980); SUNARP also files partidas and
  the SMV/SBS their own codes, so `PE-RUC` is value-schemed
  (`_GLEIF_VALUE_SCHEMED_RA`, `identifiers.peruvian_ruc`) and a register hop.
  84 of 296 ISSUED RUC-filing LEIs are RNP suppliers. `RA_BY_COUNTRY["PE"]` is
  RA000689 with the other three as `sameNumberAuthorities`.
- **OECE's OCDS API answers 403 to every datacentre** (re-checked 12 Nov
  2026); Confluence (the file) answers. The release asset, not a boot-time
  build, because the file is 227 MB. Nothing touches the response `Cache`
  (the Phase 325 rule).

## French association notices on History — the JOAFE (the JOAFE History ticket, 11 Nov 2026)

`sources/joafe.py` (the live read), `timeline/joafe.py` (the emitter),
`rna_index.rnas_for_siren`, the French SIREN slot in `timeline/service.py`'s
`_registration_numbers`. Stephen's decisions A–F (11 Nov 2026) and the things
that will be re-derived otherwise:

- **A timeline reader, not a source.** Not in `REGISTRY`; nothing reaches the
  lookup, the BODS, a signal or the watchlist (F). DILA's Opendatasoft dataset
  `jo_associations` (keyless, 6M calls a day domain-wide): `source` `joafe` =
  notices, `dca` = accounts deposits.
- **The join (A).** GLEIF's SIREN under any of `inpi.INPI_RA_CODES` →
  `rna_index.rnas_for_siren` (the `association_siren` index; an index built
  before it answers by scan) → one query `dca_siren="…" or numero_rna in
  (…)`. Notices name an association by RNA number, deposits by SIREN.
  Notices before the RNA (2009) carry no W number and are not reached.
  Foundations' and endowment funds' notices are keyed on `numrnf`, which
  nothing links to a SIREN: accounts only, no name match (D).
- **Personal data (B).** A small association's seat is a member's home
  (386,438 notices contain "chez"). `FIELDS` asks for `contenu` and `_reduce`
  keeps named facts only (`ROW_KEYS`, an allowlist): a seat transfer's
  commune and postcode, whether the purpose changed, the old and new title.
  Street lines, purpose text and founders are never cached or returned. A
  modification notice repeats the seat in `transfereNouvelleAdresse` when it
  did not move, so the whole address is compared in memory (`_address_key`)
  before the commune is kept. Test fixtures replace a member's name and
  street with placeholders.
- **Tiers.** Creation and dissolution → Tier 2 `STATUS_CHANGED`; a new name →
  `LEGAL_NAME_CHANGE`; a seat transfer → `ADDRESS_CHANGE` worded "Commune
  (postcode)"; purpose or statutes → Tier 3, never the text; accounts → Tier 3
  (C). Dated by the declaration (`effective`), else publication; a deposit by
  DILA's validation day.
- **Corrections.** A rectification or cancellation names the notice it
  replaces by publication day and number in the issue (`reference_avis_initial`;
  the issue number is written two ways, so it is not compared). A rectified
  notice is replaced; a cancelled one is removed and leaves a Tier 3 "Notice
  of … withdrawn" row. A later accounts version of the same year replaces
  the earlier.
- **Live, cached a day (E)** under `joafe/notices-v1/<siren>`, and only when
  the RNA index answered (without it the answer is accounts only). A failure
  is `status: unavailable`, never cached, and reaches `/history` as
  `registers_unavailable: ["joafe"]` → `historyDegradedNotice` says it.
- **The link** is DILA's table filtered by RNA number or SIREN
  (`joafeUrl` in `historyMode.ts`): the JOAFE is not a register-link entry.
  `registry_numbers["joafe"]` is the RNA number when the SIREN has one, else
  the SIREN.

## Israel's change log on History and the watchlist (the ica-changes ticket, 11 Nov 2026)

`sources/ica_israel_changes.py` (the one reading of a request code),
`timeline/ica_israel.py`, the `change` table in `build_ica_israel_index.py`,
`scripts/diff_ica_israel_index.py`, `ica_israel_tick` in `watchlist.py`.
Stephen's decisions (11 Nov 2026) and the things that will be re-derived
otherwise:

- **`ica-changes` says that, never what.** One row = a request of one type
  registered for one corporation on one day (number, code + Hebrew words,
  day, charge id on charge rows) — no person, share count, old or new name,
  new status. 564,796 rows, 97 codes; `(number, code, day, charge_id)` is
  unique (`_id` is load order). **The day is the request's latest status
  update, not its filing day**: a request whose status moves comes back under
  the new day and the old key goes (12 Nov 2026: 250 rows a night, up to 334
  days old). So every wording says "recorded", never "filed" (Stephen,
  12 Nov 2026): `value_new` on a notable row is "Change of name (…)
  recorded", never a state reached; dates are `DateBasis.RECORDED`. Share
  requests are Tier-1 `SHARES_FILED` (the enum keeps its name) worded
  "recorded; parties not published", one entry each; never on QuickCheck.
- **The file keeps exactly a year; the index keeps more.** `--previous`
  carries rows older than the window forward from the build being replaced
  (`retained=1`, `first_seen` kept; a row withdrawn inside the window is
  counted, not kept). A build without `--previous` starts the history again —
  the workflow fetches the previous asset first. `registers_kept_since` on
  `/history` names the day OpenCheck's copy starts. An index built before the
  change log has no `changes_cut` meta: `change_rows` answers None.
- **Material for the watchlist** (`MATERIAL_GROUPS`): shares, capital,
  directors, name, status, merger, attachment, classification — **charges are
  not** (140k a year). The diff lists new material rows by key against the
  build replaced, plus name / status / sub-status / violating-mark changes;
  the first build with a log diffs no filings. The tick is Estonia's
  (`_register_delta_tick` with an `_RegisterFeed`); a new register joins the
  tier as another feed, its own `<prefix>_*` state fields and its words in
  `routers/watch.py` (`register_sentence`, `_catch_up_sentence`) and
  `lib/watchlist.ts` (`triggerSentence`, `registerTriggerLines`).
- **After merge**, run `refresh-ica-israel-index` once by hand: the first
  run builds the change log and publishes an empty delta day; the watchlist
  reads filings from the second run on.

## BODACC on History, the watchlist and the Sirene card (the BODACC ticket, 11 Nov 2026)

`opencheck/bodacc.py` (the one reading of a notice), `timeline/bodacc.py`,
`bodacc_tick` in `watchlist.py`, `BODACC_KIND_TIER` in
`watchlist_materiality.py`, `SireneAdapter._attach_bodacc`. Not a registered
source: no hit, no BODS, no coverage row. Stephen's decisions A–G are on the
Notion ticket; the things that will be re-derived otherwise:

- **Live, per SIREN, never batched** (A). opendatasoft Explore v2.1,
  `annonces-commerciales`, keyless, `where=registre="<siren>"`; a batched
  `registre in (...)` undercounts. Date filters are `date'YYYY-MM-DD'` —
  double quotes are HTTP 400. Cached a day (`bodacc/notices-v1/<siren>`)
  **after** the allowlist; a failure raises `BodaccUnavailable` and is never
  cached. 1,000 notices (newest first) is the cap, said as `truncated`.
- **No person, ever** (B). `reduce_record` copies by allowlist
  (`NOTICE_KEYS`, pinned): never `administration`, `complementJugement`, an
  address, a descriptif or a natural person's name. A name change carries the
  new name only for a legal person. Personal-bankruptcy and management-ban
  judgments are dropped (G).
- **Subject or seller, nothing else** (F). `registre` lists every SIREN a
  notice names; the subject is `listepersonnes.personne`'s
  `numeroImmatriculation`, the seller `listeprecedentproprietaire` /
  `…exploitant`. A mere mention is skipped. The buyer is named by SIREN and
  name only when it is a company (`pm`).
- **Corrections**: the earlier notice's id is letter + `numeroParution` +
  int(`numeroAnnonce`) from `parutionavisprecedent`; a rectificatif replaces
  it, an annulation withdraws it and stays as `notice_withdrawn`.
- **History**: every family shown (C), the small ones Tier 3; collective
  proceedings / conciliation / radiation / dissolution are `STATUS_CHANGED`,
  a sale is the new `BUSINESS_SOLD` (Tier 2, relationship). Judgments are
  dated by the judgment, the rest by publication. **BODACC events never
  cluster with each other** (`assemble._DISCRETE_SOURCES`). Each row carries
  `record_url` (the notice); `registers_unavailable` / `registers_truncated`
  are said on the tab. `_Numbers` is a 10-tuple (`fr` ninth, Connecticut's
  business ID tenth); `_unpack` pads the shorter tuples older test mocks
  return.
- **Watchlist** (D): `bodacc_tick` reads every watched SIREN since
  `meta.bodacc_day` − 3 days on a thread, every
  `OPENCHECK_WATCHLIST_BODACC_INTERVAL_S` (6 h); the first run only sets the
  watermark; seen ids are remembered; a notice before the watch was added is
  skipped; the watermark holds when any SIREN failed. Accounts, creation and
  immatriculation queue nothing.
- **QuickCheck** (E): the Sirene card's finding states the latest
  collective-procedure notice ("…plan adopted 24 July 2023 (BODACC)") —
  context, never a signal or verdict clause. Not asked for legal categories
  4/7/8/9 (public bodies, associations); not answering is a `source_read`
  degradation.

## Cyprus is a monthly index of data.gov.cy's three CSVs (the Cyprus wiring, 29 Oct 2026)

`sources/cyprus_drcor.py`, `scripts/build_cyprus_drcor_index.py`,
`.github/workflows/refresh-cyprus-drcor-index.yml`, `bods/mappers/cyprus.py`.
Phase 47 wrote the adapter against a hand-built file with guessed columns and
never wired it; this rebuilt it in the `jar_lithuania` shape. Things that will
be re-derived otherwise:

- **data.gov.cy answers a datacentre**, so the index is a GitHub workflow,
  monthly on the 6th (the JAR / ЄДР hand-run arrangement is not needed). The
  portal renumbers each file on publication (`organisations_102.csv`,
  `registered_office_101.csv`, `organisation_officials_88.csv` on 29 Sept
  2026); `current_links` scrapes the dataset page for the three current
  `/sites/default/files/…` links and the cut is the newest `Last-Modified`.
  A wrong link answers 200 with the SPA's HTML: the builder requires the
  exact header row (`HEADERS`), `MIN_ROWS` per file and ≤ `MAX_MALFORMED`
  rows, and writes nothing when it refuses.
- **The whole register, keyed on `(type_code, reg_no)`.** Numbers repeat
  across types (`C` company HE, `O` overseas company AE, `P` partnership S,
  `B`/`N` business name BN); an HE number is type `C` and a search hit of
  another type is `<type>:<number>`. Dates are day-first in the files.
- **The identifier is spelled as GLEIF spells it**: `ΗΕ 449149`, Greek eta
  and epsilon then a space (200 of 200 ISSUED records under RA000161) —
  `register_identifier`, so the GLEIF and register statements corroborate
  on `CY-DRCOR`; `display_number` is the Latin `HE 449149` for summaries and
  `normalise_he_number` the digits for the deriver and the hop.
- **Officials are a name and one of nine positions** — no person flag, no
  country, no date. A corporate official is told by its name
  (`_CY_ORG_OFFICIAL_TOKENS`; Cypriot secretaries are mostly fiduciary
  companies) and carries no jurisdiction (Phase 295). Directors →
  `seniorManagingOfficial`; secretaries and an overseas company's authorised
  person → `otherInfluenceOrControl` **marked as an officer** (Phase 340);
  partners and a business name's owner (`Ιδιοκτήτης`) →
  `otherInfluenceOrControl`, unmarked. Nothing here is a shareholder or a
  beneficial owner; the register publishes neither, and the finding never
  says "none on file" for them (the JAR / ACRA precedent).
- **Status words are Greek** (`STATUSES`, with the three rare ones the
  29 Sept files carry); "Ευρωπαϊκή Εταιρεία" in the status column is a form,
  left unknown. `ORGANISATION_STATUS_DATE` is the `dissolutionDate` of a
  terminal status and the `since` of a pending one.
- A search ranks companies before the other types and an exact name first.
  Nothing touches the response `Cache` (the Phase 325 rule).

## Spain is an index of BORME Section A acts since 2020 (the BORME ticket, 30 Nov 2026)

`sources/borme.py`, `scripts/build_borme_index.py`,
`.github/workflows/refresh-borme-index.yml`, `bods/mappers/spain.py`.
Stephen's decisions A–F are on the Notion ticket. Things that will be
re-derived otherwise:

- **A gazette of changes, not a register.** The index holds the acts the BOE
  open-data API publishes (keyless; it answers a datacentre), from 1 January
  2020 (decision C). `company_state` replays a sheet's acts in order: the
  officers it shows are the appointments and re-elections no later act
  removed — **OpenCheck's reading, said in every officer's `details` and a
  note on the company** (decision B); an appointment before 2020 is unknown,
  never "none". No status is "active": extinguished → terminal, dissolved →
  pending, otherwise none.
- **Labelled facts only** (decision D). The builder stores the parsed events,
  never the paragraph; "Otros conceptos", insolvency and object texts are
  dropped, and every DNI/NIE-shaped string is scrubbed — the build **stops**
  if one survives, and `BormeBundle` refuses one. Attorneys (*apoderados*)
  and auditors are never stored (decision E; `ROLES` leaves them out).
- **The join is by name, never by number** (decision F). BORME prints no NIF
  and no number GLEIF files; `RA000533` / `RA000780` / `RA000535` only mark
  the company as dispatchable (`RA000534` never). `resolve_name` keys
  `name_key` (legal form and punctuation removed) over current and former
  names; two sheets whose acts overlap in time are **ambiguous → a note
  card**, while sheets one after the other (a move of province) resolve to the
  latest and the earlier ones are noted. The lookup carries no province, so
  the province is not used. The hit asserts only the sheet (`es_hoja`,
  `ES-RM-HOJA`), never GLEIF's number; the ES RA codes are value-schemed in the
  GLEIF mapper, so no register hop is built.
- **The sole shareholder** of a single-member company is a `shareholding` of
  exactly 100 %, `beneficialOwnershipOrControl` unset; earlier ones are closed
  holdings (Phase 317). Officers carry no jurisdiction (Phase 295).
- **Incremental.** The workflow downloads the published asset and reads from
  `meta.last_day` + 1; it stops at the first day it cannot read whole and
  records the last whole day (`meta.stopped`). The first backfill (~1,700
  days) is spread over hand-run slices (`max_days`). The index is the default
  data-root path, not the persistent disk (Stephen's disk concern, 30 Nov
  2026). Nothing touches the response `Cache` (the Phase 325 rule).
- Licence `BOE-Reuse-2024` (Resolución 27 June 2024): attribution required,
  meaning not altered, only the signed PDF is official; each statement links
  the latest act's PDF.

## Florida is a quarterly index of the Sunbiz bulk files (the Florida wiring, 30 Oct 2026)

`sources/sunbiz_florida.py`, `scripts/build_sunbiz_florida_index.py`,
`.github/workflows/refresh-sunbiz-florida-index.yml` (fallback
`scripts/refresh_sunbiz_florida_index.sh`), `bods/mappers/us_fl.py`.
Stephen's decisions D1–D9 are on the Notion ticket "Florida / Sunbiz corporate
data downloads". Things that will be re-derived otherwise:

- **SFTP, not HTTPS.** `sftp.floridados.gov:22`, user `Public`, the password
  printed on the Division's data-downloads page (`SUNBIZ_SFTP_*` override).
  The HTTPS side (search.sunbiz.org) is behind a Cloudflare challenge, so
  there is **no record link** — statements cite the data-downloads page
  (`record_url`). Paramiko's prefetch must be capped
  (`max_concurrent_requests=48`) or the server refuses it. `cordata.zip` is
  **Deflate64**: the builder needs `zipfile-deflate64`, brought in with
  `uv run --with` (not a backend dependency). Whether a GitHub runner reaches
  port 22 was untested when the workflow was written.
- **The quarterly `cordata.zip` holds every record on file** (12,987,601 in
  Oct 2026, 3.8M active), not active only. The index keeps every active record
  plus every record an LEI names under `RA000603` — by document number, or by
  FEI where the LEI filed an EIN (`normalise_doc` → `FEI:<9 digits>`; only a
  unique FEI matches). An inactive record nobody names is a note card.
- **Records are 1,440-character fixed width, latin-1**; events 662. Offsets
  are in `parse_record` / `parse_event`; the layout is the Division's
  `corporate-data-file` page and `COREVENTREADME.txt`. The three annual-report
  slots usually repeat the latest report — kept once.
- **Officers are a four-character free field**, not the six letters the layout
  documents: `title_label` reads exact codes, separated codes ("P, C") and
  letter runs ("PSTD"), and shows anything else as filed (~5% of rows).
  Every officer is `seniorManagingOfficial` — "authorized member" and
  "managing member" included — never an owner, never `beneficialOwnershipOrControl`
  (D5). Name, city and state only: an officer's or the agent's street and ZIP
  never reach the index (D4; the schema refuses one). The registered agent is
  in the bundle and the finding, not a party. More than six officers is a
  flag in the data, said as "list incomplete".
- **Status is the record's `A`/`I` plus its events.** `I` is dated by the
  latest `TERMINAL_EVENTS` event not undone by a `REVERSAL_EVENTS` one; a
  foreign filing's `I` only ended its authority in Florida (`inactive_foreign`,
  annotated, not terminal), and its jurisdiction is its home state, with no
  `foundingDate` (the Florida file date is not a founding).
- **The name gate has three answers** (`name_check`): `agrees` (current or a
  recorded former name), `renamed` (no match, but the register records a name
  change — a name-change event carries the name *after* the change, so the
  formation name is in no file; passed with an annotation), `differs` (a
  note card: the number is probably wrong).
- **Merger / conversion partners are named, never related** (the ClimateTRACE
  successor rule). General partnerships and LLPs (separate files) and the
  undocumented `AG/corprindata` file are not read (D7, D8); the daily overlay
  is a follow-up (D6).
- **On the persistent disk** (`SUNBIZ_FLORIDA_DB_FILE=/var/data/…`, ~1.2 GB),
  not the ephemeral data root. Nothing touches the response `Cache` (the
  Phase 325 rule). Scheme `US-FL`, in `register_hops._NO_COUNTRY_ALIAS`; not
  in `RA_BY_COUNTRY` (the DC / NY rule).

## Japan is a monthly index of the NTA's corporate numbers (the NTA Japan wiring, 16 Nov 2026)

`sources/nta_japan.py`, `scripts/build_nta_japan_index.py`,
`.github/workflows/refresh-nta-japan-index.yml`, `bods/mappers/japan.py`,
`identifiers.japanese_corporate_number`. Things that will be re-derived
otherwise:

- **Identity and standing, nothing about owners.** The NTA publishes name,
  kind (法人種別), head-office address, the English name (~0.3 %), the close
  date and cause, and a merger's successor (承継先法人). No officers,
  shareholders or beneficial owners — the finding never says "none on file".
- **One signed zip a month, behind a form.** The download page's form POST
  needs the session cookie, the `CNSFWTokenProcessor` token field and the
  file number of the first `doDownload(N)` after `id="csv-unicode"`. The cut
  is the file name's date (`00_zenkoku_all_YYYYMMDD`). `--verify` checks the
  OpenPGP signature against the committed key (fingerprint
  `F4109E821F0DE67C4BA1947C4BCD87A24D615230`, `VALIDSIG` from
  `gpg --status-fd`). The builder refuses repeated numbers, more than ten
  malformed rows or fewer than 5,000,000 rows. 30 Oct 2026 file: 5,850,621
  bodies, 790,701 closed, 118 s, 1.3 GB SQLite, 425 MB gzipped — on the
  persistent disk (`NTA_JAPAN_DB_FILE=/var/data/nta_japan.sqlite`).
- **The number**: 13 digits, the first a check digit
  `9 − (Σ dₙ × (1 if n odd else 2) mod 9)` over the 12 to its right (n from
  the right). GLEIF's RA000412 files those 12 digits; RA001075 the 13.
  Scheme `JP-JCN`, value-schemed; the register hop and `REG-JP` follow.
- **Search is over open records only** (a contentless trigram FTS5 table on
  the name and the English name); a closed body is still read by number.
- **Kinds** (`_jp_entity_type`): 101 national organs and 201 local public
  bodies → `stateBody`; 499 (bodies not registered by incorporation) →
  `legalEntity`, never `unknownEntity` (which `cross_check` skips); the rest
  `registeredEntity`. **No ELF or ISO 5009 code**: the kind does not name a
  form precisely enough. A foreign body (401) gets no jurisdiction — its
  address abroad is free text, its Japanese address a `business` address.
- **Status**: a closed record is terminal, dated by its close date, with the
  cause in the register status's words; a struck-off trade-name registration
  is unknown. `hihyoji` (検索対象除外: the address no longer exists) is a
  note on the address, never a status. `assignmentDate` is never a
  `foundingDate` (5 Oct 2015 for every body existing then).
- **A successor is named, never related** (the ClimateTRACE rule): an entity
  statement with no jurisdiction and notes on both sides.
- **The Web-API is live** (application ID issued 2 Dec 2026, in
  `NTA_JAPAN_APP_ID` on Render and in `backend/.env` only — the terms forbid
  sharing it). A number the index lacks is read from `/4/num` (`type=02`); a
  success is cached a day (`nta_japan/num-v1/<number>`), a definitive none is
  `put_absent`, a failure is a degradation (`source_read` beside an index,
  else `source_fetch`) and never cached. The NTA's notice (`API_NOTICE`, in
  Japanese as the terms require) rides on the attribution when the API
  answered. Nothing on the index path touches the response `Cache` (the
  Phase 325 rule).
- **A Web-API 404 is the application ID refused, never "no record"**
  (`cause == "id_refused"`, `ID_REFUSED_DETAIL`); a 403 is the ID
  rate-limited. A count of 0 in a 200 answer is "no record". Every call is
  counted by service (`num`, `history`) and outcome (`API_SERVICES` /
  `API_OUTCOMES`, `/signalstats` → `nta_japan_api`) and charged to a daily
  soft cap (`NTA_JAPAN_DAILY_BUDGET`, 5,000; in memory, so a deploy restarts
  it) — the terms forbid bulk volume.
- **History tab** (the Japan History ticket, decisions A–E, 2 Dec 2026):
  `history_records(number)` reads `/4/num?history=1` **when the tab opens,
  never in a lookup** (E), cached a day under `nta_japan/history-v1/<number>`;
  a failure is `registers_unavailable["nta_japan"]` (`id_refused`,
  `rate_limited`, `refused_budget`, …). No ID → nothing asked, nothing said.
  `timeline/nta_japan.py` compares each row with the one before: 11 a rename,
  12/13 the head office's full address as filed (A), 21 closed (a merger with
  a successor is `SUCCESSION`, the successor named from the index, never
  related), 22/71/72/81 status rows in English with the register's term, 01
  a Tier 3 "Corporate number assigned" (C, never a founding date), 99
  withdrawn (dated by `updateDate`). A corrected row repeating the row
  before's process and date is no event. A registered company's
  `changeDate` is the day the change was registered: basis `RECORDED`,
  worded "as registered" (B). History begins 5 Oct 2015. The frontend
  shows `NTA_API_NOTICE` (pinned to `API_NOTICE` by
  `test_nta_japan_history.py`) in the register note.
- **The watchlist reads the public daily diff files, not `/4/diff`** (the
  Japan watchlist ticket, Stephen, 2 Dec 2026: keyless, the same rows, no
  application ID). `sources/nta_japan_diff.py` + `nta_japan_tick` in
  `watchlist.py`, a register-tier feed (`register: "nta_japan"`). The diff
  page's form token belongs to one request, so the page is read again before
  every file; the Unicode CSV list is the `id="csv-unicode"` section, dated
  in 令和 (`reiwa_day`). Material = `MATERIAL_PROCESSES` and not `correct`;
  01 is never news; a file dated before the watch is skipped; the watermark
  (`meta.nta_japan_last_day`) moves only past a file read; a watermark older
  than the 40 listed files is a `register_gap` catch-up. Nothing is
  downloaded while no Japanese company is watched. Words are the History
  tab's (`timeline.nta_japan.process_words`, `NAME_WORDS`, `ADDRESS_WORDS`);
  `JP_DATE_WORDS` is copied in `lib/watchlist.ts` and parsed by
  `test_watchlist_nta_japan.py`. Tiers `NTA_PROCESS_TIER`: 21 and 81
  escalate, the rest recheck (99 too: a number assigned twice or published
  without consent). No signature check (no gpg in the image).
- Licence `PDL-1.0` (the Digital Agency's Public Data License, CC BY 4.0
  compatible). After merge, run `refresh-nta-japan-index` once by hand:
  until the asset exists `covers_lei` is False and the source is never
  announced.

## Bulgaria is an index of the Commercial Register's daily files (the Bulgaria Commercial Register ticket, 18 Nov 2026)

`sources/bg_tr.py`, `scripts/build_bg_tr_index.py`, `scripts/fetch_bg_tr.py`,
`scripts/refresh_bg_tr_index.sh`, `bods/mappers/bulgaria.py`,
`sources/schemas/bg_tr.py`. Things that will be re-derived otherwise:

- **data.egov.bg answers Bulgarian addresses only** (a VPN to Bulgaria is
  enough; every datacentre and the UK are refused). So the refresh is by hand:
  `refresh_bg_tr_index.sh` fetches, builds `--gzip` and replaces the
  `bg-tr-index` release asset; `warm_index` downloads it at boot
  (`BG_TR_DB_URL` / `BG_TR_DB_FILE`). It cannot be a workflow. Dataset
  `2df0c2af-…`, **CC0**.
- **Daily deltas, replayed.** One XML file per publication day since
  1 January 2021 (1,784 on 18 Nov 2026); the 2008–2020 entries are listed on
  the portal and hold no file. A `Deed` (one ЕИК) holds `SubDeed`s holding
  field entries, `FieldOperation` Add / Erase, ordered by `FieldEntryNumber`.
  A list Add carries the **whole** list; a list Erase names no `RecordID` and
  clears it. Files are ordered by the header's `CreateDate`, never the name
  (some names carry impossible dates), and a republished message (same `ID`)
  is read once. **A field not entered since 2021 is not in the files**: an
  absent list is unknown, never "none" — the finding, the coverage note on
  the company statement and the disclosure status (`none_filed`, detail
  `BG_SINCE_2021`, never `restricted`) all say so. A company with no entry
  since 2021 is a note card (`not_found`), not a stub.
- **Personal data is dropped in the builder** (Stephen, 18 Nov 2026):
  beneficial owners keep name, nationality, country of residence and the
  control and its extent. Never an address of a person, the `Indent` (a
  salted hash of the ЕГН/ЛНЧ, or for some foreigners a raw birth date),
  passport fields, or a free text that could carry either (`safe_text`). One
  person on two lists of one company is one party through a company-scoped
  key derived from the hash (`person_key`) — never the hash, and no key from a
  birth date. A sole trader's seat keeps the place only. `BgTrBundle` refuses
  a party carrying a personal key.
- **Three RA codes file the same ЕИК**: RA000065 (the register, 5,614 ACTIVE
  LEIs), RA000730 (BULSTAT), RA000731 (public-benefit register) → one deriver,
  `BG-EIK` by RA, `RA_BY_COUNTRY["BG"]` RA000065 with the other two as
  `sameNumberAuthorities`. **RA000066 (FSC) files funds' codes** and is never
  dispatched. No name gate on the code join.
- **Beneficial owners**: the rights code where filed (`_RIGHT_TYPES`);
  most 2021 entries carry none, only words — a percentage in them makes a
  `shareholding` (exact, or "повече от 25 на сто" as `exclusiveMinimum`),
  else `otherInfluenceOrControl`. `SENIOR_MANAGEMENT_POSITION` is a senior
  manager with `beneficialOwnershipOrControl: false` (the Estonian J/C rule).
  `directOrIndirect` is unknown. Partners' percentages only where the filed
  contributions reconcile to the capital within 1 %, annotated as
  OpenCheck's arithmetic; non-profits hold no shares; liquidators and
  procurators are officer-marked. The register's entry date of a list is
  never a `startDate`.
- The index is the default data-root path; nothing touches the response
  `Cache` (the Phase 325 rule). Until the asset exists `covers_lei` is False
  and the source is never announced.

## Pennsylvania is a live read of data.pa.gov (the Pennsylvania ticket, 12 Nov 2026)

`sources/pa_dos.py`, `bods/mappers/us_pa.py`, `finding_pa_dos`, `_bh_pa_dos`.
Things that will be re-derived otherwise:

- **One Socrata dataset, `xvd7-5r2c`** — a business × one listed party per
  row (4.2M rows, monthly; the cut is the answer's `Last-Modified`). No status
  column, no registered agent, no party address. Fast enough on a filing
  number that there is no index tier. Name search is live too, so `pa_dos`
  is in `test_sources._IDENTIFIER_KEYED`.
- **The number is padded on one side only**: GLEIF files `676862`, the
  dataset `0000676862`. `normalise_filing_number` strips, `padded` pads for
  the query; the GLEIF mapper strips RA000632's zeros so both statements read
  `US-PA` + the bare number. `US-PA` is in `_NO_COUNTRY_ALIAS`; not in
  `RA_BY_COUNTRY`.
- **No status, by decision**: the dataset is the list of *active*
  registrations, which the Department says overstates active businesses. A
  `commenting` note (`LIST_NOTE`) says so; never a register status, never a
  `dissolutionDate`. A number off the list is a note card (`not_on_list`).
- **`party_type` is free text and a title, never ownership** — "Owner",
  "Member", "100% Owner" are `seniorManagingOfficial` with the title in
  `details` (the Florida D5 rule). Organizer / Incorporator are officer-marked
  `otherInfluenceOrControl`. A company party is split across first and last
  name; `party_is_organisation` reads the legal form (rigour, plus
  `_PA_ORG_TOKENS` because the base install has no rigour).
- **Name gate** (`names_agree`): a different name is a note card
  (`name_mismatch`). Foreign registrations get no jurisdiction and no
  `foundingDate` (their creation date is the Pennsylvania registration);
  a domestic one is `US-PA` ("Pennsylvania, United States"), the
  subdivision GLEIF files RA000632 companies under (12 Nov 2026). The
  register-anchored lookup infers no country for a foreign registration
  on any US state register (`_registers_foreign_entities`).
- **A name gate holds only if every re-fetch passes the name** (12 Nov
  2026, Everett Cash's lookup carried a refused filing's fifteen officers
  into the screens). The deepen and count passes re-fetch each dispatched
  hit by id; `_safe_deepen` / `_count_only` take `legal_name` and hand it
  on through `_legal_name_kwargs` to every `lookup_pass_legal_name`
  register, as the dispatch does. Applies to every name-gated register
  (`ny_dos`, `ct_sots`, `dlcp_dc`, `sunbiz_florida`, `rues_colombia`…);
  `tests/test_name_gated_refetch.py` pins it per adapter.

## Estonia is an index first, the page second (Phase 330)

`sources/ariregister.py`, `scripts/build_ariregister_index.py`,
`.github/workflows/refresh-ariregister-index.yml`, `bods/mappers/estonia.py`,
`sources/schemas/ariregister.py`. Stephen's decisions (13 Oct 2026): one
source id, index first with the print page as the fallback for a code the
index lacks (not the ticket's "two sources" option — the page is not richer:
Eesti Energia AS reads 0 shareholders on either, because both list
shareholders only for an OÜ); strip personal identification codes from the
page path; a daily GitHub-workflow rebuild. Things that will be re-derived
otherwise:

- **Four files, one snapshot, streamed** (nine since the rulings phase —
  see the section below). `lihtandmed.csv` (companies) and
  the `kaardile_kantud_isikud` / `osanikud` / `kasusaajad` JSON arrays
  (officers, shareholders, beneficial owners), ≈2.2 GB unzipped. The JSON is
  read with `raw_decode` over a rolling buffer **by cursor, never by slicing
  the buffer per object** (that is O(n²): 380,000 × 1 MB copies, ten minutes
  to never finishing). On 13 Oct 2026: 379,664 entities, 525,454 / 392,472 /
  410,543 rows; every people file held exactly the CSV's entity set. RIK
  writes the files minutes apart (13 Nov 2026: companies 14:35 GMT, the rest
  14:37–14:40), so a company entered in between can be in the later files
  only: the builder leaves such a code out, counts it in
  `meta.codes_not_in_companies_file` and refuses only past
  `MAX_STRAY_CODES` (25) distinct codes. ≈195 MB SQLite, ≈85 MB gzipped —
  relational tables with a `vocab` table for the Estonian wording of every
  code and the hash as 16 bytes; per-row zlib blobs made it 388 MB / 247 MB
  because gzip cannot compress compressed rows.
- **The host rate-limits back-to-back downloads**: Cloudflare HTTP 429,
  body `Error code: 1015`, on the second file. `download_all` spaces the four
  by `DOWNLOAD_SPACING_S` and retries a 429 after a minute; the body must
  start with `PK` whatever the status. The same 17 bytes are what the print
  page answers when it rate-limits.
- **The cut is the files' `Last-Modified` day** (kept beside each download as
  a `.last-modified` sidecar; `--cut` overrides, the zip member stamp is the
  last resort), and the four must agree — a download that straddles the
  ~09:30 GMT regeneration would pair yesterday's owners with today's
  companies. **A fixture cut of today reads as "no cut" to the conftest
  guard**; test indexes use a past day.
- **`lopp_kpv` is empty on every row of every file**: the files are current
  rows only. Ended holdings exist only on the page path; the mapper still
  puts `endDate` on every interest and `make_relationship_statement` closes
  it (Phase 317).
- **The shareholders file does carry Nasdaq CSD entries** (`kontrolli_allikas`
  `V1` "NASDAQ andmed", 10,823 rows) — said in the interest's `details` as the
  entry's source, with its date. `osaluse_omandiliik` `Y`/`K`/`KY` (joint /
  common ownership of one share) is said there too.
- **Country codes are alpha-3 with IOC-style strays** (`DEN`, `GER`, `LAT`,
  `NED`, `POR`, `SUI`, `MON`, `BUL`, `IVB`, `UAE`, `SLO`, `ROM`, `SIN`,
  `CHI`, `LIB`, `ISV`, `SKN`) — `_EE_COUNTRY_FIXUPS`; `XXK` (Kosovo), `ANT`,
  `XXX`, `~` resolve to nothing and the row keeps the register's country
  name alone, never a stand-in. The pre-330 mapper would have written the
  raw alpha-3 into `nationalities[].code`; it never fired because the page
  gives no country.
- **`isikukood_hash` is the person's local id, never an identifier.** It is
  the same UUID for the same person on all three lists of one company, so a
  director-shareholder-owner is one node (passed as `EE-ARIREGISTER-HASH`,
  which `make_person_statement` moves to an `identifying` annotation — Phase
  255). The page path has no hash, so there the same person is three nodes,
  as before. A foreign legal person's `valis_kood` has no stated scheme: it
  keys the entity (`foreign-<country>-<code>`) and is said in a `commenting`
  annotation, not asserted; its country becomes the entity's jurisdiction.
- **BO manner-of-control codes** (`_EE_BO_CONTROL_MAP`): `O` direct and `K`
  indirect participation → `shareholding` with `directOrIndirect`; `X` →
  `votingRights` indirect; `Y` → `appointmentOfBoard`; `J` / `C` (a board or
  council member named because no owner reaches the threshold) →
  `seniorManagingOfficial` with `beneficialOwnershipOrControl: false` (record kind `kasusaaja_fallback`, 20 Oct 2026 — named, not owners; the finding says "no owner identified, N named"); `S` beneficiary → `rightsToProfitOrIncome`; `Z`
  founder's-rights holder and `F` other means → `otherInfluenceOrControl`.
  The register's Estonian text rides in `details`. `lahknevusteade_esitatud`
  (a discrepancy report filed, 460 rows) is a `commenting` annotation on the
  interest — the register publishes the flag, not the report.
- **Registry-card roles that are no interest are skipped**: `KISIK` contact
  person, `ORP` / `ARP` share registrar (Nasdaq CSD), `MDKPI`, `DOKH`.
  `KOAS` (a state agency's superior authority, a legal person) is mapped —
  it is the control relationship a `stateBody` has. The three public-body
  legal forms are `stateBody` (`_EE_STATE_BODY_FORMS`); state enterprises
  stay `registeredEntity` (Phase 240).
- **A miss on the index goes to the page, and the three outcomes differ**:
  the page answers → `tier: page`, `index_miss: true`, dated live, the
  finding says so; the page redirects away → a note card (`not_found`,
  `COVERAGE_NOT_IN_REGISTER`), no degradation; the page fails (429, timeout)
  → a note card **and** a degradation. Without an index the page behaves as
  it did before Phase 330 (a failure is a stub). Nothing touches the response
  `Cache` (the Phase 325 rule). The probe expects `snapshot` **or** `live`
  with no `requires_files`: either tier answering is the adapter working, and
  the provenance audit's record_live fence (PR #153) still bites on the page
  path in a test environment with no index.
- **No daily Render redeploy.** The workflow replaces the asset; the backend
  compares its `Last-Modified` at boot (`warm_index`) — on Render's free tier
  that is most days. `snapshot_max_age_days=10`.
- The index holds no people's street or e-mail addresses (the files do), and
  the page path's personal codes are stripped once they have said "person";
  `AriregisterBundle` refuses a bundle carrying one.

### The persons outside the registry card (the fifth file)

`ettevotja_rekvisiidid__kandevalised_isikud.json.zip` (list key
`kaardivalised_isikud` — RIK's spelling) → the `off_card_person` table,
index schema **2** (a schema-1 index is still read, with an empty off-card list — `INDEX_SCHEMA_VERSIONS_READ`); bundle key `off_card_persons`, empty on the page path.
Measured 16 Oct 2026 (434,083 rows on 296,427 entities): founders `A`
370,119 + `B` 35,074; supervisory board `N` 10,691 + chairs `E` 2,252;
**AS shareholders `S` 3,323** (1,780 legal persons, 1,543 natural — every
one with a percentage, 3,296 from Nasdaq CSD `V1`): the shareholders Phase
330 said no file carries; audit firms `D` 9,217, `J` revident 1,368, `M`
698; `P` 374, `V` 282, `R` 228, `L` 457. No `lopp_kpv` anywhere. Stephen's
decisions (16 Oct 2026):

- **`N`/`E` → `boardMember`/`boardChair`** with "supervisory board
  (nõukogu)" in the label — BODS has one board pair, so the label says
  which board. Serving-only, like every officer.
- **`S` is a shareholding, mapped by the OÜ row's rule**
  (`_ee_shareholding_interest`, shared by the three shareholder-shaped
  rows), details prefixed "Shareholder of a public limited company
  (aktsionär), as recorded by the register". The finding counts it as a
  shareholder, so an AS with a registered sole shareholder no longer reads
  "no shareholders on file". Relationship local ids are `as-<kirje_id>`
  (the off-card file's `kirje_id`s are their own series).
- **Founders are ownership history, never a current share.** A founder
  still on a *current* shareholding (hash / registry code / foreign key
  matched; an ended holding does not count) gets a `commenting`
  annotation on that holding ("Also recorded as a founder …"); one no
  longer holding gets a `shareholding` record with `startDate`,
  `recordStatus: closed` and **no `endDate`** (the register publishes
  none — the CAC rule), local id `fnd-<kirje_id>`. On the real files
  263,123 founders are current holders, ~133,000 are former, 9,138
  (foreign, no hash) carry no key and become closed records that the
  name-keyed merge (the `isikukood_hash` ticket) can later fold. Closed
  records are ended to the risk engine and to integrated ownership, so a
  founding contribution never inflates a figure.
- **Auditors and the rest are not an interest** and are not mapped; they
  stay in the raw bundle. Neither founders nor auditors are counted in
  the finding; "N on the supervisory board" is said only where there is
  one.

### Ownership chains inside the index (the chains phase)

`walk_chain` / `holdings_of` in `sources/ariregister.py`, `_map_ariregister`
→ `_ee_company_statement` + `_ee_company_parties` in `bods/mappers/estonia.py`,
`_ariregister_block` in `subsidiaries_declared.py`,
`_ee_foreign_register_identifier` in the mapper. Stephen's ticket (16 Oct
2026): upward hops, reverse holdings, cross-border hops on foreign codes.
Things that will be re-derived otherwise:

- **The walk is in the adapter, the Companies House shape.** On the index
  tier `fetch` BFS-walks every corporate holder — OÜ shareholder rows, AS
  shareholder rows (`S`) and partner officer rows (`TOSAN`/`UOSAN`/`EUSOS`/
  `EUSOS2`) with an Estonian `isikukood_registrikood` — up to
  `CHAIN_MAX_DEPTH` (6) and `MAX_RELATED_COMPANIES` (25), cycle-safe, the
  subject never in `related_companies`. `bundle["chain"]` says what stopped:
  `unfollowed[]` with `foreign` (a `valis_kood` — the index is Estonia only),
  `not_in_index`, `depth`, `cap`. The mapper emits each related company's
  full entity statement and its parties (`include_founders=False` — a related
  company's founders are not the subject's history), on one `isikukood_hash`
  node where a person recurs, so integrated ownership computes the chain
  figure in the first lookup (the fixture's cycle settles at 23.07%). The
  finding gains two short clauses — "N more companies followed up the chain;
  M owners not followed" — split because the 140-char cap drops a long one.
  `opencheck_owners`' grow still follows LEIs only; a FullCheck downward
  register hop is a separate ticket.
- **Reverse holdings are the Subsidiaries tab's fifth list**, never graph
  nodes: `holdings_of(code)` reads the three holder tables' reverse side
  (the builder's partial indexes `*_holder` on `isikukood_registrikood`; an
  index built before them still answers, by scan, until the daily rebuild)
  and `_ariregister_block` keys the LEI to its registry code through the
  GLEIF mirror (`registeredAt.id == RA000181`), **mirror first**: a
  non-Estonian subject is "not covered" whether or not the Estonian index is
  loaded; no mirror or (for an Estonian subject) no index is `available:
  false`. Rows carry `register_id: {scheme: "EE-ARIREGISTER", id}` — a
  register-lookup key, never an LEI — and `country` is alpha-3 like the
  other lists. `DeclaredRow.register_id`, `DeclaredSourceId "ariregister"`,
  `LIST_LABEL`, `LIST_COUNT` 5. `test_subsidiaries_declared.py` stubs a
  mirror that knows no LEI.
- **A foreign code is an identifier only in shape.** The files state no
  scheme for `valis_kood`; `_ee_foreign_register_identifier` reads it as a
  number on its country's register only where `register_hops` has exactly
  one hop for the country (the `REG-<alpha2>` alias), the scheme is in
  `_EE_FOREIGN_CODE_SHAPES` and the hop-normalised code matches that
  register's shape — the hops' own `normalise` mostly tidies (`ur_latvia`
  accepts `ABC`). A leading country prefix (`LV40003…`) is removed. The
  annotation says the identifier is derived; the local id stays
  `foreign-<country>-<code>`. A code that fails is the pre-phase behaviour:
  jurisdiction and an annotation, no identifier. A derived scheme is what
  lets `_register_one_layer` follow the owner across the border.

### Ended ownership from the register's history (the full-history phase)

`sources/ariregister_history.py` (read, join, strip, cache),
`_ee_history_statements` in `bods/mappers/estonia.py`. Every bulk file is
current rows only; the history is in the credentialed SOAP service the Time
Machine already reads. Measured on real responses (16 Oct 2026): Bolt
Technology OÜ has 460 ended shareholder rows = 164 holders (84 still hold
shares; 387 rows are a holding re-registered when its size changed);
Eesti Energia AS 13 ended AS-shareholder rows and 31 ended BO entries.
Stephen's decisions (16 Oct 2026) and the things that will be re-derived
otherwise:

- **One closed relationship per party per company** (`hist-sh-<key>` /
  `hist-bo-<key>`), each register row one interest with its own share and
  dates; closed by `make_relationship_statement` because every interest
  ended (Phase 317). A current holder's earlier holdings are a separate
  closed record beside the current one — the graph pools the pair. Officers
  and supervisory boards stay serving-only; founders are the off-card
  file's.
- **Ended rows only; `kirje_id` is the join.** Every *current* SOAP row's
  `kirje_id` is the bulk row's (Bolt 183/183 shareholders; Eesti Energia
  11/11 BOs), so current rows are skipped. A SOAP row carries the raw
  personal code, not the hash: the code joins an ended row to the same
  person's current row (`kirje_id` → index hash) on any list — exact, no
  name matching — and groups a former-only person's rows; then it is
  dropped. **Nothing derived from a code is published** (a hash of an
  11-digit code is reversible by enumeration): a former-only person is
  keyed `hist-<first kirje_id>`. Rows with no code join on name + birth
  date to an index row where one matches, else stand alone. A **natural
  person's foreign code is dropped too** (a Lithuanian asmens kodas is 11
  digits) — the bulk index carries none — while a legal person's foreign
  code stays (it is the cross-border hop). The schema refuses either kind on
  a natural person. Each record's `commenting` annotation says which join.
- **Dated by the register, not the cut.** `map_ariregister` dates a
  history statement by the latest end date among its rows
  (`_EE_HISTORY_DATE`, popped before yield); everything else keeps the cut.
- **Read on every Estonian lookup, index tier only, subject only.** The
  page fallback already lists the ended holdings it has and has no
  `kirje_id`. A successful read is cached per registry code for a day
  (`ariregister/history-v1/<code>`), **after stripping** — no code reaches
  the disk. A failure, or a BO history that did not answer, is never cached.
  Offline (`allow_live` off) reads nothing and says nothing; no credentials
  or a failure records a `source_read` degradation and the finding says
  "ownership history not read". The finding counts "N ended ownership
  records" right after the counts (it falls off the 140-char cap on a long
  sentence; the degradation is what must not).
- **Provenance is unchanged**: the SOAP call records live/cached, and the
  recorder keeps the worst — snapshot — so the bundle stays the dated
  snapshot. Integrated figures are unchanged (closed records are
  `formerly`, no figure); related-party screens rank current parties before
  former ones, so former holders never displace a current one under the cap.
- **Part 2, the card entries**, is its own section below.

### Registry-card entries on the History tab (the card-entry phase)

`ettevotja_rekvisiidid__registrikaardid.json.zip` (the sixth file,
`CARDS_FILE`) → the `card_entry` table, read by `ariregister.card_entries`
and emitted by `timeline/ariregister.py::card_entry_events`. Measured
16 Oct 2026: 2,161,627 entries on 379,829 entities (620 MB unzipped); for
Eesti Energia AS (57) and Bolt Technology OÜ (50) exactly the entries the
SOAP card log returns. Things that will be re-derived otherwise:

- **Packed, one row per company** (`code`, `entries` = `"type,no,entry,
  ISO day,kind"` joined by `;`, `CARD_ENTRY_FIELDS` on both sides): as one
  row per entry it would be the biggest table in the file. The entry type's
  Estonian wording goes to `vocab` (`card_entry`). No schema bump: an index
  built before the table answers `None` (`no such table`).
- **Every entry is an administrative (Tier 3) row**, labelled in English
  with the register's term (`CARD_ENTRY_LABELS`; an unlisted type reads as
  the register's words, a type with none — 9998/9999, written when the
  non-profit register moved over in January 2018 — as "type N, no
  description published"), dated `effective`. **Only when the SOAP history
  was not read** (no credentials, or it failed) are the status, name and
  succession entry types (`CARD_ENTRY_NOTABLE`) notable rows — then the card
  is the only Estonian history; when it was read, the same change is already
  a notable row with its before and after.
- Read in `timeline/service.py` for any Estonian code, credentials or not,
  off the event loop. The SOAP card log in `history.card_entries` is not
  emitted (it is the same list).

### The general data (üldandmed) (the üldandmed phase)

`ettevotja_rekvisiidid__yldandmed.json.zip` (the seventh file,
`GENERAL_FILE`; 1.5 GB unzipped, current rows only — no history) → the
`general` table (+42 MB, +7.6 MB gzipped on 16 Oct 2026), read by
`ariregister.general_record` into the bundle's `general`. Stephen's
decisions (16 Oct 2026) and the things that will be re-derived otherwise:

- **Columns for what most companies carry** (capital + currency + date,
  `bo_obliged` = `esitab_kasusaajad`, `bo_absence_reported` =
  `lahknevusteade_puudumisest`, main EMTAK/NACE with the wording in
  `vocab('emtak')`, the latest annual report's year end and employees, the
  count of reports), **one JSON `extra`** for the rare lists (succession,
  status changes, activity periods, a branch's parent, `EVREG` predecessor
  notes, shares without nominal value). Contact details (`sidevahendid`),
  real estate and contact persons' addresses are not carried.
- **Free texts are scrubbed** (`scrub_text`): an eleven-digit number that
  could be a personal code is replaced unless the words before it call it a
  registry code — a Latvian company is eleven digits too, and a bankruptcy
  ruling against a sole trader names the person by code.
- **No BO filed is a finding, not a signal** (Stephen): with no BO rows the
  count reads "beneficial owners due, none published" or "beneficial owners not
  required" — short, because the sentence's cap drops what follows. The
  build counts the first kind (`meta.bo_obliged_none_filed`, printed by the
  refresh workflow). Not obliged on 16 Oct 2026: KÜ 25,679, FIE 24,605,
  KOVAS 1,529, TÜH 1,144, FIL 475, …, and 16 AS.
- **Succession partners** (Stephen: statements + annotation): the codes are
  read after "registrikood"/"reg. nr" (76% of divisions, 97% of mergers),
  and any other eight-digit number only when the index holds it. A partner
  the index holds is an entity statement keyed on its code with a
  `commenting` note — **no relationship** (the ClimateTRACE successor rule)
  — or, when it is already in the chain, the note rides on its register
  record; one the index lacks (most absorbed companies are deleted) is said
  only in the subject's note. Direction is never inferred from the text.
  Transformations (`YMB`, 13,595) name no other company.
- **`KUST` is not a dissolution**: its six rows are re-registration notes
  ("deletion entry made in connection with a change of seat"), so no
  `dissolutionDate` is read from the general data. Deleted companies are
  not in the files at all.
- **`evks_registreeritud` is empty on every row**; the share registrar is
  read from the card's `ARP`/`ORP` role instead: the count reads
  "shareholders kept at Nasdaq CSD" when none are in the open data, and a
  note on the statement says so either way.
- **A branch** (`valismaa_ariyhing`, 475): the parent is an entity with its
  jurisdiction (alpha-3 through `_ee_country`) and the registration number
  read by `_ee_foreign_entity` (a derived identifier where the shape fits),
  related to the branch by `otherInfluenceOrControl`, details saying the
  branch is part of it, no BO flag.
- History: `timeline/ariregister.py::general_events` — status changes and
  successions are Tier 2, dated as entered, partners as counterparty.

### Rulings and commercial pledges (the rulings phase)

`ettevotja_rekvisiidid__maarused.json.zip` (`RULINGS_FILE`, 1.8 GB
unzipped) → `ruling`; `ettevotja_rekvisiidid__kommertspandid.json.zip`
(`PLEDGES_FILE`) → `pledge` — one JSON row per company each, read by
`ariregister.rulings` / `pledges` into the bundle's `rulings` / `pledges`.
Stephen's decisions (16 Oct 2026) and the things that will be re-derived
otherwise:

- **A finding sentence and BODS notes, never a signal.** The rulings
  describe the company's standing with the register; no code, no
  `/signalstats` count, no verdict clause, no share card.
- **Kept types** (`RULING_TYPES`, the same set in the builder and the
  adapter, pinned): the annual-report warnings and fines X1/X2/HM/HP/H/H2,
  the published deletion warning KAA, the annual-report deficiency ruling
  M3, and every compulsory-dissolution warning (Y3/Y2O/Y2A/GY/KI/G1/G2T/
  I2/Z1). Status `J` (in force) only — `L` is "deficiencies remedied", the
  answered majority (95,760 of 106,757 X2). Always worded
  (`EE_RULING_LABELS`, `EE_RULING_SHORT`), never a code.
- **A filed report answers a report ruling.** The register keeps a paid
  fine "in force"; `rulings_in_force` sets aside an annual-report ruling
  when the company has filed a report for a year ending within 18 months
  before it (`general.last_report_end`). Dissolution warnings stand. 16 Oct
  2026: 148,469 kept, 100,163 on 19,162 companies shown.
- **The finding**: the latest ruling, short and dated, replaces the
  "in the register since" lead ("Deletion warning 12 March 2026; …"); under
  a liquidation or bankruptcy lead, or when it would push the counts past
  the 140-character cap, it follows the counts. The note on the company
  lists every shown ruling with its number. `BANNED_VOCABULARY`
  (knowability) is pinned on every word.
- **Pledges** (8,068 current on 4,945 companies, EEK on pre-2011 pledges as
  filed): one `commenting` note per pledge — amount, rank, date, pledgee —
  and "N commercial pledges" near the end of the finding. A pledgee is a
  creditor, **never a relationship or a party**. A natural-person pledgee
  (35) is stored as `{kind: "F"}` and worded "a private individual": the
  file carries the person's code, which the builder drops. Share pledges in
  `osanikud` are not read (128 entities, personal codes in the text).
- No schema bump: an index built before the tables answers `None`.

### One client for RIK's credentialed services (the shared-client phase)

`sources/ariregister_rest.py`. The REST key (`ARIREGISTER_REST_API_KEY`) and
the SOAP credentials are **one contract partner**, and RIK's terms give that
partner **one simultaneous query** and **50,000 answers a day** — across both
services and every OpenCheck user. Nothing calls `ar-rest.rik.ee` or
`ariregxmlv6.rik.ee` except through this module. Things that will be
re-derived otherwise:

- **One `asyncio.Lock` per event loop** (the `ny_dos` `_bucket()` rule),
  held for the length of one request. `get_json` holds it across the
  login and the call; SOAP's `fetch_timeline_data` wraps each `POST` in
  `contract_slot(service)` (its `gather` now runs one after the other). A
  caller that waits longer than `ARIREGISTER_QUEUE_WAIT_S` is refused as
  `busy`.
- **A daily budget, charged per request sent**, on the register's day
  (Europe/Tallinn): `ARIREGISTER_DAILY_BUDGET`, 40,000 by default, capped at
  50,000. In memory — a deploy restarts it — hence the headroom. A spent
  budget refuses before sending (`budget`).
- **The token**: `GET /keyLogin/` with the key in the `apiKey` **header**
  (a query parameter is a 401; an unknown key is **404** `{"detail": "API
  Key not found"}` — read as the key refused, never as "no record"). Cached
  per process; a 401 on a call (`JWT verification failed`) logs in again
  once. Every call sends `acceptLanguage: eng` (`en` is a 422),
  `apiVersion: V1` and the shared User-Agent (RIK held Python urllib's
  default agent past 30 s on 17 Oct 2026).
- **Three exceptions**: `RikNotFound` only for 404 with `code: 4043`;
  `RikUnavailable` (cause → `reason` in the degradation vocabulary, `detail`
  a fixed sentence from `DETAILS`) for everything else — `budget`, `busy`,
  401/403/404-other/422, 429, 5xx, timeout, network, a non-JSON body;
  `RikNotConfigured` without a key or with live calls off. The client
  caches nothing; a caller caches only a stripped success.
- **SOAP failures now say why.** `fetch_timeline_data` returns the dict
  whenever credentials are set, with `None` for a call that did not answer
  and `unavailable: {"detail"|"bo": cause}`; `read_history` words a
  `busy`/`budget` cause as `rate_limited` (`NOT_READ_LIMITED`) with the
  client's sentence.
- **`/signalstats` → `ariregister_rik`**: today's `sent_today` /
  `remaining_today`, `outcomes` by `service|outcome`, `refused` by
  `service|budget|busy`, the queue. Closed vocabularies (`SERVICES`,
  `OUTCOMES`, `REFUSALS`); a new caller adds its service name to
  `SERVICES` first.
- **Personal data.** REST answers carry `identityCode` (relatedPersons),
  `entityCode` (representationRights) and shareholders' e-mail and street
  address. `get_json` hands the body to its caller, which may join on a
  code and must drop it; `personal_data_paths(bundle)` must yield nothing
  before a bundle leaves the adapter (key-based, plus an exact personal-code
  value under a code key — free text is not scanned, because a Latvian
  registry code has the same shape).
- Fixtures: `tests/fixtures/ariregister_rest/`, real answers of 17 Oct 2026
  with the token replaced and lists cut to two rows.


### An index miss is read from REST (the deleted-companies phase)

`sources/ariregister_rest_company.py` (`bundle_from_rest`), `_rest_tier` in
`sources/ariregister.py`. Stephen's decisions (17 Oct 2026): **every** code
the index does not hold goes to `GET /company/{code}` (`COMPANY_QUERY`:
every section, `onlyValid=false`) when the REST key is set — a deleted
company (the files carry none) or one entered after the cut; a code the
index holds never calls REST; a deleted company says "Deleted" in the
verdict. Things that will be re-derived otherwise:

- **Three outcomes, as the page had**: the company (`tier: rest`,
  `index_miss`, dated live; a success is cached a day under
  `ariregister/rest-company-v1/<code>`); RIK's 404 `code: 4043` → a note
  card, no degradation; any `RikUnavailable` (spent budget, busy slot, 5xx,
  timeout…) → a note card **and** a degradation, never cached. No key: the
  page, as before. No index: the page, as before.
- **The bundle is built by allowlist** into the index's row vocabulary
  (`kirje_id`, `isiku_tyyp`, `isiku_roll`, `algus_kpv`/`lopp_kpv`, the
  `osaluse_*` fields…). A natural person's `identityCode` groups their rows
  into one `person_key` (`rest-<lowest recordId>`) and is then dropped; a
  legal person keeps an eight-digit Estonian registry code and its
  `foreignCode`. `bundle_from_rest` raises if `personal_data_paths` finds
  anything. Free texts go through `scrub_text` — a copy of the builder's,
  pinned equal by a test.
- **Current rows are the current lists; ended shareholdings are history**
  (`history.read: True`, `bo_read: False`) in the full-history phase's
  shape, so `_ee_history_statements` draws one closed record per party.
  Founders are kept without their end date (the off-card rule); officers
  stay serving-only.
- **REST has no beneficial owners** (that service needs a named viewer):
  `bo_not_read` → the finding says "beneficial owners not read" and the
  company statement carries a note, never "none published".
- **Deletion**: status `K` → `dissolution_date` = `deletionDate`, passed as
  `since` to `apply_register_status`. Former names (a name with an end date
  that is not the current name; a repeated name is one name) are
  `alternateNames` + `former_name_annotation`. Succession partners exclude
  the subject's own code.
- **The finding**: a deleted company's sentence is lead, history, BO,
  pledges, form ("Deleted from the register on 18 August 2017; 15 ended
  ownership records; beneficial owners not read; Private limited company.")
  — its lists are empty by definition. A live company newer than the cut
  leads "Entered on <day>, after the open data's cut".
- **The verdict's status sentence is every register's** (`verdict.status_sentence`,
  `VERDICT_TEMPLATE` 6): a `terminal` register status opens the verdict
  "Deleted on <day>, according to <source>." where the register's own word
  is "deleted", else "Dissolved …". Liquidation and live say nothing there.
  `frontend/src/lib/subjectProfile.ts` `statusWord` says "Deleted" on the
  chip by the same rule.
- Fixtures `rest_company_10078240.json` / `rest_company_11336737.json`:
  real answers of 17 Oct 2026, every personal code replaced by a fake
  starting `3`, people's addresses and e-mails removed.
### The history's people from REST (the REST-history phase)

`rest_person_rows` / `history_from_rest` in `sources/ariregister_history.py`,
`fetch_timeline_data(card_source=)` and `HISTORY_QUERY` in
`sources/ariregister.py`, `_rest_events` in `timeline/ariregister.py`.
`GET /company/{code}` (`onlyValid=false`) returns the rows SOAP
`detailandmed_v2` returns, under the same `recordId` — Eesti Energia AS 163
rows, 147 ended, on both (17 Oct 2026). Stephen's decision (17 Oct 2026),
after the comparison found REST names a **corporate** party by its name
today ("Bolt Holdings OÜ") where SOAP names it as filed ("Taxify Shareholder
SPV OÜ", "Lihtkonto: Rahandusministeerium"), and words places in English:

- **The ownership graph's history reads REST** (`card_source="rest"`, used
  by `read_history`) when `ARIREGISTER_REST_API_KEY` is set; the **History
  tab keeps SOAP** (`card_source="soap"`, the default, used by
  `timeline/service.py`) and takes REST only without SOAP credentials.
  Without the key both read SOAP, as before.
- **Beneficial-owner history stays on SOAP** (REST's needs a named viewer).
  With the key and no SOAP credentials the BO cause is `not_configured`
  (`BO_NOT_CONFIGURED`), said as a `not_configured` degradation; the
  holdings are still shown.
- **The join and the strip are the SOAP path's.** `rest_person_rows` reads
  REST into SOAP's field names (numbers as `%.6f`, like SOAP) and
  `_history_from_rows` does the rest; `keep_codes=True` only inside the
  module — the Time Machine reads rows without a natural person's codes.
  Cache key `ariregister/history-v2/<code>`. No fallback from a failed REST
  read to SOAP: it is said, like any failure.
- **Parity is pinned** (`tests/test_ariregister_rest_history.py`, real
  answers for Eesti Energia AS and Bolt Operations OÜ with fake codes): the
  same rows and fields, the same ended holdings, and statements identical
  apart from provenance and a legal person's spelling. REST's statuses are
  the current one and the first entry (no dated `staatused`): a deletion
  reads as SOAP has it; a liquidation's back-and-forth is not rebuilt.
- REST's card log (`registryCards`) gives every entry where SOAP's `kanded`
  with `kandmed=0` gives some; neither is emitted (the index's file is).

### Every company a legal person was named on (the legal-person-relations phase)

`sources/ariregister_relations.py`, `ee_legal_person_relations` + `GET
/legal-person-relations?code=&country=EST` in `routers/person_check.py`,
`opencheck_person_positions(scheme="EE-ARIREGISTER" |
"EE-ARIREGISTER-FOREIGN", id, country)`, `lib/legalPersonRelations.ts` +
`components/cdd/EstonianLegalPersonRelations.tsx`. RIK's `GET
/company/companyRelations` (`legalPersonCode`, `legalPersonCodeCountry`
alpha-3, `onlyValid=false`, `pageSize`) lists every company a **legal
person** has been named on, deleted companies included (Eesti Energia AS,
17 Oct 2026: 25 companies, 13 deleted, 113 ended relations). Stephen's
decisions (17 Oct 2026) and the things that will be re-derived otherwise:

- **Legal persons only, on demand only.** Fetched on click — the
  Subsidiaries tab's "Former and deleted holdings (e-Business Register)"
  control (under the fifth list, or alone when the index has no list) and an
  Estonian entity statement in the Data drawer — and by the MCP tool. Never
  per lookup: the contract's daily budget is shared. Hidden on a saved
  report. **Listed, never drawn**: no BODS, no node.
- **Current holdings in live companies are shown too**, beside the former
  and deleted ones (Stephen: test in production; take them out if the
  repeat of the fifth list reads wrong). Companies with a current non-founder
  role come first; a founder row is history, never "current".
- **One page of `PAGE_SIZE` (500)**, `total` from the answer, `truncated`
  said (Nasdaq CSD SE, `LVA 40003242879`: 8,562 — share-registrar `ORP`/`ARP`
  rows). The MCP tool shows 100 and says so.
- **RIK answers 204 with no body** for a code on no company:
  `rik.get_json` returns `None` (counted `answered`) and the list is empty.
- **Reduced before the cache** (`ariregister/relations-v1/<country>/<code>`,
  a day): company name, code, status (`EE_STATUS_LABELS`), legal form only
  for the codes the `/company` answer confirmed (`LEGAL_FORMS`: 1 AS, 5 OÜ),
  per relation the role in the mapper's words (`role_label` →
  `ee_person_role_label`), dates and share. The company's e-mail, phone,
  web site and address history are dropped; a personal-code-shaped value in
  the reduced rows raises. A failure is raised (`RikUnavailable`) and never
  cached; the route words it as `status: unavailable` with the client's
  reason, never as an empty list.
- Counted as service `company_relations` in `/signalstats` →
  `ariregister_rik`.

### A person's other companies, on the register's person key (the person-index phase)

`companies_for_hash` in `sources/ariregister.py`, `_ee_person_appointments`
in `routers/person_check.py`, `opencheck_person_positions` in the MCP server,
`lib/estonianPerson.ts` + `components/cdd/EstonianPersonCompanies.tsx`.
Stephen's decisions (16 Oct 2026):

- **Keyed on `isikukood_hash` only — never a name search.** The route is
  `/person-appointments?scheme=EE-ARIREGISTER-HASH&id=<uuid>` (the Companies
  House `officer_id` path is unchanged); anything but a UUID is a 400, and a
  personal code's shape is refused by `parse_person_hash`. A hash on no list
  is an empty list; no index is `is_stub`.
- **The fields the register publishes**: company, form, status, which list,
  role (worded by `ee_person_role_label`, the mapper's own labels), since,
  share. No addresses (the index holds none). One row per company × list ×
  role; `PERSON_COMPANIES_LIMIT` (500) rows, `total_results` counts all.
- **Listed, never drawn.** `bods` is `[]`; the graph is unchanged. The
  control sits on a BackgroundCheck card (`person.identifiers`) and on an
  Estonian person statement in the Data drawer (`estonianPersonHashOf`),
  fetches on click, and is absent on a saved report.
- **Four partial indexes** (`*_person` on `isikukood_hash`) — no schema bump:
  an index built before them answers by scan until the daily rebuild.
- **Current rows only**: a deleted company and an ended role are not listed,
  and the caveat says so (the REST-API ticket can close that).
- **A Nasdaq CSD account prefix is never part of a name** (the account-prefix
  fix, 20 Oct 2026). Every path files some holders as "Omanikukonto: X" (owner
  account) or "Lihtkonto: X" (simple account) — the files, the page, REST and
  SOAP history. `map_ariregister` runs `_ee_strip_statement_name` on every
  statement it yields: the name loses the prefix and a `transformation`
  annotation (`/recordDetails/names` or `/recordDetails/name`) keeps the filed
  text. Annotation only, never in `details`, never a signal (Stephen). It
  runs after the ids are built, so ids and joins are unchanged; a new path
  needs nothing as long as its statements go through `map_ariregister`.
  `sweep_estonia.py check` fails on a prefixed name.
- **The page path merges by name, within one company.** The print page has
  no hash, so `_ee_merge_page_people` (page tier only) gives natural persons
  whose `ee_name_key` matches — case, accents, hyphens, spacing and a Nasdaq
  CSD "Omanikukonto:" / "Lihtkonto:" prefix set aside — one node, named with
  the registry card's spelling, and a `commenting` annotation on the person
  saying which lists were joined and why. Works on a copy; the bundle is
  untouched.

---

## New Zealand associations live on the BackgroundCheck card (19 Oct 2026)

`nz_associations.person_associations` + `GET /nz-associations/person`,
`lib/nzPerson.ts`, `components/cdd/NzPersonCompanies.tsx`. Until 19 Oct 2026
the Companies Entity Role Search enrichment was a company-wide panel on
QuickCheck's NZ source card (`NzAssociations.tsx`, deleted); it is now one
control per person on BackgroundCheck, the shape of the Estonian
"Companies on the register" control. Things that will be re-derived otherwise:

- **Name-keyed, so still graded.** Estonia keys a person on the register's
  person key; NZ's Role Search takes a name, so every row keeps its
  `MatchConfidenceChip`, the address-matched / name-only split and the
  alternative-address wording. Never present an NZ row as the same person.
- **The name must be a role holder of the company, as filed.** The filing's
  address grades every match, and the check keeps the endpoint from being a
  free name search; anything else is `available: false`. The card's anchor is
  `ConnectedPerson.nzRoleHolder` (`lib/backgroundCheck.ts`): the company's
  `NZ-COH`, else `NZ-NZBN`, and the name from the nz_companies person
  statement — not the merged display name, which may be another source's
  spelling.
- One Role Search call per person, cached on company + name; a cached
  company-wide result answers with no call. `GET /nz-associations` (whole
  company, up to 60 searches) stays in the API — the only place corporate
  shareholders' other companies are now reachable.
- The QuickCheck NZ card says where the list went (`NZ_PEOPLE_NOTE`), not on
  a saved report.

---

## BackgroundCheck merges people on identifiers first (20 Oct 2026)

`groupPersonRecords` in `frontend/src/lib/backgroundCheck.ts`, pinned by
`personIdentityMerge.test.ts`. Stephen's decision (20 Oct 2026, the
"person-source data quality" ticket, the precondition for Phase F): a shared
identifier merges; name + birth year merges only when both sides have a year;
a name alone merges only within one source; nothing merges across two values
of `ONE_PERSON_PER_VALUE_SCHEMES` (`ee-ariregister-hash`, `wikidata`), and
`clusterPeople.scorePair` never offers such a pair. Companies House officer
ids stay out of that set on purpose: one person can hold several. A new
person source that publishes a register-issued person key should add its
scheme there. `frontend/scripts/cluster-eval.mjs` runs the real modules
(`npx vite-node`) against captured bundles — use it to measure a change on
Unilever, HSBC and Tallink before shipping.

---

## The Estonia dataset is built from local data (sweep_estonia.py)

`backend/scripts/sweep_estonia.py` builds the `dataset-estonia-<cut>` release
from the two SQLite files production reads — the Golden Copy mirror and the
e-Business Register index — with no API calls (`--refresh-mirror` is the one
download: GLEIF's delta, applied by `mirror_refresh.apply_delta`). Things that
will be re-derived otherwise:

- **Statements come from the lookup's own code paths**:
  `GleifAdapter._snapshot_bundle` + `map_gleif`, and
  `AriregisterAdapter._index_bundle` + `map_ariregister`, each inside a
  provenance scope. Never hand-build a statement here.
- **A GLEIF edge is published once, from the child.** A lookup keys one
  relationship record `<child>:direct-parent:<parent>` from the child's bundle
  and `<parent>:direct-child:<child>` from the parent's — two ids — so the
  build drops every bundle's children. A foreign company consolidated by an
  Estonian one keeps only its edges to Estonian parents.
- **The register layer is the upward closure, uncapped**: every LEI holder's
  RA000181 code and every Estonian corporate shareholder above it, each mapped
  as its own subject without the chain walk or the SOAP/REST history. A
  company's own record outranks a shareholder row's thin statement under the
  same id (`assemble` ranks primaries first).
- **`register-missing.csv` cannot reach zero**: the open data carries no
  deleted company, and GLEIF keeps a deleted company's LEI active (19 Oct
  2026: 429, all deleted; 414 LAPSED). They keep their GLEIF statements.
- `check` must pass before a release: no dangling reference, no registry code
  under `EE-KMKR`, no valid personal code in a person's identifiers or
  annotations, no person's street address, no name starting with a Nasdaq CSD
  account prefix, and every `declarationSubject` follows the
  one-record-one-network rule. `--libcove` adds lib-cove-bods
  (~8 minutes on the full file).
- **`declarationSubject` (the bulk-script stamping ticket, 25 Oct 2026).**
  Each GLEIF and register bundle is stamped as its own network
  (`stamp_bundle`, the lookup's rule) and its subject's `recordId` written to
  `gleif-subjects.txt` / `register-subjects.txt` in the work directory.
  `assemble` then settles every party shared by several networks to one of
  them — `bods.declaration.settle_party`: a subject names itself, any other
  party the lowest `recordId` among the networks whose relationships
  reference it (Stephen: one record per party, so a person stays one node).
  Assemble and check read the subject files and **refuse a work directory
  without them**: the check must take the networks from the build, because
  the pre-phase shape (every party naming itself) satisfies any rule read
  back from the file. The laundromat build applies the same helpers to its
  raws (re-stamping old ones with `stamp_merged`) and counts breaches in its
  manifest instead of refusing. `docs/identifiers.md` says it for readers.
- The Neo4j zip is `bods-neo4j to-csv` + `backend/scripts/estonia_demo_queries.cypher`;
  the RDF is `export_rdf_bulk.py` with **no** `--fallback-license` (every
  statement names its source).

---

## Brreg annual accounts on the Norway card (the Brreg accounts ticket, 26 Oct 2026)

`sources/brreg_accounts.py`, read by `BrregAdapter.fetch` into the bundle's
`accounts`; `finding_brreg` in `findings.py`; `lib/brregAccounts.ts` +
`BrregAccountsFacts` in `SourceBucketCard.tsx`. Brreg opened the
Regnskapsregisteret API to everyone on 1 Oct 2026 (three filed years, company
and group accounts, no key). Stephen's decisions and the traps:

- **Facts about the latest period only, never a figure**: period, `journalnr`,
  group accounts filed, audit opt-out / unaudited, liquidation accounts,
  currency, accounting rules, small-company rules, parent company — and a link
  to the register's PDF copy (`/aarsregnskap/kopi/{orgnr}/{year}`, linked only
  when `/aar` lists the year; never fetched). `summarise` reads no amount and a
  test fails if one reaches the summary. **Nothing in BODS** — `map_brreg`
  ignores `accounts`; no signal, no verdict clause.
- **Four answers**: 200 `filed` (cached a day); 404 `none` — "no annual accounts
  in the last three filed years", never "overdue" (cached as an absence); a 500
  whose message names an unsupported `oppstillingsplan` — `BANK`, `LIV`,
  `SKADE` — is `unsupported`, an answer, cached, no degradation; anything else
  `unavailable`, a `source_read` degradation, never cached.
- **The API spells it `regnkapsprinsipper`** (sic); the reader takes either.
  Equinor's company accounts are `forenkletAnvendelseIFRS`, its group's IFRS.
- `RULES_WORDS` lives in both `brreg_accounts.py` and `lib/brregAccounts.ts`;
  `test_brreg_accounts.py` parses the TypeScript.

## OpenCorporates is name-gated (the AFPC wrong-company ticket, 17 Nov 2026)

GLEIF's LEI-to-OpenCorporates mapping (`ctx.ocid`) can name another company:
American Foreign Policy Council's `us_dc/L21249` is CONNIE-19 STREET LLC on
OpenCorporates (the collision `dlcp_dc` gates). `OpenCorporatesAdapter` is
`lookup_pass_legal_name`; `fetch(ocid, legal_name=)` refuses a record whose
current, previous and alternative names all disagree with GLEIF's
(`names_agree`; a CJK name on either side never refuses) and returns
`name_mismatch` + `registered_name`, which `_bh_opencorporates_mismatch`
turns into a note card with no identifier. Every re-fetch passes the name
(`_legal_name_kwargs`). The card's summary drops `· <status>` when
OpenCorporates sends `current_status: null`.

## Datafordeler CVR API (Denmark) — hard-won constraints

These are non-obvious and cost significant debugging time. Do not deviate from them.

- **Endpoint**: `https://graphql.datafordeler.dk/CVR/v2` — the `v` prefix is mandatory; `CVR/2` returns 404.
- **Auth**: `?apiKey=<raw_key>` query parameter only. No base64 encoding, no `service_user_id`, no `Authorization` header. The config field is `cvr_denmark_api_key`.
- **DAF-GQL-0008**: Aliases are forbidden. Every field must be queried by its canonical name.
- **DAF-GQL-0010**: Only one root field per GraphQL operation. A single query cannot fetch `CVR_Navn` and `CVR_Adressering` together — each must be a separate HTTP request.
- Consequence of DAF-GQL-0008/0010: the adapter issues **6 sequential/parallel HTTP requests** per lookup (one virksomhed lookup + 5 detail queries run via `asyncio.gather`).
- **sekvens field**: `sekvens=0` is the primary/current record for names and branches. Higher values (1, 2…) are secondary or historical. Always prefer `sekvens==0`.
- **Legal form text**: Use the API's own `vaerdiTekst` field first; fall back to the hardcoded `_LEGAL_FORM_MAP` only when `vaerdiTekst` is absent. The map's numeric codes do not match what the API returns for many entities.
- **Address preference**: The `AdresseringAnvendelse` field value for the primary business address is `"beliggenhedsadresse"` (lowercase). Use case-insensitive matching: `"beliggenhed" in (val or "").lower()`.
- **Timeout**: The Datafordeler API is slow. All CVR `client.post()` calls must use `timeout=45.0` explicitly, overriding the global 15 s read timeout in `http.py`.
- **GLEIF RA code for Denmark**: `RA000170` (Erhvervsstyrelsen/CVR).
- **Every query pages (Phase F, 21 Oct 2026).** Datafordeler answers **100
  rows a page** unless asked; the adapter never asked, so Willis Towers Watson
  Consultancy Services I/S's 132 partner rows were cut at 100. `_gql` sends
  `first`/`after` and follows `pageInfo` up to `MAX_PAGES`; reaching the limit
  raises (`CvrPageLimitError`), never reads as the whole list.
- **An `in` list holds at most 100 elements** (DAF-GQL-0016) — chunk it.
  Some tables refuse a scan outright (DAF-GQL-0009: filter on `CVREnhedsId`).
- **The one relation to people is `CVR_FuldtAnsvarligDeltagerRelation`**
  (fully liable partners of I/S, K/S, P/S). A participant's `CVR_CVREnhed`
  gives `enhedsType` (`CVRPerson`, `AndreDeltagerePerson` — a person CVR holds
  without a CPR number — or `Virksomhed`, whose `forretningsnoegle` is its CVR
  number) and `CVR_Navn` its name; no birth date, no CPR. The person key is
  the participant number (`DK-CVR-ENHEDSNUMMER`), which is in BackgroundCheck's
  `ONE_PERSON_PER_VALUE_SCHEMES`: Willis has two partners named Mikkel Martin
  Nielsen with different numbers. Directors, boards, legal and beneficial
  owners are only in Erhvervsstyrelsen's System-til-System distribution
  (separate access; beneficial owners restricted since 1 Sept 2025 and never
  republishable). A failed participant read is a `source_read` degradation
  and the bundle is not cached (key `cvr_denmark:v2:<cvr>`).

---

## KvK (Netherlands) — paced, not retried (the KvK request-pacing ticket, 27 Oct 2026)

- `opendata.kvk.nl` allows **one request per minute per IP** (plus 200 per five
  minutes across all callers) and answers a spent minute with a bare 429 — no
  `Retry-After`, no `RateLimit-*` headers.
- Pacing lives in `opencheck/host_throttle.py`, installed by `build_client()`
  inside the GLEIF wrapper, so no adapter opts in. A request that cannot get a
  slot within `OPENCHECK_KVK_THROTTLE_MAX_WAIT_S` (20 s; under the lookup's
  30 s source budget) raises `HostRateLimitedError` **without being sent**; a
  429 penalises the process one full window and is re-sent only if the
  caller's deadline allows. The sweep sets the wait to 130 s and the `kvk`
  probe's `timeout_s` to 150 s. `OPENCHECK_KVK_RATE_LIMIT_PER_MINUTE=0`
  disables it (conftest does).
- **The adapter has no retry loop** — a retry after a refusal cannot beat a
  one-a-minute quota, and the old 2 + 4 + 8 s loop only spent the window. It
  holds one lock per KvK number and re-reads the cache inside it, so a lookup
  and its `/deepen` send one request. A refusal is a `rate_limited`
  degradation ("not sent"), never cached, and the card says "Did not answer"
  with Try again (the degraded-empty-answer rule under Coverage).
- **KvK also refuses correctly paced requests** (27 Oct 2026: 429 · 200 · 200 ·
  429 at 61 s spacing from a fresh IP) — its shared 200-per-five-minutes cap.
  Stephen's decision: leave it, honestly worded, with the retry. The bulk
  file (`kvk.nl/download/kvk-open-dataset-basis-bedrijfsgegevens.zip`, 12.9 MB
  zip, 1.93M rows) carries **no KvK number and no name**, so it cannot be an
  index tier; KvK was asked (27 Oct 2026) whether a keyed bulk file exists.
- **KvK's reply (17 Nov 2026) settles both questions.** The 429s on paced
  requests are the shared pool, and KvK raises neither limit for anyone. The
  bulk file will not gain the KvK number: Wet hergebruik van
  overheidsinformatie art. 2(1)(h) keeps personal data in public registers out
  of re-use, so KvK keeps anything that could be personal out of the
  High-Value Dataset (BV/NV only, no names, no linkable bulk rows). The card
  names the limit that refused — this server's minute, or the shared pool
  (a KvK 429, or the throttle's penalty after one: `after_refusal` on
  `HostRateLimitedError`). `kvk` is in `knowability.RECORD_ONLY_SOURCES`; the
  reader's explanation is `docs/sources.md` § KvK. A rolling harvest of the
  111,717 in-scope LEIs (78+ days from one IP) is off the table; KvK is not a
  source a whole-LEI monthly series can read.
- **Answers live on the persistent disk for 30 days** (Stephen, 17 Nov
  2026): `OPENCHECK_KVK_CACHE_DIR=/var/data/kvk` in `render.yaml`,
  `kvk_cache_max_age_days` 30. Unset, the cache is the ephemeral data root
  and every deploy re-asked the shared pool for every Dutch card. A 404 is
  still `put_absent` (7 days). A status change can show up to 30 days late.
  The BODS series docs say KvK is left out (`docs/bods-series.md`).
- **No paid-API fallback** (Stephen, 27 Oct 2026): KvK's authenticated API
  needs a Dutch-registered subscriber and is not openly licensed.
- Another host with a per-IP quota joins with one entry in
  `host_throttle._LIMIT_READERS` and two settings. GLEIF keeps its own
  throttle.

---

## ISO 5009 role codes go on the interest, never the person (the ISO 5009 roles ticket, 13 Nov 2026)

`bods/oor.py`, `data/oor_codes.json` (GLEIF list 1.0.0, rebuilt by
`scripts/build_oor_codes.py`), `tests/test_oor_codes.py`. Things that will be
re-derived otherwise:

- **A code is a role in one legal form**, not in a country: "Director" is
  `UDU176` under ELF `H0PO` (UK Ltd), `VXSNEB` under `B6ES` (PLC). Coding a
  role needs the company's ELF, so each source maps the register's own type
  to ELF (`CH_TYPE_ELF`, `EE_FORM_ELF`, `NZ_TYPE_ELF`, …) rather than relying
  on GLEIF.
- **On the interest, as `officialOrganizationalRole`** (`scheme`, `code`,
  `name`, `legalForm`), registered in `data_dictionary.EXTENSIONS`. Never in
  a person's `identifiers` (Stephen): a shared code would merge every holder
  as one person, `make_person_statement` moves it to an annotation anyway,
  and one person holds different roles at different companies.
- **Only from a reviewed table** `{(ELF, register role): code}` beside the
  mapper (`CH_OOR`, `EE_OOR`, `NZ_OOR`, …); `role_object` raises on a code the
  list lacks or files under another ELF, and the test checks every entry's
  country. No match is no code, never a guess. A corporate PSC (a relevant
  legal entity) and an Estonian AS chair (the list does not say which board)
  are left uncoded on purpose.
- **Eight sources** (the second round, 14 Nov 2026): Companies House,
  Estonia, New Zealand, then Norway AS (`NO_OOR`), France SAS 5710 and SARL
  5499 (`FR_OOR`, read from the RNE's `formeJuridique`), Austria GmbH / KG /
  Privatstiftung (`AT_OOR` — the extract carries no legal form, so
  `at_company_elf` reads the name's form words, KG first), Canada's federal
  Acts (`CA_OOR`, keyed on the governing Act) and New York domestic business
  corporations' CEO (`NY_OOR`, the list's one subdivision-scoped table:
  `TABLES` carries the subdivision). Left uncoded on purpose: SASU and EURL
  (no ELF of their own), the French SA (ISO 5009 files its roles under QVPB,
  INSEE's SA categories have other ELFs), Austrian chairs and Prokuristen, a
  CAC suppléant, a brreg nestleder, a foreign NY corporation's CEO. The INPI
  BO skip is untouched — a code is only added to a row already output.
- Adding a source: a table, the ELF map, a `mark_role(interest, TABLE, elf,
  role)` where the interest is built, and a row in `TABLES` in the test. The
  survey with per-source match-rate estimates is on the Notion ticket.

## INPI (France) — legal publishing prohibition

**Security constraint — must never be relaxed.**

INPI entries where `beneficiaireEffectif == True` MUST be silently skipped and never included in any output, BODS statements, or API responses. This is required by French law (Loi Sapin II / décret 2017-1094), which prohibits republishing beneficial ownership data from the INPI register. Always check this flag before processing any INPI record.

### BO rows are stripped from the raw payload too (Phase 262)

`sources/inpi.py::strip_beneficial_owners` removes every list item with a
truthy `beneficiaireEffectif` (and any `beneficiairesEffectifs` block), walking
the **whole** payload — historical formalities included. It runs before the
payload is cached **and** in `_make_bundle`, so an entry cached before Phase 262
is still never served raw. Dropping the rows only in the mapper was not enough:
`/deepen` returns an INPI bundle's `raw` to the Data drawer (`republish_raw`
defaults to True). Never move the strip into the mapper, and never add a path
that returns the RNE payload without going through `_make_bundle`.

### A 404 is an answer; a SIREN can have spaces (Phase 205)

- **The RNE does not hold associations or foundations** without a commercial
  registration (Transparency International France, `969500AEH12X8M5XEO53`,
  an *association déclarée*). `/api/companies/{siren}` answers 404 for them.
  `fetch` returns `{"company": None, "is_stub": False, "not_found": True,
  "coverage_note": COVERAGE_404}` (not cached; every other status still raises).
  `_bh_inpi` turns it into a **note card**, the KvK pattern (Stephen, 11 Sept):
  row sentence `finding_inpi` ("No record in the Registre National des
  Entreprises, which does not cover associations or foundations without a
  business activity."), the fuller note in the drawer, **no `siren` identifier**
  (INPI published none; the reconciler would read it as corroboration), and the
  MCP `sources` row stays `found: false` with the note attached. The row
  sentence matters: the drawer is not opened for a card with no statements, so
  a coverage note alone — which is all KvK has — stays out of sight.
- **`normalise_siren` removes all whitespace** and raises `ValueError` on
  anything that is not then 1–9 ASCII digits. GLEIF writes `542 051 180` for
  some issuers; stripping only the ends sent `/companies/941%20395%20501`.
- **The health probe asserts `expect_fields=("company",)`.** Without it a 404
  on the probe SIREN — now a quiet miss — would go green.

---

## Estonian adapter (ariregister) — hard-won constraints

**SOAP/X-Road API at `ariregxmlv6.rik.ee` — read-only history queries are now ALLOWED (narrowed ban).** The original blanket ban was written for the Phase 37 *paid* contract, which authenticated (HTTP 200) but returned zero rows for every query (RIK confirmed that contract type didn't grant data access). That premise is now false: the **free open-data API contract** credentials obtained 2026-05-29 (`ARIREGISTER_USERNAME` / `ARIREGISTER_PASSWORD`) **do** return data. Confirmed live via `scripts/spike_ariregister_history.py` (Bolt returned 744 dated rows + a 50-entry registry-card log).

- **The live `/lookup` still uses the no-auth public scraper** in `fetch()` (see below) — do NOT route the lookup through SOAP.
- **The Time Machine (history only) uses SOAP**, read-only: `AriregisterAdapter.fetch_timeline_data()` calls `detailandmed_v2` (`ainult_kehtivad=0`, full registry-card history) + `tegelikudKasusaajad_v2` (beneficial-owner history), and `timeline/ariregister.py` maps the dated blocks into `ChangeEvent`s (NZ-emitter shape; `DateBasis.EFFECTIVE`/`HIGH`). Endpoint: `https://ariregxmlv6.rik.ee/`, producer namespace `http://arireg.x-road.eu/producer/`.
- **JSON dates are epoch-second floats and `{}` means "no end"** — the emitter requests XML (ISO dates, self-closing empties) for deterministic parsing; the epoch path is handled defensively in `_iso()`.
- **Shareholder history reaches back long before 1 Sept 2023.** That date is when the card's own `OSAN` role began; the off-card `O` list has carried dated rows far longer (Bolt Technology OÜ's ended holdings start in 2013, read 16 Oct 2026). Both come back from `detailandmed_v2`, and since the full-history phase the lookup draws the ended ones — see "Ended ownership from the register's history" below.
- **BO access restriction POSTPONED on its 2026-07-10 start date** (https://news.err.ee/1610074816/ — the Ministry of Finance is revising the draft regulation; current public access remains, no new date announced). BO events stay deliberately isolated in `_bo_events()` in `timeline/ariregister.py` so the whole branch can be dropped when the restriction eventually lands (issues #22/#28 track it; a first removal shipped in `77e7b65` and was reverted when the postponement was announced — the revert commit shows exactly what to re-apply).
- **Render**: the Time Machine Estonia branch only lights up when `ARIREGISTER_USERNAME` / `ARIREGISTER_PASSWORD` are set on Render (in addition to `.env` locally). Without them, `fetch_timeline_data()` returns `None` and the timeline silently omits Estonian events.

**Current lookup approach (Phase 330)**: an index of RIK's open-data files first, the public print page second — one source id, one mapper. The page details that still apply to the fallback:
- **Main endpoint**: `GET https://ariregister.rik.ee/eng/company/{reg_code}/company_print_json`
- **Search endpoint**: `GET https://ariregister.rik.ee/eng/api/autocomplete?q={query}` → JSON — used only when there is no index (the index answers name searches itself)
- **GLEIF RA code**: `RA000181` (NOT RA000198 — the table below has a typo, RA000181 is confirmed from live GLEIF data)
- **HTML structure**: Bootstrap label/value rows (`col-md-4 text-muted` / `col font-weight-bold`). Tables identified by header keywords.
- **Officer role mapping**: English labels → Estonian codes (e.g. "Management board member" → `JUHL`, "Procurist" → `PROK`, "Liquidator" → `LIKV`)
- **Person type detection**: 11-digit code starting with 1-6 = natural person (F); 8-digit = legal entity (J). **The personal code is then dropped** (Phase 330) — it never leaves the adapter.
- **BO control mapping**: "Indirect ownership" → `K`, "Direct ownership" → `O`, "Voting rights" → `H`
- **Not found detection**: If `str(r.url)` does not contain `/eng/company/`, the server redirected away (company not found)
- **The page rate-limits datacentre callers**: HTTP 429 with the 17-byte body `Error code: 1015` (Cloudflare), 2 of 4 requests from the cloud on 13 Oct 2026. The weekly sweep from GitHub Actions still reads it.
- `ARIREGISTER_USERNAME` / `ARIREGISTER_PASSWORD` are NOT used by the lookup, but ARE read by `fetch_timeline_data()` for the SOAP history path (see the narrowed-ban note above)

---

## EITI: three databases, three ID systems

Three EITI endpoints are live at once and the adapters split across them. Every
item here cost real debugging time.

| Endpoint | What it serves | Used by |
|---|---|---|
| `eiti.org/api/v2.0` | payments + the organisation index | `eiti` |
| `soe-database.eiti.org` | the old flat summary data — **still live** | `eiti_soe` |
| `eiti-database.eiti.org` | the new Datasette-backed global database | `eiti_assessment` |

### Datasette 1.0-alpha gotchas (the new database)

- **SQL lives at `/eiti_database/-/query.json?sql=`.** The legacy
  `/eiti_database.json?sql=` **302-redirects** there, so a client without
  `follow_redirects=True` silently gets nothing back — not an error, nothing.
- **`sql_time_limit_ms` times out even `select count(*)`** on the wide views:
  `view_companies`, `view_commodities`, `view_countries`,
  `view_country_commodity_pairs`. **Query the narrow tables, never the wide
  views.**
- **1,000-row page cap.** Follow the `next` token; do not trust `_size=max`.
  `build_eiti_assessment_index.py::_fetch_all` pages with LIMIT/OFFSET and then
  asserts the harvested row count against `count(*)`, so a changed cap can never
  silently truncate a harvest again — that failure cost an earlier SOE build
  5,156 of its 5,332 companies.

### Table naming is a four-layer pipeline

`raw_*` → `resolved_*` → `clean_*` → `metadata_*` → `view_*`

> **`raw_*` values are JSON-encoded, quotes included.** A LEI arrives as
> `"\"549300071188HIDJEB11\""` — `length()` is **22**, not 20. This is why a
> naive validity check reports zero valid LEIs when there are three. Strip it
> before comparing anything (`_unjson()` in the assessment builder).

Pick the table by what it actually carries, not by what it is named:
`raw_company_assessment_subsidiaries` has the implementing country and the
assessment year; `metadata_company_relationships` describes the same edges with
`country_of_operation_iso3` NULL and `assessment_year` 0.

### Two traps worth naming

- **On the old host the SOE view name cannot be percent-encoded.**
  `SOE%20List` returns **404**. Datasette's own encoding for the space is
  `~20`, which is what `build_eiti_soe_index.py`'s `SOE_LIST_URL` uses and which
  still returns 200 (re-verified 2026-09-04); `SOE+List` also works. **Do not
  "fix" the `~20` to `%20`.**
- **The company IDs were regenerated between the two databases and are not
  portable.** Old `eiti_id_company` is a **UUIDv4** (random, unprefixed); new is
  a **UUIDv5** (name-based SHA-1) prefixed `eiti_id_company:`, alongside a
  **UUIDv7** surrogate row key. The v5 is a *deduplication* key, not an identity
  assertion — 12,009 distinct normalised names collapse to 10,116 ids — which is
  why `eiti_assessment` asserts no identifier of any kind. Anything that stored
  an old v4 id cannot look it up in the new database.

### What EITI does and does not publish as an identifier

`legal_entity_id` is a real column in `metadata_companies`, populated for
**3 companies of 10,116**; the Company Assessment reference sheet has the column
on all 124 rows but 121 hold the literal string `"Not available"`. There is no
OpenCorporates id in the new database at all, and `metadata_company_id_references`
holds one row (GB / Companies House). So an EITI `identification` value being a
national registry number is an *assumption*, not something the data states.

### EITI International's Zambian identifications are TPINs (Phase 306)

GLEIF files a Zambian company's PACRA number; EITI files its ZRA TPIN, so
`registeredAs` never joins the ZM bucket. `_build_derived` reads `zm_tpin`
from the `eiti_zambia` portal index (`tpin_for_lei` — the Phase 298 name
match, read from that index rather than a second crosswalk so the two cannot
drift), the `us_ein` pattern. The hit asserts `zm_tpin`, the key the
`eiti_zambia` card asserts; the bundle's `matched_via` says which key joined.
**One number, several spellings:** EITI files `1,001,602,517` and
`1001602517` for Kansanshi, `01285743` and `1285743` for Equinor UK (212
numbers in 16 buckets). `_organisations()` reads every spelling's records —
grouped on digits for an all-digit number, on itself for a lettered one
(`SC123456` ≠ `00123456`) — and an exact spelling wins the match.

### One more, learned the hard way

EITI spells the same company differently in its own two sheets and the UUIDv5
dedup does not collapse the variants: `Anglo American`/`AngloAmerican`,
`ArcelorMittal`/`Arcelor Mittal`, `Barrick Gold`/`BARRICK`,
`Staatsolie`/`Staatsolie maatschappij Suriname N.V`. Canonicalise on a spaceless
key before joining EITI to EITI.

---

## A debarment says who, why and until when (the MTender Black List ticket, 13 Nov 2026)

`opencheck/debarment.py`. `DEBARMENT` / `RELATED_DEBARMENT` gain the ban's
terms from the `Sanction` entities nested in OpenSanctions' `/entities/{id}`
record: one sentence (authority, decision, period, reason quoted as filed) and
`evidence.debarment_terms`. Things that will be re-derived otherwise:

- **Moldova's ban list is read through OpenSanctions (`md_interdictie`), not
  by OpenCheck.** tender.gov.md refuses datacentre addresses and publishes no
  IDNO; mtender.gov.md's `api/banned-operators` is a 2021 copy whose every ban
  has ended. Do not build a reader of either without re-reading the ticket.
- **Describes, never decides**: no new code, no confidence change, no
  `SIGNAL_RULES` bump. An ended ban is worded as ended (`debarment_ended`).
- On a record also on a sanctions list, only `DEBARMENT_DATASETS` (the
  OpenSanctions debarment collection, 13 Nov 2026) count — refresh it from the
  catalogue when a new debarment dataset appears.
- Name-screen matches carry no nested sanctions: `describe_debarment_signals`
  reads each record once (cached `fetch`, max 25), after the PEP
  consolidation in all three pipelines. A failed read changes nothing.

## Frontend curated examples (HomePanels.tsx)

`EXAMPLE_LEIS` in `frontend/src/components/HomePanels.tsx` (moved out of `App.tsx` in Phase 168) contains pre-computed `signals` arrays shown on the picker cards before the user clicks. These must be kept in sync with what the risk engine actually produces for each entity. When the risk engine changes (new signals, retired signals, confidence changes), update `EXAMPLE_LEIS` to match.

Current signal inventory used in picker cards: `TRUST_OR_ARRANGEMENT`, `COMPLEX_OWNERSHIP_LAYERS`, `SANCTIONED`, `RELATED_SANCTIONED`, `NON_EU_JURISDICTION`. Since Phase 319 Rosneft's card also carries `EU_TAX_NON_COOPERATIVE` (medium). Confidence `"high"` renders as `●`, `"medium"` as `◐`.


## The homepage "New features" band (Phase 344)

`NewFeatures` in `HomePanels.tsx` replaced `BatchInvite` ("Screen a list";
batch screening keeps its section on /features). Content is
`frontend/src/lib/newFeatures.ts`, illustrations `frontend/public/new-features/*.svg`.
Swapping a feature = an entry there plus a 320×168 SVG; the component does not
change. Rules: it must stay visibly unlike the curated cards above it (an
illustrated panel in the feature's own token tier — `oo.risk` incl. the
`risk.tintBorder` added for it, `oo.graph.ownershipTint`, `oo.soft` — a
`shadow-oo-card` lift and a secondary-button link, never a `<button>`); the copy
and the pictures state no count and name no real company, so they cannot go
stale like the curated signals (`newFeatures.test.ts` pins both, plus that every
image exists and carries no script); CTAs are plain same-site hrefs (the
/features rule). Design options and the decision are on the Notion ticket
"Showcase new features on OpenCheck homepage".

`/features#…` anchors are scrolled to by the page itself once mounted
(`featureIdFromHash` in `lib/features.ts`, Phase 345): the browser's own
fragment scroll can run before React draws the sections, which left the
homepage's "How the watchlist works" link at the top of the page. Only a known
feature id is honoured. A new homepage card linking into /features needs no
extra wiring.
---

## Test suite

- Run `uv run pytest -q` from `backend/` (what CI runs, with `uv sync --extra ftm`
  first — without the extra ~20 icij/openaleph tests skip or fail). The current
  totals are the closing paragraph of `docs/status.md`; do not copy a count here.
- **The suite is offline by construction (Phase 266).** `conftest.py` sets
  `OPENCHECK_WARM_CACHES_ON_START=0`, so `with TestClient(app)` no longer runs
  the lifespan's boot downloads (GEM CSVs, the GLEIF GEM↔LEI mapping, the bulk
  indexes), and installs `tests/_network_guard.py`: any connection past
  loopback, or DNS for any name but localhost, raises `NetworkBlocked` (an
  `OSError`, so code takes its outage path) **and** fails the test during which
  it happened — the recorded attempt fails it, not the exception, which code
  under test is built to swallow. The guard also removes `HTTP(S)_PROXY` for
  the run, since a proxy on loopback would carry every request past it. Mock
  with respx / pytest-httpx; a test that must reach the network is
  `@pytest.mark.live`. `--run-live` leaves the network alone. A test that is
  *about* the warm-up turns it back on and stubs every step
  (`tests/test_offline_suite.py::stub_every_warm_up`, which fails if the
  warm-up grows a step it does not name). Verified with the network namespace
  removed (`unshare -rn`), not only by the guard.
- **The suite is dataless by construction too** (the "test suite reads whatever
  release assets a developer has on disk" ticket, 28 Oct 2026). A local asset
  must never change a verdict: one commit gave 40, 31 and 25 failures on one
  machine depending on what sat in `data/`. `tests/_data_root.py`, installed
  at conftest import, points `OPENCHECK_DATA_ROOT` at a per-session temp tree
  **seeded from the tracked `data/` files** (real directories, one symlink per
  file — `git ls-files`, else `TRACKED_FALLBACK`), so the curated bundles
  resolve and every write lands in the temp tree; and it removes asset paths
  exported in the shell (every `Settings` alias ending `_FILE` / `_DB` /
  `_DIR`, plus `DIRECT_ENV_ASSET_PATHS`). A developer's own
  `OPENCHECK_DATA_ROOT` is overridden. A test that reads a real asset takes
  `@pytest.mark.local_data("meip.sqlite", …)` (paths relative to the data
  root): it runs against the developer's real root when every named asset is
  there and skips otherwise, so it skips in CI. Read assets through
  `data_root()` / the module's `db_path()`, never `Path(__file__)…/"data"`,
  or no test can isolate it. A new `os.environ.get("X_PATH")` in the package
  fails `test_dataless_suite.py` until it is named in
  `DIRECT_ENV_ASSET_PATHS`; a new process-wide store on a data-root file
  joins `_STORE_RESETS`.
- Async adapter tests use `pytest-asyncio` with `asyncio_mode = "auto"` (set in `pyproject.toml`).
- HTTP mocking: use `respx` for httpx-based adapters; use `unittest.mock.AsyncMock` with `patch("...build_client", ...)` for adapters that call `build_client()` directly.
- GraphQL adapters (CVR): mock by inspecting the request body (`request.content`) to route different query strings to different fixture responses.
- `tests/test_sources.py` discovers adapter modules from the filesystem and `tests/test_app.py` compares `/sources` with `REGISTRY` — neither needs an entry for a new adapter; a deliberately unregistered one goes in `_DELIBERATELY_UNREGISTERED`.
- **mypy is a ratchet (Phase 266).** `[tool.mypy]` is non-strict; `scripts/mypy_ratchet.py` (a CI step in the backend job) fails a module carrying more errors than `mypy-baseline.json` records, a new module carrying any, and a module carrying **fewer** until `uv run python scripts/mypy_ratchet.py --update` locks the gain in — the design-lint pattern. `--update` refuses to raise a count without `--allow-increase`.
- **Three frontend copies are pinned by parsing the TypeScript** (`tests/test_frontend_parity.py`, Phase 266, the `test_ra_codes.py` pattern): `historyMode.ts` `HISTORY_SOURCES` / labels / `recordUrl` cases ↔ the emitter modules in `opencheck/timeline/`; `relationshipStatus.ts` ↔ `bods/lifecycle.py`; `bodsRefs.ts` ↔ `bods/refs.py`. A new timeline emitter must be named after its module and appear in all three frontend tables.
- **Live smoke tier (`tests/test_live_smoke.py`, `@pytest.mark.live`):** opt-in tests that hit the *real* GLEIF + Wikidata APIs to catch API-shape drift without recording payloads (the deliberate alternative to vcrpy/cassettes — no PII, secrets or licence-restricted data committed). **Skipped by default**; run with `pytest --run-live -m live` (or `OPENCHECK_RUN_LIVE=1`). The skip wiring is in `conftest.py` (`pytest_addoption` + `pytest_collection_modifyitems`); the `live` marker is registered in `pyproject.toml`. Only open, key-free sources belong here — never OpenSanctions (CC-BY-NC), OpenCorporates, or key-gated/PII-heavy sources.

---

## Spikes → production: test before you merge (hard-won, recorded 2026-06-26)

A **spike** is exploratory, throwaway-quality code to validate an idea fast (e.g.
the progressive-discovery / "Add next layer" graph expansion — destined for
**FullCheck** mode; see the QuickCheck/FullCheck Notion ticket). Spikes are
useful, but **merging a spike to `main` is moving it into production**, and that
has repeatedly outrun its test coverage here. Be conservative and surface the
gaps before promoting one.

- **Test every layer that changed, and make sure CI runs those tests.** Backend
  changes need pytest; frontend changes need `tsc` + the vitest suite. CI gates
  push/PR via `.github/workflows/tests.yml` (backend `pytest`, frontend
  `npm run build` + `npm test` + `npm run lint:design`, and the e2e smoke) — a
  change that touches React/TS but only has backend tests is **not**
  production-ready. The sandbox can't always run vitest
  (platform-mismatched `node_modules`); that is **not** the same as CI running
  it, so don't treat "tsc clean locally" as sufficient — confirm CI is green.
- **Three frontend tiers, and they answer different questions (Phase 168).**
  `src/lib/*.test.ts` runs in `node` and pins *what the app says* — a sentence,
  a tone, a count. `src/**/*.test.tsx` runs in `jsdom` with testing-library and
  pins *what the markup is* — how many of a thing there are, an element's
  accessible name, what a control does when pressed. `frontend/e2e/*.spec.ts`
  is Playwright over a real backend and a production build (`npm run test:e2e`)
  and pins *what a whole page is* — one `<h1>`, nothing overflowing sideways,
  no console errors. The suite was tier one alone for 163 phases, and the three
  regressions that cost the most (the v1/v2 component mix, the verdict rendered
  twice, the mode tabs overflowing at 390px) were all invisible to it, because
  none of them was a wrong value. Pick the cheapest tier that can see the claim
  you are making: a `.test.tsx` that only checks a string belongs in `lib/`.
- **Unit fixtures are not enough — exercise it against real data before declaring
  it done.** The progressive-discovery spike passed every test yet was wrong on
  live Shell data three times (expansion direction; cross-source duplicate
  subjects; an empty frontier) because those were data-shape failures fixtures
  didn't capture.
- **Don't let `SPIKE` / `TODO` shortcuts cross into `main` unguarded.** If they
  must, open a tracked "de-spike" ticket *before* merging and link it in the
  merge commit.
- **Prefer a `--no-ff` merge that names the spike** so the debt is visible in
  history, and keep general fixes that rode along (e.g. dev-proxy additions, the
  StrictMode hit dedup) as their own commits so they're easy to find and port.
- **If asked to merge a spike to `main`, say what testing is still missing first**
  rather than merging silently.

---

## GLEIF reverse-lookup: local ID → LEI

GLEIF supports querying by local identifier, which is the **inverse** of OpenCheck's normal
flow (LEI → `registeredAs` → national adapter). This isn't needed for the core lookup path,
but would enable a future "company number first" entry point where a user supplies a local
registry number instead of a LEI.

A local ID may appear in **three** different fields on the LEI record:

| GLEIF field path | Filter parameter |
|---|---|
| `entity.registeredAs` | `filter[entity.registeredAs]=<id>` |
| `registration.validatedAs` | `filter[registration.validatedAs]=<id>` |
| `registration.otherValidationAuthorities.validatedAs` | `filter[registration.otherValidationAuthorities.validatedAs]=<id>` |

The same entity can hold different local IDs across those fields (e.g. a national registry
code vs. a tax authority code). To avoid false matches from coincidental ID collisions across
registries, always add the RA code as a second filter:

```
https://api.gleif.org/api/v1/lei-records?filter[entity.registeredAs]=00102498&filter[entity.registeredAt]=RA000585
```

Each adapter in the RA table below has the correct RA code for this second filter.

**Future use**: a "find by company number" entry flow would query all three filter endpoints
(parallel requests, deduplicate by LEI), then hand the resolved LEI to the standard
`/lookup-stream` flow. The RA codes table already has everything needed.

**Autocompletions endpoint**: `https://api.gleif.org/api/v1/autocompletions?field=fulltext&q=<name>`
searches across the entire LEI record (not just legalName). Likely a superset of the existing
`filter[fulltext]` search used in `gleif.py`; worth evaluating if name search miss-rate is a problem.

Reference: https://documenter.getpostman.com/view/7679680/SVYrrxuU?version=latest

---

## GLEIF RA codes for active adapters

> **Every row below was re-verified live against the GLEIF Registration Authority
> API on 2026-08-28.** The previous version of this table was wrong in **nine**
> of eighteen rows (IE, LV, LT, FR, BE, AT, PL, SK, SG) — in every case the
> adapter source was right and the table was wrong, so the table has been
> corrected to match the adapters. **Trust the adapter constant, not this
> table**, and re-verify against GLEIF before relying on any code here.

| Country | Adapter | RA code | Verified |
|---|---|---|---|
| UK | companies_house / gleif | `RA000585` England & Wales · `RA000586` Northern Ireland · `RA000587` Scotland | 2026-08-28 — ⚠️ see the `gleif.py` bug note below |
| Netherlands | kvk | `RA000463` — Business Register (KvK) | 2026-08-28 |
| Norway | brreg | `RA000472` — Register of Business Enterprises (Foretaksregisteret) | 2026-08-28 — ⚠️ ambiguous; the adapter describes *Enhetsregisteret*, which is `RA000473`. `RA000270`, also named in `brreg.py`, **does not exist** in the GLEIF RA list |
| Ireland | cro | `RA000402` — Companies Register (CRO) | 2026-08-28 — table previously said RA000215 (wrong) |
| Latvia | ur_latvia | `RA000423` — Commerce Register (Uzņēmumu Reģistrs) | 2026-08-28 — table previously said RA000327 (wrong) |
| Lithuania | jar_lithuania | `RA000430` — Register of Legal Entities (Registrų centras) | 2026-08-28 — table previously said RA000330 (wrong). 2026-10-12: all 5,083 GLEIF records under it file a bare nine-digit code; 5,082 resolve against the Phase 325 index (3,422 of 3,423 ISSUED) |
| France | inpi | `RA000189` — Register of Companies (Sirene, INSEE) · `RA000192` — Registre du Commerce et des Sociétés (Infogreffe) · `RA001129` — Registre national des entreprises (INPI) | 2026-09-11 — 149,237 active FR LEIs under RA000189, 8,145 under RA000192, **both carry the SIREN in `registeredAs`**, plain (`552032534`) or grouped in threes (`542 051 180`) depending on the LEI issuer — 391 sampled, no other shape. Both dispatch INPI and both map to `FR-INSEE` since Phase 205 (only RA000189 did before). `RA_BY_COUNTRY["FR"]` stays RA000189; `search_by_local_id` widens a French scope to every French code and both spellings. `RA000190` = AMF fund codes, not a company register. **RA001129 was added in GLEIF RA list v1.9 (30 Sept 2026, Phase 265)** with no LEI filed under it; it dispatches INPI, maps to `FR-INSEE`, and is searched with the other two — by the backend resolver and, since Phase 265, by the frontend picker (`sameNumberAuthorities` on the FR entry of `raCodes.ts`, parsed by `test_ra_codes.py`). Check the first records it carries are SIRENs |
| Sweden | bolagsverket | `RA000544` — Companies Register (Bolagsverket) | 2026-08-28 (also verified 2026-06-12; RA000523 in earlier notes was wrong) |
| Estonia | ariregister | `RA000181` — Commercial Register | 2026-08-28 (ignore any reference to RA000198) |
| Belgium | bce_belgium | `RA000025` — Crossroad Bank of Enterprises | 2026-08-28 — table previously said RA000143 (wrong) |
| Austria | firmenbuch | `RA000017` — Commercial Register (BM für Justiz) | 2026-08-28 — table previously said RA000128 (wrong) |
| Poland | krs_poland | `RA000484` — National Court Register (KRS) | 2026-08-28 — table previously said RA000439 (wrong) |
| Slovakia | rpo_slovakia / rpvs_slovakia | `RA000526` — Business Register (Ministerstvo spravodlivosti) | 2026-08-28 — table previously said RA000476 (wrong). `registeredAs` is the bare eight-digit IČO (re-checked 2026-09-28); scheme `SK-ICO` since Phase 257 |
| Singapore | acra_singapore | `RA000523` — Business Registry (ACRA) | 2026-09-10 — 12,292 of 13,326 active SG LEIs register under it, **all with the UEN in `registeredAs`** (table previously said RA000509, wrong). VCC sub-funds (`T21VC0144D-SF001`) are filed here too but ACRA publishes no sub-fund rows, so `normalise_uen` rejects them. Other SG authorities: `RA000524` MAS, `RA000669` Registry of Societies, `RA000781` Charity Portal, `RA000996` OPERA |
| Canada | corporations_canada | `RA000072` — Corporate Registry (federal; provinces are RA000073–RA000085) | 2026-08-28. `registeredAs` carries the check digit after a hyphen (`1709920-7`; re-checked 2026-09-28), which `normalise_corp_id` folds to `17099207`; scheme `CA-CC` since Phase 257 |
| Denmark | cvr_denmark | `RA000170` — Central Business Register (Erhvervsstyrelsen) | 2026-08-28 |
| Croatia | sudreg_croatia | `RA000156` — Croatian Court Registry (Sudski registar) | 2026-08-28 |
| Czechia | ares | `RA000163` — Commercial Register (Ministerstvo spravedlnosti) | 2026-08-28 — ⚠️ ambiguous; the adapter is named for **ARES**, which is `RA000168` (Register of Economic Entities, Ministerstvo financí) |
| Cyprus | cyprus_drcor | `RA000161` — Companies Section (DRCOR) | 2026-08-28 |
| Finland | prh | `RA000188` — Business Information System (PRH) | 2026-08-28 |
| Malta | malta_mbr | `RA000443` — Registry of Companies (MBR) | 2026-08-28 |
| Switzerland | zefix | `RA000548` in the adapter | 2026-08-28 — ⚠️ **mismatch**: `RA000548` is the *UID-Register* (Bundesamt für Statistik, covers CH **and** LI). Zefix, the commercial register, is `RA000549` |
| Australia | abr_australia | `RA000014` — Register of Companies (ASIC) · `RA000013` — Australian Business Register (ATO) | 2026-08-28 |
| New Zealand | nz_companies | `RA000466` — Companies Register (Companies Office) | 2026-08-28 (near-miss neighbour: `RA000749` NZ Business Number Register) |
| Brazil | cnpj_brazil | `RA000681` — National Registry for Legal Entity (Receita Federal / CNPJ) | 2026-08-28 (state Juntas Comerciais are RA000036–RA000062). `registeredAs` is punctuated (`33.856.394/0001-33`; re-checked 2026-09-28); scheme `BR-CNPJ` since Phase 257 |
| India | mca_india | `RA000394` — Companies Register (MCA21) | 2026-08-28 |
| Nigeria | cac_nigeria | `RA000469` — Company Registry (Corporate Affairs Commission) | 2026-09-16 — all 30 set LEIs re-checked, `registeredAs` = RC (also verified 2026-08-12, 2026-08-28; Africa's first public BO register). Offline curated example set of 30 LEI-anchored companies (`data/cac_nigeria_psc.json`, Phase 213); a live adapter is deferred pending CAC / Oasis Management engagement. LEI-keyed dispatch (not an RA deriver); asserts only the CAC-published RC number (`ng_cac_rc`), not the derived LEI. |
| Greece | gemi_greece | `RA000685` — General Commercial Registry (G.E.MI.), businessregistry.gr | 2026-08-28 — 20 of 25 sampled Greek LEI records use it |
| Hong Kong | cr_hongkong | `RA000388` — Companies Registry · `RA000389` — Business Registration Office (Inland Revenue Department) | 2026-09-10 — 600 active HK records sampled: 63% RA000388, 20% RA000389, **both carry the 8-digit BRN in `registeredAs`** (a few RA000389 records hold the 16-digit BR certificate number or a hyphenated form; the BRN is the first eight digits). `RA000390` = SFC fund codes, not a company register. Scheme `HK-BRN`, not org-id's `HK-CR` (the old CR No.). **Not in `RA_BY_COUNTRY`**: one country code would have to pick one of the two authorities and `/resolve-national-id` would then miss the other's companies — the Phase 140 failure shape |
| Moldova | asp_moldova | `RA000451` — State Register of Legal Entities (ASP) · `RA000950` — National Commission for Financial Markets · `RA000951` — National Bank of Moldova | 2026-09-15 — all 55 legal-address MD records: 50 RA000451, 2 each RA000950/RA000951, 1 RA999999 (the National Bank, no number); **all three real codes carry the 13-digit IDNO** in `registeredAs`, check digit weights 7-3-1. One record (`16479`, Mogo Loans SRL) is not an IDNO. `filter[entity.jurisdiction]=MD` also matches `US-MD` (Maryland) — filter on `entity.legalAddress.country`. Scheme `MD-IDNO`. **Not in `RA_BY_COUNTRY`**, for the same reason as Hong Kong |
| Serbia | apr_serbia | `RA000517` — Business Registers Agency (APR) | 2026-09-17 — all 304 GLEIF records with jurisdiction RS: 295 RA000517, 6 RA999999, 2 RA000684 (Securities Commission fund numbers), 1 RA000518 (APR's entrepreneurs register); **every RA000517 record files the 8-digit matični broj**, no zero-padding needed. 141 of 146 ISSUED records resolve against the 31 Aug 2026 cut (misses: 2 sole traders, the Chamber of Commerce, 2 RA999999 state bodies). Scheme `RS-APR` (org-id.guide). In `RA_BY_COUNTRY` — one authority |
| United States — District of Columbia | dlcp_dc | `RA000601` — DC Corporations Division (DLCP) | 2026-09-18 — 502 of the 726 GLEIF records with jurisdiction `US-DC` use it (the rest: RA999999 ×209, RA888888 ×4, RA000602 ×4, others ×7), **every one with the Corporations Division file number in `registeredAs`**. The file number is an opaque string in at least six live shapes (`000347`, `L00005029230`, `L21249`, `N00008414776`, `P00454`, `US-DC-LL012601299`) — never normalise it. 487 of 500 resolve against the register; by LEI status `ISSUED` 144/145, `LAPSED` 322/333, `RETIRED` 22/23, the misses being lapsed LEIs on legacy identifiers. **A name check is mandatory**: GLEIF files `L21249` for American Foreign Policy Council and DLCP's `L21249` is CONNIE-19 STREET LLC. Scheme `US-DC` — the ISO 3166-2 subdivision code the BODS mapper already stamps on a DC entity reached through GLEIF, so the two corroborate rather than each asserting an identifier the other lacks. **Not in `RA_BY_COUNTRY`**: the US has fifty-odd company registers and `US` cannot mean DC's; for the same reason `US-DC` is in `register_hops._NO_COUNTRY_ALIAS`, so no `REG-US` alias is built from it |
| United States — New York | ny_dos | `RA000628` — Corporation and Business Entity Database (Department of State, Division of Corporations) · `RA000747` — Registry of insurance companies (Department of Financial Services) | 2026-09-29 — all 16,819 GLEIF records with jurisdiction `US-NY`: 13,442 RA000628, 3,050 RA999999, 55 RA000747, 33 RA888888; ISSUED 3,921 of 4,848 under RA000628. **RA000628 also appears on 53 records in other jurisdictions** — foreign companies authorised in New York (Quantexa Inc, `US-DE`, `5215193`) — so the deriver keys on the RA code, never the jurisdiction. `registeredAs` is the bare DOS ID, 1–9 digits, unpadded on both sides. Resolution over the ISSUED records: 3,878 agree on the current name, 8 more only on a former name, 23 resolve only in the All Filings family (dissolved, or newer than the snapshot), **8 are wrong numbers** (Salt City FCU files `8512`, THE MUNICIPAL WASTE PAPER RECEPTACLE COMPANY) → note card, 4 are in no DOS dataset. RA000747 files an **NAIC code**, not a DOS ID: it maps to its own RA code in `_GLEIF_RA_TO_ORG_ID` so the US-state jurisdiction fallback cannot label it `US-NY` and hop it to DOS. Scheme `US-NY` (the DC rule); in `register_hops._NO_COUNTRY_ALIAS`; **not in `RA_BY_COUNTRY`** |
| United States — Florida | sunbiz_florida | `RA000603` — Florida Department of State, Division of Corporations | 2026-10-29 — 12,885 GLEIF records file under it (3,079 ISSUED); `registeredAs` is the 6- or 12-character document number, except five ISSUED records that filed the company's EIN (`59-1234567`), matched on the FEI. 3,054 ISSUED agree on the current name, 25 more on an event-recorded name; the 15 ISSUED general-partnership / LLP numbers are in files OpenCheck does not read. Scheme `US-FL`; in `register_hops._NO_COUNTRY_ALIAS`; **not in `RA_BY_COUNTRY`** |
| United States — Connecticut | ct_sots | `RA000600` — Connecticut Secretary of the State | 2026-11-12 — 2,585 GLEIF records (684 ISSUED, 1,619 LAPSED, 276 RETIRED, 6 DUPLICATE), every one a seven-digit zero-padded business ID; 2,572 US-CT and 13 foreign businesses registered in Connecticut (UBS AG, CH). All 684 ISSUED resolve: 682 on the current name, 1 on a recorded former name, 1 a wrong number (note card). Scheme `US-CT`; in `register_hops._NO_COUNTRY_ALIAS`; **not in `RA_BY_COUNTRY`** |
| United States — Pennsylvania | pa_dos | `RA000632` — Department of State, Bureau of Corporations and Charitable Organizations | 2026-11-12 — 2,153 ISSUED records; `registeredAs` is the bare filing number (the dataset pads to ten digits). 1,836 resolve, 1,832 agree on the name. Scheme `US-PA`; in `register_hops._NO_COUNTRY_ALIAS`; **not in `RA_BY_COUNTRY`** |
| Taiwan | gcis_taiwan | `RA000551` — Ministry of Economic Affairs (經濟部) · `RA001009` — Financial Supervisory Commission | 2026-10-29 — all 1,784 GLEIF records with legal address TW: RA000551 504 ISSUED (492 GENERAL, 12 BRANCH), RA001009 ~240 ISSUED, almost all FUND, RA999999 ~670. **RA000551 files the bare 8-digit Unified Business Number** on every record but three (2 ANNULLED 9-digit, 1 failing the check digit); 500 of 504 ISSUED resolve to a company record (a branch, two limited partnerships and one with no director rows do not). **RA001009 files funds' tax numbers — not in the company register (25 of 25), not dispatched.** RA000551 also sits on HK/SG/CH/GB/US-DE-jurisdiction records (foreign companies' Taiwan branches), so the deriver keys on the RA code. Scheme `TW-CR` (org-id); in `RA_BY_COUNTRY` — one authority |
| Japan | nta_japan | `RA000412` — Commercial and corporate registration (Ministry of Justice) · `RA001075` — Corporate Number (National Tax Agency) | 2026-11-16 — **RA000412 files the 12-digit 会社法人等番号** (written bare or `0210-01-021865`), which the corporate number is with its check digit prefixed (`japanese_corporate_number`); RA001075 files the 13-digit corporate number itself. Both map to `JP-JCN` by value (`_GLEIF_VALUE_SCHEMED_RA`), with a `transformation` note when the 12 digits were converted. `RA000413` (FSA fund codes) is not a company register and is never dispatched. In `RA_BY_COUNTRY` as RA000412, RA001075 a `sameNumberAuthorities` entry on the picker |

### ✅ FIXED 2026-08-28: Scotland/Northern Ireland, and two more RA maps

GLEIF's Companies House codes are `RA000585` England & Wales, **`RA000586`
Northern Ireland**, **`RA000587` Scotland** — confirmed against real records
(THON MARITIME LTD, `registeredAs "SC651281"`, sits under `RA000587`).
`RA000591` is **The Pensions Regulator**, not a company registry.

Fixed, with `backend/tests/test_ra_codes.py` and two canaries in
`test_gleif_bridge.py` pinning it:

1. **`routers/search.py::_ch_ra_code`** now returns `RA000587` for `SC`/`SO`/`SF`
   and `RA000586` for `NI`/`NC`/`R0`. It previously mapped SC to Northern
   Ireland's code and NI to the Pensions Regulator's, so the Companies House →
   LEI bridge silently found no LEI for either nation.
2. **`sources/gleif.py::_CH_RA_CODES`** — deleted. It carried the same wrong
   mapping as dead code, referenced nowhere. A second copy is how the first
   survived.
3. **`bods/mapper.py`** — `RA000587` added to the RA → org-id scheme map, which
   had 585 and 586 but not 587, so Scottish entities carried no `GB-COH`
   scheme.
4. **`routers/lookup.py::_RA_BY_COUNTRY`** — nine wrong codes (IE, LV, LT, FR,
   BE, AT, PL, SK, SG), the same nine this table had. NZ and GR added.
5. **`frontend/src/lib/raCodes.ts`** — **eleven of twenty wrong**, including
   Norway pointing at India's MCA (`RA000394`) and Sweden at Singapore's ACRA
   (`RA000523`). Both had already been corrected here and in the backend
   months earlier without this file being touched.

**Why it survived:** every wrong value was a real RA code belonging to a
different authority, so the reverse lookup filtered on a registry the company
was not registered at and returned nothing. It failed **closed** — a missed
match looks like an absent company, not like a bug.

### ⚠️ Phase 141: never read a country map directly — call `ra_code_for()`

Phase 140 fixed the *values* in all four copies and left the *shape*, and the
shape was the rest of the bug. The Companies House prefix rule lived in
`routers/search.py` and the country map in `routers/lookup.py`, so only the
`/search` bridge consulted both. `/resolve-national-id` — the endpoint behind
the MCP tool **and** the frontend country picker — read the flat map, so
`country="GB"` scoped a Scottish or Northern Irish number to England & Wales
and returned nothing. Found by live production testing after #177 merged, not
by the code review that produced #177.

**`backend/opencheck/ra_codes.py` is now the single source.** It holds
`RA_BY_COUNTRY`, the `SUB_REGISTRIES` prefix table, and `ra_code_for(country,
number)`. `routers/lookup.py` and `routers/search.py` re-export their old names
for compatibility but neither owns the data any more.

- **Always pass the number**, not just the country. `RA_BY_COUNTRY["GB"]`
  answers "which registry is this country's", which is a different question
  from "which registry is this company in", and for GB the two differ for every
  Scottish and Northern Irish company.
- **`frontend/src/lib/raCodes.ts` mirrors it** — `raCodeFor()` plus a
  `subRegistries` declaration per entry. `backend/tests/test_ra_codes.py`
  parses that file and fails if the codes or the prefix rules diverge, and
  pins that `components/SearchPanel.tsx` (App.tsx until Phase 246) calls
  `raCodeFor()` rather than reading `entry.raCode`.
- **`COUNTRY_OPTIONS` is derived from `RA_CODES`**, not hand-listed. The
  hand-listed version had silently dropped New Zealand, and Greece was never
  added to the frontend at all when the ΓΕΜΗ adapter shipped — so two working
  backend mappings could not be selected. An absent option raises nothing.
- Adding a country: add it to `RA_BY_COUNTRY` and to `RA_CODES`, and add it to
  `VERIFIED` in `test_ra_codes.py` with a live-GLEIF check. A country whose
  companies split across authorities also needs a `SUB_REGISTRIES` entry, its
  frontend mirror, and prefix cases in the test — `test_only_gb_declares_sub_registries`
  fails until the test file acknowledges the new one.

### Flags that did NOT survive verification

Recorded so they are not "re-found" later:

* **`zefix.py` is correct.** `CH_RA_CODES` is a frozenset containing **both**
  `RA000548` and `RA000549`, and `gleif.py` imports it. Live GLEIF splits Swiss
  entities across both (RA000549 ≈ 29/50, RA000548 ≈ 13/50) with different
  `registeredAs` formats (`CHE-482.520.153` vs `CHE157821489`); `normalise_uid`
  handles both. An earlier flag here came from a grep that returned only the
  first match in the file.
* **`brreg.py` is correct.** `RA000270` appears only inside a comment saying it
  is *not* used for Norwegian entities. Live GLEIF: `RA000472` ≈ 48/50,
  `RA000473` ≈ 2/50.
* **Czechia is correct.** `ares.py` dispatches on `RA000163` (Commercial
  Register, Ministry of Justice), which live GLEIF confirms as dominant
  (45/50). `RA000168` — literally named "ARES" — appeared once, on a
  municipality. The adapter is named after the *API it queries*, not the
  register it dispatches on.

Re-verify with the GLEIF RA endpoint before changing any of them:
`https://api.gleif.org/api/v1/registration-authorities` — but note the raw
`filter[country]` query parameter is **silently ignored** and returns the
unfiltered global list, which is how the wrong codes got in here. Use the GLEIF
MCP tool's `country=` argument, or read `registeredAt.id` off real `lei-records`
filtered by `entity.legalAddress.country`.

---

## BODS mapper key conventions

- `_stable_id(*parts)` — deterministic SHA-256-based ID; format `"opencheck-" + 24 hex chars`. Used as both `statementId` and `recordId` for entity/person statements.
- `make_entity_statement()`, `make_person_statement()`, `make_relationship_statement()` — factory functions in `mapper.py`. Always use these; never hand-build BODS statements.
- `_source_block(source_id, url)` — builds the `source` field (`bods/statements.py`). Every source_id must be in `SOURCE_NAMES` (6 were missing, fixed in Phase 43). Since Phase 267 it also writes `opencheckSourceId` — see "A statement names its source by id" below.
- `OFFICIAL_REGISTER_SOURCES` in `bods/statements.py` — source IDs that get `"type": ["officialRegister"]` instead of `["thirdParty"]`. Since Phase 313 `gleif` is in it (the official register of LEIs, matching `bods_gleif`) and `opencorporates` is not (an aggregator). `narrative/packet.py` rates an `officialRegister` claim `high`, so moving a source changes the AI narrative's evidence confidence — run the curated-narrative regen after.
- Relationship statements: `statementId != recordId` (unlike entity/person where they're equal).
- Risk signal `statement_id` in evidence: `_bods_stable_id(source_id, hit_id)` — added to SANCTIONED/PEP evidence in `risk.py` in Phase 45 so frontend can look up which node to overlay.

---

## Key files quick reference

| File | Purpose |
|---|---|
| `backend/opencheck/routers/lookup.py` | Main lookup endpoint + SSE stream, one pipeline for both; the replay cache, gate and fold are in `lookup_replay.py`, the FullCheck expansion in `routers/expand.py` |
| `backend/opencheck/bods/mapper.py` | GLEIF mapper + passthroughs, and the address every per-source mapper in `bods/mappers/` is re-exported from |
| `backend/opencheck/risk.py` | Risk signal rules (PEP, SANCTIONED, structural complexity, FATF/EU, etc.) |
| `backend/opencheck/cross_check.py` | RELATED_PEP / RELATED_SANCTIONED from cross-source name matching |
| `frontend/src/components/BODSGraph.tsx` | Cytoscape.js ownership graph with BOVS icons, flags, edge annotations, risk overlays |
| `frontend/src/components/risk/RiskChip.tsx` | Risk signal colours and labels |
| `frontend/src/lib/bovsIcons.ts` | Base64 data URIs for 9 BOVS entity/person icons |
| `frontend/public/bods-dagre-images/` | BOVS icons (SVG) + 265 country flag SVGs |
| `backend/tests/test_ariregister.py` | HTML-fixture tests for the web scraper adapter |


---

## The graph surface (Phase 124)

**One canvas, one text equivalent.** `BodsGraphExplorer` renders `BODSGraph`
with `BodsTree` in a "Read as text" disclosure underneath. Do not add a second
view: v1 had a Split/Graph/Tree switch *plus* a "View as table" toggle inside
BODSGraph *plus* SubsidiaryNetwork's children list, so one report could show two
different tables of the same statements side by side and a third list below.
`BodsRelationshipTable` was deleted; if you need something it did, it is in
BodsTree — signal labels per row (`signalsByNode`, the same `buildSignalMap` the
canvas badges read) and `TreeRow.isolated` for a party no relationship statement
names.

**The legend is generated, never hand-written.** `lib/graphStyle.ts` holds
`SIGNAL_STYLE`, `EDGE_STYLE` and `NODE_MARK`; `buildGraphLegend()` turns them
into the entries for *this* graph — edge kinds present, signal codes actually
badged, worst severity first. It lives in `lib/` so the legend can read it
without importing Cytoscape and so the logic-only frontend suite can pin it
(`graphStyle.test.ts` fails the build if a badge has no readable name, or an
edge kind has no non-colour cue). `BODSGraph` re-exports `SIGNAL_STYLE` for
existing callers, and `backend/tests/test_signal_label_coverage.py` reads the
new path.

**`possiblySame` edges are synthesised from the `sameAs` prop**, not from
`model.edges` — anything deriving "what does this graph draw" has to add them
explicitly.

**An ended relationship is drawn faint, never dropped (Phase 219).** The rule
lives in `lib/relationshipStatus.ts` and, for the PDF/HTML/Markdown diagram,
`backend/opencheck/bods/lifecycle.py` — parallel tests, no shared file, move
them together. Ended = the record is `recordStatus: "closed"` **or** every
interest has an `endDate` on or before today; read both, because Open
Ownership's PSC extract has closed records with no `endDate` and CH officer
resignations have `endDate` on records never closed. A closed record with no
date says "ended", never an invented date. `GraphEdge.ended` / `endedOn` drive
`edge[?ended]` in the stylesheet: the kind's `EDGE_STYLE.endedColor` (a lighter
tint held at **≥3:1 on white**, WCAG 1.4.11 — Phase 219's `line-opacity: 0.5`
measured 1.75–2.26:1 and was replaced in Phase 243), a **hollow arrowhead**
(`ENDED_EDGE.arrowFill`, the non-colour cue) and **no label background**,
because a two- or three-line autorotated label on a short edge otherwise hides
the faded line entirely. The label's "ended <date>" line is the non-colour cue;
the legend gets an "Ended relationship" modifier (not a sixth edge kind — an
ended shareholding is still ownership); the tree row says it in words. When B
pools a current and an ended record for one pair, the edge is current and
labelled from its current interests; the ended ones move into `details`. C
hides a *current* ultimate-consolidation edge only behind *current* direct
edges. Why a fade: BOVS has no historical-relationship rule, but completeness
forbids omitting a party and relevance allows "tinting or transparency"; every
dash pattern was already taken. `graphStyle.test.ts` and
`test_reporting_diagram_parity.py` both measure every `endedColor`. The risk engine reads the same rule since
Phase 220 — see "Ended relationships in the risk engine" below.

---

## The graph at scale (Phase 243)

`lib/graphScale.ts` (pure, tested in `graphScale.test.ts`) + `BODSGraph.tsx`.
Found by the Opus 5.5 check (D-H3, A-M1, A-M2): Shell's FullCheck is 16
owners/officers, SHELL PLC and 132 single-parent leaf subsidiaries, which
dagre drew as two rows thousands of pixels wide — 3px labels at Fit.

- **Sibling clusters.** On a rank wider than `RANK_CLUSTER_THRESHOLD` (40),
  the leaf siblings one hub shares are grouped by the joining edge's first
  source + kind + ended ("GLEIF: 94 subsidiaries"), groups of ≥
  `MIN_CLUSTER_SIZE` (5) only. Leaf *parents* above a hub group the same way
  ("… officers"). **A node carrying a signal badge is never grouped**
  (Stephen, 24 Sept 2026). Clusters are canvas-only: `BodsTree` still lists
  every row, and a search match or a selection from the tree opens the group
  that hides it. Cluster ids are stable across FullCheck expansion. Labels
  never say "owns" (GLEIF L2 is consolidation) — the test pins it.
- **Wrapped ranks.** After dagre, `wrapWideRanks` folds any rank that is all
  leaves (down) or all roots (up) and wider than `WRAP_MAX_COLS` into rows
  matching the canvas aspect, spaced for the widest node, and moves the ranks
  beyond it. A rank that mixes parents and leaves is left alone.
- **Fit to content.** The canvas height follows the drawn bounding box
  (`canvasHeightFor`, 360–640px) and "Fit" fits displayed elements only.
- **Overlay targets.** Every overlay control is a transparent box ≥ 24px
  square (`hitBox`, WCAG 2.5.8) around the drawn pill; badge type ≥ 11px. The
  overlay is **one tab stop** (`role="toolbar"`, roving tabindex, arrows /
  Home / End in reading order), a focused off-canvas mark pans into view, and
  a "Skip to text version" link comes first. A collapse toggle is drawn only
  where collapsing hides something (`collapsibleNodes`) — in a DAG most
  officers' "−" did nothing. The single and stacked signal badges are one
  `<button>`.
- **Legend and phones.** The signal legend starts open; "Read as text" starts
  open under 640px (`prefersTextFirst`), with the canvas still above it.

---

## Readable at Fit, marks that do not collide (Phase 250)

Follow-ups to Phase 243 found on Shell PLC's FullCheck. `lib/graphScale.ts`
(pure, pinned in `graphScale.test.ts`), `BODSGraph.tsx`,
`BodsGraphExplorer.tsx`, `lib/signalKind.ts`, `lib/reconcile.ts`.

- **Readable at Fit = labels render ≥ `READABLE_LABEL_PX` (9).** Three
  levers, in order, inside the layout effect: (1) when a fit is unreadable,
  `dense` turns on and sibling groups form on any rank wider than
  `WRAP_MAX_COLS`, not only past 40 — a second layout pass; sticky while the
  network grows, cleared when it shrinks; a badged node is still never
  grouped. (2) `wrapWideRanks({ viewport })` folds a rank into whichever
  column count lets Fit zoom furthest in (only when the unfolded fit is below
  `FOLD_ZOOM`), which can fold a rank narrower than `WRAP_MAX_COLS`. (3)
  `labelFontFor(zoom)` grows node labels in graph units up to
  `LABEL_FONT_MAX_PX` (14); every layout starts from the stylesheet size
  (`removeStyle`). Past the cap, a very wide graph can still render smaller —
  a phone, or a rank that mixes parents and leaves (never folded).
- **Marks are placed after the fit, in screen space.** Badges and toggles
  keep a pixel floor while nodes shrink, so `resolveMarkCollisions` lifts a
  signal badge / drops a toggle until its ≥24px hit box clears every other
  mark and every other node (and flag); a lifted badge draws a thread to its
  node. `signalPillSize` / `togglePillSize` are shared by the check and the
  render — change the size in one place.
- **The text version has its own fold state.** Canvas collapse no longer
  removes rows from "Read as text" (Stephen, 26 Sept 2026); choosing a row
  there calls `revealIn` to open whatever hides it on the canvas.
- **Network risk chips are grouped by code** (`groupNetworkSignals`: risk,
  then context on a "Structural context" row), so the chip count is the
  sentence's count by construction; `RiskChip group=` draws "×N" and opens
  every instance's evidence.
- **People fold a shorter name into a fuller one** (`foldPersonGroups`) —
  same birth month, token subset, exactly one candidate, ≥2 tokens. Wikidata
  roleholders carry P569 at Wikidata's precision for this (year-only stays
  `YYYY`, never `YYYY-01-01`).

---

## Ended relationships in the risk engine (Phase 220)

`risk.py` reads `bods/lifecycle.py` (`statement_lifecycle`) through two
helpers: `_ended_relationship_ids(bods)` and `former_party_ids(bods)`.
Stephen's decisions (17 Sept 2026), which are what the code implements:

- **Structural signals keep ended relationships, and say so.** No signal is
  dropped or re-graded; where an ended link is part of what a signal counted,
  its summary gains "including ended relationships" (`risk.INCLUDING_ENDED`)
  and its evidence gains `includes_ended_relationships: true` +
  `ended_relationship_statement_ids`. **The keys are absent — not `false` —
  when nothing ended contributed**, so a current-only signal is unchanged.
  Covered: `COMPLEX_OWNERSHIP_LAYERS` (the DFS prefers, between equally long
  paths, the one with fewer ended links; a current record for the same pair
  makes the link current), `STATE_CONTROLLED` (qualified only
  when a state owner has no current holding; the overlay anchors on a current
  holding first), `NON_EU_JURISDICTION` (qualified when a non-EU party is
  reachable *only* through an ended link — `_upstream_entity_ids(...,
  current_only=True)`), textual `NOMINEE`, and `OPAQUE_OWNERSHIP` (an
  unspecified-reason relationship that ended, or a withheld party that is
  former). `_subject_entity_id` asks the whole graph for a unique sink first
  and the current graph only when that is ambiguous — current-first made a
  subject's ended owner the sink.
- **Related-party screens keep former parties and call them "former".**
  `cross_check._collect_targets` and `icij_check._collect_targets` set
  `target["former"]`; the summary reads "Former related party / entity"
  (`cross_check.related_party_label`), evidence carries `former: true` (absent
  otherwise), and so does OpenAleph's screening entry and EveryPolitician's
  row finding (`finding_everypolitician(..., former=)`).
- **"Former" is anchor-free and conservative**: the interested party of at
  least one relationship, every such relationship ended, and not the subject
  of any current relationship. It never invents a former party; it can miss
  one (a former owner that still has current owners of its own in the bundle).
  The looked-up company is never former — it is never an interested party.
- **Left alone on purpose:** the structured `NOMINEE` path still skips a
  ceased Companies House PSC (`ceased_on`), an older decision;
  `TRUST_OR_ARRANGEMENT` and the FATF / EU high-risk lists read entity
  statements, not relationships.
- **Nothing to change in `/signalstats` or the picker cards**: no code, no
  confidence and no source changed, and both read codes only. The narrative
  model does see the new wording, through each signal's summary.

Tests: `tests/test_risk_ended_relationships.py` (both ended shapes, the
BANK SADERAT PLC shape — one closed PSC record).

---

## Saying it where it can be read (Phase 124)

**Do not use `title=` to explain anything.** It is invisible to keyboard,
invisible on touch, unstyleable, truncates at length and is announced
inconsistently. There are now zero non-`BtsCard` `title` attributes in
`frontend/src`, and the Phase 124 sweep found 18 of the 22 were the only place
something substantive was said.

Use, in order of preference: a **visible** label; `ui/Explain` (a focusable
button toggling the text in flow) for an explanation long enough to be a choice;
`ui/Described` + `aria-describedby` for a short one; `sr-only` only where the
layout genuinely cannot hold the sentence. `sr-only` alone is a last resort —
`Explain`'s docstring states the rule: hiding a sentence from sighted users and
showing it to screen readers reproduces the original bug with the audiences
swapped.

**Two confidences, and they are not interchangeable.** `ui/Chip`'s
`CONFIDENCE_GLYPH` / `CONFIDENCE_LABEL` (●◐○) are the **rule's confidence** —
"High / Medium / Low confidence". They are **not** a count of sources: until
30 Nov 2026 they read "Corroborated by two or more sources", which every
single-source high signal (an LEI-matched listing, a GLEIF reporting
exception) contradicted. Never put a source count in those words; say sources
from the sources (`describedText`, the evidence box). Structural context
(`kind: "context"`) draws no glyph — `chipConfidence()` in
`lib/signalKind.ts`. `ui/MatchConfidenceChip` describes **match
strength** — how sure we are that a record is the same party. Do not merge
them: "High confidence" beside a name match would overstate it, in the one
place OpenCheck is most careful (a name match is explicitly not an identity
claim). Match strength never borrows the ●◐○ glyphs. `SubsidiaryNetwork`'s
`RelationBadge` is a third
thing again — a relation kind, not a confidence.

**One word per concept, in `frontend/src/lib/vocab.ts`.** Results, never hits.
`sourceLabel()` / `sourceList()` for any source id shown to a reader — never a
raw slug, never `.join(" and ")` over ids. `topicLabel()` for OpenAleph's
FollowTheMoney topics. `LOOKUP_VERB` / `PERSON_VERB` — there were four verbs for
two actions. `NOT_IN_GRAPH` for data a source publishes that OpenCheck does not
map. These are in `lib/` because the frontend suite is logic-only: a term that
exists only as a literal inside JSX cannot be pinned, which is how the four
verbs happened.

The ●◐○ confidence glyphs are defined once, in `ui/Chip.tsx`
(`CONFIDENCE_GLYPH` / `CONFIDENCE_LABEL`), and `ui/ConfidenceLegend` renders
their meaning visibly beside the chips.

---

## Honest progress and honest failure (Phase 124)

**`SearchLoadingGrid` renders SSE events and nothing else.** The logic is in
`lib/lookupProgress.ts`: a source is shown only in a state the stream has said
it is in, `total` is `null` rather than `0` while unknown (0 renders as a
complete bar), failures are counted separately from successes, and the label
only reaches the past tense when everything has settled. Before
`sources_applicable` there are no chips, because there is nothing true to draw.
**Any source that can appear in `sources_applicable` must eventually emit a
terminal event** — `source_completed` or `source_error`. `sec_edgar` did not
when a name resolved to no CIK, and the counter could never reach its own total.

**A panel that fetches outside `_lookup_pipeline` must report its failures.**
`/securities` and `/subsidiaries` get no `source_error`, are not in
`sources_applicable` and are not replay-cached, so nothing else knows they
failed. They report through `lib/panelErrors.ts` to `PanelErrorsNotice` —
**deliberately not into `degraded_sources`**, which arrives on the same event as
the signals and the backend-built verdict sentence so the three are provably
consistent; `onRiskSignals` also overwrites it wholesale. Report recovery as
well as failure, or a stale warning outlives the thing it warned about.

---

## Design-system lint (Phase 124)

`frontend/scripts/lint-design-system.mjs`, run by the frontend CI job and
`npm run lint:design`. Two rules: no raw hex outside the token files, no
`text-[NNpx]` outside the named scale.

A third rule bans **exact user-facing labels** listed in `BANNED_SYNONYMS`
(`lib/vocab.ts`, read by the lint so the two cannot disagree). **Phrases, not
words** — the first version banned single words and every one had legitimate
uses: "not a clean screen", "a fast screen of the subject", the SSE event named
`"hit"`, `Liveness = "stub"`, `min-h-screen`. It reported 90 false violations in
`App.tsx` alone. The matcher uses **TypeScript's own parser** (already a
devDependency), walking string literals and JSX text minus anything inside a
`className`. Do not rewrite it with a regex: word boundaries over whole files
flag `bucket.hits.length`, and restricting to quoted strings is worse, because
an apostrophe in JSX text ("doesn't") pairs with the next one and swallows the
code between.

**It is a ratchet.** `design-system-baseline.json` records what each file
carries; a file may never carry more, and a new file may carry none. It also
fails on a *stale* baseline, so a commit that improves a count must run
`npm run lint:design -- --update` and lock the gain in. `--update` refuses to
raise a count without `--allow-increase`. Allowlisted for hex:
`lib/graphStyle.ts` (Cytoscape takes colour strings, not class names — this is
the graph's token file) and `lib/bovsIcons.ts` (base64 data URIs).

**Two more metrics since Phase 241**, on the same per-file ratchet:
**raw Tailwind palette classes** (`bg-emerald-50`, `hover:text-rose-700` —
*every* Tailwind hue, so moving a colour from emerald to teal cannot read as
progress) and **raw `<button>` JSX elements outside `components/ui/`**
(counted by the TypeScript parser; test files exempt). Use the `oo-*` tokens
for what a colour *means* — `oo-risk-*` (a finding against the subject, the
only red-family tier; `Chip tone="risk"` reads it), `oo-warn-*`, `oo-ok-*`,
`oo-info-*`, `oo-esg-*` (the Climate & ESG tab, built on `oo.node.teal`) — and
`ui/Button` (a `person` variant, BackgroundCheck's purple, joined the five in
Phase 241). The 12/13/14/15/26px arbitrary sizes were codemodded onto
`oo-meta`/`oo-small`/`oo-body`/`oo-lead`/`oo-display`; 11px and 10px stay
arbitrary **on purpose** (Stephen, 24 Sept 2026: no `oo-micro` step), so the
ratchet keeps pushing them up to the 12px floor rather than legitimising them.
A licence condition is `warn`, never `risk`: the export panel's red
"share-alike" boxes read like sanctions findings.

---

## Coverage: one definition, every source named (Phase 241)

`backend/opencheck/coverage.py` (`source_coverage`, `coverage_sentence`,
`report_coverage`) and `frontend/src/lib/lookupProgress.ts` (`settledCount`,
`settledLine`, `noRecordSources`). Every surface that counts sources uses
these — the MCP summary, the batch row (so the watchlist baseline and the CSV),
the PDF/Markdown "What each source found", the loading grid, the "What each
source said" header and the Coverage column. Before, three denominators: the
MCP summary divided sources *with a record* by sources *with a record or an
error* ("11 of 11 sources returned data" for Shell, 13 applicable), and the
loading bar left the GLEIF anchor out while the header put it in.

- **Buckets per applicable source:** with data · no record · did not answer;
  *answered* = with data + no record. A source that returned a record and then
  errored (a deepen/read timeout) is answered *and* partial. The GLEIF anchor
  is applicable and answered whenever the lookup resolved.
- **Batch `coverage.answered` changed meaning**: it counts every source that
  replied; `with_data` is what `answered` meant from Phase 164 to 240. The
  watchlist reads a baseline without `with_data` as pre-241 and compares it on
  `with_data` only (`watchlist._coverage_view`) — otherwise every watch would
  report "coverage changed" on its first re-run after deploy.
- **Every source error is a degradation** (Stephen, 24 Sept 2026):
  `degradation.add_source_errors` runs in both `_lookup_pipeline` and
  `_build_report` — `check: source_fetch` when the source returned nothing,
  `source_read` when it returned a record and the read failed. An adapter's own
  record for the source is not repeated. The verdict says "one source answered
  only in part" for `source_read`.
- **And the reverse (27 Oct 2026): a degraded empty answer is an error.** An
  adapter that cannot reach its upstream records a `source_fetch` degradation
  and returns a stub (Phase 324). `_source_outcome` reads that
  (`degradation.unanswered_fetch`) for a source that produced nothing and
  reports it as `source_error` with the adapter's own sentence — run and
  `/lookup-source` alike — so it gets the "Did not answer … Try again" card and
  counts as *did not answer*, never as "Answered with no record". A source
  with a card (a note card, a partial read) is unchanged, and so is
  `not_configured` (a missing credential, not a failed request). Before this,
  KvK's rate-limit read as "no record" beside a notice saying it was
  rate-limited.
- **No-record sources are named**: a chip row "Answered with no record" under
  "What each source said", and "Answered with no record: …" / "Did not answer:
  …" lines in the PDF/Markdown. Absence in the same voice as presence.

---

## The watchlist re-runs on deltas, never on a clock (Phase 215)

`opencheck/watchlist.py` + `routers/watch.py`; design in `docs/watchlist.md`.
A watched LEI is re-run only when GLEIF's Golden Copy delta names it with a
**material** field changed, when OpenSanctions' entity delta names it, or —
for an Estonian company — when the daily diff of the e-Business Register
index does (the register tier, below).
Things that will be re-derived otherwise:

- **The register tier (Estonia) reads a diff the workflow computes**
  (Stephen, 16 Oct 2026). `refresh-ariregister-index.yml` downloads the
  build it replaces, runs `scripts/diff_ariregister_index.py` (stdlib) and
  publishes a rolling 14-day `ariregister-delta.json` **after** the index.
  Material: the four people lists (card persons; shareholders incl.
  off-card `S`; BOs; supervisory board `N`/`E`) and name / status / legal
  form — never address, VAT, capital, card entries, founders, auditors, and
  `kirje_id` is out of the digest. Lists are **counts before → after, never
  names** (the store holds no persons). `PEOPLE_LISTS` / `ENTITY_FIELDS` in
  the script = `ARIREGISTER_LISTS` / `ARIREGISTER_FIELDS` in `watchlist.py`
  (pinned). A day over 10 % of the register (and > 1,000) is `suspect`:
  summary only, a gap. `ariregister_tick` reads only when the server's index
  cut is past `meta.ariregister_cut` — which needs the hourly
  `ariregister.refresh_loop` (`ARIREGISTER_REFRESH_INTERVAL_S`): before it, a
  new index landed only at restart and the re-run would read yesterday's
  record. A watch's code: mirror facts `registered_at == RA000181` →
  `registered_as`, else the snapshot's `EE-ARIREGISTER`. A register entry is
  written even with no snapshot diff (a shareholder change moves no signal);
  a gap (not diffed, broken `previous_cut` chain, suspect) is a catch-up with
  `reason: register_gap`. Words: `REGISTER_CHANGE_WORDS` + the mapper's
  `EE_STATUS_LABELS`, copied in `lib/watchlist.ts` and parsed by
  `test_watchlist_register.py`. A replaced index drops the shared connection
  without closing it (`reset_connection(close=False)`), so a query in flight
  finishes on the old file.

- **Tier 1 rides on `mirror_refresh.apply_delta`**, which hands the LEIs its
  three delta files named to `watchlist.on_gleif_delta` after the watermark
  is written. The hook never raises (a watcher failure must not fail the
  refresh — a test pins it) and must not add keys to `rows_applied`.
- **`GLEIF_MATERIAL_FIELDS` deliberately omits `NextRenewalDate` and
  `LastUpdateDate`.** Most of a day's 16,000 delta rows are renewal churn;
  the digest of the material fields is what filters it. Adding either
  column re-runs every watched LEI once a year for nothing. Address lines,
  managing LOU and validation sources stay out for the same reason; the
  address *countries*, the register identifier, successors (with names),
  category and conformity flag are in (Phase 300).
- **Adding a material field needs the baseline-shape rule, not a migration.**
  `diff_gleif_facts` compares only fields both sides carry, and
  `on_gleif_delta` decides on that diff (Phase 301 — not a digest of the
  projection, which a retired key could trip); a churn row whose baseline
  predates the field is upgraded in place (`upgrade_facts`,
  `gleif_rebaselined`) with no entry. Widening the set must never write
  "— → value" entries for every watched LEI. Keep `FIELD_WORDS` in
  `routers/watch.py` and `lib/watchlist.ts` in step with the tuple — a test
  pins the backend one.
- **A delta names parents too (Phase 302).** `apply_delta`'s `named` set
  holds the RR end nodes and each delta child's *previous* direct parent
  (`previous_direct_parents`, read before `load_rr`). Drop either and a
  watched parent stops hearing about subsidiaries joining or leaving.
  `direct_children` is LEIs only, from the relationships table's own
  standing — never the entities' parent column, never names.
- **Replace a release asset with `scripts/replace_release_asset.sh`, not
  `gh release upload --clobber`** (Phase 302). `--clobber` deletes first and
  retries only the upload, so one unretried API error fails the job (run #5,
  7 Oct 2026) and a failed upload after the delete leaves the release
  empty. The script stages `NAME.new`, checks its size, then deletes and
  renames idempotently with retries; `tests/test_replace_release_asset.py`
  drives it against a fake `gh`. `refresh-entity-pages-db` uses it; the
  other release-uploading workflows still use `--clobber`.
- **GLEIF's field-modification log (Phase 303) is read once per hit, never
  per watch.** One call on a GLEIF-tier re-run (since the oldest baseline;
  each list keeps its own share via `gleif_log.after`) and one when a list
  first watches an LEI (the 30 days before). Never on a schedule, never for
  OpenSanctions or catch-up re-runs, never through a client other than
  `build_client()` (the throttle). `fetch_since` never raises. The watchlist
  test fixture stubs it, because the fixture allows live calls; a new test
  that adds watches outside that fixture must stub it too or the network
  guard fails it. `watchlist.sqlite` is at migration 2 — never edit step 1
  or 2, append.
- **Legal Entity Events (Phase 301) are read only from a full build.**
  `gleif_facts` omits `corporate_events` (absent, not `None`) unless
  `EntityStore.carries_events` — `meta.detail_events`, set by the build
  script on a full build only. Do not set it from a delta, and do not make
  the key `None` on an older file: either would make the rebuild read as a
  new event on every watched LEI. The one exception to the both-sides rule
  is the since-rule — events *recorded* after a pre-events baseline's
  `gleif_watermark` are new. `resync_after_rebuild()` re-reads every watch
  once per `meta.built_at`, because a replaced file never passes through
  the delta hook. Address and other-name events are excluded
  (`CORPORATE_EVENT_EXCLUDED`); every other type, including future ones, is
  material.
- **Absence is a finding only when the producer answered.** `diff_snapshots`
  emits `signal_unchecked` (not `signal_retired`) when the source that
  produced a code is in `degraded_sources`, and `coverage_unchecked` when
  coverage fell because of degraded sources. The feed and the page word
  these as "could not re-check". Do not collapse the pair.
- **The token is a capability**: minted server-side, kept in the browser's
  `localStorage`, stored only as SHA-256. `rows_for_lei(with_hash=True)` is
  the one path that reads a hash back, for the re-run; never serialise it.
- **No mirror, no Tier 1.** `entity_pages.get_store()` is where the facts
  come from; on an instance without the file the page says the GLEIF tier
  cannot fire. Local dev without `OPENCHECK_WATCHLIST_DB_FILE` = 503.
- **Tier 2 is organisations only** (`_OS_ORG_SCHEMATA`) and the watched
  entity's own names. Person schemata are never read — that would put UBO
  names into the store, which is the v2/GDPR line.
- **The illustration is built** by `scripts/build_feature_images.py
  watchlist` from a real GLEIF fact (an LEI that lapsed on 15 Sept 2026) and
  a "re-run found no difference" entry, never an invented finding against a
  real company. Regenerating in a different Chromium/Pillow changes the
  bytes of every image; ship only the one you changed.

---

## A saved report is the server's own copy of a run (Phase 216)

`opencheck/saved_reports.py` + `routers/saved_reports.py`; design in
`docs/saved-reports.md`. Things that will be re-derived otherwise:

- **The payload is the lookup's event stream, not `LookupResponse`.** The
  React report is a fold over the stream, so replaying stored events is what
  renders the same report. `fold_lookup_events` (`opencheck/lookup_replay.py`,
  re-exported from `routers.lookup`) is the one fold
  — `_lookup_impl` calls it too — so a saved report's PDF/MCP view cannot drift
  from the live one. Keep `deepen_result` in the stored events: the stream
  skips it, the exports need its BODS.
- **Never accept a payload from a client.** A save names a run (`lei` +
  `run_completed_at`, which the `done` event now carries) and copies the held
  run out of `replay_entry()`. `SaveRequest` is `extra="forbid"`. A run that
  has aged out, or that a per-source retry cleared, answers 409 "run the check
  again" — never a silent re-run (Stephen, 16 Sept 2026).
- **`run_completed_at` ≠ `fetched_at`.** `fetched_at` stays replay-only so a
  live run is never badged as cached; `run_completed_at` names every run.
- **Narratives only if this server wrote them from the same run** —
  `routers.narrative.held_narrative`, held for the replay window.
- **The hash covers the exact bytes served.** `canonical_bytes` (sorted keys,
  compact, UTF-8) is serialised once, stored gzipped and served by
  `/saved-reports/{id}.json`; the hash is re-checked on read. Do not
  re-serialise a payload before hashing or serving it.
- **Two capabilities:** `report_id` (read, shared) and `manage_token`
  (extend/delete, stored as SHA-256). Extending never touches the hashed bytes.
- **Live disposition sheets live in the same SQLite file** when it is set;
  `dispositions.py` falls back to the old JSON files otherwise. A saved report
  carries a frozen copy of the sheet.
- Every route under `@limiter.limit` returning a dict takes
  `response: Response` — `test_every_saved_report_route_answers_with_the_limiter_on`.

### The saved-report page (Phase 217)

- **One event→handler table** (`LOOKUP_EVENT_HANDLERS` in `lib/api.ts`) and one
  handler builder (`useLookupStream().handlers` in `hooks/useLookupStream.ts`,
  wrapped by `buildLookupHandlers` in `App.tsx`) serve the live stream and
  `replayLookupEvents`. Add a new lookup event to the table, never to one side.
- **Anything that fetches when opened must consult `SavedReportContext`**
  (`components/cdd/savedReportContext.ts`) or be hidden on a saved report —
  the source Data drawer (`/deepen`), FullCheck (`/lookup`, `/expand`),
  NZ associations, securities, the licence matrix. A saved page that quietly
  shows today's record next to the saved one is the failure this avoids.
- **`deepen_result` carries the drawer's fields** (`bods_issues`,
  `risk_signals`, `license`, `license_notice`) but never `raw`; keep it that way.
- Wording, dates (UTC, "16 Sept 2026") and save eligibility live in
  `lib/savedReport.ts`; `/report/{id}` rolls up to `/report` in `canonicalPath`.

### Rendering a saved report (Phase 218)

- **`open_for_export` (routers/saved_reports.py) is the one way in** for the
  PDF, Markdown, `/export`, the share page and card: load → verify → fold →
  `saved` block. Never call `_lookup_impl` on a `saved_report_id` path —
  `test_saved_report_exports.py` monkeypatches it to raise.
- **Pass `saved=` to the report builders only when there is one.** Existing
  tests mock `build_report_pdf(report, *, narrative=None, dispositions=None)`.
- **A saved render reads no clock and no current table**: dates from
  `saved_at` / `run_completed_at`, licence from `saved["licensing"]`,
  `sources_consulted` from the run. Adding a `datetime.now()` or a live
  `assess()` to a report section breaks the "same record on any day" claim;
  route it through `saved` like `_generated_line` does.
- The saved share link is `/share/saved/{id}` (API host), not `/report/{id}`
  — the preview must be the record's card and date.


---

## What is knowable, per jurisdiction — the data is Stephen's Notion table (Phases 223–227)

`opencheck/knowability.py` + `data/jurisdictions.json`; the review page is
`docs/knowability.md`. One statement per jurisdiction of what its registers
publish about beneficial owners, who may see it, and what OpenCheck reads of
it — the layer the QuickCheck verdict strip, the FullCheck chain, the
PDF/Markdown report, the MCP `summary` and the entity pages will carry
(Phases B–D of the knowability ticket). Things that will be re-derived
otherwise:

- **Never hand-type a legal fact into the repo.** `jurisdictions.json` is
  generated by `scripts/sync_jurisdictions.py` from the Notion database
  *Beneficial ownership access status* (data source
  `b6be86df-6d76-422b-93bd-f1ece5a99781`), which Stephen maintains. Three
  ways in: `--notion` (an internal integration token in `NOTION_API_KEY`),
  `--csv` (a Notion export), `--rows-json` (the Notion MCP query shape).
  Then `scripts/generate_knowability_doc.py`; a stale `docs/knowability.md`
  fails `test_knowability.py`. A row with no *Last verified* date is carried
  as `review_status: unverified` and the doc says so beside it.
- **The access enum, not a date, is the model:** `public` ·
  `public_with_registration_or_justification` · `legitimate_interest` ·
  `restricted_no_lia_route_yet` · `authorities_and_obliged_entities_only` ·
  `no_register` · `in_progress`, with `access_since` and
  `next_change_expected`. `bo_access.py` is now a **view** over it
  (`data/eu_bo_access.json` is gone): the three restricted statuses give a
  "restricted" footnote, a public register with an announced change gives
  "becoming restricted", everything else none. Its public names and the
  `/sources` shape are unchanged.
- **The sentence describes and dates; it never judges.** `BANNED_VOCABULARY`
  (opaque, secrecy, haven, hidden, shell, risk, suspicious…) fails the build
  on any sentence. Nothing here feeds `risk.py` — a jurisdiction-level "no
  register" *signal* was rejected in Phase 111–113 because "we found
  nothing" conflates *no register* / *closed register* / *no adapter yet*;
  this statement is where that three-way distinction is made honestly, as a
  dated fact.
- **`opencheck_reads` is derived from the REGISTRY** (`SourceInfo.country`)
  and `bo_regimes.record_kinds` (an adapter "reads beneficial owners" only
  where a record kind is `assert_true`). It is never typed, so it cannot
  drift from what the pipeline dispatches; Stephen's free-text *OpenCheck
  source* column is a note, not the source of truth.
- **Absence is a sentence, never silence.** An unknown code gets
  `stated_absence: true` and "OpenCheck holds no register notes for X; an
  owner absent from this report says nothing about what X publishes".
  `US-DE` falls back to `US`.
- **Every sentence goes through `clauses_to_sentence`** (140-char cap), so
  verification is its own sentence rather than a clause a long threshold
  would push off the end.
- `GET /knowability?jurisdictions=GB,KY` is pure and cached an hour; unknown
  codes are answered, never 404. `chain_jurisdictions(bods, subject_id)`
  walks *upwards* through `risk._upstream_entity_ids`, **ended relationships
  included** (Stephen, 18 Sept 2026) — Phase C wires it into FullCheck.
- The quarterly BO-regimes legal review (first run 1 Oct 2026) now covers
  this table too: re-verify rows, re-sync, regenerate.
- **The `knowability` lookup event (Phase 224) is the statement's one way
  onto the page.** `_lookup_pipeline` yields it right after `gleif_done`
  (the first moment the jurisdiction is known, before the fan-out) with the
  statement's JSON plus `as_of`; `fold_lookup_events` copies it into
  `LookupResponse.knowability` **as recorded** — never re-rendered — so a
  saved report replays the sentence that was true on the day of the run
  (the sentence is dated; Phase 218's no-clock rule). No jurisdiction → no
  event, and the strip says nothing rather than guessing. On the frontend
  it is one entry in `LOOKUP_EVENT_HANDLERS` (`knowability: "onKnowability"`)
  so live and replay cannot drift; `lib/knowability.ts` is the pure values
  layer (badge tones `context`/`neutral` only — never `risk`/`warn`) and the
  "What can be known" band in `VerdictStrip` renders the server sentence
  verbatim with the per-field list behind `ui/Explain`. It is a fourth band
  under the three columns, not a chip in "What we found": the statement is
  never a signal and never counts.
- **The chain (Phase 226) is a second event, `knowability_chain`,** yielded
  after `subject_profile` because it needs the deepened graph:
  `chain_for_lei(lei, bods_all)` walks *up* from every statement carrying
  the LEI (`subject_statements`), in **path order** (each rank of owners
  before the rank above — `chain_jurisdictions_from`), ended links included,
  and carries one statement per code plus `as_of`. Folded as recorded into
  `LookupResponse.knowability_chain`. The exports (`html_report._knowability`
  → PDF, `markdown_report._knowability`, a "What can be known" section after
  "What each source found") and the MCP `knowability: {subject, chain[],
  as_of}` field all read the two frozen payloads through
  `knowability.report_statements()` — **never `statement_for` at render
  time** — so a saved report says what was true on the day of the run. The
  FullCheck panel's "Beneficial ownership registers along the path" list (worded for BO registers alone, linking to Sources → By country, since 1 Dec 2026)
  (`KnowabilityChainList`) starts from the frozen chain and, as the network
  expands (`BodsGraphExplorer.onNetworkChange` → `lib/knowabilityChain.ts
  chainCodes`), fetches statements for new codes through `GET /knowability`
  only; a frozen sentence is never replaced by a fetched one (`mergeChain`),
  and a saved report fetches nothing.
- **The MCP pre-flight tool `opencheck_knowability(jurisdictions)`** (the
  MCP pre-flight ticket, 4 Nov 2026) is the statement's way to an agent
  *before* a lookup: `statements_for` plus `known_codes`, shaped by
  `shaping.shape_knowability` to the same public subset the results page
  shows (sentence, access, register, 6AMLD LIA Yes/No for EU/EEA, sources,
  `opencheck_reads` in full) — never the working-tracker fields. It is not
  in `TOOL_TIERS` (default unit only) and charges no lookup budget, so an
  agent can learn that Cyprus publishes no beneficial owners without
  spending a check. The handshake `_INSTRUCTIONS` tell it to; `test_mcp.py`
  pins that every `TOOL_NAMES` entry is named there and the text stays
  under `_INSTRUCTIONS_MAX_WORDS`.
- **Entity pages (Phase 227)** carry the statement too, as
  `entity_pages.knowability_section(row.jurisdiction, today)` between the
  reference-data `<dl>` and the children — a local table read keyed on the
  jurisdiction, never a fetch (the module's no-adapter rule holds). Because
  the sentence is dated and the table is synced, the page ETag includes
  `knowability.GENERATED_AT` and today's date alongside `TEMPLATE_VERSION`
  (bumped to "2"), so a re-sync or a passed "change announced" date re-fetches
  every page.
- Running the scripts locally: `cd backend && uv run python
  scripts/sync_jurisdictions.py --notion` — the system `python3` has neither
  pydantic nor pytest. The script reads `NOTION_API_KEY` from `backend/.env`
  or the repo-root `.env` itself (the app's pydantic-settings does not run
  for scripts); the integration is *internal*, read-only, shared with that
  one database, and a Notion 404 means "not shared", not "wrong id".

---

## One lookup budget per client, whoever asks (Phase 234)

`opencheck/lookup_budget.py` + `mcp/guard.py`. Route limits count *requests*;
this counts *work*. Before it, `/expand-layer` ran 25 pipelines per request on
the 60/min default tier (~1,500 full lookups a minute from one IP), `/expand`
and `POST /watch/items` ran one each on the default tier, a batch ran twenty,
and MCP had no limit at all. Things that will be re-derived otherwise:

- **The charge is at the one moment a fresh pipeline starts** —
  `_lookup_pipeline_cached`, via `lookup_budget.charge()`. A replay is free,
  and so is **joining a run in flight**: a fresh run is a detached `_Flight`
  task buffering its events, and anyone asking for the same
  `(lei, deepen_top)` meanwhile follows the same buffer. A follower that goes
  away (an SSE tab closed) does not cancel the run; it completes into the
  replay cache. The budget is sized by `OPENCHECK_RATE_LIMIT_LOOKUP`, the
  string that sizes `/lookup`, so nothing can out-run `/lookup`.
- **Who is charged comes from a context variable** set by
  `ClientScopeMiddleware` (pure ASGI — never `BaseHTTPMiddleware`, which breaks
  SSE and `/mcp`). It reaches MCP tool bodies (tested), batch rows and every
  in-process `_lookup_impl` caller. **No client = server work = never charged**:
  the watchlist worker and warm-ups. So a new *request path* is charged
  automatically; a new *background task* is free by construction — keep it so.
- **A spent budget is a 429 with `retry_after_s`** — an `error` event on the
  stream, `HTTPException(429, headers={"Retry-After"})` from `_lookup_impl`.
  `/expand-layer` turns it into `deferred` anchors (never in `expanded`, so they
  stay on the frontier) and FullCheck's auto-run waits them out
  (`lib/expandLayer.ts`, at most `MAX_BUDGET_WAITS` per layer). Batch rows wait
  instead (`lookup_budget.waiting`, `OPENCHECK_BATCH_BUDGET_WAIT_S`) and a row
  still refused is `retryable`. A malformed LEI (400) and a run refused a
  pipeline slot (503) are refunded.
- **Failed FullCheck hops are `failed`, with a reason** — the old
  `except Exception: return [], []` drew a node whose owners could not be
  fetched exactly like a node with none.
- **`_PipelineGate`**: at most `OPENCHECK_LOOKUP_MAX_CONCURRENT` (4) pipelines
  at once, queue up to `OPENCHECK_LOOKUP_QUEUE_WAIT_S` then 503 (Phase 238:
  FIFO, and the interactive stream waits longer — see below). It and every
  flight are bound to the running event loop and rebuilt when it changes (the
  test suite runs several); `conftest.py` clears `_IN_FLIGHT` and the budget
  around every test. Nothing in a pipeline may call `_lookup_impl` — a nested
  run would wait on a slot its parent holds.
- **`deepen_top` is clamped to 0–10** in `_lookup_pipeline_cached` and
  `replay_entry` (`clamp_deepen_top`): every value is its own replay key, and
  the MCP tools accepted any int.
- **`/mcp` is behind `McpRateGuard`**, wrapped onto the route in `app.py` with
  `guard_routes`: default tier per request, plus each `tools/call` at its REST
  counterpart's tier (`TOOL_TIERS`). The session manager runs once per process,
  so an HTTP-level MCP test builds its own Starlette app from a fresh manager
  (`tests/test_lookup_budget.py::mcp_client`).
- **Discretionary GLEIF** (`gleif_throttle.discretionary()`): share cards,
  `/resolve-national-id`, `/subsidiaries`, `/securities` are refused at once
  when fewer than `OPENCHECK_GLEIF_LOOKUP_RESERVE` (10) slots are left, so a
  crawler on them cannot starve a lookup's anchor.
- **`lookup_budget.Quota`** (the `limits` library, in memory, reset on
  deploy) holds the per-client caps on shared capacity: new watchlists
  (`5/day`), saved reports (`20/day`, REST + MCP), and the MCP tool tiers.
  Check before the work, `hit()` after it succeeds. Watch caps are checked
  before the baseline runs; a list unopened for `OPENCHECK_WATCHLIST_STALE_DAYS`
  (90) is deleted by the worker's tick.

---

## The primary listing comes from PermID, frozen in one event (Phase 236)

`opencheck/listing.py` + `frontend/src/lib/listing.ts`; design in
`docs/listing.md`. Things that will be re-derived otherwise:

- **One `listing` lookup event**, started as a task after `gleif_done` and
  awaited before `subject_profile`; `fold_lookup_events` copies it into
  `LookupResponse.listing` as recorded and puts `publicListing` on a *copy*
  of OpenCheck's own GLEIF entity statement for the subject
  (`listing.apply_to_bods` → `own_gleif_target`: stamped `gleif` and
  published by OpenCheck) — so a saved report exports the listing of its own
  day. **Never Open Ownership's verbatim GLEIF statement and no fallback**
  (20 Oct 2026): without OpenCheck's own statement the BODS carries no
  listing, while the event and the page line are unchanged. It is one entry in
  `LOOKUP_EVENT_HANDLERS`. Not a registered source; not in coverage counts.
- **No key → no task, no event, no line.** Gated on `PERMID_API_KEY` *and*
  `OPENCHECK_ALLOW_LIVE`. The UI never says "not listed": `not_listed`
  renders nothing.
- **A PermID failure is `status: "unavailable"` on the event, never a
  `DegradedSource`** (Stephen, 24 Sept 2026). Every reader of
  `degraded_sources` — the verdict, the MCP CAUTION, the batch chip — treats
  an entry as a screen that did not run. **Failures are cached for one
  hour under `permid/unavailable/<LEI>`** (Phase 285) — their own key, so a
  failure never overwrites a listing.
- **A 2xx is only a success if it is a JSON object** (Phase 285). On 3 Oct
  2026 the record service answered `200 application/ld+json` with the body
  `An error has occurred.` for every entity, and permid.org serves its
  website as `200 text/html` at any path. Either is `reason:
  "bad_response"` with a `detail` naming status, content type and a body
  excerpt. **The line names the failure**: "did not answer" only for
  `timeout`; "returned an error" for `upstream_error`/`bad_response`; "is
  limiting requests" for `rate_limited` (`UNAVAILABLE_LINES` /
  `UNAVAILABLE_TEXTS`, mirrored).
- **Search cannot replace the record service.** A quote search result's
  `isQuoteOf` is an *instrument*, and quote search by organisation PermID
  returns nothing; only the organisation record links LEI → primary quote.
- **Check `tr-org:hasLEI` on the organisation record** before using it: the
  search is a text search.
- **Links only for browser-verified venue patterns** (`VENUES` in
  `listing.py`); Euronext gets its ticker *search* page. Never call a venue
  page "filings"; `companyFilingsURLs` stays empty. PermID is not in BODS's
  closed `securitiesIdentifierSchemes`, so `security` is the ticker alone.
- permid.org is behind Cloudflare: a generic library User-Agent gets 403
  (error 1010); the search endpoint 406s on `Accept: application/ld+json`.
  The token is a query parameter — describe errors with `secret_scrub`.

---

## OFFSHORE_LEAKS is gated by date and jurisdiction, never by ICIJ's flag (Phase 237)

`icij_check.py`. Found by the Opus 5.5 check (DQ-3): CLP HOLDINGS LIMITED
(Jersey, founded 2021) carried a **high** OFFSHORE_LEAKS off a Panama Papers
intermediary whose documents end in 2015, because ICIJ's `match: true` set the
confidence. Things that will be re-derived otherwise:

- **`match: true` decides nothing** — not the score threshold, not the
  confidence. It stays on `evidence["icij_match"]`.
- **The node's country and cutoff come from the reconcile `extend` service**:
  `POST /api/v1/reconcile` with an `extend` form field (`{"ids": [...],
  "properties": [{"id": "country_codes"}, ...]}`) — not `queries`. Rows give
  `country_codes` and `valid_until` ("The Panama Papers data is current through
  2015"); `jurisdiction` / `incorporation_date` were empty on every node sampled
  (24 Sept 2026). Asked only for candidates that passed the name gates.
- **Date gate:** the party's `foundingDate` (entity) or `birthDate` (person)
  year after the leak's last year → the match is dropped. Cutoff = ICIJ's
  `valid_until`, else `_LEAK_CUTOFF_YEARS`, whose dataset-wide entries are the
  *latest* sub-collection year or the publication year, so the table can only
  keep what the precise cutoff would drop. The subject's date is the
  **earliest** across its identity set. An unknown leak is not date-gated, and
  the evidence says so.
- **Only a jurisdiction match makes it high, and only for entities**: the
  party's BODS `jurisdiction` country (`US-DE` → `US`) or address country among
  the node's `country_codes`. Persons are always `medium` (Stephen, 24 Sept
  2026). A failed extend call is **not** a `DegradedSource` — matches stay
  medium, the safe direction.
- **The gates are on the evidence**: `gates` (sentences such as "gate passed:
  incorporation 1972-11-03 ≤ leak cutoff 2015", "jurisdiction HK = HK",
  "name-only match: capped at medium"), `date_gate`, `jurisdiction_gate`.

---

## The lookup gate is counted, FIFO, and patient with the stream (Phase 238)

`opencheck/lookup_replay.py` (`_PipelineGate`, `_run_flight`; in `routers/lookup.py`
until Phase 246) + `opencheck/pipelinestats.py`;
the investigation is `claude/pipeline-gate-investigation-2026-09-24.md` in the
project. On 23 Sept 2026 two large companies opened together got the 503, and
nothing could say who held the four slots. Things that will be re-derived
otherwise:

- **Every admission, queue, refusal, wait and run time is counted** in
  `pipelinestats` and served as the `pipelines` section of `/signalstats`:
  started / queued / refused / **slot-seconds per caller kind**, current and
  peak slots and queue, queue-wait and run-time percentiles (nearest-rank over
  the last 500), and per source the time into the run at which it answered
  plus its timeouts. Read `by_caller.*.slot_seconds` to see who occupies the
  gate.
- **The caller kind comes from the request path**, set by
  `ClientScopeMiddleware` beside the client IP (`lookup_budget.current_caller_kind`,
  `pipelinestats.caller_kind_for_path`): `stream`, `api`, `batch`, `expand`,
  `export`, `narrative`, `watch`, `mcp`, `other`, and `server` for work with no
  request (the watchlist worker). A closed vocabulary — never a path, an IP or
  an LEI. A new route that starts pipelines is `other` until it is added to
  `_PATH_KINDS`.
- **The queue is first come, first served.** The old `asyncio.Condition` woke
  every waiter on every release to race for the slot. Now `release()` hands
  the slot straight to the oldest waiter; a waiter that leaves is removed, and
  one that leaves as it is handed a slot passes it on (`_abandon`). The wait is
  `asyncio.wait`, **not `wait_for`**, which can swallow a cancellation that
  lands as the slot is handed over.
- **Only `/lookup-stream` waits longer** — `OPENCHECK_LOOKUP_STREAM_QUEUE_WAIT_S`
  (300 s, never less than the general wait). A JSON client, batch row or MCP
  tool has nothing to show while waiting, so it keeps the 60 s and the 503.
  The flight's wait is decided by whoever *started* it.
- **`queued` events** (`position`, `running`, `limit`, `max_wait_s`) are pushed
  when a run joins the queue and whenever it moves up. They are
  `_TRANSIENT_EVENTS`: filtered out before the replay cache, so a replay and a
  saved report never carry them. The frontend reads them through
  `LOOKUP_EVENT_HANDLERS` (`queued: "onQueued"`) into `lookupProgress`'s
  `queued` phase — "OpenCheck is busy — waiting for a free slot, N checks ahead
  of yours…" — which ends at the run's first `source_started`.
- Option 2 (more slots) and option 4 (reserved interactive slots) were
  deliberately **not** done (Stephen, 24 Sept 2026): decide them from the
  counters.

---

## Signals are counted by one rule (the signal-count ticket, 7 Dec 2026)

`opencheck/signal_tally.py` + `frontend/src/lib/signalTally.ts`, cases in
`frontend/src/lib/signalTallyCases.json` (run by both suites),
`tests/test_signal_tally.py`. Énergie Éolienne PPAW 2 Inc. read 0 / 2 / 2 / 7 /
10 risk signals on the verdict, page, share card, MCP and Markdown: each
surface counted its own way, and only the verdict knew that a low name-only
match is not a finding (Phase 293). Since Phases 247/282 one person against
five upstream records is five signals, so instance counts and summary-text
merges both inflate.

- **Never count signals by hand.** Risk = distinct `kind: risk` codes that are
  not name-only leads (`verdict.is_name_only_lead`); leads = related parties
  (`verdict.lead_party_key`); context = distinct `kind: context` codes. Read
  `tally()` / `tallySignals()`; `split()` / `lead_groups()` to list them.
- A new surface that prints a count adds an assertion to
  `test_every_surface_gives_the_same_count`. A change to the lead rule edits
  `verdict.py`, `signalTally.ts` and the case file together.
- Batch CSV's last column is `name_only_leads` (after `disclosure`).

## Production locations from GLEIF's OS ID file — context, never ownership (the Open Supply Hub ticket, 8 Dec 2026)

`opencheck/production_locations.py`, the `osid-lei` spec in
`gleif_mappings.py`, `lib/productionLocations.ts` +
`components/cdd/ProductionLocationsCard.tsx`; findings on the Notion ticket
"Investigate Open Supply Hub API / incorporate new LEI mapping". Things that
will be re-derived otherwise:

- **Three columns, one table more.** `MappingSpec.detail_column` /
  `detail_values` keep the level (`Site` / `Parent`) in a `details` table,
  created only for such a spec, read by `pairs_with_detail`; a row with
  another level is skipped. `fills_record=False`: the live record's
  `openSupplyHub[].entityLevel` is null (8 Dec 2026), so the file never fills
  it and the level is read from the file alone.
- **One frozen event**, `production_locations`, after `form13f`, LEI
  pipeline only; folded as recorded into `LookupResponse.production_locations`
  and one entry in `LOOKUP_EVENT_HANDLERS`. No payload when the file names
  no location: the file covers ~70,000 of Open Supply Hub's 2.5 million, so
  absence says nothing.
- **Never ownership**: a `Parent` link is "named as the location's parent
  company". No BODS, no identifier on an entity statement (an OS ID names a
  facility), no relationship, no signal, no coverage count. The AST guard in
  `test_production_locations.py` fails if a risk, verdict, ownership, BODS,
  narrative or source module imports it; the words are parsed from the
  TypeScript by the same file.
- **Facility details are Step 2**: Open Supply Hub's API needs a paid or
  granted key and its terms (OS ID shown prominently, no data brokers, a
  12-month non-compete) must be settled before any facility field is read.

## The risk engine's input contract (Phase 239)

The FATF, EU high-risk-third-country and non-EU checks match
`recordDetails.jurisdiction.code` against ISO lists, and GLEIF and a register
corroborate only a number both label with a scheme. Three defects reached
production because nothing checked those inputs: `bods_gleif` / `bods_uk_psc`
(and `scripts/extract_bods_subgraphs.py`) wrote v0.3's
`incorporatedInJurisdiction` and `risk._entity_jurisdiction` read it at the
statement's top level, so no Open Ownership bundle entity reached the checks
(Bank Saderat PLC drew no FATF black-list signal for its Iranian parents);
Wikidata fell back to the Q-ID as a country code (Rosneft `"Q159"`); and the
GLEIF mapper exported most registration numbers with `scheme: ""`.

- **The contract is `bods/validator.py::jurisdiction_input_issues`**, run on
  every statement every source mapper yields anywhere in the suite by the
  Phase 214 guard (`tests/_entity_subtype_guard.py`, which now also wraps
  iterator returns — the passthrough mappers returned `iter(list)` and were
  never checked). `code` is optional; where present it is ISO 3166-1 alpha-2
  or 3166-2. A source that cannot resolve a country gives the name alone,
  **never a stand-in**. `map_meip` is exempt from the scheme rule only
  (`PUBLISHER_VERBATIM`: the OECD's identifiers are the OECD's).
  `test_mapper_contract.py::test_every_registered_source_mapper_was_checked`
  runs last on a full run and fails if a registered source's mapper produced
  no statement anywhere in the suite.
- **Address types are scoped by record kind (Phase 274).** A person allows
  `residence | service | alternative`, an entity `registered | business |
  alternative` (`bods/validator.py::VALID_ADDRESS_TYPES_BY_RECORD`, pinned to
  the vendored schema). The same guard runs `address_type_issues` on every
  mapped statement (`map_meip` exempt). When a source does not say what an
  address is for, use `alternative`, not `registered` — the FtM mapper's
  `registered` on people reached production as a schema error.
- **One resolver for a country name** (the country-lookup ticket, 4 Nov
  2026): `bods/countries.py::country_code` — one alias table (`ALIASES`),
  then an ISO 3166-2 subdivision → its country, then pycountry. `statements.
  _country_code`, `statements._country_obj`, `residence.resolve_country` and
  Wikidata's label fallback are wrappers; they agree on the code and differ
  only in what they return (a bare code, a Country with pycountry's ISO name,
  a residence country with its common name). Until then "Russia" had no code
  in either statements helper and "Turkey" none in `_country_code`, so a
  Russian or Turkish party whose country was filed as a name drew no FATF /
  non-EU / tax-list signal. **Add a spelling to `ALIASES`, never a table in a
  mapper**; "Korea" and "Channel Islands" stay uncoded. A jurisdiction that
  should keep its subdivision ("US-DE") must be read before the resolver —
  the FtM path does (`_ftm_jurisdiction`). Companies House and OpenCorporates
  nationalities are demonyms ("British", "Iranian") and stay name-only: a
  demonym is not a country name and is not read here.
- **One reader for an entity's jurisdiction:** `bods/jurisdiction.py` (`read`
  accepts the v0.4 key and both v0.3 placements; `upgrade` renames in place).
  `bods_data.load_bundle` upgrades the committed `data/cache/bods_data/`
  extracts on read — the files themselves still carry the v0.3 key.
- **Wikidata reads P297** for the P17 country and each P27 citizenship
  (nested `OPTIONAL` in `_FETCH_QUERY`, same row count). `_wikidata_country`:
  P297, then pycountry on the label (summaries cached before the change), then
  the name alone.
- **GLEIF RA → scheme** (`gleif_registration_scheme`): every RA code an adapter
  dispatches on maps to **the scheme that adapter's own mapper writes** (the
  "scheme follows the number" rule — `test_every_ra_code_an_adapter_dispatches_on_has_a_scheme`
  fails when an adapter claims an unmapped RA). Anything else takes **the RA
  code itself** as the scheme (Stephen, 24 Sept 2026) — never `REG-<country>`,
  which `register_hops` aliases to a country's one register. `is_ra_scheme()`
  (backend `ra_codes.py`, frontend `reconcile.ts`) lets an RA-code scheme
  bridge on jurisdiction + number exactly as the blank scheme did.
  RA000466 files the NZBN on most records → `NZ-NZBN` by value. EE is
  `EE-ARIREGISTER` and SE `SE-BLV` on both sides now (were `EE-RIK` / `SE-ON`;
  ariregister's own subject used `EE-KMKR`, which is the VAT number).
  `registeredAs` is written without spaces when it is all digits once they go
  (`normalise_registered_as`), and with single spaces otherwise (Malta's
  `C 83807`). `CA-CC` (`CA-CORP` until Phase 257) is in
  `register_hops._NO_COUNTRY_ALIAS`: the federal register cannot stand in for
  a provincial number.
- Adding RA codes to `_GLEIF_RA_TO_ORG_ID` **adds FullCheck register hops**
  (`register_hops` derives them from the table) — nineteen more schemes in
  Phase 239, each with its `REG-<country>` alias where the country has one hop.

---

## State owners and STATE_CONTROLLED (Phase 240)

`risk._state_controlled_signals` + `merge_state_controlled`,
`bods/state_bodies.py`, `sources/wikidata.py`, `bods/mappers/ftm.py`. Found by
the Opus 5.5 check (DQ-5): Equinor's three 67% owners and Rosneft's
government owners were all `registeredEntity`, so the signal never fired, and
Equinor's listed owners summed past 200%. Stephen's decisions (24 Sept 2026)
and the things that will be re-derived otherwise:

- **Three classifiers, no name matching.** Wikidata owners through `P279*` to
  ministry / government agency / government / executive branch
  (`_CLASS_ROOTS_QUERY`, cached per class; a business, company or SOE class
  wins over any government class, and "government organization" is not a
  root — SOEs sit under it). FtM `PublicBody` and the `gov.*` topics **except
  `gov.soe`, `gov.igo`, `gov.head`, `gov.religion`** — OpenSanctions tags
  ministries `gov.soe` too, but the topic means an enterprise. And any owner,
  from any source, whose `XI-LEI` GLEIF files as `RESIDENT_GOVERNMENT_ENTITY`,
  read from the Golden Copy mirror (`entity_pages.get_store()`, a local read —
  no mirror, no change): `classify_government_entities()` runs at the three
  places a source bundle is mapped and assessed (`deepen`, `_safe_deepen`, the
  FullCheck hop), copies what it changes, sets `entityType.details` and a
  `transformation` annotation recording what the source typed it, and leaves
  MEIP's verbatim statements alone (`VERBATIM_SOURCES`).
  FINANSDEPARTEMENTET (`549300L0BT3FJTN9MX24`) is the case: a `Company`
  tagged `gov.soe` in OpenSanctions, `STATE_GOVERNMENT` in GLEIF.
- **Wikidata end dates are read** (`P580`/`P582`):
  an owner whose every statement ended is emitted with `endDate` and drawn as
  ended — kept, not dropped. The ownership cache key is `ownership-v2/`.
- **Only owners above the subject count** (`_upstream_entity_ids` from
  `_subject_entity_id`): a state owning one of the subject's subsidiaries, or
  a ministry looked up itself, is not state control of the subject.
- **Grouped in the signal, never merged in the graph.** `STATE_CONTROLLED` is
  in `_STRUCTURAL_SIGNAL_CODES` with `merge_state_controlled` as its collapse
  resolver: it **pools** every source's `evidence.matches` (one per state
  node, so every node keeps its badge) and regroups them by the state's ISO
  code into `state_holdings` — one sentence per state, "Norway, 67% —
  FINANSDEPARTEMENTET (OpenSanctions); Ministry of Trade, Industry and
  Fisheries (Wikidata); formerly …". No identity between the bodies is
  claimed; a party with no country code is its own holding. "Including ended
  relationships" now means a *state* with no current holding, not a body.
- **Post-deploy:** the curated Rosneft (and possibly Ørsted) card may start
  showing `STATE_CONTROLLED` once Wikidata answers — check production and run
  the curated-narrative regen checklist before editing `EXAMPLE_LEIS`.

Tests: `tests/test_state_owners_phase240.py`, on the Equinor and Rosneft
shapes as read from Wikidata, OpenSanctions and GLEIF on 24 Sept 2026.

---

## The LEI's own registration status is not the company's (Phase 242)

`opencheck/lei_registration.py` + `lib/subjectProfile.ts`
(`leiRegistrationChip`, `leiRegistrationLine`). Found by the Opus 5.5 check
(DQ-4): American Foreign Policy Council (`549300W96W2VKSMVDF81`) has been
LAPSED since 19 Oct 2017 and only the SEO entity page said so.

- **Read once, from the anchor.** `_resolve_ctx` reads GLEIF's
  `registration` block off the record it already holds — live API, Golden
  Copy mirror and snapshot all carry it — into `ctx.lei_registration`; a
  curated Open Ownership bundle has none, so the live identifier call fills
  it. It rides on the `subject_profile` event as `lei_registration`, frozen
  with the run, so a saved report says what GLEIF recorded that day.
- **Never liveness.** `register_status` (from `entity.status`) is unchanged;
  `mapper.py`'s comment that LEI status ≠ entity status stands. Nothing here
  reaches `risk.py` or the verdict.
- **Only GLEIF's own dates** (Stephen, 24 Sept 2026). GLEIF has no "last
  validated" field. A lapse is dated by `nextRenewalDate` — the renewal that
  was missed; no other status gets a `since`. `lastUpdateDate` is "GLEIF last
  updated the record", never a validation (AFPC's reads 2026, nine years
  after the lapse).
- **ISSUED is stated, not flagged.** The `context`-tone chip beside the LEI
  (subject card, batch row) renders only when `flag` (status ≠ ISSUED); the
  identity-band row "LEI registration", the MCP `profile`, the batch row's
  `lei_registration` + two CSV columns, and the report's Identifiers table
  always state it. The MCP `summary` and every non-ISSUED sentence say it is
  the LEI record's status, not the company's.

---

## Provenance is checked behaviourally, not by grepping (Phases 229–230)

Liveness is declared in **two** places and an adapter can do one without the
other: `SourceHit.liveness` (the field on the hit) and `provenance.record_*()`
(the recorder, which is what the pipeline resolves and the UI renders, and
which defaults to `stub`). `onrc_romania` set the first and never the second,
so every ONRC card badged real Trade Register rows "Placeholder data — no live
source was contacted" (PR #275); `ariregister` was the same bug in Phase 45.
Both were found by reading live production output.

- **`opencheck/sources/provenance_audit.py` is the guard.** It runs each
  adapter's own probe read path inside a `provenance.recording()` scope with
  the network blocked and counted, and reads the **recorder** — never
  `SourceHit.liveness`, which is the field that made a static check pass for
  the wrong reason. `tests/test_provenance_audit.py` runs the whole registry in
  ~3 s on every PR, and proves it can fail by reintroducing both bugs.
- **A request that leaves an adapter while the recorder is empty is a defect**,
  whatever the upstream would have said: `build_client()` records `live` when
  the client is *constructed*, and an adapter building its own client records
  one explicitly **before** the request (see the comment at
  `ariregister.py`'s call site). Keep that order when writing an adapter.
- **`OFFLINE_COMPARED` is pinned by id**, not counted. A skip and a blocked
  request both read as "no news", so coverage can shrink with nothing going
  red; removing a source from that set is a statement and belongs in the commit
  that made it true. `MIN_REQUEST_TIME_CHECKS` does the same for the block.
- **`BULK_ARTIFACT_FETCHERS` is one table**, read by the AST guard in
  `tests/test_source_probes.py` *and* by the request-time rule. A bulk artifact
  download (ClimateTRACE's GEM CSVs) is a request with no provenance claim to
  make; two lists would mean an exemption true of one check and not the other.
- **`is_stub_bundle()` is the pipeline's rule in one place.**
  `Recorder.resolve(is_stub=True)` short-circuits to stub whatever was
  recorded, so anything grading provenance must pass the same `is_stub` the
  pipeline does — the sweep did not, and an adapter recording `live` and
  returning a stub bundle read "live" there and "Placeholder data" to the
  reader. `check_provenance` separates a stub bundle, nothing recorded at all,
  and the wrong thing recorded; one line used to collapse all three.
- **`probes.skip_reason()` is shared** by the sweep and the audit, and returns
  *which kind* — `credential` or `artifact`. Both mean untested and they are
  fixed in different places.
- **The index tier is warmed before the weekly sweep.**
  `scripts/warm_bulk_stores.py` calls `warm_index()` / `warm_meip_db()` — the
  functions production calls at boot — so the download lands where
  `requires_files` looks. The step is `continue-on-error` and `requires_files`
  stays as the fallback: a failed download skips the probe, and the report's
  "Not exercised for want of a local artifact" section names the
  `expect_liveness` that skip left unevaluated. Before this, `onrc_romania` and
  `meip` skipped every week carrying the one assertion the sweep exists for.
- Design and decisions: `docs/source-health-plan.md`.

---

## Where the regrown files went (Phase 246)

`bods/mapper.py` (11,144 lines), `App.tsx` (3,724) and `routers/lookup.py`
(3,338) had each regrown past their Phase 168 split. The seams, and what will
be re-derived otherwise:

- **Backend.** Every per-source section of `mapper.py` is its own module in
  `bods/mappers/` (one per country, or per source family: `eiti.py`,
  `climatetrace.py`, `sec_edgar.py` …), moved by top-level name with its
  helpers; `mapper.py` keeps GLEIF, the RA/US-state tables and the three
  passthroughs, and re-exports **every** name the modules define, private
  helpers included. `routers/lookup.py` lost the replay cache, gate, flights
  and fold to `opencheck/lookup_replay.py`, the `/expand*` endpoints to
  `routers/expand.py` (its own router, included in `app.py`), `/resolve-national-id`
  to `routers/national_id.py`, and the graph-shape counters to
  `opencheck/graph_shape.py`; `lookup.py` re-exports all of it, and the cache
  and in-flight dicts are the same objects under both names.
- **Patch a name where it is read.** A re-export is a second binding:
  `monkeypatch.setattr(lookup, "_QUEUE_POLL_S", …)` no longer reaches the gate,
  so tests patch `lookup_replay` (and `routers.expand` for a register hop's
  `_fetch_with_provenance` / `_mapper_for` / `assess_*`). The two deliberate
  exceptions call back through the module so the old patch points still work:
  a flight runs `lookup._lookup_pipeline`, and `/expand` runs
  `lookup._lookup_impl`. `fold_lookup_events` imports `LookupResponse` when it
  runs — `routers.lookup` imports `lookup_replay`, never the reverse.
- **Frontend.** `App()` keeps routing, the lookup mutation, mode selection and
  the page layout. The run's state and the handler builder are
  `hooks/useLookupStream.ts` (`reset()` replaces the thirty-setter resets that
  kept missing new fields); the saved copy, saving and the PDF/Markdown exports
  are `hooks/useSavedReport.ts`; the search panel's fields and GLEIF searches
  are `hooks/useSearchForm.ts`, rendered by `components/SearchPanel.tsx`. The
  header and footer are `components/SiteChrome.tsx`, the mode tablist and blurb
  `components/cdd/ModeTabs.tsx`, views and their paths `lib/views.ts`.
- **QuickCheck is lazy like the other five tabs** (`components/cdd/QuickCheckPanel.tsx`),
  and **every lazy mode panel sits inside `ui/PanelBoundary`**: a chunk that
  fails to load (a tab opened on a page served before a deploy) or a panel
  that throws now says so inside its tab instead of unmounting the whole app.
  Wrap a new lazy panel the same way, with `PanelLoading` as its fallback.

---

## PEP signals: one per upstream record, own-role PEPs are context (Phase 247)

`opencheck/pep_merge.py`, called on the cross-check + OpenAleph signals
**before** `_merge_signals` (so `/signalstats` counts the merged number) in
`_lookup_pipeline` and `_build_report`; `routers/expand.py` merges only.
Found by the Opus 5.5 check (DQ-7, DQ-8): Equinor carried 38 `RELATED_PEP`
for 13 people, and Shell's verdict asserted a PEP over nothing but "Possible
name match only" chips. Things that will be re-derived otherwise:

- **EveryPolitician returns OpenSanctions' entity id; OpenAleph's id is that
  id + `.` + 40 hex** (the collection signature). `upstream_record_id()`
  reads both through `sources.lineage.derived_from`. Grouping is
  `(upstream id, normalised related-party name)` — across person statements,
  so the two Anders Opedal nodes share one chip and
  `evidence.subject_statement_ids` (read by `signalScope.ts`) keeps both
  badges. The winner is the highest confidence, ties to the upstream source.
  **Only `RELATED_PEP`** — the sanctions family is untouched.
- **Own-role PEPs** (Stephen, 25 Sept 2026: keep, label, context): when every
  position on the OpenSanctions record is at the subject, the signal becomes
  `RELATED_PEP_SUBJECT_ROLE`, `kind: "context"` — a new code rather than a
  flag on `RELATED_PEP`, so the chip, the graph badge (slate, severity 0), the
  OG card, the narrative label and the verdict all read it correctly by
  construction. Positions come from `positionOccupancies[].post[]` via
  `REGISTRY["opensanctions"].fetch` (cached, one call per record, max 25). The
  organisation is matched by **name on either side of the comma** —
  `no_brreg` writes "Chairman, EQUINOR ASA", `dk_pep` writes "Ørsted A/S,
  board of directors (vice chairman)" — because OpenSanctions holds Equinor
  twice and the positions point at the LEI-less `Organization`. A failed read
  leaves the signal as it was (`pep_role_checked: false`), never a
  degradation.
- **The verdict's "possible" forms apply to name-match clauses only** (PEP,
  related sanctions/export/debarment, offshore leaks, counter-sanctions) —
  not to state ownership, jurisdiction or opacity (Stephen, 25 Sept 2026).
  `VERDICT_TEMPLATE` = 3; bump it again on any rewording.
- **`/person-check` uses `cross_check.match_confidence` too**: a signal's
  confidence is the lower of the rule's and the match's, and an
  uncorroborated one opens "Possible name match only".
- **Curated cards:** Ørsted's and Eesti Energia's `RELATED_PEP` medium chips
  still hold (Julia King; Jürgen Ligi) — re-check after deploy, and run the
  curated-narrative regen checklist, since Ørsted's other six board members
  become context.

Tests: `tests/test_pep_merge_phase247.py`, on the Equinor / Ørsted shapes read
from OpenSanctions and OpenAleph on 25 Sept 2026.

---

## SEC EDGAR asks for the SCHEDULE forms, not SC (Phase 252)

`sources/sec_edgar.py`. Until Phase 252 the adapter found **nothing** for
any US issuer, and production said "answered, no record" every time.

- **The December 2024 XML mandate renamed the forms**: structured filings are
  `SCHEDULE 13D` / `SCHEDULE 13G` (`/A`), legacy ones `SC 13D` / `SC 13G`.
  browse-edgar's `type=` is a **prefix** match, so `type=SC+13G` never returns
  a structured filing. `_STRUCTURED_FORM_TYPES` holds the right pair;
  `_LEGACY_FORM_TYPES` is read only when nothing structured survives, to count
  for the coverage note (`legacy_filing_count` is `None` otherwise).
- **Why it hid**: the tests mocked `SC+13G` URLs returning `SCHEDULE 13G`
  entries — a pairing EDGAR never serves — and the health probe accepted an
  empty answer with a coverage note, which is exactly what the bug produced.
  The probe is now Moody's (CIK 1059556) with `filings` required; the fixtures
  in `tests/fixtures/sec_edgar/` are Moody's real feed and filings.
- **Real filings, first read in Phase 252**: CUSIP is nested
  (`issuerCusips/issuerCusipNumber`), address fields are in the
  `http://www.sec.gov/edgar/common` namespace (13G's block is
  `issuerPrincipalExecutiveOfficeAddress`), and the event date is `dateOfEvent`
  (13D) or `eventDateRequiresFilingThisStatement` (13G), MM/DD/YYYY.
- **13G names reporting persons without a CIK.** One record per reporter is
  keyed on the reporter's CIK, else filer CIK + name (`_reporter_key`) — keyed
  on the filer alone, a joint filing (TCI Fund Management + Christopher Hohn)
  kept one reporter.
- **An exit filing is an ended relationship** (`reports_exit`: 0 shares held):
  `endDate` = the filing's event date, no `share`, or `recordStatus: closed`
  with no date when there is none. A filing below 5% but above zero is carried
  as filed — the holding continues, it has only stopped being reportable.
- **Phase 254: the CIK step failed first for many issuers.** A lookup
  reaches `fetch` only once a CIK is known — from OpenCorporates, else by
  matching the GLEIF legal name against `company_tickers.json`. Two misses:
  EDGAR's conformed names end in a state / country / series tag
  (`MOODYS CORP /DE/`, `ICU MEDICAL INC/DE`, `… /NEW`, `…/ADR` — 552 of 8,004
  titles), and an apostrophe became a space (`MOODY S`). `_edgar_title_key`
  strips the tag from **EDGAR's names only** (never GLEIF's — `A/S` must
  survive) and `_normalise_company_name` drops apostrophes. **A key two CIKs
  share resolves to neither** — the index used to give it to the first title
  in the file (`FIRST BANCORP /NC/` vs `/PR/`, `INDEPENDENT BANK CORP` MA vs
  MI), and the company-search fallback now needs exactly one match too.
  Measured on 420 titles against live GLEIF names: 100 GLEIF records newly
  resolve to the right CIK, none lost, one wrong first-wins match dropped.
  The reporter key's name now goes through the same normaliser too: JPMorgan
  filed a McDonald's 13G as "JPMORGAN CHASE & CO" and its amendment as
  "JPMORGAN CHASE & CO.", and both were kept.
- **Phase 259 (the "SEC EDGAR data quality issues" ticket):**
  - **EDGAR's country codes come from the SEC's table**, in
    `sources/edgar_codes.py` (`EDGAR_CODES`, `edgar_country`). The old map knew
    X1, the states and **X2, which it read as Canada — X2 is Burkina Faso**
    (Canada is Z4, provinces A0–B0). X0 = United Kingdom, so TCI and Hohn are
    GB now. Guam / Puerto Rico / US Virgin Islands keep their own ISO codes;
    Netherlands Antilles (P8) and Unknown (XX) carry a name alone, never a
    stand-in code. A filer that writes the SEC's name ("Delaware") is looked
    up in the same table. `tests/fixtures/sec_edgar/edgar_state_country_codes.json`
    is the published table verbatim; the test fails if a code or name drifts.
  - **Joint filings stay as filed** (Stephen, 28 Sept 2026): one relationship
    per reporting person, no control chain read out of the free-text items,
    and the interest's `details` say "Reported in one joint filing with …;
    holdings in a joint filing can be the same shares reported for each
    person, so they are not added together". `joint_with` rides on each
    filing record.
  - **`NON_EU_JURISDICTION` is one note per lookup.** It is in
    `_STRUCTURAL_SIGNAL_CODES` with `risk.merge_non_eu_jurisdiction` as its
    resolver, which POOLS every source's `evidence.jurisdictions` (so every
    badge stays) and names the sources in `evidence.reported_by`. The MCP
    rows, the PDF/Markdown signal line and the frontend's corroboration count
    (`signalEvidence.signalSourceIds`) read `reported_by`; anything counting
    `source_id` alone would under-count. "Including ended relationships" is
    now per COUNTRY: a jurisdiction entry reached only through ended links
    carries `via_ended_only: true`, and the qualifier survives only for a
    country that no current link, in any source, reaches — Apple's SEC
    EDGAR bundle reached the US through Vanguard Capital Management's
    current holding and still said "(including ended relationships)"
    because The Vanguard Group's exit filing was also US. `/signalstats`
    credits the merged note to its first source only.
  - Form 13F institutional holders are a separate, later phase.

---

## The subsidiary network's BODS, and person identifiers (Phase 255)

`opencheck/subsidiaries.py` + `bods/mapper.py::map_gleif_subsidiaries`, from a
five-network check on 28 Sept 2026 (Shell, Unilever, Quantexa, Moody's, Novo
Nordisk — the Notion ticket *Improve quality of OpenCheck subsidiaries data*).
Things that will be re-derived otherwise:

- **One relationship per parent–child pair.** A child that is both a direct
  and an ultimate child gets one `direct` statement whose details end
  `; also its ultimate consolidating parent` — `ALSO_ULTIMATE` in
  `frontend/src/lib/bodsGraph.ts`, which the graph reads to label the edge
  "Controls (direct + ultimate)"; `test_subsidiaries_phase255.py` fails if the
  two drift. It used to be two statements (221 of 541 were that duplicate).
- **Ultimate-only children get their path.** Their direct parent comes from
  the Golden Copy store first (`_store_direct_parents`, free), then from live
  `/direct-parent-relationship` — at most `_PARENT_LOOKUP_CAP` (25) calls,
  stopping at the first refusal. A parent in the network gets a `child →
  parent` direct edge (local id `{parent}:direct-child:{child}`, the id the
  parent's own network gives it) beside the indirect edge to the head, which
  the graph's rule C hides. A parent outside the network (often a lapsed LEI
  of a merged holding company — Unilever N.V., BG Group) is named in a
  `commenting` annotation on the indirect edge, never drawn.
- **Dates come from GLEIF's relationship records** (`/{kind}-child-relationships`,
  paged like the children): `statementDate` = the RR registration's
  `lastUpdateDate`, interest `startDate`/`endDate` = `RELATIONSHIP_PERIOD`.
- **Children first, enrichment after.** The children calls run alone, then the
  RR calls, then the parent lookups — a Phase 234 discretionary budget spent on
  dates must never cost the network. Enrichment that is refused leaves the
  network whole: it is cached (`complete`) but flagged `enriched: false` and
  trusted for an hour, not a week. A childless network asks for no RR records.
  The cache `shape` is 2; older entries are rebuilt.
- `/subsidiaries` gains `countries` (the jurisdictions rolled up to ISO
  3166-1). The lookup's GLEIF direct children are paged (10 × 100): Shell's
  export lost 5 of 105 to the old single page.
- **Every GLEIF entity statement** with a non-ISSUED LEI carries the Phase 242
  sentence as a `commenting` annotation ("…the status of the LEI record, not
  of the company"); the legal-form label falls back to `legalForm.other` for
  ELF `9999`; nine RA codes with org-id codes and no adapter (MY-SSM, PH-SEC,
  IT-RI, IL-ROC, PA-PRP, LK-DRC, PK-SEC, JP-JCN, MX-RFC) joined
  `_GLEIF_RA_TO_ORG_ID` — no adapter claims them, so no register hop follows.
  The adapter schemes that are not org-id codes (CA-CORP, BR-RFB, SK-RPO,
  RO-ONRC, HK-BRN, US-DE) were left alone: each is a both-sides decision.
  Phase 257 renamed the first three (see below); the other three stay, because
  no org-id code fits the number OpenCheck holds.
- **A person's non-document identifiers are annotations.** BODS keeps
  `personStatement.identifiers` for `{ISO3}-{PASSPORT|TAXID|IDCARD}`;
  `make_person_statement` moves anything else (Wikidata Q-ids, OpenSanctions /
  OpenAleph record ids, SEC CIKs, register person keys) into an `identifying`
  annotation written by `annotations.person_identifier_note` in one fixed
  sentence shape, read back by `person_identifiers_from_annotations` (the FtM
  and Senzing exports) and `personIdentifierNotes` in `lib/annotations.ts`
  (BackgroundCheck grouping, on the same `scheme:id` key). **Read person
  identifiers through those helpers, never `rd.identifiers` alone.**
  Phase 256: the sentence is `Identifier <id> (scheme <SCHEME>; <schemeName>).
  BODS keeps …` (the Phase 255 `<schemeName> identifier <id> (scheme …)` shape
  read "Wikidata Q identifier identifier Q…" and is still parsed, for saved
  reports). A personal tax number filed under an organisation-style scheme is
  rewritten and **kept** in `identifiers` — `annotations.PERSON_TAXID_SCHEMES`,
  today `RU-INN` (12 digits only; 10 is a company's) → `RUS-TAXID`.
- A listing's `operatingMarketIdentifierCode` comes from `listing.OPERATING_MIC`
  (the segment MICs in `VENUES`, from ISO 10383; every other venue MIC is its
  own operating MIC). A venue added to `VENUES` that is a segment MIC needs
  its entry there, or BODS gets the wrong operating MIC.
- **A partial `foundingDate`/`dissolutionDate` is left out**, never completed:
  `make_entity_statement` drops a year or year-month and records the source's
  words in a `transformation` annotation; `annotations.dropped_partial_date`
  reads it back (the consistency check compares at the coarser precision, as
  before). A datetime is cut to its date.
- Annotations that describe a whole statement target `/recordDetails`, never
  `/` (libcove: `annotation_statement_pointer_target_invalid`).
- `map_meip` orders the OECD's statements parties-first; ids unchanged.
- **MCP**: `opencheck_subsidiaries(lei, format, include_declared)` serves
  `/subsidiaries` (optionally the MEIP / EITI / GEM lists, apart and not BODS),
  and `opencheck_export_bods(include_subsidiaries=True)` runs the
  `/export?subsidiaries=true` merge. Default tier, like the REST route.

---

## GLEIF's ISIN file behind /securities, and where the GLEIF budget goes (Phase 258)

`opencheck/isin_index.py`, `opencheck/gleifstats.py`; design in
`docs/securities.md`. Things that will be re-derived otherwise:

- **The table is built on the server** from GLEIF's daily keyless zip
  (`mapping.gleif.org/api/v2/isin-lei/latest`) — at boot when absent, then
  when GLEIF names a newer file (every six hours; fifteen minutes after a
  failure). No release asset, nothing committed. Staged into a scratch table
  and read back `ORDER BY lei, isin`, so the input need not be sorted and
  memory stays ~50 MB; written beside the old file and `os.replace`d.
- **`counts` holds the count on its own** — never derive a count by
  decompressing `chunks` (636,388 ISINs for one LEI).
- **An LEI the table lacks is `total: 0`, not a miss** — the file is GLEIF's
  complete mapping. Only a table that is absent, wrong-schema or older than
  `OPENCHECK_ISIN_INDEX_MAX_AGE_DAYS` sends `/securities` to the Phase 253
  cached live call. `isin_list_source` says which answered.
- **ISIN order, not GLEIF's** (Stephen, 28 Sept 2026): the live API's order is
  unstable; a sorted list keeps pages and saved reports stable.
- **The suite never downloads it**: `conftest.py` sets
  `OPENCHECK_ISIN_INDEX_SYNC=0` and points the path at a file that does not
  exist, so a developer's locally built table cannot leak into tests.
- **Every GLEIF request is counted where it leaves** — the throttled
  transport — by route (`gleifstats.ROUTES`, set by `ClientScopeMiddleware`
  from the path) and by GLEIF endpoint (`ENDPOINTS`, from the URL), with
  `sent` / `http_429` / `refused_held_for_lookups` / `refused_rate_limited`.
  Served as `/signalstats` → `gleif`, with `isins_share` (the Golden Copy
  gate's number), `securities_served` and the table's `isin_index` status.
  Closed vocabularies only: an unknown route, endpoint or outcome is folded
  or dropped, never a new key. A route that calls GLEIF is `other` until it
  is added to `_PATH_ROUTES`.
- **`GleifRateLimitedError.reason`** — `held_for_lookups` when the Phase 234
  reserve refused (nothing sent), `rate_limited` in the penalty box or when
  the budget ran out; `gleif_throttle.unavailable_reason(exc, status=)` maps
  any failure to the three reasons. `/securities` and `/subsidiaries`
  (`unavailable_reason` + a `degraded_detail` naming the cause) both read it.
  Share cards say nothing about GLEIF to a reader — a refused teaser name
  renders the LEI-only card — so for them the counter is the whole record.

---

## Watchlist robustness, schema versions and backups (Phase 260)

From the Opus 5.5 check (C-M5, C-M6, C-L5). `opencheck/watchlist.py`,
`routers/watch.py`, `opencheck/sqlite_schema.py`, `opencheck/backups.py`,
`scripts/restore_backup.py`; operator's page `docs/backups.md`. Things that
will be re-derived otherwise:

- **The OpenSanctions backlog drains oldest first** (`pending[:OS_MAX_VERSIONS_PER_TICK]`),
  and the watermark moves past a version only once it was read or recorded
  as a gap. The old `[-12:]` slice skipped everything older than the newest
  twelve after an outage, silently. A failed download stops the tick where
  it was; a remaining backlog (`os_backlog`) makes the next tick read again
  without waiting for the three-hour interval.
- **A version that cannot be read is a gap, answered by a catch-up**:
  versions that aged out of `versions.json` (it holds ~100, ~25 days) before
  they were read, or a listed delta that answers 404. The gap is recorded
  (`meta.opensanctions_gaps`, `os_gaps`) and every watched LEI is queued on
  `TIER_CATCHUP` — an entry only when the re-run finds a difference, and a
  real trigger replaces a pending catch-up in `enqueue` rather than being
  folded into it. The feed, `lib/watchlist.ts` (`tierChip`,
  `triggerSentence`, `tierSentence`) and the page all word it.
- **No SQLite on the event loop.** Every `/watch` route body calls the store
  through `_db()` (`asyncio.to_thread`), and `rerun`, `tick` and `baseline`
  do the same (`_mirror_facts`, `_write_rerun`). The store waits up to 30 s
  on a write lock the mirror-refresh hook holds; on the loop that froze the
  server. `test_a_locked_store_does_not_freeze_the_event_loop` holds a real
  `BEGIN EXCLUSIVE` from another thread and measures the loop.
- **`PRAGMA user_version` on both files** via `sqlite_schema.migrate` and
  each store's `MIGRATIONS`. Version 1 = the shipped schema, so a pre-260
  file is stamped and unchanged. Append a `Migration` to change a schema;
  never edit a shipped step. A newer file is refused
  (`SchemaTooNewError` → 503 on the routes).
- **Backups go to a PRIVATE repo, encrypted** — never the public
  `StephenAbbott/opencheck` releases: saved reports are unlisted
  capabilities and a watchlist says what someone watches. `check_private()`
  runs before every upload. The file is the online-backup copy,
  integrity-checked, gzipped, sealed in 1 MiB AES-GCM chunks (nonce = prefix +
  counter + last flag, so truncation fails), decrypted and re-checked before
  upload. "Due" is read from the newest asset on the release, so deploys
  neither reset nor skip it. `/watchstats.backups` carries dates and errors,
  never the repository or token. The passphrase setting is named
  `backup_passphrase_secret` so `secret_scrub` redacts it.

---

## The output data dictionary is generated, and a new output key must be described (the data-dictionary ticket)

`opencheck/data_dictionary.py` renders `docs/data-dictionary.md`;
`scripts/generate_data_dictionary.py --check` runs in the drift-checks
workflow beside the OKF check. Things that will be re-derived otherwise:

- **Do not hand-edit `docs/data-dictionary.md`.** Regenerate it
  (`uv run python scripts/generate_data_dictionary.py` from `backend/`)
  after any change to a response model, `RiskSignal` / `DegradedSource`, a
  degradation reason or check label, an export writer, an MCP tool's return
  dict or the registries below — CI fails on a stale file.
- **A field's words live beside the field.** The API tables are read from
  the source with `ast`: `Field(description=)` first, else the `#:` (or `#`)
  comment block directly above the field. Models in
  `data_dictionary.STRICT_MODELS` must describe every field
  (`test_data_dictionary.py`); a new model in a documented router renders
  with whatever comments it has — add it to `API_MODELS` and, once every
  field is described, to the strict set.
- **Any key the BODS v0.4 schema does not define is an extension, and is
  registered in `EXTENSIONS`** (where it sits, what it means, an example,
  where it came from) before it ships — prefix or no prefix. The conftest
  mapper guard reads every yielded statement against the vendored schema
  (`tests/_bods_schema_keys.py::non_schema_keys`: `$ref` by `$id` URN,
  combinators and `then`/`else` flattened, the union of what BODS allows at
  each place) and fails a key nothing registers; a string literal starting
  `opencheck` anywhere in the package fails the suite too. Until the
  post-deploy check of 4 Nov 2026 the guard read the prefix only, and
  production carried `legalFormLabel`, `primaryIndustryCode`, `formerName`,
  `identityVerification` and `companiesHouseFiling` undocumented, plus the
  Slovak PEP's `politicalExposure.details.type` (not a v0.4 field — now a
  `reason`). **`sample_bundle()` carries every registered extension**
  (`test_the_sample_bundle_carries_every_registered_extension`), built with
  the real helpers that write each one, so a new extension needs a line
  there too. **The motivation table is checked against the code**:
  `motivations_written()` scans the package for the motivations it writes,
  and `MOTIVATION_WORDS` must say `NOT_WRITTEN` for exactly the others.
- **A new export column or row key needs a sentence in
  `COLUMN_DESCRIPTIONS`** — the bods-gql dataclasses, `batch.CSV_COLUMNS`,
  and the Senzing / FtM / AML AI keys the writers produce for
  `sample_bundle()`. An undescribed one is `UndescribedColumnError`, never a
  blank row. A key a writer stops producing is simply no longer rendered.
- **The CSV, BigQuery and AML AI zips carry `DATA-DICTIONARY.md`**
  (`render_zip_dictionary(family)`), and `LICENSES.md` links the page; both
  read the same descriptions, so there is nothing to keep in step.
- MCP keys are harvested from the tool bodies (`_KeyHarvester`: a returned
  dict literal, a name assigned one plus `name["k"] = …` / `.update({…})`,
  and one hop into `mcp.shaping` or `owners`). A tool whose answer is a
  model dump the harvester cannot follow gets a sentence in
  `MCP_RESPONSE_NOTES` instead of a key list.

## A statement names its source by id, and a miss is loud (Phase 267)

`opencheck/bods/source_ids.py`. Every licence decision about a statement —
RDF `bods:license`, Senzing `DATA_LICENSE` / `ATTRIBUTION`, a FullCheck
network's `contributing_source_ids` and `LICENSES.md` — needs the adapter id
behind it. Until Phase 267 it was recovered by matching `source.description`
(a display name) back against the registry, and a miss returned an empty set
with no trace. It missed on every OECD-UNSD MEIP statement (Shell's export on
30 Sept 2026 shipped one Senzing record without a licence), and any edit to a
display name in `SOURCE_NAMES` would have orphaned every statement already
stamped. Things that will be re-derived otherwise:

- **`_source_block` writes `opencheckSourceId`** beside `description`. It is a
  BODS extension field: v0.4's Source object is open, and libcovebods lists it
  among additional fields, not errors (Stephen, 30 Sept 2026 — chosen over an
  annotation per statement or a frozen alias table).
- **Read the id through `source_ids_of` / `source_id_of` /
  `contributing_source_ids`**, never `source.description`. Order: the stamped
  id when it is a REGISTRY id (an unregistered id such as `bods_gleif` has no
  licence row, so it falls through); then the description, for statements
  stamped before Phase 267 that saved reports and caches still hold; then
  `_LEGACY_DESCRIPTIONS` (the OECD's MEIP description). Nothing else.
- **A miss is loud** (Stephen, 30 Sept 2026): a warning once per distinct
  description, and the export routes count unattributed statements once per
  request (`record_unresolved(bods, "export" | "export_network")`) as
  `/signalstats.unresolved_sources` — `surface|reason`, reasons `no_source` /
  `unrecognised`, closed vocabularies only. Anything but zero is worth a look.
- `test_source_ids_phase267.py` round-trips every REGISTRY id through the
  stamp **and** through the description alone, and fails if two sources share
  a display name. Renaming a display name is now safe; adding a source needs
  nothing new here.
- `consistency.source_id_of` (lineage) reads the stamped id first too.
  **Left as they were:** `subject_identity.py`, `reconcile.py`,
  `liveness.py` and `rdf.py`'s anchor check still compare descriptions — to
  prefer the GLEIF statement or to label a row, not to decide a licence.

## A register number can be the subject (Phase 290)

`GET /lookup-register?scheme=&id=`, `/lookup-register-stream` and the MCP
tool `opencheck_register_lookup(scheme, id)` run due diligence on a company
with no LEI — most UK LLPs, most laundromat vehicles anywhere — anchored on
its number on a national register. One register read (the hop that owns the
scheme, `register_hops.hop_for`), then the same screens, risk engine, verdict,
profile and knowability the LEI pipeline runs. Things that will be re-derived
otherwise:

- **A subject reference is an LEI or `SCHEME:id`** (`GB-COH:OC346224`),
  everywhere a `lei` / `subject_lei` string names the subject:
  `subject_profile.subject_statements` / `build_subject_profile`,
  `subject_identity`, `knowability.chain_for_lei`, the three screens'
  `subject_lei=`, `shaping._subject_identifiers`. `subject_keys(ref)` is the
  one place the reference becomes identifier-merge keys: the scheme key, the
  mappers' `REG-<country>` fallback and the `JUR:<country>:` bare-number key
  — so a Companies House `GB-COH` statement and OpenAleph's `REG-GB` one
  are one subject. A `REG-` alias in the reference resolves to the country
  too. The pipeline always builds the reference from `_register_anchor`'s
  canonical scheme and `hop.normalise`d number (`register_subject`), so one
  spelling is one replay key.
- **The replay cache, the flight, the gate and the lookup budget are shared.**
  `lookup_replay._run_flight` picks `_register_lookup_pipeline` when the
  subject key has a colon; an LEI never does. `fold_lookup_events` reads
  `register_done` as it reads `gleif_done`. `RegisterLookupResponse` is
  `LookupResponse` with `lei: None` and `scheme` / `id` — every reader of a
  `LookupResponse` reads it unchanged.
- **The subject's own name is screened by name.** No LEI means no LEI-keyed
  OpenSanctions or OpenAleph record of the subject, so
  `assess_cross_source_names(..., subject_lei=ref, screen_subject=True)`
  screens the subject's names once, outside the related-party cap, with the
  subject-level code (`_SUBJECT_CODE`: `SANCTIONED`, not
  `RELATED_SANCTIONED`), anchored on `evidence.statement_id` with
  `evidence.subject: true` — the arrangement `icij_check._subject_targets`
  already had. Without `screen_subject` (the FullCheck hop) a register
  reference just excludes the subject, as an LEI does.
- **What a GLEIF anchor would add is said as absent, never faked:** no `lei`
  in `derived_identifiers`, no `listing` event, `lei_registration` null, and
  the MCP summary says "no LEI — anchored on the register, the company itself
  screened by name".
- **A register that publishes no name is said, not hidden.** KvK's open
  data carries no names (the LEI path gets one from GLEIF; the hop from the
  PSC filing), and the mapper emits nothing without one. The route and the
  tool take an optional `name` for exactly that, handed to
  `pass_legal_name` registers as the hop hands them the filing's; a nameless
  answer records a `source_read` degradation so the verdict reads incomplete
  rather than clean. The flight key carries the name after `#`
  (`_NAME_SEP`), never the subject reference. The register's own 404 is a
  404 of ours, not a 502 (follow-up, 5 Oct 2026).
- **`opencheck_search` candidates carry `identifiers: [{scheme, id}]`** —
  the LEI as `XI-LEI` plus every register number a hop exists for, mapped
  from the hit's derived keys through `RegisterHop.derived_key`; a key no
  tool can act on is left out, so every row is a next step. `mcp/guard.py`
  `TOOL_TIERS` must name every tool that runs a pipeline; a tool missing
  from it spends only the default request tier.
- **`/search` is ranked across sources, not grouped by source (Phase
  292).** `opencheck.search_rank.rank_hits` orders every hit by a match tier
  measured from the QUERY's side — `exact` (`org_comparable_name` or its
  despaced form), `same_name` (equal `org_name_residue`), `all_tokens`,
  `distinctive_tokens` (query-directed; NOT the symmetric
  `distinctive_token_agreement`, which would pass ":-) INVEST AS" against
  "Metastar Invest"), `fuzzy` — then register status read from the hit's
  `summary` segments (unrecognised ranks with live, never guessed), then
  LEI, then similarity, then original order. The web picker does not read
  `/search` (it queries GLEIF directly), so this orders the REST response
  and the MCP tool. `opencheck_search` cuts at `limit` (default 15, max 50)
  and says so with `total`/`truncated` — a silent cap is the Phase 279
  defect. A new adapter whose summary prints a status label the
  vocabularies in `search_rank` do not know ranks it with live.

## GLEIF Legal Entity Events in the BODS (Phase 305)

`opencheck/bods/gleif_events.py`, read by `_gleif_entity_statement`. Stephen's
decisions (8 Oct 2026) and the measurements behind them (7 Oct 2026 Golden
Copy), which will be re-derived otherwise:

- **GLEIF no longer fills `entity.expiration`** — null on all 254,762
  INACTIVE records in the mirror and on the live API. Before this phase no
  GLEIF statement carried a `dissolutionDate`. An `expiration.date` GLEIF
  does give still wins.
- **`dissolutionDate` comes from the latest COMPLETED event in
  `TERMINAL_TYPES`, and only when `entity.status` is INACTIVE.** The status
  gate is the rule, not a precaution: 2,825 ACTIVE records carry a completed
  merger (the acquirer's side), 456 an absorption, 864 a dissolution. An
  IN_PROGRESS or withdrawn event never sets it. 253,926 of 254,762 INACTIVE
  records are dated; the 836 left have no completed terminal event with a date.
- **The calendar day is `event_day`, not a `[:10]` trim.** GLEIF stores the
  filer's local midnight as UTC (22:00Z 319k, 23:00Z 210k, 18:30Z 58k,
  16:00Z 53k); a UTC time at or after 12:00 is the next day. Westlake
  Pharmacy Services: GLEIF `2024-10-24T22:00:00Z`, Companies House 25 October
  2024. The watchlist feed words events with the same rule (`event_day` in
  `routers/watch.py`, `eventDay` in `lib/watchlist.ts`, one case table pinned
  on both sides by `test_gleif_events.py`). Never trim an event timestamp.
- **One `commenting` annotation per material event, any status** — every type
  except `EXCLUDED_TYPES` (address and other-name changes; the watchlist's
  `CORPORATE_EVENT_EXCLUDED` is the same object). The sentence states type,
  status and day, with GLEIF's exact timestamp beside it; the
  `gleifLegalEntityEvent` property carries GLEIF's fields plus `effectiveDay`.
  Target: `/recordDetails/dissolutionDate` for the event that dated it,
  `/recordDetails/name` for a legal name change (v0.4 names are plain
  strings, so a dated name is impossible), `/recordDetails` otherwise.
- **The watchlist absorbs the newly read date once.** Snapshots carry
  `dissolution_reading` (2); a baseline without it, with no date, compared
  with a date on or before the day it was taken, is not a change. Bump it if
  the reading changes again.
- Event type/status words live in `gleif_events.EVENT_TYPE_WORDS` /
  `EVENT_STATUS_WORDS`; `routers/watch.py` re-exports them and
  `lib/watchlist.ts` keeps a copy the test parses.


## Every dated claim names its own record (Phase 313)

From the BODS dates audit (Notion "📆 Audit of dates captured across
OpenCheck", 9 Oct 2026; `docs/dates.md`). Things that will be re-derived
otherwise:

- **A GLEIF Level 2 edge is dated by its relationship (RR) record**, never by
  the other party's Level 1 record. `GleifAdapter._attach_relationship_records`
  puts `direct_parent_relationship` / `ultimate_parent_relationship` /
  `direct_child_relationships` on the bundle — Golden Copy mirror first
  (`_store_relationship_records`, accepted only when it names the same parent
  and still stands), then live `/{kind}-parent-relationship` and
  `/direct-child-relationships` inside `gleif_throttle.discretionary()`. Any
  refusal or failure leaves the edge on the reporter's own Level 1 date (the
  subject for a parent edge, the **child** for a child edge). Every Level 2
  relationship goes through `_gleif_child_relationship`; `statementId`s did not
  move. A new GLEIF test that mocks `/direct-parent` with pytest-httpx must
  also mock (or 404) `/direct-parent-relationship`.
- **A mapper never runs outside `mapping_provenance`.** Outside it,
  `_source_block` reads `STUB_PROVENANCE`: no `retrievedAt`, and
  `statementDate` falls to today however live the fetch was.
  `test_phase313_dates.py::test_every_mapper_call_runs_inside_a_provenance_scope`
  AST-scans the package (bods/ excepted) and fails on a new unscoped call; the
  one allowlisted site only counts statements. A function opening its own
  `recording()` under a caller's must forward the observations
  (`subsidiaries._build_with_provenance`).
- **ClimateTRACE's statements are GEM's, dated by GEM's release.**
  `_write_gem_release` keeps the dated GCS filename in `data/gem/release.json`
  (the local CSV path drops it); `gem_release()` reads it, or the zip member
  name; `_declare_gem_snapshot` records it, so the bundle resolves `snapshot`
  and the probe expects `snapshot`. The GEOT artifact is declared by its
  `meta.generated` day, never its month-only `release` label.

## Two clocks on `Provenance`, and statements built in scope (Phase 314)

Phase B of the dates audit. Things that will be re-derived otherwise:

- **`retrieved_at` is OpenCheck's clock; `source_as_of` is the source's.**
  `provenance.record_snapshot(*, retrieved_at=, source_as_of=, detail=)` is
  keyword-only so the two cannot be swapped by position. `retrieved_at` is the
  download / build / refresh time (`meta.built_at`, the asset download, the
  mirror's `refreshed_at`; a file's write time only for a file OpenCheck
  itself downloaded or built, never a git checkout) and is the only thing
  `_source_block` writes as `retrievedAt`. `source_as_of` is the register's
  cut (extract date, monthly cut, Golden Copy watermark, GEM release, OO
  `publicationDate`) and is `_statement_date`'s second tier, ahead of
  `retrieved_at`. `resolve()` takes the oldest of each separately. Read either
  from an index's meta with `provenance.index_meta(conn)` /
  `provenance.parse_moment(value)` — never guess one.
- **New bulk builders persist the cut.** `extract_bce.py` keeps KBO's
  `meta.csv` verbatim (`SnapshotDate` is day-first); `build_edr_ukraine_index.py`
  stores `export_date` from `UO.xml`'s ZIP timestamp (override
  `--export-date`); `extract_cyprus.py` takes `--release-date`. Each writes
  `built_at`. A DB built before this still loads and declares a retrieval with
  no cut.
- **A mapper's output is consumed inside `mapping_provenance`.** Most mappers
  are generators: `bundle = mapper(raw)` in the `with` block builds nothing,
  and draining it after the block maps every statement under the stub default.
  That was live in `/deepen` and the lookup deepen pass for 41 sources until
  this phase. `test_phase314_provenance_clocks.py::test_every_mapper_call_is_consumed_where_it_is_made`
  requires each mapper call's parent node to be a call (`list(...)`,
  `unique_statements(...)`), and the conftest mapper guard flags a generator
  created under a real provenance and drained under the stub.
- **The conftest guard also fails a snapshot/curated statement dated today.**
  A bulk adapter that reaches tier 4 of `_statement_date` declared neither
  clock. A test fixture that genuinely builds its index today must set a cut.
- **The `eiti` organisation match is a snapshot** (`meta.generated`), whatever
  the live revenue calls do, and its probe expects `snapshot`.
- **Frontend:** `SourceLiveness.source_as_of` is optional; `dataAsOf()` in
  `LivenessBadge.tsx` (cut, else retrieval) drives the chip date and the
  `STALE_AFTER_DAYS` check, and the tooltip names both dates.

## Sources date their own claims (Phase 315)

Phase C of the dates audit. Things that will be re-derived otherwise:

- **Pass a source's own date with `record_date()` / `latest_record_date()`**
  (`bods/statements.py`): a full ISO day only, and `None` for a date after
  today. Local formats (epoch ms, `DD.MM.YYYY`) go through the mapper's own
  helper first.
- **Only record-level dates.** A last-modified stamp, the latest filing, or
  the declaration that names the party. Never a periodic declaration that a
  later register change can postdate — that is why Companies House's
  `confirmation_statement.last_made_up_to` and CRO's `last_ar_date` are not
  used (CRO's name changed after its last AR on the record checked).
- **FtM: each record its own `last_change`** — subject, nested party and edge
  entity separately; `last_seen` is a crawl. OpenAleph has none.
- **Single-snapshot mappers state the cut**: `map_asp_moldova`,
  `map_apr_serbia`, `map_onrc_romania`, `map_eiti_soe` and
  `map_eiti_assessment` are `dated_by_cut(_map_x(bundle), bundle[cut])`
  wrappers; the inner `_map_x` holds the mapping (re-exported from
  `bods/mapper.py`, as `test_mapper_modules` requires). The ONRC and EITI SOE
  bundles carry their cut (`export_date`, `source_snapshot`) for this.
- **CRO's extract date is held in memory, not the response cache**
  (`CroAdapter._extract_modified`): a cache read records `cached` and would
  downgrade the record's own live fetch.
- **PRH reads both YTJ shapes.** v3 returns `mainBusinessLine` as an object
  and `companyForms` as a list; the mapper took the first as a list and 500'd
  in production until this phase. CRO's CKAN types `nace_v2_code` as a
  number: `str()` every CKAN field before `.strip()`.

## The BODS quality sweep (Phase 316)

`opencheck/bods_quality.py` + `scripts/bods_quality.py` +
`.github/workflows/bods-quality.yml`; see `docs/bods-quality.md`. Things that
will be re-derived otherwise:

- **It reads production, not the pipeline**: `/lookup?refresh=true` for the
  findings golden set and `/deepen` for every probe subject `/deepen` can
  address (`deepen_subjects`). The defects it exists for only showed there.
- **Adding a check**: a `Finding(check, severity, source_id, message,
  statement_id)` in `check_statements`, documented in the module docstring and
  the doc's table, with a test in `tests/test_bods_quality.py`. `fail` means
  the statement is invalid or false; a known backlog is `warn`.
- **`cut_as_retrieval` needs a declared absence of a cut** (`no_cut`, from
  `source_liveness` with no `source_as_of`): a date-only build stamp beside a
  separate cut (EITI SOE) is not the defect.
- **Report → release `bods-quality-latest`** (json, md, 26-run history). The
  weekly Claude triage task reads it on Tuesdays and files Notion tickets; it
  never pushes. If the asset names change, change the task's prompt too.
- **GitHub runs this repo's Monday crons hours late** (13:37–17:16 UTC for
  07:30–08:30 slots, Aug–Oct 2026). Anything reading a Monday report waits
  until Tuesday.
- **BODS v0.4 `address.country` is a jurisdiction object** — build addresses
  with `_addr(type, text, code)`, never `{"country": "XX"}`.


## Ended relationships close, by one rule (Phase 317)

Dates-audit Phase D; see `docs/dates.md#ended-relationships-phase-317`. Things
that will be re-derived otherwise:

- **The rule is in `make_relationship_statement`**: `record_status="new"` with
  every interest's `endDate` ≤ today becomes `closed` (stable `recordId`, varied
  `statementId`). Mappers do not decide it; they put the `endDate` on every
  interest. A future `endDate` stays open. Closing with no date is still the
  caller's job (`record_status="closed"`, the CAC rule).
- **Ownership yes, officers no** (Stephen, 9 Oct 2026). Ended ownership/control
  is emitted, never dropped: OC network (an ended edge's local id gets
  `/ended/<date>` so a later holding is a new record), ARES `former_owners`
  (`datumVymazu`, local ids prefixed `former-owner-` so current owners' IDs are
  unchanged), NZ, RPVS, SEC, Wikidata, Estonia. Officer/board lists — CH
  officers, OC officers, brreg `fratraadt`/`avregistrert`, ARES directors — stay
  serving-only (Phase 192). `tests/test_phase317_lifecycle.py` pins both; change
  the scope on purpose, not by removing a `continue`.
- **Entry date as `startDate`** (ARES `datumZapisu`, UR `registered_on`) carries
  `annotations.entry_date_as_start(register, field)`.
- **Another publisher's clock is a `commenting` annotation**: OC
  `company.source.retrieved_at` on the subject's `/source`; Wikidata P813 on the
  owner edge's `/statementDate`.
- **Never patch another publisher's statements.** The stored Open Ownership
  bundles are OO's, verbatim; `bods_quality` holds provenance warnings only to
  statements whose publisher name starts "OpenCheck". Re-mapping OO bulk rows
  (`mapper._oo_republish`, used by the unregistered `bods_gleif`/`bods_uk_psc`
  adapters) publishes OpenCheck's own statements: new `statementId`, OO's
  `recordId`, OpenCheck's publication/source blocks, a comment naming the OO
  statement.

## Which filing declared a PSC (the declarant-and-filing-provenance ticket)

`bods/ch_filings.py`, `CompaniesHouseAdapter._filing_history`,
`frontend/src/lib/filingProvenance.ts`; `docs/dates.md` § "Who declared it".
Stephen's decisions (3 Nov 2026) and the things that will be re-derived
otherwise:

- **An annotation, never the `source` block.** One `commenting` annotation per
  event (notification → `/recordDetails/interests`, cessation →
  `/recordDetails/interests/0/endDate`) with `url` = the filing's document and
  the `companiesHouseFiling` extension property; `source` stays the register
  record. Annotations are outside the content-addressed digest.
- **Every company in the bundle with PSCs**, one paged call each
  (`category=persons-with-significant-control,incorporation,confirmation-statement`,
  cache key `…/filing-history-psc`). The graph-first prefetch reads it only
  after the PSC list it warmed has items. Filing history counts in
  `total_count`, not `total_results` (`_list_total`). A failure is
  `{"opencheck_unavailable": reason}`, never cached, never a degradation.
- **Date and name, never date alone** (Monzo's PSC02 of 6 April 2016 names
  another partnership); LLPs file `LLPSC0n`; one unique near match (legal form
  changed since, middle name left off) is accepted. Then the incorporation
  filing (`notified_on` = creation date) and, for a notification before
  26 June 2017, the first CS01/LLCS01 made up to on or after it (PSC changes
  went on the confirmation statement until then), else `none` — said, never a
  signal, and only from a history read whole.
- **Declarant is always `company`**: Companies House publishes no presenter.
- The frontend copies `FILING_PROPERTY` and the match words; `test_ch_filings.py`
  parses `filingProvenance.ts`. A CH walk test that mocks the register must
  mock the filing history for each company with PSCs
  (`test_ch_psc_recursion._mock_filing_history`).
- **Other registers** (sweep in `docs/dates.md`): only GLEIF publishes
  something not yet carried (`corroborationLevel`, `managingLou`).

## Retrievals are moments; the dates guide is linked (Phase 318)

Dates-audit Phase E plus the one warning the Phase 317 post-deploy sweep found.

- **Index builders stamp `meta.generated` / `built_at` to the second, in UTC.**
  `source.retrievedAt` is a date-time, so a bare day publishes as midnight —
  which is what a cut published as the download looks like, and the sweep's
  `cut_as_retrieval` flags it. `build_eiti_index.py` now writes
  `_stamp(started)` (the crawl's start; for `--from-dir`, the oldest page's
  mtime). Copy that pattern in any new builder.
- **The EITI crawl needs a User-Agent** (`HEADERS`): EITI's Cloudflare zone
  403s urllib's default. Pages are retried with backoff.
- **Refreshing the EITI index**: check the US bucket is unchanged (else rebuild
  `build_eiti_us_ein_index.py`, which needs EDGAR) and the ZM bucket (the
  `eiti_zambia` TPIN join). The 9 Oct 2026 refresh added 41 keys (CD 34, CM 7),
  removed none, and picked up 21 Mozambique 2022 organisation ids EITI had
  regenerated.
- **A snapshot read on the day the sweep runs is `bulk_dated_today`** — the
  check cannot tell a harvest today from a mapping-time fallback. Sweep a
  refreshed index from the next day.
- **`docs/dates.md` is linked from /about** (the BODS spine card and the
  reading list), with the standard's dates guidance at the pinned 0.4.0 URL;
  `BehindTheScenesPage.test.tsx` pins both.

## Three bugs, one phase: deepen_top=0, the retry's provenance, lazy chunks (Phase 331)

Stephen's decisions (14 Oct 2026): always deepen the anchor; say on the page
that the verdict predates a retry; build stale-build detection in the same
phase. Things that will be re-derived otherwise:

- **The GLEIF anchor is deepened past any cap.** `_select_deepen_pairs`
  carves out `("gleif", ctx.lei)` beside the registers and the stored OO
  bundles. At `deepen_top=0` a company with no register record had no
  subject statement: `subject_profile` came back empty and the FATF / EU /
  non-EU checks read no jurisdiction — a clean screen that never ran. The
  anchor's fetch is the one the lookup already made, so it costs a map.
- **A dispatched source runs through `_run_source` and is read by
  `_source_outcome`** (`routers/lookup.py`) — in the pipeline *and* in
  `/lookup-source`. The retry used to await the coroutines with no
  provenance scope and never `_stamp` a hit, so every retried result read
  `stub` with no `retrieved_at`, and it had no stored-bundle fallback. Never
  give the retry its own copy of either again. `LookupSourceResponse` carries
  `error_type` and `source_liveness` (the run's per-source shape);
  `tests/test_phase331_lookup_source.py` pins retry ↔ run parity per
  liveness kind. A stored-bundle fallback after a live **error** now records
  the bundle's provenance in `source_liveness` (it recorded the failed
  attempt's stub before), matching the hit.
- **The frontend merges the retry's liveness** (`lib/sourceRetry.ts`,
  `mergeRetryLiveness`) so the chip describes the retry, and names the
  retried sources under the verdict (`retriedSinceRunNote`,
  `VerdictStrip retriedNote`): the verdict, `degraded_sources` and coverage
  are the run's and are not recomputed.
- **Every lazy part is `lazyWithRetry`** (`lib/chunkLoad.ts`): one more
  attempt after 1.5 s, at a cache-busted copy of the URL the browser's error
  names (a browser may answer the same specifier with the remembered
  failure). Only a chunk-*load* error is retried. Use it for any new
  `React.lazy`, and wrap the site in `ui/PanelBoundary` — `kind="part"
  compact` for something that is not a mode tab (the person report, the two
  lazy graph sites). The boundary words a chunk failure and a render error
  differently and never blames a deploy for a render error.
- **Stale-build detection** (`lib/buildVersion.ts`, `ui/NewVersionBanner`):
  the Vite plugin `versionManifest` writes `dist/version.json` naming the
  **entry chunk** (`{"entry": "assets/index-<hash>.js"}`); the page compares
  it with its own `<script type="module">` src. The entry's hash covers every
  chunk name it can load, so it changes exactly when a lazy chunk may have
  gone — not on a backend-only deploy that rebuilt the same frontend. Checked
  on return to the tab, every ten minutes while visible, and after a chunk
  gives up; a failed or HTML answer says nothing. Nothing runs in dev (no
  `version.json`, no hashed entry script).
- **`e2e/chunk-failure.spec.ts` breaks the chunk on purpose**: one 502 then
  the real file (retried, tab opens, two requests), and a permanent 404 with a
  newer `version.json` (tab says OpenCheck was updated, the page and the
  other tabs survive, the banner shows). The smoke spec cannot see this — one
  build, so the hashes always agree.

## Institutional shareholders from Form 13F — never ownership (Phases 333–334)

`scripts/build_form13f_index.py` + `.github/workflows/refresh-form13f-index.yml`
(the index, weekly-if-new, release `form13f-index`) and `opencheck/form13f.py`
(the read); design and measurements in `docs/form13f.md`. Stephen's rule
(14 Oct 2026): **a 13F filer is an investment manager with discretion, not a
beneficial owner.** Things that will be re-derived otherwise:

- **Not a source.** Not in `REGISTRY`, no hit, no BODS, no graph node, not in
  coverage, never a `DegradedSource`. One lookup event, `form13f`, after the
  sources settle and before `subject_profile`, folded as recorded into
  `LookupResponse.form13f`. `tests/test_form13f.py` fails if a risk, verdict,
  screen, BODS, narrative, source or timeline module imports `form13f`, and a
  pipeline test checks a payload naming a sanctioned bank changes no signal,
  verdict, degradation or statement.
- **Never totalled** — positions overlap (a combination report includes
  managers that also filed). **Never repaired** — a value in thousands shows
  shares only; transposed or wrong-CUSIP rows are left out and counted.
- **Wording**: every sentence passes `BANNED_VOCABULARY` (owner, owns, owned,
  beneficial, stake, control) except `DISCLAIMER`. The heading is
  "Institutional shareholders" (Stephen).
- **The percentage has three gates** (not an ADR, one listed class, a
  `dei:EntityCommonStockSharesOutstanding` fact within 100 days, from the CIK
  the SEC EDGAR source resolved) and always travels with its basis sentence.
- **The SEC data sets are cut by filing date**, not period: read the latest
  two, take the newest set's commonest period. The newest zip moved directory
  in Sept 2026 — links are read off the listing page, never built. The
  workflow needs the `OPENCHECK_EDGAR_CONTACT_EMAIL` secret (the SEC refuses
  datacentre requests without a contact address).
- **Debt and stray CUSIPs**: only equity CUSIPs (issue number = two digits)
  reported by ≥ 10 managers are listed; the rest are counted.
- **The page (Phase 336)** reads only the frozen event, so it renders on a
  saved report too (Securities, which fetches, does not):
  `InstitutionalShareholdersSection` under Securities on QuickCheck, the words
  in `lib/form13f.ts`. Collapsed = the largest manager per security; opened =
  twenty. The disclaimer, caveat and attribution are always visible. The
  frontend `BANNED_VOCABULARY` is parsed by `tests/test_form13f.py` — change
  both together.

## Records compared — the one observation the consistency check makes (Phase 337)

Phase D of the record-consistency plan (Notion: *Semantic Discrepancy & Conflict
Flagging*), built after the 15 Oct 2026 reading of `/consistencystats` met the
gate agreed in advance (two weeks of persisted traffic, 41,100 lookups). The
rules, each a decision Stephen took and not to be reopened:

- **One `RECORD_CONSISTENCY` signal per lookup, `kind="context"`, about the
  subject.** `consistency.build_signal` reads the referent group the subject's
  statements fell into (`subject_identity`), never an owner's. Keyed in
  `_merge_signals` on `(code, "opencheck", subject)`. Never a risk chip, never
  in a verdict risk clause (`test_consistency_phase337` pins it), never on the
  share card (by `kind`), never a graph badge (`signalScope.ts` stays
  `RELATED_*`-only; the evidence uses keys the badge map does not read:
  `items[]`, `subject_statements`).
- **What is said is what the counters proved.** `consistency_allowlist.py` is
  generated from a named reading (`READING`) and pinned by a test — liveness
  for the fifteen register↔GLEIF pairs under 10 % plus `anaf|onrc`, jurisdiction
  for every pair with twenty decided comparisons. `founding_date` and
  `identifier_clash` are counted and logged, not shown. Change the lists by
  re-reading the endpoint and editing the module, never by consulting the live
  counters at request time.
- **The sentence is a finding** (`findings.py` rules): "Four sources describe
  this entity (three independent). They agree on jurisdiction. One
  disagreement: UK Companies House records the register status as dissolved
  (since 3 Apr 2019); GLEIF records ACTIVE. OpenCorporates did not answer, so
  its records were not compared." Agreement is said so silence never reads as
  clean; a `mirror` is never "two sources agree"; the register's own word is
  used where it wrote one (`said` in the evidence). Chip label "Records
  compared" — never "Conflict"; the chip names what was done.
- **GLEIF's ACTIVE on an unmaintained LEI is not a current status.**
  `_extract_liveness` returns `None` for a GLEIF `live` whose registration is
  not in `lei_registration.MAINTAINED`, read back off the Phase 255 annotation
  (`registration_status_from_statement`). INACTIVE stays terminal (Phase 242).
- **Romanian numbers have one form** (`_canonical_identifier`): an all-digit
  value under `RO-ONRC` is the CUI an issuer filed under RA000497 (GLEIF, live
  sample 15 Oct 2026); a J-number is compared on `onrc_romania.prefix_for`'s
  13-character prefix; `RO-CUI` drops the `RO` VAT prefix.
- **The identifier gate has a denominator.** `consistencystats` counts
  `compared` per source pair (`_compared` rows in the same table), served top
  level and as `compared` / `disagree_per_compared` on every row.
- **Export:** `consistency.annotate_disagreements` puts each shown `disagree`
  on both statements as a `commenting` annotation, read off the frozen signal
  (a saved report exports what its run said); touched statements are copies.
- Docs: `docs/record-consistency.md` (the user-facing page), `docs/sources.md`
  § Record consistency, `docs/risk-signals.md`. The readings live on the Notion
  plan's child page.

## The discrepancy note hands a disagreement back to the register (the discrepancy-report ticket, 3 Nov 2026)

`opencheck/discrepancy_note.py`, `POST /export/discrepancy-note`
(`routers/export.py`), the MCP tool `opencheck_discrepancy_note`,
`lib/discrepancyNote.ts` + the `note` item of `ExportMenu` + the button under
the Records compared table in `SignalEvidence.tsx`; reader's page
`docs/record-consistency.md#the-discrepancy-note`. Stephen's decisions
(3 Nov 2026) and the things that will be re-derived otherwise:

- **Only the shown `RECORD_CONSISTENCY` disagreements qualify** —
  `qualifying_items` reads the signal's `disagree` items and nothing else.
  Nothing is compared at export time; a field the gate counts but does not
  show stays out; name / address comparisons are their own consistency
  ticket with the Phase 337 two-week gate first. A lapsed LEI is GLEIF's
  record of the LEI, not the company (Phase 242), and a GLEIF parent is
  consolidation, not a shareholder — neither is a register discrepancy. The
  frontend's `discrepancyNoteAvailable` is the same rule (a backend test
  parses the TypeScript), so the menu item is disabled with its reason
  before a click can find the route's 404.
- **One note per register that holds a disputed value, GLEIF included.**
  `ADDRESSEE_SOURCES` = `OFFICIAL_REGISTER_SOURCES` + `gleif` (derived, never
  typed); GLEIF's route is its data challenge facility (`GLEIF_CHALLENGE`).
  Either side can be the stale one, so a Companies House ↔ GLEIF disagreement
  is two notes. A non-register side (OpenAleph, OpenCorporates) is quoted as
  the conflicting record and never addressed.
- **Describe, never allege.** Values are the registers' own (`said`);
  every fixed sentence is in `FIXED_TEXT` and `wording_issues` holds it to
  the knowability `BANNED_VOCABULARY` (a test pins every one and the
  rendered golden-shape note). `SCOPE_SENTENCE` says it is a register-record
  note and **not** an AMLR / PSC beneficial ownership discrepancy report —
  nothing compared is BO information. Keep that sentence on every note.
- **Routes come from the jurisdictions table**: `bo_register.discrepancy_route`
  / `discrepancy_note` and `company_register.discrepancy_route`, three Notion
  properties on *Beneficial ownership access status* synced by
  `sync_jurisdictions.py` (`_COLUMNS`), keyed on the addressee adapter's
  `SourceInfo.country`. GB, EE, LV, DK, NO drafted 3 Nov 2026 from the
  registers' own pages and **left unverified** — the note text carries
  "Drafted by Claude … unverified" until Stephen edits the row. A register
  with no route prints `NO_ROUTE_SENTENCE`. Never type a route in code.
- **Dates and licences come off the frozen BODS** (`statementDate`,
  `source.retrievedAt`, `source.url`, `source_licensing`), so a saved
  report's note carries its own day; the footer prints the saved-report
  link and SHA-256 only when `saved` is passed (`open_for_export`), else
  `NO_SAVED_SENTENCE`. The export never saves on the reader's behalf.
  `REPORTER_FIELDS` are blank lines; nothing about the reader is stored.
- **The route takes `lei` or `scheme` + `id`** (`_register_lookup_impl`),
  Markdown or PDF (the report toolchain, 503 without it), `saved_report_id`
  (never runs the check); 404 when nothing qualifies. The MCP tool is on the
  heavy tier (`TOOL_TIERS`), Markdown plus `summary()`; `TOOL_NAMES` is 14.
- **`ExportMenu`'s three Report items are one `ReportItem`** (forwardRef,
  `busy` → `disabled`, `unavailable` → `aria-disabled` with the reason as the
  description, the Keep item's rule). The design-system raw-button ratchet
  went 6 → 5 on the file; a fourth raw `<button>` there would fail it.
- No findings-golden file asserts a `RECORD_CONSISTENCY` disagreement, so
  `tests/test_discrepancy_note.py` pins the golden *shape* (Companies House
  dissolved since 3 Apr 2019 beside GLEIF ACTIVE) on a fixture.

## STATE_CONTROLLED states one accumulated share per state (Phase 338)

`opencheck/ownership_math.py` (pure: `Edge`s in, an interval out) +
`risk._state_accumulated` / `_figures_of` / `_holding_clause`. From the
"Learn from T-Rank MCP server" research ticket (15 Oct 2026); Stephen's
decisions on the Phase 338 ticket. Things that will be re-derived otherwise:

- **GROW, per source.** Within one source's bundle the state's bodies (one
  ISO code) collapse into one owner and its integrated ownership of the
  subject is computed — multiply along a path, add across paths, give a
  company's own shares back to its other holders (T-Rank's published method).
  Current relationships only. **Sources are never added together**: agreeing
  figures are given once, differing ones each listed with their sources
  (decision 3). One source naming one stake twice (direct holdings > 100%)
  gives no figure, `reason: shares_exceed_100` — never 134%.
- **Intervals, never stand-ins.** Bands carry both ends (`exclusiveMinimum`
  is read — Phase 240 dropped it); a path with no stated share makes the
  figure "at least X%" (decision 2); a cycle that will not settle gives no
  figure. The figure is stated alone, never "majority" (decision 1).
- **A party's own `share` is only a share in the subject.** An indirect party
  carries `via` / `via_names` and the sentence says "…, through X"; Phase 240
  printed the intermediate company's share as the state's.
- `_share_of` prefers a `shareholding` interest's share (cash rights), then
  any stated share. Evidence adds `state_accumulated[]` (pooled by
  `merge_state_controlled`, one per state × source) and, per holding,
  `figures[]` / `accumulated[]`; `shares` is kept as the list of figure texts.
- **No `SIGNAL_RULES` bump**: codes and confidence are unchanged, and the
  watchlist and findings regression compare those, not summaries. The curated
  narratives quote summaries — regenerate all six after deploy.
- `integrated_ownership` is written for reuse (the FullCheck path figure is a
  separate ticket) and is wired nowhere else in this phase.

## Integrated ownership along the path — context, never a signal (Phase 339)

`opencheck/integrated_ownership.py` (statements in, a JSON payload out) on top
of `ownership_math.py`, mirrored by `frontend/src/lib/integratedOwnership.ts` +
`ownershipMath.ts`. Item B of the T-Rank research ticket; Stephen's five
decisions on the Phase 339 ticket. Things that will be re-derived otherwise:

- **Shareholding interests only** (decision 1). `votingRights`-only paths list
  the party as `voting_rights_only` with no figure; roles and
  `otherInfluenceOrControl` are not read. Phase 338's STATE_CONTROLLED still
  falls back to a voting share — deliberately left as it is.
- **Per source, never across sources.** The source key is
  `source.opencheckSourceId`, else the description. Two sources reaching one
  party give two figures, side by side. `EXCLUDED_SOURCES` (gleif,
  bods_gleif, meip) and their legacy descriptions never contribute.
- **Rows are canonical nodes.** Backend: `lookup_canon` (entity
  `referent_groups`, people not merged). FullCheck: the `reconcileBods` remap,
  passed up through `onNetworkChange`'s new fourth argument, so people merge
  there on name + DOB. The subject is every statement carrying the LEI (or the
  frozen `subject_ids` for a register-anchored run), collapsed to one node.
- **Ended** = `bods.lifecycle.interest_ended` at `as_of`. An ended-only party
  is `formerly`, no figure. `as_of` is frozen in the `integrated_ownership`
  event; a saved report shows the frozen payload and reads no clock. Live
  FullCheck recomputes with `todayIso()` as the network expands.
- **Single-owner give-back** (added to `_solve`): a holding returning *into*
  a lone owner from a company it holds is that owner's own share coming back,
  so the target is divided by (1 − returned) — T-Rank 3.4 from C is 52.08%,
  consistent with X's 16.67%. Groups (Phase 338) are unchanged.
- **Where it shows:** the FullCheck "Integrated ownership" band and the
  "Read as text" tree rows; one `commenting` annotation on OpenCheck's own
  GLEIF entity statement — `annotation_target`: stamped `gleif` and published
  by OpenCheck, else OpenCheck's first subject statement, never Open
  Ownership's (folded in `fold_lookup_events`, after the listing; cites
  T-Rank, `url` = `METHOD_URL`, target `/recordDetails` — never `/`, which
  libcove rejects); the PDF/HTML/Markdown "Integrated ownership"
  table (`report_rows`, 40 holders max); the MCP `integrated_ownership` block
  on `opencheck_lookup` and `opencheck_export_bods` (25 holders max).
- **Parity:** `frontend/src/lib/integratedOwnershipCases.json` is hand-written
  and run by both `test_integrated_ownership_phase339.py` and
  `integratedOwnership.test.ts`; `test_frontend_parity.py` compares the
  excluded lists, the method/credit/status words and the reason words. The
  TS port rounds half-to-even (`pyRound`) to match Python's `round`. On the
  ASDA and Equinor production bundles the two give deep-equal payloads.
- **Isolation:** `risk.py`, `verdict.py`, `signalstats.py` and `narrative/`
  must not import the module (AST guard test). No threshold, no highlighting.

## Question-shaped MCP tools: opencheck_owners and opencheck_ownership_map (Phase 340)

`opencheck/owners.py` (pure, apart from the injected hop) + two tools in
`mcp/server.py`. Item D of the T-Rank research ticket; Stephen's seven
decisions on the Phase 340 ticket. Things that will be re-derived otherwise:

- **Three lists, never "the beneficial owner".** `calculated_owners` reads the
  Phase 339 `integrated_ownership` payload (per source, never added);
  `declared_beneficial_owners` reads `beneficialOwnershipOrControl: true` on a
  relationship *with the subject* only; `in_both` matches on the canonical node
  from `party_canon` — `io.lookup_canon` for entities plus people who share a
  register identifier (scheme + id). Never a name.
- **Positions.** `above` when the figure's low end passes the rule;
  `may_be_above` when the band straddles it, the high end is unknown, or no size
  is stated (min is None). A band wholly below is left out. Voting-only and
  formerly holders go to `listed_without_a_figure`.
- **The rule** (`resolve_rule`): the subject jurisdiction's `bo_register`
  regime in `bo_regimes.py` (exact subdivision first, then the country), its
  operator kept even when the caller sets `threshold`; else ">= 25" with the
  text saying no national rule is recorded. `rule="amlr"` forces ">=";
  `rule="national"` with no regime is a 400, not a silent fallback.
- **Depth** (`grow`): 1 = the lookup's reach; 2–3 run
  `routers.expand._expand_one_layer` on each corporate owner at or above the
  threshold **that has an LEI** (register-number hops are not followed — the
  chain stop says "no LEI to follow"), anchored on the lookup canon id, at most
  `MAX_HOPS` (10) per call, then recompute the integrated payload. A failed hop
  is a `chain_stops` reason, never an exception. A `state` / `stateBody` entity
  is the top of its chain, not a stop.
- **The map** draws current ownership/control edges only (roles left out,
  ended edges in the table only), one column per BFS distance from the subject
  (`diagram._render(layer=…, view_w=…)` — the two keyword arguments are
  Phase 340's; the default call is unchanged), at most `MAP_MAX_EDGES` (16),
  each edge's last label line its source. MCP returns `[TextContent(json),
  Image(svg, "svg+xml")]`; PNG would need a new rasteriser (decision 4: later).
- Both tools are on the lookup tier in `mcp/guard.py`; extra hops are charged
  to the shared lookup budget by `_lookup_impl` itself.
- **Phase 341 — test through the protocol.** `opencheck_ownership_map` is
  `@mcp.tool(structured_output=False)`: with a `list[...]` return type FastMCP
  serialises structured content and cannot encode an `Image`, so every
  production call failed while the direct-function tests passed. A tool that
  returns content blocks must be tested with `mcp.call_tool(...)`, and must
  declare no output schema (`test_the_map_tool_declares_no_output_schema`).
- **Isolation:** risk, verdict, signalstats and narrative must not import
  `owners` (AST guard in `test_owners_phase340.py`).
- **Road test on UNILEVER PLC (15 Oct 2026, Notion "OpenCheck MCP ownership
  map fixes").** The map drew three "Controls" edges into a widely held
  company, none an owner. (1) **A GLEIF reporting exception is a filing, not
  a party.** `bods/mapper.py::gleif_reporting_exception` reads back the
  bridges `_gleif_exception_statements` writes (GLEIF source + the details
  sentence — never another publisher's unknown party); the map lists them
  under `reporting_exceptions`, direct and ultimate folded into one entry,
  and says so in `summary`. `NON_PUBLIC` and its deprecated family (a parent
  that exists and is withheld) are still drawn (Stephen) — once per company
  and reason, the direct and ultimate bridges folded into one node, listed
  under `undisclosed_parents` and said in `summary` (288 WHITESANDS UK
  LIMITED drew two "Undisclosed parent" nodes until this was fixed). The BODS output is
  unchanged — the bridges stay, as Phase 114 wants. (2) **An officer
  appointment is a role wherever it is read.** A secretary/agent/
  representative has no v0.4 role code, so the mappers type it
  `otherInfluenceOrControl` (Phase 197) — which every edge classifier read as
  control. Such an interest now carries the extension field
  `opencheckOfficerPosition` (`bods/officer_roles.py`, the
  `opencheckSourceId` precedent); `diagram.categorise` / `interest_label`
  and `bodsGraph.ts`'s `categorise` (via `asCategorised`) / `interestLabel`
  read it: category role, label the position ("Secretary"). A shareholding
  the same party holds still decides the edge. Written by the OpenCorporates
  officer path and the Companies House officer-appointments path; other
  registers that type an officer `otherInfluenceOrControl` (Norway
  INNH/REPR, Latvia liquidators, France service providers, Czechia) are
  listed on the ticket, not yet marked. `_oc_match_position`'s regex
  fallbacks now agree with the exact table (director →
  `seniorManagingOfficial`, never `appointmentOfBoard`; secretary →
  `otherInfluenceOrControl`). (3) Node names wrap onto two lines of 26
  characters (`diagram.node_label_lines`), the full name kept as `<title>`.

## The sanctions 50% rule, computed per regime (Phase 342)

`opencheck/sanctions_ownership.py`. Whether the parties a lookup found
designated hold enough of the company to meet OFAC's, the EU's or the UK's
*ownership* test, from the shareholdings the sources state. T-Rank's 50% rule
(Eqs 1–5): sum the designated holdings, mark a company that crosses the
threshold as caught, let its holdings count **in full** (never multiplied),
repeat to a fixed point. Stephen's decisions on the Phase 342 ticket:

- **Two codes, defined in `risk.py`.** `SANCTIONS_OWNERSHIP_TEST` (risk) when
  the **low ends** meet a regime's test with counted parties only;
  `SANCTIONS_OWNERSHIP_TEST_POSSIBLE` (context) when only the high ends do (a
  band, an unstated share) or a name-only match would tip it. At most one per
  lookup; `source_id` "opencheck", `hit_id` the subject, `evidence.statement_id`
  the subject's anchor statement. Built in both lookup pipelines from the
  pre-merge signal lists and passed into `_merge_signals`.
- **Regimes** (`REGIMES`): OFAC ≥50% aggregated (`us_ofac_sdn` only); EU ≥50%
  aggregated (`eu_fsf`, `eu_journal_sanctions`, `eu_sanctions_map`); UK >50%,
  one designated person at a time with the companies *it* catches
  (`gb_hmt_sanctions`, `gb_fcdo_sanctions`). A party counts only for the
  regimes its datasets name. Exclusive band ends are honoured (`Stake`).
- **Who counts.** `RELATED_SANCTIONED` from OpenSanctions whose evidence carries
  `identifier_match` or non-empty `corroboration`. Name-only parties are listed
  (`name_only`, `if_confirmed`), never summed. The subject's own listing is not
  an owner.
- **The cross-check carries what this needs** (`cross_check._listing_evidence`):
  `datasets` (the hit's OpenSanctions datasets) and `identifier_match` (the
  party's cluster identifiers — `_pool_identifiers` over every statement of the
  party — share a value with the hit id, `referents` or an FtM identifier
  property, normalised, at least 6 characters). Subject-level `SANCTIONED`
  carries `datasets` too.
- **What it reads.** Current `shareholding` interests only, per source (never
  added across sources), GLEIF and MEIP excluded (the Phase 339 lists), one
  stake per holder per company per source (larger reading, never added). It
  borrows bundle helpers from `integrated_ownership` but never its multiplied
  figure (AST test).
- **Ownership only**: `NOT_COMPUTED` (EU/UK control, OFAC licences) is printed
  wherever the result is: the chip's table (`SignalEvidence` →
  `SanctionsOwnershipTable`, `lib/sanctionsOwnership.ts`), the FullCheck
  integrated-ownership band note, the PDF/Markdown "Sanctions ownership test"
  section, and `opencheck_owners.sanctions_ownership_test`. Saved reports keep
  the frozen signal. The verdict clause is risk-code only.
- `SIGNAL_RULES` is 4 for these codes; golden anchor
  `findings_golden/persia-international-bank.json` (Bank Mellat >50% per
  Companies House, matched on its OpenSanctions id). The frontend fixture
  `lib/sanctionsOwnershipFixture.json` is pinned by the backend test — regenerate
  it from `_fixture_now()` when the evidence shape changes.
- `SANCTIONS_CONTROLLED` is unchanged.
- **Canada is the fourth regime** (the Canadian sanctions 50% rule ticket,
  12 Nov 2026; Stephen's decisions on the ticket). SEMA s.2.1 / JVCFOA
  s.2.01: 50% or more, aggregated (GAC's 2026 guidance), lists
  `ca_dfatd_sema_sanctions` + `ca_sema_sanctions_news` only (never
  `ca_facfoa`, `ca_listed_terrorists`, UN). `Regime.votes` / `Regime.board`
  are True for Canada alone: `votingRights` is a second limb, summed on its
  own and **never added to shares**; `appointmentOfBoard` is read only on the
  high reading, so board power makes "may meet" and never "meets". A row
  that rests on votes or board carries `limb`. The EU and UK stay shares-only
  (Stephen). `SIGNAL_RULES` 7. No Canada-only golden case: on 12 Nov 2026 no
  Canada-only party was an owner on an OpenSanctions ownership edge. Bank
  Mellat is on Canada's list, so the Persia International Bank anchor meets
  all four.
- **Phase 346 — OFAC's examples are the tests.** FAQ 401's five structures
  and FAQ 399's aggregation case run through the module in
  `test_sanctions_ownership_phase346.py`; keep them passing before any change
  to `_caught`. `NOT_COMPUTED` names FAQ 402 (ended holdings), FAQ 398's
  ownership-or-control programmes and the SSI list (out of scope, decided
  15 Oct 2026); `OFAC_SOURCES` lists the three pages checked.

## A refused GLEIF anchor keeps its cross-references, and says when it cannot

From the "GLEIF rate limiter refusing a third of stream/export calls" ticket
(investigated 15 Oct 2026; findings on the ticket). `sources/gleif.py`,
`routers/lookup.py::_resolve_ctx`, `routers/export.py`. Things that will be
re-derived otherwise:

- **A refusal is never sent** (`refused_rate_limited` is counted before any
  request) and **one refusal fails the whole live anchor**: the four calls are
  all-or-nothing, so the bundle goes to the stale cache, then the Golden Copy
  snapshot (`snapshot_source: "fallback"`). `_gather_cancelling` cancels the
  other calls at the first failure; plain `gather` left them queueing for
  budget whose answers were thrown away.
- **The snapshot has no mapping-file ids** (`ocid`, `spglobal`, `bic`,
  `mic`, `qcc` — `CROSSREF_ATTRS`), and OpenCorporates is dispatched only on
  `ctx.ocid`. The fallback copies them from the cached Level 1 record at any
  age (`_merge_crossrefs`, shared with the mirror top-up); without one the
  bundle carries `crossrefs_available: false` and
  `crossrefs_unavailable_reason` (the degradation reason vocabulary), and
  `_resolve_ctx` records a `gleif` / `source_read` degradation with
  `GLEIF_CROSSREFS_DETAIL` — so the verdict says "one source answered only in
  part" instead of the report silently lacking OpenCorporates. A live record
  carries no flag; a top-up skipped because live mode is off names no reason.
- **An LEI export defaults to `deepen_top=5`** (`LEI_EXPORT_DEEPEN_TOP`), the
  stream's and `/lookup`'s, REST and MCP alike. The replay cache is keyed
  `LEI:deepen_top`; at 3 every download after a QuickCheck ran a second full
  pipeline and exported a shallower graph than the report on screen. A `q`
  export keeps 3.
- **Mirror-first is on in production** (`render.yaml`, with
  `OPENCHECK_GLEIF_LIVE_CONFIRM`); the config default stays `false`, so tests
  and local runs are live-first unless they set it. A store-served anchor
  carries the direct children to the live path's cap (`_DIRECT_CHILDREN_PAGE_CAP`
  × 100), not one page of 100. Go back to live-first by setting the
  `render.yaml` value to `"false"`; nothing else changes.

## What each source says about owners — the disclosure status (the disclosure-status ticket)

`opencheck/disclosure.py`, `frontend/src/lib/disclosureStatus.ts`; the mapping
from every channel is `docs/disclosure-status.md`. One normalised value per
source per lookup, from Open Ownership's "absence is not an exemption" point.
Stephen's decisions (3 Nov 2026) and the things that will be re-derived
otherwise:

- **Describes, raises nothing.** No signal, no verdict clause, no narrative.
  `OPAQUE_OWNERSHIP` (which already fires on GLEIF `NON_PUBLIC` and the two
  Companies House "not provided" reasons) and `GLEIF_REPORTING_EXCEPTION` are
  unchanged; an AST test fails if `risk.py`, `verdict.py`, `signalstats.py` or
  `narrative/` imports the module.
- **Nine values** (`VALUES`): the ticket's seven plus `none_filed` (record
  held, no owner, no reason) and `no_record` (Stephen). **Every value a source
  supports is listed** — no precedence rule. Each entry has `covers`:
  `beneficial_owners`, `shareholders` or `parent` (GLEIF; its exceptions are
  "Parent: Exempt", never a BO exemption). There is no `officers` value: an
  officer role is never an owner.
- **`DISCLOSES` decides what is an ownership source** — every `bo_register`
  regime in `bo_regimes` (pinned) plus the shareholder lists. A source outside
  it is `not_covered`, named once under the QuickCheck cards, never chipped.
  Taiwan's GCIS is out on purpose (directors' holdings, never "the
  shareholders"); SEC EDGAR is `shareholders`. Adding an owner-publishing
  source means a row here. Every ownership source is always deepened
  (`_select_deepen_pairs`), GLEIF only as the anchor.
- **Read from the subject's relationships only**: relationships whose subject
  is one of the lookup's subject statements (`subject_identity`'s
  `statement_ids`, passed as `subject_ids`), else the one `declarationSubject`
  a source's statements share — never every `declarationSubject` in the
  bundle: Open Ownership's stored bundles (the curated examples) name each
  record as its own subject, and BP P.L.C. read "Declared (28)" beside its PSC
  exemption from its subsidiaries' PSCs (4 Nov 2026). Current interests only, officer types and
  `opencheckOfficerPosition` skipped; `gleif_reporting_exception` first; an
  unspecified party through `REASON_VALUES`. Facts only the raw bundle has
  (Estonia's `bo_obliged`, `J`/`C` fallback rows, the REST tier's
  `bo_not_read`) come from `bundle_hints`, collected in the deepen loop.
  Estonia's "due, none published" is `none_filed`, not `not_provided` (an
  entry can be withheld for a person at risk).
- **`restricted` only for a register in the subject's country** (`SourceInfo.country`
  == the knowability code, access in `RESTRICTED_ACCESS` = `bo_access._RESTRICTED_NOW`,
  pinned). `unreachable` from `source_fetch` (alone) or `source_read` (beside
  what was read).
- **One event, folded as recorded**: `disclosure_status`, yielded just before
  `risk_signals` in both pipelines, in `LOOKUP_EVENT_HANDLERS`, folded into
  `LookupResponse.disclosure_status`. BODS gets one `commenting` annotation on
  the integrated-ownership `annotation_target` (`apply_to_bods`, in
  `fold_lookup_events`) — never a new statement. PDF/Markdown: "What each source
  says about owners". MCP: `disclosure_status.by_source[]` on
  `opencheck_lookup`, `opencheck_register_lookup` and `opencheck_export_bods`.
  Batch: a row's `disclosure` (`row_tokens`) and the CSV's **last** column
  `disclosure` (`csv_cell`, mirrored by `disclosureCell` in
  `frontend/src/lib/batch.ts`) — add a later batch column after it, never
  before. Senzing and FtM exports drop annotations, so carry no status.
- **Words** (`VALUE_WORDS`, `COVERS_WORDS`) are parsed from the TypeScript by
  `test_disclosure_status.py`; both pass `knowability.BANNED_VOCABULARY`.
- **Findings regression**: class `disclosure`; a golden file may carry
  `"disclosure": {"gleif": ["exempt"]}` (a floor). Measured on production
  exports, 3 Nov 2026: Bank Saderat PLC (Companies House declared, GLEIF parent
  declared), Eli Lilly and Shell (GLEIF exempt; Shell's Companies House
  exempt).
- **Companies House exemptions are read, never inferred from a listing**
  (Stephen, 3 Nov 2026). `CompaniesHouseAdapter._exemptions` follows the PSC
  list's `links.exemptions` to `/company/{n}/exemptions` (no link, no call; a
  404 is `{}`, cached; a failure is `None`, uncached, and a `source_read`
  degradation for the subject). `current_exemptions` keeps periods not yet
  ended; each is `exempt` with the register's own sentence
  (`CH_EXEMPTION_DESCRIPTIONS`, pinned to a verbatim copy of
  api-enumerations' `exemption_descriptions.yml` in `tests/fixtures/companies_house/`),
  and the card's finding says it ("no person with significant control named;
  exempt from the PSC register, with shares on a UK regulated market").

## Undated relationships, and OpenSanctions' copy of GEM's tracker (the undated-relationships ticket, 11 Nov 2026)

`bods/undated.py` + `frontend/src/lib/undated.ts`, `bods/republished.py`; reader's
page `docs/dates.md` § "Relationships no source dates". Stephen's decisions:

- **Keep undated relationships and say so; never drop them.** Undated = a
  relationship, not closed, with an ownership or control interest (roles and
  officer-marked interests never count) and no interest carrying `startDate`
  or `endDate`. `content_addressed` adds or removes one `commenting` note
  (`UNDATED_NOTE`) as each OpenCheck statement leaves a mapper; no mapper
  calls it. The canvas, the tree and the PDF diagram add "no date given" to a
  current edge's label; `test_undated_relationships.py` parses the TypeScript.
- **A GEM-republished OpenSanctions edge** (its own `datasets` only
  `gem_energy_ownership`) carries `source.assertedBy` Global Energy Monitor
  and a note. When GEM's own read (`climatetrace`) names an owner of the
  subject, every such edge about the subject is dropped from the lookup
  response by the `republished_folded` event (LEI pipeline only); per-source
  views keep the labelled edge.
- **Integrated ownership keeps undated figures** with `undated_note` on the
  payload and `undated` per figure in MCP; a holder credited the company's own
  shares is never routed "through" the subsidiary holding them.

## The monthly BODS series and its publication ledger (the ledger ticket, 17 Nov 2026)

`opencheck/bods/publication_ledger.py`, `bods/reading_versions.py`,
`scripts/build_bods_series.py`, `scripts/pin_reading_versions.py`,
`.github/workflows/publish-bods-series.yml`; reader's page
`docs/bods-series.md`. Stephen's six decisions (17 Nov 2026): one GitHub
release a month (`bods-series-YYYY-MM`); **changes only**; a mapper correction
is `updated` with a `correcting` annotation; a closed record that returns gets
a new `recordId`; GLEIF only for edition one; the edition is the first of the
month, built from the mirror regenerated that day. Things that will be
re-derived otherwise:

- **A lookup never writes `updated`; only the ledger does.** It compares
  `recordDetails` alone (`details_digest`) with the last statement published
  of the record. `statementDate`, `source` and annotations are outside it.
- **A change to a series source's mapper needs a reading-version bump**
  (`READING_VERSIONS`), then `uv run python scripts/pin_reading_versions.py`.
  `tests/test_reading_versions.py` fails until both are done. Without the
  bump the series publishes OpenCheck's change as the source's. Today only
  `gleif` is in a series.
- **Parties before relationships.** A returning record gets its new
  `recordId` when applied, and references are rewritten through
  `ledger.aliases`; a party returning after a relationship was applied raises
  `OrderError` and the edition rolls back whole.
- **`close_missing` only for a source read whole.** It refuses past a tenth
  of the source's live records (`SuspectEditionError`); a `--limit` trial
  closes nothing.
- **A relationship whose subject or interested party changes is closed and
  reopened as a new record** (BODS information updates; found by the
  compliance check of 17 Nov 2026). Only a change to its interests is
  `updated`. Counted as `parties_changed` beside `closed` and `new`.
- **A later edition alone is not a valid BODS file**: its relationships name
  records published in earlier editions. Validate the editions joined in
  date order (`docs/bods-series.md` § "How it is checked against BODS").
- **A closing statement is dated by its replacement** (Stephen, 18 Nov 2026;
  `close_day`): the latest relationship statement the edition publishes about
  the same subject, and for a party closed with its relationship, that
  relationship's closing date; never before the record's last statement,
  never after the edition, and the edition when nothing replaces it. Dated by
  the edition, the preview of 18 Nov showed Beazley America with two parents
  from 10 to 18 Nov. `publicationDate` and the statement id still carry the
  edition.
- **`updated` / `closed` statement ids carry the edition**; a `new` one is
  the lookup's `content_statement_id`.
- **The ledger rides on each release** as `ledger.sqlite.gz.part-*` (GitHub's
  2 GB asset cap). The release is a draft until every asset is up: a
  published edition without its ledger would make the next month publish
  every record `new`. Editions apply once, in date order.
- **The build drops a parent's copy** from a child's bundle (the parent's own
  bundle publishes it) unless the mirror holds no record of that parent.
- Not built: index-tier registers, change-driven re-runs, the history
  backfill, the demo pack (steps 4–7 on the ticket).

## The daily changes list reads the deltas for every LEI and never runs a lookup (the daily-deltas ticket, 13 Nov 2026)

`opencheck/daily_changes.py`, `routers/daily_changes.py`; reader's page
`docs/daily-changes.md`. A two-week shadow experiment (Stephen, 13 Nov
2026; JSON only at `/daily-changes` and `/daily-changes/{day}.json`), then
the page and the daily BODS file (27 Nov 2026, the last item below). Things
that will be re-derived otherwise:

- **Not the watchlist, and stricter than it.** The watchlist intersects the
  deltas with watched LEIs and re-runs a lookup; this grades every LEI the
  delta names and runs nothing. Its own bands (`BANDS`, `REASON_BAND`):
  `headline` is ownership and sanctions (Stephen's choice), `ceased_lapsed`
  sets apart an ending recorded on an LEI that had already lapsed (about half
  of all endings), and reporting exceptions, register identifiers and
  registration status are `note` — 1,500 exception moves a day and a 1,700-row
  re-keying on 13 Nov 2026 are why. `watchlist_materiality` is unchanged.
  `test_every_gleif_material_field_is_graded_by_name` fails when
  `GLEIF_MATERIAL_FIELDS` gains a field this module has no reason for.
- **The GLEIF side is two reads around the upsert** in
  `mirror_refresh.apply_delta`: `capture_before` (beside
  `previous_direct_parents`, before `load_lei2`) and `on_gleif_delta` after the
  watermark, beside the watchlist's hook. It reads through `_FactsView`, which
  hides the relationships table so `gleif_facts` skips the per-LEI
  direct-children query. Neither raises, and neither adds a key to
  `rows_applied`.
- **A delta applied twice counts once**: rows are keyed `(day, lei, source,
  stamp)` and a stamp's counters are added once (`stamp:` rows in
  `day_counts`, never served).
- **OpenSanctions: `leiCode` only, organisations only, references only.** The
  store keeps `{leis, topics, datasets}` per entity id (`os_projection`) and a
  row carries the id, topic codes and dataset names — never a name or another
  property (CC BY-NC). The first tick seeds from the full export (lines
  without `"leiCode"` are not parsed) and stores no rows; a version that
  cannot be read is a counted `gap` and a new baseline. Its watermark
  (`meta.opensanctions_version` in its own file) is independent of the
  watchlist's. A new dataset is `os_list_added` only when OpenSanctions'
  catalogue tags it (`OS_LIST_TAGS`, without `list.sanction.counter`); with
  the catalogue unread it is `os_dataset_added`, never guessed.
- **Sole proprietors are counted and left out.** `/signalstats` →
  `daily_changes` carries counts by closed keys only.
- **Off unless `OPENCHECK_DAILY_CHANGES_DB_FILE` is set** (503 on the routes,
  inert hooks). The JSON is at `/daily-changes`; `/changes` is the page.
- **The page and the file (27 Nov 2026, after the shadow fortnight).**
  `/changes` (`components/ChangesPage.tsx`, `lib/dailyChanges.ts`, "Changes"
  in `NAV_ITEMS` as an experiment) reads `/daily-changes`. The BODS file is
  `opencheck/daily_changes_file.py`: rebuilt whole after each GLEIF delta from
  every GLEIF row the store holds for the day (`build_from_store`, called at
  the end of `on_gleif_delta`), each LEI mapped from the mirror with
  `_snapshot_bundle(children=False)` + `map_gleif` inside
  `mapping_provenance`, children dropped, parents' entity statements kept so
  references resolve, a removed parent published as a closed relationship
  under the open one's `recordId` with no `endDate`. Files are
  `<db dir>/changes/<day>.jsonl.gz` on the persistent disk, never a release
  asset (Stephen, 13 Nov), pruned in `tick` with the store. Served by
  `GET /changes/{name}` (registered before the SPA fallback; `/changes`
  itself is the SPA page): `<day>.jsonl.gz`, `<day>.csv`, `latest.*` → 302.
  OpenSanctions is never in the BODS file. `BAND_LABELS` / `REASON_WORDS`
  in the TypeScript are parsed by `test_daily_changes_file.py`.
