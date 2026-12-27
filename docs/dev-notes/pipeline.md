# Development notes: pipeline

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Risk-signal instrumentation (Phase 110)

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

## Source health on the sources page (Phase 161)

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

## Findings regression (Phase 277)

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

## Accuracy test: checked facts, three numbers (the accuracy ticket, 26 Dec 2026)

`opencheck/accuracy.py` + `backend/accuracy_set/*.json` +
`accuracy-test.yml` (Wednesdays). Guide: `docs/accuracy-test.md`. Traps:

- **Never fix a wrong fact by editing its file to match OpenCheck.** Edit it only
  when the linked register page changed, and move `checked_on`.
- It reads owners from `ownership_answer`, people from the BODS and claims from
  `verdict` + `risk_signals`: what a reader sees, not what an adapter returned.
  Changing the shape of `ownership_answer.holders` changes this test.
- A low-confidence signal is not counted as raised (a lead is not a claim).
- A drop is per fact against the last **published** report, so rewording a
  fact's `name`, `code` or `pattern` makes it a new fact with no history.
- A new source or signal adds one company to the set.

## Cold start & per-source time budgets (Phase 47)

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

## Replay cache, shareable URLs, per-source retry (Phase 47)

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
  LEI, then similarity, then original order (record type, size and the group
  parent since the Volkswagen ticket: `search.md`). The web picker does not read
  `/search` (it queries GLEIF directly), so this orders the REST response
  and the MCP tool. `opencheck_search` cuts at `limit` (default 15, max 50)
  and says so with `total`/`truncated` — a silent cap is the Phase 279
  defect. A new adapter whose summary prints a status label the
  vocabularies in `search_rank` do not know ranks it with live.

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

## Signals are sent as they are found; only `risk_signals` is the answer (the signals-as-found ticket, 23 Dec 2026)

- **`signals_found`** (`_signals_found`, `routers/lookup.py`) carries the whole
  list so far, never a delta, and `pending`: the related-party screens still
  running, each with its `source_ids` and how many parties it reads. It never
  carries a verdict or a party's name. It is sent when a source's answer adds a
  signal, again after deepening, and as each related-party screen ends.
- **It is transient** (`lookup_replay._TRANSIENT_EVENTS`): not replayed, not
  saved, not counted. `risk_signals` is unchanged and is the only finished
  list. Never fold or count `signals_found`.
- **A finding shown early never disappears or softens.** A `RELATED_PEP` can
  become context once merged and checked against the register, so PEPs are held
  until `describe` has run. A new step that can downgrade a code needs the same
  hold, in `so_far()`.
- **Both pipelines screen through `_screen_related_parties`.** The describing
  steps run beside Offshore Leaks, not after it, since none reads its findings.
- **The page never words an unfinished list as a result.**
  `lib/screeningProgress.ts` writes the line in Risk signals ("Still screening
  30 connected people and companies against Offshore Leaks."); the count is
  given only when one screen is left, since each reads its own number. "Nothing
  adverse surfaced" and "No risk signals surfaced" wait for `signalsComplete`,
  so a dropped connection does not read as a clean check either.
- **Where the time goes** is `/signalstats`, `pipelines.risk_stage_seconds`:
  each screen, `describe_related`, and `first_signal` / `all_signals` from the
  start of the run. Offshore Leaks was the slowest that could be timed without
  keys (6.5–7.5 s for Volkswagen, 10 s for BP): `icij_check` sends its batches
  of 8 names one after another.
