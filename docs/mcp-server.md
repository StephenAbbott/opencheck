# OpenCheck MCP server

OpenCheck exposes its LEI-driven due-diligence pipeline as **Model Context
Protocol (MCP)** tools, so AI agents can invoke it directly — the agent-native
counterpart to the OpenAPI surface. It's advertised to ARD discovery services
via an `application/mcp-server+json` entry in
[`ai-catalog.json`](./ard.md).

## Where it lives

| Item | Value |
|---|---|
| Package | `backend/opencheck/mcp/` |
| Endpoint (streamable HTTP) | `https://api.opencheck.world/mcp` |
| Descriptor | `https://api.opencheck.world/.well-known/mcp.json` |
| Transport | streamable HTTP, stateless |
| Protocol revisions | 2026-07-28, and 2025-11-25 for clients that use the old `initialize` handshake |

**Adding it to Claude.** In claude.ai, add the endpoint as a custom connector
(Settings → Connectors). From Claude Code (v2.1.330 or later, signed in with
claude.ai on a paid plan), one line does the same and the connector then works
in both claude.ai and Claude Code:

```bash
claude mcp add --web opencheck https://api.opencheck.world/mcp
```

On a Team or Enterprise plan an Owner adds the connector for the organization
first. To add the server to Claude Code's own configuration instead, use
`claude mcp add --transport http opencheck https://api.opencheck.world/mcp`.
The /api page and its Markdown copy (`site_markdown._api`) carry the same line.

The MCP app is **mounted in-process** on the existing FastAPI service
(`app.mount("/mcp", …)`). It calls the same pipeline functions the REST routes
call (`routers.lookup.lookup`, `routers.search.search`, …), so it shares the
15-minute replay cache and the startup cache warm-up and can never diverge from
the REST path. The build is defensive: if the MCP package fails to import, the
REST API still starts (the mount is skipped with a logged warning).

The streamable-HTTP session manager is entered in the FastAPI lifespan
(`mcp.session_manager.run()`) — a mounted sub-app does not get its lifespan run
by the parent, so without this `/mcp` requests would fail. DNS-rebinding
protection is disabled (`TransportSecuritySettings`): it guards localhost-bound
dev servers, not a public API behind a reverse proxy, and a fixed Host allowlist
would `421` in production.

## Tools (v1)

The top-level keys each tool returns, and what every field means, are in the
[output data dictionary](data-dictionary.md#mcp-tools), generated from the
tool bodies.

| Tool | Purpose |
|---|---|
| `opencheck_search(query, kind="entity", limit=15, jurisdiction=, legal_form=, entity_status=, registration_status=, category=, nationality=, birth_year=)` | Name → candidate entities with LEIs, ranked best-first across every source (Phase 292): exact name → same name under any legal form → every query token present → every distinctive token agrees → fuzzy, a query with no legal form ("Volkswagen") counts the first two rungs as one. Ties are broken by whether the row is a company record (a tender party or a brand is not), register status (live or unstated before in a terminal process before dissolved), what identifies it (a current LEI, a lapsed one, a register number, neither) and size (GLEIF subsidiaries, then a listing). One larger group whose name contains the query ("Samsung" → Samsung Electronics) is placed above the same-name rows that have no LEI. Each candidate says which rung it reached as `match` and carries `identifiers: [{scheme, id}]` for `opencheck_register_lookup`. Since Phase 309 the rungs are measured against the current name **or any former legal name** the source files (GLEIF's `PREVIOUS_LEGAL_NAME`, a register's previous names): a candidate carries `former_names[]` when it has any and `matched_former_name` when that, not the current name, is what the query matched — "Barrick Gold Corporation" ranks BARRICK MINING CORPORATION `exact` and says why. Cut at `limit` (max 50), with `total` and `truncated` saying so. Optional filters ([search filters](search-filters.md)): `jurisdiction` (exact — `DE` never returns Delaware), `legal_form` (an ELF code, `no-elf-code`, or an abbreviation/name such as "GmbH" resolved within the jurisdiction; an ambiguous one returns `candidates`), `entity_status`, `registration_status` (the LEI record's), `category`; for people `nationality` and `birth_year`. With a filter set only sources that can apply it are searched — `filters.applied_by` names them, `filters.left_out` the ones that could hold a match but cannot apply it, and `filters.left_out_counts` counts registers of other jurisdictions and sources with no name search. A register candidate with no LEI of its own is looked up in GLEIF by its number: `lei` with `lei_source: "gleif"` and `lei_registration_status`, `lei_candidates` when several LEIs carry the number, else `lei: null` with `lei_checked` saying whether GLEIF was asked |
| `opencheck_resolve_national_id(number, country="", ra_code="")` | National registration number → LEI(s) |
| `opencheck_lookup(lei, deepen_top=5)` | Identity, identifiers, risk signals, source coverage |
| `opencheck_register_lookup(scheme, id, deepen_top=5, name="")` | The same for a company with **no LEI**, anchored on its register number — `GET /lookup-register` (Phase 290): the register that owns the scheme (`GB-COH` → Companies House, `NL-KVK` → KvK, …; every scheme `GET /expand-schemes` lists, `REG-<country>` aliases included) is the one source read, then the same screens, risk engine, verdict, profile and knowability. `lei` is null, there is no listing line, and the company's own name is screened by name (signals carry `evidence.subject`). A search candidate's `identifiers[]` gives the `scheme` and `id` to pass; `name` (the candidate's) is handed to registers that search by name behind the number — KvK's open data publishes no names, so without one its record is answered as a `source_read` degradation, never a clean screen |
| `opencheck_batch_lookup(leis, deepen_top=5)` | Up to 20 LEIs → one compact row each (name, jurisdiction, register status, verdict sentence, risk/context counts, coverage, `degraded`), plus `failed` rows and `rejected` tokens — see below |
| `opencheck_export_bods(lei, format="json", deepen_top=5, include_subsidiaries=False, delivery="link", record_types=None, max_statements=200)` | Full ownership graph — BODS v0.4 (`json`/`jsonl`), Senzing JSON entity records (`senzing`), or FollowTheMoney entities (`ftm`). `include_subsidiaries` folds in the GLEIF subsidiary network, deduplicated by `statementId` — the same merge as `GET /export?subsidiaries=true`; `subsidiary_statement_count` says how many it added (Phase 255). **By default the answer is a link, not the graph** (see "Export by link" below): `statement_count`, `statement_counts` by record type, the integrated-ownership and disclosure blocks, `license_notices` and a `download_url`. `delivery="inline"` returns the statements (or records), filtered by `record_types` and cut at `max_statements` (default 200, at most 5,000) with `total` and `truncated` |
| `opencheck_subsidiaries(lei, format="summary", include_declared=False)` | What a company consolidates: `GET /subsidiaries` — GLEIF Level 2 direct and ultimate children, counts, `jurisdictions` and `countries`, one row per child; `format="bods"` adds the network as BODS v0.4. `include_declared` adds the OECD-UNSD MEIP, EITI and Global Energy Monitor lists under `declared`, kept apart per source and not BODS. Carries `measures` and `license_notices` (Phase 255) |
| `opencheck_owners(lei, threshold=None, rule=None, depth=1, deepen_top=5)` | Who owns the company above a threshold (Phase 340). Three lists: `calculated_owners` (integrated ownership from shareholdings — multiplied along each path, added across paths — one figure per source, never added across sources; `matched_by` "name" marks a row that joins two sources' records because their names agree, where a figure may be "below" beside one above; `position` "above" or "may_be_above" when a band straddles the threshold or a share on the path is not stated), `declared_beneficial_owners` (what the registers flag, with the nature of the interest and whether it is current) and `in_both` (same record, reconciled entity or shared register identifier — never a name alone). `rule` says what was applied: the subject's national rule from `bods/bo_regimes.py` or `bods/national_thresholds.py` (Estonia and Germany "more than 25%", Ukraine and Hungary "25% or more"; the EU AML Regulation's own rule in every EU state from 10 July 2027), else 25% or more (the AMLR reading); `threshold` and `rule="national"/"amlr"` override. A `threshold` you pass is reported with `basis: "caller"` and the law's own number beside it. Under the AMLR's own 25% rule, `owners_through_control` adds the people Articles 53 and 54 reach through control whatever their multiplied share (60% of a company that holds 30%), with the `routes` per source and `result` "meets" or "may_meet"; `applied` is false under any other rule. `owners_through_rights`, under the same rule, lists parties whose voting rights, or rights to profits or to surplus assets on dissolution, come to 25% or more (Article 52(1)) and who are not already listed for shares or control: each right multiplied along its own chain, named in `right`, never added to shares. `entity_rule` is set when the entity is a foundation, trust, association or fund, which the 25% company test does not fit: `article` and `counts` say whom the Regulation counts instead (Articles 57, 58, 52(4) and 61), and the summary says so in place of "No party is calculated". For a foundation or trust, `people` lists who the sources record in those positions, by role, and `roles_not_given` the positions no source gives. `owners_through_arrangements` does the same for each foundation or trust that holds 25% or more of the company or controls it (Article 55). `senior_managers` is set only for a company no person is found to own: the executives an official register records (Article 63(4)), never beneficial owners. `depth` 2 or 3 also looks up each corporate owner at or above the threshold (FullCheck's `/expand-layer` hop), at most 10 extra lookups per call; `chain_stops` says where and why a chain ends. `largest_below_threshold` names up to five holders under the threshold, and `unnamed_holdings` gives a share whose holders the source does not name (small shareholders), never counted as a shareholder. `degraded_sources` is the lookup's own list, plus each extra lookup's screening gaps; `sanctions_ownership_test.holders_screened` says whether every named holder was screened. Calculated figures are arithmetic on filings, never a determination; nothing is stored and nothing feeds a risk signal. Since Phase 342 the answer also carries `sanctions_ownership_test` (null when none applies): the lookup's own computed sanctions 50% rule — OFAC, EU and UK side by side, each source's result, holding and holders, the designated parties read and how each was matched — carried over from its `SANCTIONS_OWNERSHIP_TEST` / `_POSSIBLE` signal (for the EU and the UK a row with `test: "control"` is "may meet" through voting rights or board power, context only), never a statement that the company is sanctioned |
| `opencheck_ownership_map(lei, source=None, depth=1, deepen_top=5)` | The ownership structure (Phase 340): a JSON part with every ownership and control edge from every source as a row (owner, interest, owned, source, current/ended; officers and board roles left out, company secretaries included), a one-sentence `summary`, GLEIF reporting exceptions under `reporting_exceptions` (a filing that names no parent, so it is said in words, never drawn as an owner — an undisclosed `NON_PUBLIC` parent is still drawn, once however many levels GLEIF files it at, and listed under `undisclosed_parents`), each holder's integrated figures and the FullCheck link, plus an **SVG image** (`image/svg+xml`) drawing the current edges, at most 16, one column per layer up from the company, each edge labelled with its source. A GLEIF Level 2 edge reads "Consolidates (accounting)" with "direct parent" or "ultimate parent", never "Controls", and is counted apart in the `summary`. `source` draws one source only. `chain_entities` describes each company above the subject by a current link, nearest first: `lei`, `register_numbers`, `legal_form`, `jurisdiction` and `holdings` (what it holds, in which company, by which source and since when), at most 40 with `total`. A null is a field the source did not publish. `paths_to_the_top` is one route per last known owner as lines of text, that owner first and why the path ends there before it (left out when `source` is given) |
| `opencheck_person_check(name, birth_year=None)` | Screen one person (PEP / sanctions / offshore-leaks) — evidence-shaped: `strong_matches` (a birth year agrees too) apart from `name_only_matches`, signals never from weak matches, per-source outcomes, caveats |
| `opencheck_person_positions(scheme, id)` | One person's positions across companies, keyed by a register's own person key, never a name: `EE-ARIREGISTER-HASH` (the Estonian register's pseudonymous key, read off an Estonian person statement's `identifying` annotation) lists every company whose current lists name the person — list, role, since, share — from the daily index; `GB-COH-OFFICER` gives a Companies House officer's appointments. Neither register guarantees one key per person (`caveat`); the Estonian files are current rows only. At most 100 rows (`total_results` counts all) |
| `opencheck_save_report(lei, deepen_top=5)` | Runs (or reuses a held) check and keeps it as a saved report — `url`, `json_url`, `content_hash`, `saved_at` / `expires_at`, `manage_token`, `verdict`, licence headline (Phase 218; see [saved reports](saved-reports.md)) |
| `opencheck_discrepancy_note(lei=None, scheme=None, id=None, deepen_top=5)` | A register record discrepancy note (the discrepancy-report ticket): reads the run's "Records compared" finding and returns `markdown` — one note per register holding a disputed value, GLEIF included — plus `notes` (addressee, fields, reporting route). Describes, never alleges; not a beneficial ownership discrepancy report and says so. `status` 404 when the run found no disagreement. See [record consistency](record-consistency.md#the-discrepancy-note) |
| `opencheck_knowability(jurisdictions)` | **Pre-flight** (the MCP pre-flight ticket): what each jurisdiction's registers publish about beneficial owners, who may see it (`access`, `access_since`, `next_change_expected`), the register, the sources behind the row and which OpenCheck sources read the country (`opencheck_reads`, with `reads_beneficial_owners`) — one dated statement per ISO 3166-1 alpha-2 code (`US-DE` style accepted, at most 40), the same table `GET /knowability` and the results page's "What can be known" band read. An unknown code is `stated_absence: true`, never an error; `known_codes` lists what the table holds. Reads the synced `jurisdictions.json` and the adapter registry only — no source is called and no lookup budget is spent — so an agent asked "who owns this Cypriot company?" learns before any lookup that Cyprus publishes officers but no beneficial owners, and frames a thin result as the register's limit rather than a finding |
| `opencheck_list_sources()` | Adapter inventory with licence + live status |

`narrative` is deliberately **not** exposed (it spends model tokens per call).
Responses are flattened by `mcp/shaping.py` into compact, agent-readable
structures.

### The handshake instructions (the MCP handshake-instructions ticket)

Every client receives `_INSTRUCTIONS` (`mcp/server.py`) at `initialize`. Until
4 Nov 2026 it described the search → lookup flow and left four tools unnamed;
a model left to itself reaches straight for the expensive tool. It is now a
short ordered guide — **find** (search, resolve, register lookup), **set
expectations cheaply** (`opencheck_knowability`, `opencheck_list_sources`),
**check** (lookup, owners, map, export, subsidiaries, the person tools),
**read it honestly** (`degraded_sources` means incomplete, `kind: context` is
never a finding, a name match is not an identity, integrated figures are never
added across sources, pass on `license_notices`), **keep or hand on** (save
report, discrepancy note) and **many companies** (batch, then the published
[bulk datasets](datasets.md) rather than a loop of live lookups) — closing
with which tools spend the lookup budget and what a `429` with
`retry_after_s` means. `test_mcp.py` pins that every name in `TOOL_NAMES`
appears in it and that it stays under `_INSTRUCTIONS_MAX_WORDS` (450), so a
new tool cannot be left out and the text cannot grow into something clients
drop. Detail belongs in each tool's docstring, not here.

### Skills over MCP (the "Update MCP approaches" ticket, step 2)

The handshake instructions say which tool to call, in which order. Three
**skills** say how to read and report what comes back, at the length that
takes, and a client loads one only when the task needs it:

| Skill | For |
|---|---|
| `opencheck-due-diligence` | from a name or a number to a saved report; when to batch |
| `reading-opencheck-results` | degraded sources, risk versus context, name matches, per-source figures, licences |
| `opencheck-ownership-questions` | which of owners, map, subsidiaries and export answers the question, and the words to use |

They are served by the `io.modelcontextprotocol/skills` extension (SEP-2640,
`mcp/skills/__init__.py`), advertised in `server/discover` as
`{"directoryRead": false}`. On 2026-07-28, `skills/list` returns every skill on
one page and `skills/get` one skill by its `skill://<name>/SKILL.md` URI; each
entry carries the frontmatter and a manifest of every file with its
`sha256:` digest and size. Answers carry `ttlMs` (five minutes) and
`cacheScope: public`. The files themselves are `skill://` resources read with
`resources/read` (`text/markdown`), so a 2025-11-25 client still sees them as
resources and still gets the handshake instructions, which end with one line
naming the skills. An unknown skill or cursor is `-32602`.

The files live in `backend/opencheck/mcp/skills/<name>/SKILL.md` and are read
once, at import, so every instance serves the same bytes and digests.
`tests/test_mcp_skills.py` checks, through the protocol, that each digest
matches what `resources/read` serves, and that the directory name is the
frontmatter `name`, every `opencheck_*` a skill names is a real tool, and every
link between skills resolves. `/.well-known/mcp.json` lists the skill URIs.
To add a skill, add a directory; to change one, edit its `SKILL.md`.

### Tasks for the slow tools (the "Update MCP approaches" ticket, step 3)

A full lookup can outlast a request: Claude Code wants a first byte within 60
seconds and drops a call after five idle minutes. The
`io.modelcontextprotocol/tasks` extension (`mcp/tasks.py`) lets the server
answer a slow call with a task and the client poll for the result.

- **Only for a client that declared it**, on 2026-07-28, in the request's
  `_meta` client capabilities. Any other client's call blocks as before.
- **Only the tools that run a pipeline** (`TASK_TOOLS`): lookup,
  register_lookup, export_bods, owners, ownership_map, batch_lookup,
  save_report, discrepancy_note.
- **Fast calls stay plain.** The call starts at once; one that finishes in
  three seconds (a replayed lookup) is answered with its result. One still
  running is answered `resultType: "task"` with `taskId` (32 random bytes),
  `status: working`, `createdAt`, `lastUpdatedAt`, `ttlMs` (one hour),
  `pollIntervalMs` (5,000) and a `statusMessage` read from the lookup run's
  own events ("Checking sources: 9 of 13 answered", "Waiting for a free
  slot: 2 checks ahead").
- `tasks/get` returns the same fields, and once `completed` the tool's
  ordinary `tools/call` result under `result`; a call that raised is
  `failed` with `error.message`. `tasks/cancel` stops the task's wait — a
  lookup run is detached and still completes into the replay cache for anyone
  else following it. `tasks/update` is acknowledged (OpenCheck never asks for
  input). An unknown id is `-32602`.
- **The work is charged once**, when the call starts, to the caller's lookup
  budget. A body made only of `tasks/*` polls spends its own MCP tier (300 a
  minute per address) instead of the default one.
- **In memory, on the one Render instance.** A deploy loses the tasks in
  flight; Claude Code retries an unknown id for five minutes, then reports
  the outcome unknown. A finished task is kept an hour after its last change,
  at most 500 are held, and past that a call simply blocks.

`tests/test_mcp_tasks.py` drives all of this over HTTP behind the rate guard.

### Events: `watchlist.changed` (the MCP events ticket, 19 Dec 2026)

The `io.modelcontextprotocol/events` extension (SEP-3415, `mcp/events.py`)
tells a subscriber when the watcher writes a new entry to a watchlist. Claude
Code reads events in its beta (v2.1.345+, started with
`CLAUDE_CODE_EXPERIMENTAL_MCP_EVENTS=1`, a local terminal on Pro, Max or
Ultra; claude.ai connectors are not supported yet).

- **One event type**, `watchlist.changed`, arguments `{token, min_materiality?}`.
  The token is the list's capability, as in the Atom feed URL. It is never
  declared `x-mcp-header`, because headers end up in proxy logs.
  `min_materiality` (`note` < `recheck` < `escalate`) leaves out entries graded
  below it.
- **Poll only.** `events/list` and `events/poll` are plain requests, so they
  fit the stateless transport and the one Render instance. Push
  (`events/stream`) needs a streaming handler the SDK's Extension API lacks.
  Webhook needs authenticated principals, which OpenCheck doesn't have. So
  ChatGPT, which reads events only by webhook, can't subscribe. MCP Python SDK
  2.3 and 2.4 have no events support of their own
  ([python-sdk#3822](https://github.com/modelcontextprotocol/python-sdk/pull/3822)
  is open). Swap to it when it lands.
- **An occurrence is a watchlist entry.** `eventId`
  `opencheck-watch-entry-<id>`; `data` holds `entry_id`, `lei`,
  `legal_name`, `tier`, `materiality`, `title` and `summary` (the Atom feed's
  `_entry_title` / `_entry_content`, so counts for register and PSC changes
  and organisations only for OpenSanctions), `created_at` and `url`. The raw
  `changes` JSON is never sent.
- **The cursor is the entry id**, durable across restarts and deploys. A
  `null` cursor starts from now; a cursor replays everything after it.
  Entries are deleted only with their list, so nothing is skipped
  (`truncated` is always false); a deleted list answers NotFound (-32023).
  At most 50 events come back per poll, with `hasMore` and `nextPollMs: 0`
  when there are more; otherwise the next poll is asked for in five minutes.
- **A poll counts as opening the list**, as the feed does, so a list an agent
  follows isn't reaped as unopened. Event polls spend the MCP poll tier (300 a
  minute per address), like `tasks/*`.
- Refusals: an unknown event type or token is -32023, bad arguments or an
  unreadable cursor -32602, and an instance without the watchlist -32026.

`tests/test_mcp_events.py` drives all of this over HTTP behind the rate guard.

### Tool annotations (the readOnlyHint ticket)

Every tool declares MCP tool annotations, so a client can tell which calls
change nothing and need no confirmation. Fourteen tools are `readOnlyHint:
true`: a lookup spends the shared budget and may fill the replay cache, but
changes nothing a caller can see, and `opencheck_discrepancy_note` drafts a
note and sends nothing. `opencheck_save_report` is the one that writes — it
stores a new saved report on every call — so it declares `readOnlyHint:
false`, `destructiveHint: false` (it adds, never deletes or overwrites) and
`idempotentHint: false` (each call mints a new report id and manage token).
`openWorldHint` is `false` only for `opencheck_knowability` and
`opencheck_list_sources`, which read OpenCheck's own tables and call no
source. The hints are advice to a client, never a security boundary.
`test_mcp.py` pins them: a new tool without annotations fails, and a new
writing tool has to be named there.

### Rate limits (Phase 234)

Until Phase 234 `/mcp` had no limit: slowapi's decorators cannot reach the
mounted app. `mcp/guard.py` is a pure-ASGI guard in front of it. Every request
spends one unit of the default tier (60/min per address); each `tools/call`
also spends the tier its REST counterpart is on — `opencheck_lookup`,
`opencheck_register_lookup`, `opencheck_export_bods`, `opencheck_search`, `opencheck_person_check`,
`opencheck_person_positions`, `opencheck_owners` and `opencheck_ownership_map` the lookup tier (10/min; at `depth` > 1 every extra
lookup is also charged to the shared lookup budget), `opencheck_subsidiaries` the default tier `GET
/subsidiaries` is on (its GLEIF calls are discretionary, as on the REST route), `opencheck_knowability` and `opencheck_list_sources` the default tier only (a table read: no source is called), `opencheck_batch_lookup`, `opencheck_save_report` and `opencheck_discrepancy_note` the
heavy tier (3/min). A refusal is HTTP `429` with `Retry-After` and a JSON-RPC
error per message.

That is the request limit. The work limit is shared with the website: every
**fresh** lookup a tool starts — including each row of a batch and the check
behind a saved report — is charged to the caller's one lookup budget
(`OPENCHECK_RATE_LIMIT_LOOKUP`, 10 a minute), the same budget `/lookup`,
FullCheck layers and watchlist additions draw on. A run replayed from the
15-minute cache, or joined while another caller's run of the same LEI is in
flight, costs nothing. A spent budget makes `opencheck_lookup` return
`{"error": …, "status": 429}`; batch rows wait for it (up to
`OPENCHECK_BATCH_BUDGET_WAIT_S`) and are reported `retryable` if it does not
free. `deepen_top` is clamped to 0–10. `opencheck_save_report` also counts
against the per-address save quota (`OPENCHECK_SAVED_REPORTS_PER_IP`).

Every answer from the eight tools that can spend the budget carries a
`budget` block (the "Unhobbling agent harnesses" ticket, 10 Dec 2026), so an
agent sees its limit before it meets it: `fresh_checks_left`,
`fresh_checks_per_window` and `window_s` for the tightest window,
`next_check_frees_in_s` (0 when nothing is charged) and
`repeat_free_minutes`. Errors carry it too; `opencheck_ownership_map` puts it
in its JSON block. It is left out when nothing is charged (rate limiting off,
or no client), never stated as a limit that does not apply.

### What `opencheck_batch_lookup` returns (Phase 164)

A thin loop over `opencheck_lookup`, never a second pipeline: each row is the
single lookup's `LookupResponse` reduced by `shaping.shape_batch_row` to what a
list reader scans, so a batch row for LEI X and `opencheck_lookup(X)` cannot
disagree. Rows run **two at a time** (`OPENCHECK_BATCH_CONCURRENCY`) against
the shared GLEIF budget — twenty companies not seen recently take about two
minutes; a re-run inside the 15-minute replay window is free.

- **`accepted` / `rejected` / `overflow`** — the list is parsed tolerantly
  (whitespace, commas, semicolons), each token checksum-validated and
  de-duplicated; every rejection carries a reason; valid LEIs beyond the cap of
  20 are counted in `overflow`, never silently dropped.
- **`rows[]`** in paste order: `lei`, `legal_name`, `jurisdiction`,
  `register_status` (Phase 151 liveness, from the subject profile; `declared`
  with its `sentence` since Phase 291),
  `lei_registration` (`{status, since}` — the LEI record's GLEIF status,
  Phase 242; null when the anchor carried none, never read as ISSUED),
  `verdict`, `risk_count` / `risk_codes` and `context_count` / `context_codes`
  (the Phase 153 kind split), `coverage {applicable, answered}` with the GLEIF
  anchor counted (Phase 156), `degraded` + `degraded_sources`, `licensing`,
  `report_url`.
- **`failed[]`** — a row that could not be screened (unknown LEI → 404; GLEIF
  throttle refusal → 503, or the caller's lookup budget still spent after the
  wait → 429, both with `retryable: true`) is a row with
  `degraded: true`, not an exception: one bad LEI never aborts the other
  nineteen, and the batch is not clean while `failed` is non-empty.
- Rows are never ranked by severity — OpenCheck does not grade companies.

The same loop backs `GET /batch-stream?leis=…` for the web app (SSE:
`batch_start`, then `row_done` / `row_failed` in completion order, then
`batch_done`; heavy rate tier; Phase 144 bot gate) and, since Phase 167,
`GET /batch-export?leis=…` — one zip with `bundle.json` (every row's BODS
statements, de-duplicated by `statementId`), `rows.csv`, `manifest.json` and a
`LICENSES.md` computed over the union of contributing sources, so one CC-BY-NC
source in one row makes the whole bundle non-commercial and the notes say so.
An agent wanting the merged graph can call `opencheck_export_bods` per LEI, or
fetch `/batch-export` directly.

### Export by link

Anthropic's [Code execution with MCP](https://www.anthropic.com/research/code-execution-with-mcp)
names the cost of a large tool result: it passes through the model's context
whole, sometimes twice. A large group's BODS graph is thousands of
statements, so `opencheck_export_bods` answers with a link by default:

- `download_url` is `GET /export?lei=…&format=…&deepen_top=…&run=<run_completed_at>`.
  `run` names the held run the tool read. `/export` serves that run while the
  server holds it (the 15-minute replay window, `link_expires_at`) and answers
  **409** once it has aged out or been replaced — it never starts a fresh
  check, so the link spends no lookup budget and never serves a different run
  from the one the counts describe. An agent that runs code fetches the file
  there and filters it, and only what it keeps reaches the model.
- With no held run (rare: the lookup did not complete into the cache),
  `download_url` is null and `download_unavailable` says to call again with
  `delivery="inline"`.
- With `include_subsidiaries`, the URL carries `subsidiaries=true` and the
  subsidiary network is merged again when the file is served.
- `delivery="inline"` keeps the old answer for a client that cannot fetch or
  run code, narrowed by `record_types` and `max_statements`; the cut is
  stated (`total`, `truncated`), never silent.

The tool definitions themselves were measured at the same time (26 Nov 2026):
all fifteen come to about 6,700 tokens, so progressive tool loading or a
`search_tools` tool would save little and was not built.

### What `opencheck_lookup` returns (Phase 153)

- **`risk_signals[]` rows carry `kind`** — `risk` (a finding) or `context`
  (how the company is put together, not a finding against it) — mirroring the
  split every other surface has rendered since Phases 111/116. A row with no
  `kind` on the wire is `risk`, the same default as `lib/signalKind.ts`. The
  `summary` line names the two sets separately (`Risk signals: …` and
  `Structural context (not risk findings): …`) and `counts` carries
  `risk_signals` / `context_signals`. Before this the row dropped `kind`, so an
  agent reading Shell plc reported four risk signals including "non-EU
  jurisdiction" — the Phase 111 failure on the surface most likely to be quoted.
- **Identical rows merge.** Per-bundle context signals fire once per deepened
  source; rows with the same `(code, kind, summary)` collapse into one, with the
  contributing adapters listed in `sources`.
- **`verdict`** — the deterministic one-line sentence the results page opens
  with (`opencheck.verdict`).
- **`profile`** — what the registers say the company *is* (Phase 154):
  `legal_form`, `register_status` (`liveness` live / pending / terminal /
  declared, the register that said it, its date and raw label), `founding_date` and
  `registered_address`, each listing the sources that state the value and
  how many of them are independent. Facts, never findings — a dissolved
  company is reported as dissolved; whether that matters is the reader's call.
  Since Phase 242 it also carries `lei_registration`: the LEI **record's**
  status from GLEIF's `registration` block (`status` ISSUED / LAPSED /
  RETIRED / MERGED / ANNULLED / …, `flag` when not ISSUED, `since` — for a
  lapse, the renewal date that was missed — `next_renewal_date`,
  `last_update_date`, `initial_registration_date`, `managing_lou` and a
  `sentence`). It is not the company's status, and a lapse is never read as
  dissolution; GLEIF publishes no "last validated" date, so none is given. A
  status other than ISSUED is also said in `summary`, right after the LEI.
  **Phase 291:** when GLEIF's own `entity.status` is the status shown and no
  issuer maintains the LEI (any registration status but ISSUED,
  PENDING_TRANSFER and PENDING_ARCHIVAL), `register_status.liveness` is
  `declared` rather than `live` — the last status the company declared to its
  issuer, neither live nor dissolved — with `since` set to the missed renewal
  date (lapses only), `lei_registration_status`, and a `sentence` that `summary`
  repeats. A register or OpenCorporates status outranks it either way.
  **Phase 307:** `lei_successor` — the successor GLEIF names on the LEI
  record (`entity.successorEntities`), or null when it names none, which is
  the ordinary dissolved company (0.3 % of dissolutions carry one; 99.6 % of
  mergers and every absorption do). `relation` is `successor`, or
  `duplicate` when the registration status is DUPLICATE — the same entity
  under another LEI, never a merger; `named[]` is what GLEIF filed (an LEI,
  a name, or both); `event` is the completed event that explains it (type,
  status, `effective_day`); `chain[]` follows one named LEI through the
  Golden Copy mirror to the record that names no further successor
  (`chain_complete`, `hops`; `chain_source` null when no mirror was there,
  in which case the trail was not followed, not ended); `sentence` is what
  the page and the report say. The same object is repeated at the top level
  as **`lei_successor`** with `follow_forward` — `{lei, name,
  registration_status}` of the record to look up next: the end of a followed
  chain, else the one LEI named, null for a name-only or several successors.
  Its sentence is said in `summary` right after the LEI registration status.
  GLEIF's assertion, never a finding; nothing here changes `register_status`.
  **Phase 308:** a company GLEIF records as INACTIVE with no successor named
  — three-quarters of all INACTIVE records — carries `relation: "none"`,
  `named: []`, the terminal `event`, `follow_forward: null` and the
  sentence "GLEIF names no successor on this LEI record.", said in `summary`
  too; a live company with none named still carries null. The page's leads
  for such a record (`GET /leads`) are UI-only and never in this result.
  **Phase 309:** `former_names` — every former *legal* name the sources
  file for the subject, merged across sources on a folded name:
  `[{name, until, from, sources[]}]`, dated only where the register dates
  the name itself (Companies House's `ceased_on` / `effective_from`; GLEIF
  dates no name, so its entries carry null), dated rows first, most recent
  change first. Read from the mappers' former-name annotations (GLEIF's
  `PREVIOUS_LEGAL_NAME`, Companies House's `previous_company_names`) and
  never from untyped `alternateNames`, so a trading name or a translation is
  never called former. `name_changed_on` is the day of GLEIF's latest
  completed `CHANGE_LEGAL_NAME` event, or null. `[]` for a company with
  none. `recently_incorporated` is `{months, as_of}` when the incorporation
  date (a full day) is less than a year before the run's own day, else null:
  the age AMLA's draft Guidelines on risk factors name in para 23(t), stated
  as a fact and never as a signal.
  **AMLA para 23(b):** `sector_exposure` — `{public_contracts[],
  extractives[]}`, each entry `{source_id, source_name, finding}`, the
  procurement and extractives sources that hold the company with each one's
  own sentence (`opencheck/sector_exposure.py`). A procurement source counts
  only with the company as *supplier* (TED: confirmed wins only); Global
  Energy Monitor counts only for live coal mine or iron ore mine projects.
  Null when no such source holds it, which is never "no public contracts".
  `eu_contract_note` is set for a company from outside the EU and EEA with a
  confirmed win on TED: `text` says what Article 67 of the EU AML Regulation
  asks before it signs a contract from 10 July 2027. Context, never a signal.
- **`licensing`** — the composite licence verdict over the sources that
  returned a record of the company, and those only the risk signals quote (a
  related party matched on OpenSanctions makes the answer non-commercial even
  when OpenSanctions holds nothing on the company itself) (`commercial_use`, `attribution_required`, `share_alike`,
  `headline`, `warnings`), computed by the same `licensing.assess` the web
  Download panel calls. `license_notices` carries the wording
  of each non-commercial source, one per record read or, for a source only the
  signals quote, one for the source. It is empty for share-alike and bespoke
  terms, which is why `licensing` exists: a bundle holding CC-BY-NC OpenSanctions statements shipped
  `license_notices: []` to agents while the panel said "NOT for commercial
  use". The `summary` line ends with the licensing headline.
- **Coverage** (Phase 241) — the `summary` line counts against every
  applicable source, GLEIF anchor included: "12 of 13 sources answered (9 with
  records, 3 with no record); 1 did not answer" — the numerator and denominator
  the web report's Coverage column uses. Before this it divided sources *with a
  record* by sources *with a record or an error*, so Shell read "11 of 11
  sources returned data" while its batch row said 13 applied. `sources[]` has a
  row for every applicable source, with `answered` and `no_record`;
  `coverage` lists `applicable_ids`, `with_data_ids`, `no_record_ids` and
  `failed_ids`; `counts` adds `sources_applicable` and `sources_answered`
  beside `sources_with_data`. In the batch row `coverage.answered` now counts
  every source that replied and **`coverage.with_data`** holds what `answered`
  meant from Phase 164 to 240; the CSV gains a `sources_with_data` column. A
  source that errored — outright, or after returning a record (a read that
  timed out) — is now in `degraded_sources` (`check: source_fetch` or
  `source_read`), so it raises the CAUTION and the row's `degraded` flag.
- **`knowability`** (Phase 226) — what is knowable where the company sits:
  `subject` is the dated statement for the subject's jurisdiction (`code`,
  `name`, `sentence`, `access`, `review_status`, `last_verified`,
  `opencheck_reads`) and `chain[]` is one such statement per *other*
  jurisdiction on the upward ownership path, in path order, to the depth the
  lookup itself reached; `as_of` is the day the sentences were rendered — on a
  saved report, the day of the run. The `summary` line ends with the subject
  sentence, because it is the clause an agent most needs before it quotes "no
  beneficial owner found" for a company in a jurisdiction whose register is
  open to authorities and obliged entities only, or that OpenCheck reads no
  register of. Describes and dates; never a finding. Null for payloads recorded
  before the fields existed.
- **`tax_reports`** — links to the group's public country-by-country tax
  reports on Taxplorer: `reports[]` with `group`, `parent` and `url`, plus
  `match_basis` and `note`. OpenCheck matched the parent's legal name and
  country, because Taxplorer publishes no LEI. No tax figure is included, and
  null says nothing about the company.
- **`institutional_shareholders`** (Phase 334) — the positions institutional
  investment managers reported on SEC Form 13F in the company's securities,
  from the frozen `form13f` payload: `period` (the quarter end), `line`, and
  per security (`cusip`, `title_of_class`, `is_adr`, `managers_reported`,
  `shares_outstanding` with its `basis` sentence) the ten largest `positions`
  (`manager`, `shares`, `value_usd` — null with a `value_note` when the filer
  reported value in thousands — and `percent_computed`, only under the three
  gates). Where no percentage was computed, `percent_unavailable_reason` names
  the gate that stopped it (`adr`, `multiple_classes`, `no_cik`,
  `no_shares_outstanding`, `shares_outstanding_out_of_date`) and
  `percent_unavailable_note` says it in one sentence; both are null when a
  percentage was computed, and on a run saved before they existed. **Not beneficial ownership:** it never reaches `risk_signals`,
  `verdict` or `summary`, and its figures overlap and must not be added
  together; the `disclaimer`, `notes`, `attribution` and SEC `caveat` travel
  with it. Null when no index is loaded or no security of the company's is in
  it. See `docs/form13f.md`.

## resolve_national_id

The MCP `resolve_national_id` tool wraps the new **`GET /resolve-national-id`**
endpoint (`number`, optional `country` ISO-alpha-2 or explicit `ra_code`). It
reuses the GLEIF adapter's `search_by_local_id` (queries GLEIF's three local-id
filter fields, de-duplicated by LEI) — the inverse of the normal LEI-first flow.
The `country → RA code` map (`RA_BY_COUNTRY` in `opencheck/ra_codes.py`, with
the endpoint in `routers/national_id.py` since Phase 246) mirrors
`frontend/src/lib/raCodes.ts` and the RA table in `CLAUDE.md`; keep them in sync
when adding a register. The number is searched as its register writes it
(`102498` as `00102498`) and then as typed; `number_searched` says which, and
an empty answer carries a `note`. A GLEIF failure is a 503, never an empty list.

## Local testing

```bash
# unit/integration tests (offline, deterministic)
cd backend && python -m pytest tests/test_mcp.py -q

# drive the live protocol with the MCP Inspector against a running server
npx @modelcontextprotocol/inspector
#   transport: streamable-http   url: http://localhost:8000/mcp
```

## Dependency and protocol revisions

`mcp>=2.3,<3` in `backend/pyproject.toml` — the official Python SDK v2, whose
server class is `MCPServer` (it was `FastMCP` in 1.x). The package is imported
at app startup and must be installed for `/mcp` to mount;
`tests/test_mcp_mount_guard.py` fails if the mount is skipped.

SDK v2 speaks spec **2026-07-28** (stateless: no `initialize`, `server/discover`,
capabilities in each request's `_meta`) to a client that asks for it, and still
answers the **2025-11-25** `initialize` handshake for older clients, so no client
has to change. Under 2026-07-28 the `tools/list` answer carries a cache hint
(`ttlMs` one hour, `cacheScope: public`): the inventory changes only on deploy.

What moved in the v2 port: transport settings (`stateless_http`, the path, the
transport security, `host`) are arguments of `streamable_http_app()` in
`mcp/__init__.py`, not of the constructor; `mcp.call_tool` returns a
`CallToolResult` (`content`, `structured_content`, `is_error`) rather than a
tuple; model fields are snake_case (`input_schema`, `read_only_hint`,
`mime_type`); the session manager lives on `mcp._lowlevel_server`. The 307
workaround (the route registered directly, not a `Mount`) and the lifespan
entry in `app.py` are unchanged.
