# Development notes: instance and blog

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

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
- Not yet: register-anchored lookups don't call plugins.

## A provider's data stays on its instance (the "OpenCheck Out" ticket, Step 5)

`opencheck/proprietary.py`; reader's page `docs/run-your-own.md` § Your own
data in exports. Stephen's decision (9 Dec 2026): a proprietary source is
kept out of every export and saved report by default, and the provider opts
in. Things that will be re-derived otherwise:

- **`SourceAdapter.proprietary`** (the scaffold template and the example
  plugin set it True). `OPENCHECK_SHARE_PROPRIETARY` (ids or `all`) lets one
  into copies; a non-proprietary or unknown id stops the app at start-up
  (`sources._check_share_proprietary`). `proprietary.withheld()` is read on
  every call; empty on opencheck.world. The licence matrix reads such a
  source as "Proprietary" (`licensing.source_licensing`).
- **The line is "a copy that leaves the instance"**, not "an answer": pages,
  `/lookup`, `/deepen` and MCP answers show everything. Exports (every
  format, `/export-network`), PDF / Markdown / discrepancy note,
  `/batch-export`, saved reports and `/narrative` withhold. MCP's export and
  save tools reach the export and save routes.
- **Say "this is a copy" with `with proprietary.making_copy():`** around
  `_lookup_impl` / `_register_lookup_impl` (a ContextVar, so a batch's row
  tasks inherit it and the tests' fake `_lookup_impl`s need no new keyword).
  Both then run `withhold_events` before the fold. A saved report calls
  `withhold_events` on the held events before freezing them, so the hash is
  of the withheld record. The free-text `/export?q=` has no events:
  `withhold_report` on the folded `ReportResponse`. `/export-network`:
  `withhold_statements` on the posted bundle.
- **`withhold_events` drops, then recomputes**: the source's per-source
  events, its statements (by `source.opencheckSourceId`), relationships
  naming a party only it supplied, signals from it or whose evidence
  mentions a dropped id anywhere, its links / pairs / notices / liveness /
  disclosure entry; subject profile, verdict, integrated ownership,
  knowability chain and graph shape are rebuilt from the kept statements.
  It adds a `withheld_sources` event → `ReportResponse.withheld_sources`,
  the zip manifest's `withheld_sources`, a `LICENSES.md` line and the
  `X-OpenCheck-Withheld-Sources` header.
- A new path that writes a file, a public link or sends lookup data to an
  outside service must run inside `making_copy()` (or call this module).

## A provider's paid sources: on request, capped, ordered (the "OpenCheck Out" ticket, Step 6)

Stephen chose (11 Dec 2026) to build what a paid API needs before any
showcase: a showcase for a paid provider would otherwise spend its credits on
every lookup. All of it is `opencheck/paid_sources.py`; nothing on
opencheck.world sets `on_demand` or `call_budget`, so production is unchanged.

- **On demand.** `_dispatch` builds the tasks as before, then
  `_hold_on_demand` closes the coroutine of each on-demand source unawaited
  (no request) and notes it on `ctx.on_demand`, only when `only is None`. The
  pipeline yields `on_demand_sources` (`source_id`, `source_name`) before
  `sources_applicable`, which does not include them: an on-demand source is
  neither answered nor failed, so coverage never counts it.
  `fold_lookup_events` sets `LookupResponse.on_demand_sources`; the MCP
  summary adds "Not asked (fetched only on request …)". The frontend's Fetch
  button is the per-source retry (`/lookup-source`), which passes `only=`.
- **Budget.** The adapter calls `charge(source_id)` after a cache miss and
  before the request; the pipeline never charges, because only the adapter
  knows whether it went upstream. `CallBudgetSpent` propagates as the fetch's
  exception. Counts are per UTC day or month in `call_budgets.sqlite`, opened
  per call (no process-wide store, so nothing joins `_STORE_RESETS`).
- **Order and poll.** `OrderPending(retry_after_s, detail)`; the order book is
  `orders.sqlite`, keyed (source, subject). An order older than seven days is
  forgotten, so a lost one is placed again rather than polled for ever.
- **How the two exceptions read.** `_source_outcome` gives them
  `error_type` `budget_spent` / `pending`, their own sentence as the error
  (never `describe_exception`'s type prefix), `retry_after_s` for pending,
  and records a degradation with reason `budget_spent` / `pending` (two new
  members of the closed vocabulary, mirrored in `risk.py`, `ReportNotices.tsx`
  and `api.ts`). `add_source_errors` then leaves the source alone.
- **Frontend.** `source_error` with `error_type` `pending` goes to
  `pendingSources`, not `errors`; `erroredSources` includes it, so it is
  never listed under "Answered with no record". `PaidSourceCards` renders the
  Fetch and Ordered cards; an effect in `App.tsx` re-asks a pending source
  after `pollDelayMs` (5 s to 10 min), at most `MAX_POLLS` (20) times, never
  on a saved report or a register-anchored check.
- A withheld copy (`proprietary.withhold_events`) drops a proprietary source
  from `on_demand_sources` too.

## Releases, the reuser changelog and the source contract version (the "OpenCheck Out" ticket, Step 7)

A reuser runs a tag, not `main`. Stephen chose (12 Dec 2026) a monthly
release plus one cut by hand whenever it is wanted.

- **One version, calendar-based.** `YYYY.MM.N` (N from 0 within the month),
  tagged `v<version>`. The `v` keeps code tags apart from the data-release
  tags (`borme-index`, …), which are untouched. The version is written in six
  places and `scripts/release.py --check` (and `tests/test_release.py`) fails
  when they differ: `opencheck/__init__.py`, `pyproject.toml`, the opencheck
  block of `uv.lock`, `frontend/package.json`, both entries of
  `frontend/package-lock.json` and `server.json` (the MCP registry entry,
  which `tests/test_site_markdown.py` pins to the server's version; the first
  release, v2026.12.0, missed it and broke that test on `main`). Never bump it by hand; the release does.
  `GET /instance` reports `version` and `source_api_version`.
- **`reuser:` in a changeset.** Optional, one sentence. `stamp_phase.py`
  files it as `- Phase N: …` under `## Unreleased` in `CHANGELOG.md` (it
  creates the section above the newest release when there is none).
  `CHANGELOG.md` is a stamped file: create it freely, never hand-edit it on a
  branch that adds a changeset. Write a `reuser:` line whenever work adds or
  renames a setting, changes a default a reuser sees, or changes the source
  contract.
- **`release.yml`** (cron `17 6 1 * *` and `workflow_dispatch`) runs
  `release.py --apply`: nothing to do when no phase has landed since the
  last `v` tag; otherwise it picks the next version, writes it to the six
  files, renames `## Unreleased` to `## v<version> (<date>)` and writes the
  notes: "For reusers" (the changelog lines), "Settings" (every `alias=` in
  `config.py` added or removed since the previous tag), "Source contract" and
  "What changed" (the phases since). The job commits `Release v… [skip ci]`,
  pushes `main`, then the annotated tag, then `gh release create
  --verify-tag`; a rejected push (the stamp landed meanwhile) deletes the tag
  and retries from the new `main`, three times. It is the third workflow that
  pushes to `main`.
- **The source contract has its own semver**, `plugins.SOURCE_API_VERSION`
  (`"1.0"`). A plugin declares `opencheck_api`; `plugins.api_mismatch` refuses
  a different major or a later minor (blank loads with a warning).
  `opencheck/testing/surface.py` lists the surface (SourceAdapter attributes,
  SourceInfo/SourceHit fields, SearchKind, LookupDeriver/RegistrationKey/
  SourcePlugin fields, the `make_*` factories, `opencheck.testing.__all__`,
  the `DEGRADED_*` reasons, the public names of `paid_sources`, `proprietary`
  and `plugins`) and `contract_surface.json` pins it.
  `tests/test_contract_surface.py` fails on any difference. To accept one,
  bump `SOURCE_API_VERSION` (minor for an addition, major for a removal) and
  run `python3 scripts/contract_surface.py --update`, which refuses a bump too
  small; then add a `reuser:` line saying what changed.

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
