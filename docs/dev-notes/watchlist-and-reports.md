# Development notes: watchlist and reports

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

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

### "About this check" and the manifest are one reading (the Article 77 ticket, 29 Dec 2026)

- **`opencheck/check_record.py` builds the rows once** for the PDF, HTML and
  Markdown reports and for `sources_consulted` in the export manifest. Which
  sources were asked is `coverage.report_coverage`; never list the registry.
  A free-text `/export?q=` has no `sources_applicable`, so it passes `asked`.
- **A link is called "Record" only when it names the record**: a
  `register_links` page, or a statement's or card's address that contains the
  record's own id. Several sources state a search form or their home page as
  `source.url`; those read "Source website".
- **A time OpenCheck does not hold is "Not recorded"**, never the run's time.
  Midnight exactly is a file's day, so it prints with no hour.
- **`expires_at` is the only value in a saved render that can change**, and
  only when the report is extended. Keep it out of the ZIP, which is pinned
  byte-identical.
- The keep sentence is written twice, `check_record.keep_line` and `keepLine`
  in `lib/savedReport.ts`. The backend reads the instance's retention setting;
  the page says 90 days, as its other saved-report wording does.
- **"Download for your records" is only for a saved report** (`POST
  /export/records`). `SavedForExport.data` holds the stored bytes: write those,
  never a re-serialised payload, or the hash will not match. `_export_manifest`
  and `_write_zip` are shared with the `/export` ZIP.
- **The reports name the related parties a screen did not read**
  (`opencheck/unread_parties.py`; Stephen, 29 Dec 2026, for the reports only,
  changing his "counts only, never names" of 2 Oct). `DegradedSource` still
  carries counts only, and so do logs, the page and the AI summary's packet.
  The run's `parties_not_screened` holds statement ids and no names, and the
  report reads each name from the run's own statements. Every screen fills
  `NameScreen.unread` through `missed()`, so a new screen, or a new way for one
  to fail, has to call it.
- Never write "Article 77 compliant": the duty to keep records is the firm's.


---

**One rule rewrites a stored report**: `apply_person_countries` holds reports on
Armenian EITI records to a country only for people, as the source does. It keeps
the link, dates and manage token and recomputes the hash. Nothing else may
rewrite a payload.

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
- **A list's own change is `os_source_changed`, in Record changes** (the "Use
  OpenSanctions' new Sanction dates" ticket, Stephen's decisions of 17 Dec
  2026). The store also keeps every `Sanction` that names an LEI-bearing
  organisation (`os_sanctions`: `{entities, datasets, modified_at}`,
  migration 3). A delta's Sanctions are graded after its organisations; one
  whose `modifiedAt` moved (or is new) and falls within
  `OS_SOURCE_CHANGE_DAYS` (7) before the version's day is a change the source
  made, and each named organisation's LEI gets the reason, folded into the
  row the same delta already made for it (one row per LEI per version). The
  same `modifiedAt` again is OpenSanctions' reprocessing, never a row. The
  change carries the list and the day only (`source_changed: [{datasets,
  modified_at}]`); the page names the list by its catalogue title. Not the
  headline band: `modifiedAt` moves for an alias or an address as well as a
  designation. A store from before the Sanctions were kept reads them once
  from the full export of the version it stands at (`_seed_sanctions`,
  marker `meta.opensanctions_sanctions_version`). **The watchlist only
  rewords**: a Sanction in the same delta adds `source_changed` to a re-run
  its organisation already queued, and never queues one itself.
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
