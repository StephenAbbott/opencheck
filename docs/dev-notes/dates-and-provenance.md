# Development notes: dates and provenance

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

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
- **"Not in the index" is a read, and is declared** (the BORME placeholder-chip
  ticket, 28 Dec 2026). An index adapter calls `declare_snapshot(meta)` as soon
  as the index has answered, before it returns a note card. Twenty of them
  declared only once a row was in hand ("a miss is not a read of data"), so a
  note card resolved to `stub` and told the reader "No source was contacted"
  beside a sentence naming what the index does not hold. An adapter with a live
  tier behind its index (`nta_japan`, `bolagsverket`, `corporations_canada`)
  declares the index only where the index gave the answer; the live call
  records itself. `tests/_provenance_guard.py` wraps every index adapter's
  `fetch` for the whole suite and fails a test that gets a `not_found`,
  non-stub bundle with nothing recorded.
- **A failed live call is not "Checked today"** (the Swedish "Checked today"
  ticket, 29 Dec 2026). `build_client()` records `live` when the client is made,
  before the call can fail. When the live tier behind an index fails, the card's
  sentence comes from the index, so the adapter also calls `declare_snapshot()`
  and the index's older date wins. When the live tier *answers* "no record", the
  live read stands and the card's sentence names it. `bolagsverket`, `nta_japan`
  and `ariregister` had the fault. The same guard fails a note card with a
  failure recorded beside it whose reads are all `live`.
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

## What a statement says about its own read, and what wrote it (the PROV-O alignment ticket, 16 Dec 2026)

Three facts OpenCheck held that an export did not carry, found while mapping
OpenCheck's provenance to W3C PROV-O and fixed before any PROV work
(Stephen, 16 Dec 2026). Things that will be re-derived otherwise:

- **`source.opencheckReadAs` and `source.opencheckSourceAsOf`** are written by
  `_source_block` from the mapping provenance, on the rule `retrievedAt`
  already follows: a claim only where something was observed, so a statement
  mapped under the stub default has neither. They are the statement's copy of
  `source_liveness` (worst read kind, oldest cut), not a per-request record.
- **The key is `opencheckReadAs`, never "liveness".** `bods/liveness.py`
  already uses that word for whether the *register* still treats an entity as
  existing. Two meanings of one word on one statement would be read wrongly.
- **`publicationDetails.opencheckVersion` / `opencheckCommit`** come from
  `instance.software()`: the package version, and `RENDER_GIT_COMMIT` where
  the host sets it. The same two facts as a saved report's `generator`, whose
  hashed shape was left alone. Both blocks are outside the content digest, so
  none of these keys moves a `statementId`
  (`test_statement_provenance_fields.py` pins that).
- **Another publisher's statements get none of it.** Open Ownership's and the
  OECD's statements do not pass through the factories.
- **`bods:assertedBy` was a published vocabulary term the RDF export never
  wrote**, so a GEM claim repeated from OpenSanctions kept its attribution in
  JSON and lost it in TriG (27 statements in one Shell export). `_add_source`
  writes it now. The other new values have no vocabulary term and are
  `oc:readAs`, `oc:sourceAsOf`, `oc:softwareVersion`, `oc:softwareCommit`.
- **A new key means a new row in `data_dictionary.EXTENSIONS` and a statement
  in `sample_bundle()` that carries it**: the sample's holding company is
  built under a snapshot provenance for that reason.

## One month style, written by one list (the three-month-styles ticket, 21 Dec 2026)

The 21 Dec 2026 explorer found "since 1 Sep 2025" (knowability,
`strftime('%b')`), "Dissolved on 2 December 2025" (verdict and findings, a
table of full names) and "16 Sept 2026" (the shared helpers) on one page.
There were about twenty formatters, in four styles ("Sep", "Sept",
"Jun"/"Jul", full names), each written for one surface.

- **The house form is `16 Sept 2026`**: Jan Feb Mar Apr May June July Aug
  Sept Oct Nov Dec — "Sept", never "Sep" or "September"; June and July in
  full. A month alone reads "Sept 2026". The list is `ui_dates.MONTHS`
  (backend; `ui_date`, `ui_day`, `ui_month`, `ui_dates_in`) and `MONTHS` in
  `frontend/src/lib/savedReport.ts` (`utcDate`, `readableDate`,
  `readableDatesIn`). `scripts/release.py` keeps a copy, because the release
  job runs it on a bare `python3`.
- **`findings.human_date` and the others now write that form** rather than
  full month names. Machine fields (BODS dates, `last_verified`, ISO in
  exports and JSON-LD) are unchanged.
- **`tests/test_one_date_style.py` is the guard, whole-class**: the three
  lists must be equal; a quoted month name, `%b` / `%B` in a `strftime` or an
  f-string format anywhere in `opencheck/` but `ui_dates.py` fails, and so
  does a month table or a `month:` option to `toLocaleDateString` anywhere in
  `frontend/src` but `savedReport.ts` (tests excepted; `strptime`, which
  reads a register's date, is allowed). Every formatter that is left is run
  over all twelve months; every jurisdiction's knowability sentence and
  entity page (`test_raw_codes_on_screen.py`) is scanned for an off-style
  day. A new date on screen should call one of these helpers, never
  `toLocaleDateString` with a month.
- **The golden expectations are guarded too.** `backend/findings_golden/`
  verdict patterns are compared with production only in the weekly findings
  regression, so METASTAR's "19 January 2016" went red after the merge, not
  in the pull request. The same test file now fails an off-style date there.

### No raw date reaches the screen (the leftover-dates ticket, 23 Dec 2026)

The month-style guard above looks for a *wrong* style; it could not see a date
printed with no formatter at all ("Watching since 2026-12-22", "awarded
2026-05-29"), which is how four tickets in a row left some behind.

- **`frontend/src/lib/rawDatesOnScreen.test.ts` parses every source file** and
  fails on a date field printed as it came: in JSX, a template string, or an
  array joined into a line. It goes by field name (`signed`, `last_day`,
  `retrieved_at`…), follows a variable to what it was set from, and looks
  inside a helper of the same file that only trims. A deliberate exception
  goes in `ALLOWED` with its reason; an unused one fails.
- **`test_one_date_style.py` has the backend twin**, over the f-strings of
  `routers/watch.py`, `watchlist*.py` and `saved_reports.py` only. Other
  modules write BODS `details` and annotations, which keep the register's ISO
  day by decision (30 Nov 2026) and are reworded on display.
- **Where the hour matters**, use `readableMoment` / `ui_dates.ui_moment`
  ("22 Dec 2026, 16:00 UTC"). A stamp with no zone, such as the GLEIF
  mirror's `2026-12-22 16:00:00`, is read as UTC, not the reader's zone.
- **The watchlist's feed paragraph is one line** (`feedStatusLine`), with
  `tierSentence` behind "Show more". A feed that is behind, disconnected or
  not read since the server started is named with the reason, never counted
  as up to date.
- **The reports' relationship table says a date or a share once** (28 Dec 2026).
  Some mappers write them into `details` ("Director, from 2010-03-25"), and
  `reporting/diagram.py::_row_interest` adds the structured value only where
  the words do not already give it. The BODS keeps both.
- **A report labels an identifier by its register, never by a code**
  (`identifier_labels.published_identifier_label`): the `schemeName`, or
  GLEIF's own name for an authority OpenCheck has none for, from
  `data/gleif_ra_names.json` (`scripts/sync_gleif_ra_names.py`; run it again
  when GLEIF adds a code). The BODS `schemeName` still gives the list and the
  code, so no statement id changed.
