# Development notes: search

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Current state (Phase 46)

### National ID search (frontend-only, Phase 46)

Three-tab search panel: **Company name** | **National ID** | **Paste an LEI**.

The National ID tab lets users enter a local company registration number and
resolve it to a LEI via GLEIF reverse lookup, then run the full OpenCheck
lookup automatically.

Key files:

| File | Purpose |
|---|---|
| `frontend/src/lib/raCodes.ts` | RA codes, labels, placeholders, format regexes for each country offered, plus the GB sub-registry rules. Export: `RA_CODES`, `COUNTRY_OPTIONS`, `raCodeFor()`, `validateNationalId()`. Mirrors `backend/opencheck/ra_codes.py`; `backend/tests/test_ra_codes.py` parses this file and fails if they diverge |
| `frontend/src/lib/gleifNationalId.ts` | `searchByNationalId(raCode, id)` — fires three GLEIF filter endpoints in parallel (`registeredAs`, `validatedAs`, `otherValidationAuthorities.validatedAs`), deduplicates by LEI |

How it works:
1. User selects country → country picker resolves to an RA code (e.g. GB → RA000585)
2. User enters registration number → `searchByNationalId()` queries all three GLEIF filter fields scoped to that RA code
3. Single result → auto-navigates to `/lookup-stream`; multiple results → picker; zero results → amber notice with "try by name" fallback

Format validation is advisory (non-blocking). The amber border + warning fires only after `onBlur` (`nationalIdTouched` state) so it doesn't interrupt typing. GLEIF may store IDs in a normalised form that differs from the raw input — always allow submission.

**Pure frontend change — no backend routes added or modified.**

---

## Name search never holds the event loop (the search-speed ticket, 1 Dec 2026)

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
  `LIKE` scan, off the loop. Other index searches still scan with
  `LIKE '%…%'` (`onrc_romania`, `asp_moldova`, `apr_serbia`, …); off the
  loop they cost wall time, not the loop — fix each with its next rebuild.
  Slovakia (30 Dec 2026), Bulgaria, Israel, Cyprus, Lithuania and the Charity Commission (`ccew`)
  have had the index since 28 Dec 2026, read through `sources/name_fts.py`:
  use that for the next one. Where the register lists some rows first, use its
  `preferred_rowids` and a `listed_first` column, or 50 short business names
  hide the company. A `WITHOUT ROWID` table (`jar_lithuania`) needs a numeric
  key of its own.
- **The page names the registers that did not answer** (`unansweredLine`,
  `lib/registerSearch.ts`): a timeout used to be counted as an answer, so an
  empty list read as "no such company".

## A register name search for companies with no LEI (the no-LEI search ticket, Step 1, 1 Dec 2026)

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
  missing or when the mirror's `meta.built_at` moved (a 3.5M-row scan in a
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

## `/search` finds a register row's LEI, and an agent's filter block is short (the Equinor ticket, 22 Dec 2026)

- **GLEIF's name search returns ten records**, so "Equinor" in Norway gave ten
  funds and EQUINOR ASA came from Brreg alone, with no LEI. `/search` now reads
  `gleif_local_ids` for every hit with a register number and no LEI
  (`register_search.register_leis`) and returns `register_leis` **beside** the
  hits. Never write it to `SourceHit.identifiers`: the reconciler would count
  the register as confirming the LEI. `/stream` does not carry it.
- **ASA, A/S, the written-out Nordic forms and "Corporation"** are legal forms in
  `search_rank._residue` only, and only as the last word. Not in `names`:
  `has_org_form_tokens` decides person or company screening there.
- **`filters.left_out` is shortened for MCP only** (`compact_filters`);
  `/search` and `/stream` keep one row a source. An adapter whose `search`
  only returns `[]` joins `NO_NAME_SEARCH` (a test reads the adapters).

## A one-word name finds the company, not its namesakes (the Volkswagen ticket, 24 Dec 2026)

`search_rank.py`, `search_evidence.py`. "Volkswagen" put a trader, two tender
parties and a brand above Volkswagen AG, because they are filed as exactly
"Volkswagen". The order is in `search_rank`'s docstring. Things that will be
re-derived otherwise:

- **`exact` and `same_name` are one band only when the query names no legal
  form.** The label on the row stays as it was.
- **The group parent is raised by one row.** "Samsung", "Amazon" and
  "Santander" are not the legal name of the company meant. The largest group
  (5 or more GLEIF subsidiaries) whose name contains the query goes under the
  same-name rows that have an LEI and above those that do not. So "Tata" gives
  Tata AS (Oslo) and Tata Limited (London), then Tata Sons.
- **`search_evidence` reads the mirror on its own connection**, never the
  entity store's (its lock is shared with the event loop). No mirror → no size
  and no group parent. The subsidiary count orders rows and is never shown.
- **A Wikidata search row has no type**, only a description, so
  `is_company_record` reads that. An OpenAleph row is a tender party when its
  collection's category is `procurement`.
- **Ranking cannot add a company the sources did not return.** On 24 Dec 2026
  no source returned the parent for "HSBC", "Sony", "Volvo" or "Ericsson"
  (GLEIF's name search stops at ten records), and "Toyota" gives Toyota Tsusho,
  which GLEIF files with more subsidiaries than Toyota Motor.
- `tests/fixtures/search_rank_well_known.json` holds 30 names as production
  answered them; the right company must be first or second.

## A register number finds its LEI however it is typed (the UK leading-zeros ticket, 23 Dec 2026)

- **GLEIF matches the stored string.** `102498` found nothing and `00102498`
  is BP. `national_numbers.canonical_number` reads a typed number with the
  owning register's normaliser; `sources.gleif.local_id_query` then gives every
  spelling GLEIF files. Sampled 23 Dec 2026, 400 records an authority: Norway
  352 spaced (`923 609 016`), Sweden 362 hyphenated, Brazil all punctuated,
  Canada nearly all with a hyphen (`1020522-2`, `035818-5`). The website's own
  placeholder for Norway (Equinor) found nothing before this.
- **A normaliser may not change a number's letters here**: `normalise_crn`
  turns `LP4147` (a limited partnership) into `4147`, another company.
- **The website asks GLEIF from the browser**, not `/resolve-national-id`, so
  `raCodes.ts` holds a second copy. Add a case to
  `frontend/src/lib/nationalNumberCases.json`: both test suites read it.
- **An unanswered question is not "no LEI"**: `search_by_local_id` records a
  degradation, the endpoint answers 503 and the website shows an error.
- Croatia is the 9-digit MBS, never the 11-digit OIB. Czechia is on the list.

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
