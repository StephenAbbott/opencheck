# Development notes: opensanctions

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Related persons are screened through one batched OpenSanctions /match (the batched-/match ticket, 10 Nov 2026)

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

## OpenSanctions: counted, cached on the disk, read from the bulk files where it can be (the OpenSanctions bulk-files ticket, 29 Nov 2026)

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
  OpenSanctions or EveryPolitician name screen: the candidate rules (`RULES`:
  `no_token`, `no_pair`, `half_tokens`, `any_token`, and `near_name` below) say
  whether they would have skipped the name, and
  `opensanctionsstats.record_prefilter` counts `screened` / `would_skip` /
  `missed_hit` / `missed_signal` / `missed_same_name` per purpose and rule (`/signalstats` → `opensanctions` → `prefilter`). **Nothing
  is ever skipped.** A rule may skip only after its `missed_signal` has stayed
  0 over a long enough window, and that is a separate change with its own
  decision. `OPENCHECK_OPENSANCTIONS_PREFILTER_MODE` is `off` by default
  (tests, local) and `shadow` in `render.yaml`. Counters take no name.
- **`near_name`, the fifth rule (24 Dec 2026), is the screen's own comparison
  run locally.** The word rules compare exact words; the screens accept a name
  `NAME_MATCH_THRESHOLD` similar. So their counted "misses" were near
  spellings, most of them other people. `near_name` skips a name only when no
  name in `names.sqlite` that shares a word with it (under
  `names._spelling_key`) is that similar. What to know before changing it:
  - **The index comes from `entities.ftm.json`, not `names.txt`**, and holds
    only the names of records whose topics can raise a signal
    (`signal_names`). `names.txt` also names companies on no list: with it, 70
    of BP's 243 owners and directors would be sent; with the listed records
    20. Measured on 24 Dec: 6.2M rows, 334 MB, about 3 minutes and 206 MB of
    memory in the subprocess, plus the 2.6 GB download. So it is rebuilt at
    most once a day (`NEAR_MAX_AGE_S`), not on every export, and a record
    listed since is not in it.
  - **Recall, measured offline**: of 232 people and 104 companies with a
    signal in a sample of 4,900 register names, it lost 15 people and no
    company, and every one of the 15 is a different person by eye (Georg
    Singer / George Sinner). What it can lose is a name with no word in common
    with the listed one after the folds.
  - A look-up takes 1 to 8 ms (up to 180), so it runs in one worker thread
    after the answer is returned; the word rules moved there with it.
  - **A name counts once a day for each purpose** (since the same date), so
    counts before and after 24 Dec 2026 are not comparable.
  - `missed_same_name` leaves out a miss whose every signal carries
    `name_differs`. It is the count to read first.

## A debarment says who, why and until when (the MTender Black List ticket, 13 Nov 2026)

`opencheck/debarment.py`. `DEBARMENT` / `RELATED_DEBARMENT` gain the ban's
terms from the `Sanction` entities nested in OpenSanctions' `/entities/{id}`
record: one sentence (authority, decision, period, reason quoted as filed) and
`evidence.debarment_terms`. Things that will be re-derived otherwise:

- **Moldova's ban list is read through OpenSanctions (`md_interdictie`), not
  by OpenCheck.** tender.gov.md refuses datacentre addresses and publishes no
  IDNO; mtender.gov.md's `api/banned-operators` is a 2021 copy whose every ban
  has ended. Do not build a reader of either without re-reading the ticket.
- **The terms describe, never decide**: no confidence change. An ended ban is
  worded as ended (`debarment_ended`).
- Name-screen matches carry no nested sanctions: `describe_debarment_signals`
  reads each record once (cached `fetch`, max 25), after the PEP
  consolidation in all three pipelines. A failed read changes nothing.

## A debarment is worded by its list (the Glencore ticket, 23 Dec 2026)

- **The `debarment` topic does not say what from.** It covers procurement
  bans, development banks, US Medicaid, a UN database of companies and an
  investor's holdings policy. `debarment.list_kind` maps the dataset; never
  write "public contracts" from the topic alone. `topics.py` and `vocab.ts`
  label the topic neutrally for the same reason.
- The known datasets are those that write the topic in their published
  `entities.ftm.json`, not OpenSanctions' `debarment` collection:
  `no_nbim_exclusions`, `in_nse_debarred` and `ae_dfsa_prohibited` set it from
  outside the collection. State Medicaid lists are matched by name pattern.
  An unmapped dataset reads "on an exclusion list" until it is added.
- **`INVESTOR_EXCLUSION` is a code of its own, context**, because a code has
  one kind. Norges Bank's list also holds companies it only watches
  (`description: Observation`, topic `poi`); one of those that is debarred by
  another list must not read as excluded by the fund.
- OpenAleph matches carry no dataset, so they read "on an exclusion list".

## A sanctions listing says when it was made and last changed (the "Use OpenSanctions' new Sanction dates" ticket, 17 Dec 2026)

`opencheck/sanction_dates.py`. From 15 Dec 2026 OpenSanctions' `Sanction`
entities on 27 lists (changelog 55) carry `listingDate`, `startDate` and
`modifiedAt`; many other lists already did. `SANCTIONED` (subject, from the
deepened record in `risk.py`) and `RELATED_SANCTIONED` (via
`describe_sanction_signals`, after the debarment pass in all three pipelines)
gain one sentence and `evidence.designation_dates`. Coverage measured on the
bulk export (17 Dec 2026): 1,087 of the 1,881 LEI-bearing organisations a
Sanction names carry a listing date, 760 a `modifiedAt`; France's Trésor
list (191 LEI organisations) and EU travel bans carry none. Things that will
be re-derived otherwise (Stephen's decisions, 17 Dec 2026):

- **Describes, never decides**: no new code, no confidence change, no
  `SIGNAL_RULES` bump.
- **No date stands in for another.** The debarment terms fall back from
  `startDate` to `listingDate`; designation dates do not: listed, in effect
  and changed are three claims. A missing `modifiedAt` is not "unchanged".
- **The summary is short**: the earliest listing, the latest change at a
  source, and a count of dated listings. Every listing is in the evidence.
- **"All" means every listing read** (the "dates for all N listings" ticket,
  18 Dec 2026). A listing that states no date is counted, not dropped: the
  count reads "16 of 18 listings are dated, and their dates are in the
  evidence; 2 carry no date at the source", a record with no dated listing
  says "None of its 3 listings carries a date at the source", and the
  undated ones are in `evidence.undated_listings` (datasets and authority).
  Rosneft read "Dates for all 16 listings" while its record nested 18 (two
  with no date: `ua_war_sanctions`, `gb_hmt_invbans`).
- **Debarment lists keep their own wording** (`DEBARMENT_DATASETS` are
  skipped here) and **counter-sanctions lists are not designations**
  (`COUNTER_DATASETS`, the catalogue's `list.sanction.counter` tag on 17 Dec
  2026; China's `cn_sanctions` is one). Refresh both from the catalogue.
- **The authority as named**, passing over OpenSanctions' own name and a bare
  code ("UK") when a fuller value is there.
- Related reads share the debarment pattern: one cached read per record, at
  most 25, counted under the `sanction_dates` purpose on `/signalstats`.
