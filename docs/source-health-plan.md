# Weekly source-health sweep — plan and status

**Prompted by:** PR #153 (Ariregister provenance) · **Phases A + part of B/C built:** 2026-08-21/22
**PR:** [#154](https://github.com/StephenAbbott/opencheck/pull/154) — every phase of this work lands on `feat/source-health-sweep` and ships as Phase 121
**Ticket:** [Regularly check health of OpenCheck data sources](https://app.notion.com/p/3c37f3dc29288056ac43d03d2f7e627a)

## Why the obvious version of this wouldn't have caught Estonia

The Ariregister bug defeats the naive design. `AriregisterAdapter` was working: it hit
`ariregister.rik.ee`, parsed the response, returned real officers and beneficial owners. A weekly
job that asked "does every adapter return a non-empty result?" would have gone **green every
week**.

What was broken was the *provenance*. The adapter builds its own `httpx.AsyncClient` (it needs a
bare HTML `Accept` header and a longer timeout), so it bypassed `http.build_client()` and with it
the implicit `provenance.record_live()`. With no observation recorded, `provenance.resolve()`
falls back to `stub`, and the UI stamped "Placeholder data" on genuine live results.

OpenCheck's output is a claim about provenance as much as about content, so a source can be fully
functional and still produce misleading output. Every probe therefore asserts **five** things:

| # | Assertion | Failure it catches |
|---|-----------|--------------------|
| 1 | Call completes inside a timeout | outage, DNS/TLS change, endpoint moved |
| 2 | Result is non-empty (unless the probe declares `allow_empty`) | API still 200s, shape drifted, parser yields nothing |
| 3 | **Resolved liveness is the expected value** | **the Estonia class** — right data, wrong provenance |
| 4 | Declared fields present and truthy | partial parse, silent degradation to a hollow answer |
| 5 | BODS statement counts, week over week | data still flows but ownership edges vanished |

Assertion 3 costs nothing to add and is the reason to build this at all. Assertion 4 turned out to
matter more than expected — see the Lithuania finding below.

---

## Phase A — built (2026-08-21)

| File | What it is |
|---|---|
| `backend/opencheck/sources/probes.py` | `PROBES` — one `SourceProbe` per registry id: tier, entry method + args, expected liveness, expected fields, required credentials and artifacts, anchor LEI, mapper name |
| `backend/tests/test_source_probes.py` | The two offline guards, plus metadata checks. Runs in `tests.yml`, gating every PR |
| `backend/scripts/source_health.py` | The sweep: concurrent probes, per-source timeout, retry-once, JSON + Markdown report, non-zero exit on any fail/degraded |
| `.github/workflows/source-health.yml` | Mondays 07:30 UTC, artifact upload, rolling GitHub issue |

### The probe table

Most adapters are not name-searchable — per `docs/sources.md` they're entered via an identifier
derived from the GLEIF anchor (`ee_registry_code`, `cz_ico`, `dk_cvr` …), so a probe is a
known-good **local identifier**, not a query. Subjects are large, old and boring — state utilities
and listed incumbents — so a fixture doesn't rot because a company was struck off.

Three fields carry more weight than their size suggests:

- **`expect_liveness`** — the Estonia assertion. Each call runs inside `provenance.recording()`
  and the resolved liveness must be in this set.
- **`expect_fields`** — top-level keys that must be present *and truthy*. Deliberately sparse:
  populated only where a shape has been verified against a real response. The sweep records the
  observed field names for every source in its JSON artifact, which is how the rest get filled in.
- **`known_gap`** — for an adapter whose provenance is knowingly wrong and not yet fixed, this
  asserts today's behaviour while the report prints the defect, so it stays visible instead of
  being asserted away. Both gaps it originally carried were closed on 2026-08-22 (below).

### The two offline guards (in `tests.yml`, not the weekly job)

Both are cheaper than the weekly job and prevent the two ways this goes quietly wrong.

**a. Probe coverage.** `set(PROBES) == set(REGISTRY)`. Adding an adapter without a probe fails CI.
Without this, "green" drifts into meaning "green for the sources someone remembered". The same
test also checks that each probe's method exists on its adapter, its mapper name resolves, and its
`requires_env` names are real `Settings` aliases — a typo there would skip a source forever,
silently.

**b. Provenance recording.** An AST check over `opencheck/sources/*.py`: any function that
constructs an `httpx` client directly must also record a provenance observation in the same
function. Exemptions are explicit, carry a reason, and a companion test fails if an exemption goes
stale — so every hole in the guard stays visible.

### Clean-cache guarantee

The sweep runs against a scratch data root (everything symlinked except `cache/live`) **and**
with cache reads stubbed out, so every probe genuinely contacts the upstream. Two things go wrong
without it: run the sweep twice locally and half the sources come back `cached`, having contacted
nobody; and the single retry poisons itself, reading back the failed attempt's own cache write.
CI never sees the first symptom — `data/cache/live` is gitignored, so a fresh checkout starts
empty — which is exactly why it would have gone unnoticed until someone trusted a local run.

### Reporting hygiene

The report carries ids, statuses, latencies, liveness values, result sizes and observed field
*names* only — no payloads, no personal names. Error text is truncated to 200 characters and
credential-shaped query parameters are redacted before anything is written. Same contract
`degraded_sources` and `/signalstats` already keep, and it matters because several sources are
CC BY-NC or carry personal data. Nothing is recorded to `data/` or committed.

### First run — 21 ok, 1 failed, 17 skipped (39 of 39 probed)

**1. Lithuania (`jar_lithuania`) is returning a hollow answer.** The JAR public interface replies
**HTTP 403** to OpenCheck's requests. The adapter tolerates this by design — it logs a warning and
returns a bundle carrying the GLEIF legal name with every register field null, marked
`is_stub: False`. From the outside that looks like a successful lookup. This is why the probe
asserts `status`, a register-only field: it separates "the register replied" from "we fell back to
what GLEIF already told us".

*Caveat before acting:* the 403 was observed from a cloud datacentre IP, and JAR may be blocking
by IP or user-agent rather than having changed. Worth reproducing from a residential connection
and from a GitHub runner before concluding the source is broken. Either way the silent degradation
is real, and the fallback bundle would be better surfaced in `degraded_sources` than passed off as
an answer.

**2. A second, latent instance of the PR #153 bug — fixed in this branch.** The AST guard found
`ariregister.fetch_timeline_data`'s X-Road SOAP path building its own client with no
`record_live()`. Nothing opens a provenance scope around the Time Machine path today, so it was
latent rather than user-visible, but it is the same defect on the same adapter and would have
become visible the moment that path was wired into a scope. One line, same semantics as #153.

**3. ClimateTRACE's bulk artifacts are absent from a fresh checkout** (`data/gem/` is gitignored),
so the probe reports `skipped — required local artifact absent` rather than failing. Honest, but
it means that source is never exercised in CI; worth deciding whether the weekly job should fetch
them.

---

## Adopted additions (agreed 2026-08-21)

Both were proposed as optional and are now part of the plan. The Phase A probe table already
carries the fields each needs (`anchor_lei`, `bods_mapper`), so both are small additions rather
than redesigns.

### GLEIF dispatch-drift check

For each adapter carrying a `LookupDeriver`, take the probe's `anchor_lei`, fetch the GLEIF anchor
record, and assert that `registeredAt.id` is still in the adapter's `ra_codes` and that
`normalise(registeredAs)` doesn't raise.

**Why it earns its place:** every national register is entered via a key *derived from GLEIF*. If
GLEIF renames a registration-authority code, or a registrar changes its number formatting, the
source stops being dispatched at all — while the adapter itself tests perfectly green, because its
own endpoint is fine. No per-source probe can see this: it is a failure of the join, not of either
side.

### Week-over-week BODS statement-count diff

Store per-source BODS statement-type counts in the JSON artifact; on the next run, diff against
the previous artifact and report a source whose counts collapse.

**Why it earns its place:** a BO-carrying source that drops from three person statements to zero
*for the same entity* is the earliest machine-detectable signal of an access change. That is
exactly the shape of Estonia's postponed legitimate-interest switch, which `docs/sources.md`
tracks as "no date announced" — there is no date to schedule a check against, so the data has to
be the alarm. It also catches the regression the five assertions miss: a source that still
answers, still resolves `live`, still has all its fields, but has quietly stopped carrying
ownership edges.

Needs care in two places: the previous artifact has to be fetched (last successful run's artifact,
or a committed baseline), and legitimate variation — a company genuinely filing a new PSC — must
read as a change, not an alarm. Report a *collapse* (non-zero → zero, or a drop past a threshold),
not any movement.

---

## Dispatch-drift false alarm — closed 2026-09-03 (Phase 162)

The first sweep published to the release (Phase 161) reported *"9 of 24 identifier-dispatched
sources still resolve from their GLEIF anchor"*, with twelve ❌ rows. Every one carried the same
reason: *GLEIF request budget exhausted (50/min shared across this process) and no slot frees
within 15s*. Nothing had drifted; the check had exhausted the sweep's own GLEIF budget.

`check_dispatch_drift` fetched each anchor through `GleifAdapter.fetch`, which also walks both
parents, their reporting exceptions and the children — four to six requests per anchor, a
hundred-odd for the set, after the probes had already drawn on the same budget, with the
interactive 15 s maximum wait. Only `registeredAs` and `registeredAt` were ever read, and both are
on the Level 1 record.

Three changes:

| Change | Why |
|---|---|
| `GleifAdapter.fetch_entity(lei)` — the Level 1 `entity` block alone, one request, same cache key and TTL as `fetch` | 24 anchors now cost 24 requests, inside one minute's budget |
| An anchor the sweep **could not fetch** is `unchecked` (⚠️), reported under the drift heading but never counted as drift and never a red run; `fail` (❌) is reserved for an anchor that was fetched and no longer derives | A fetch failure says something about the sweep's reach, not about the registrar; calling it drift is how twelve false alarms reached the report |
| The summary is three numbers — *N verified · K could not be checked · J drifted · M not covered* — and the job sets `OPENCHECK_GLEIF_THROTTLE_MAX_WAIT_S=120` | "9 of 24 still resolve" read as fifteen drifted; a batch job should queue for a slot rather than give up |

Expected after a re-run: 21 of 24 verified. The three not covered (`abr_australia`, `malta_mbr`,
`mca_india`) have no anchor LEI on their probe — a separate, real gap: each needs one known-good
LEI whose GLEIF record is registered at that authority.

## Sweep coverage — closed 2026-09-03 (Phase 163)

Three gaps the first published sweeps made visible, all about what the CI job can reach rather
than about any source:

| Gap | Cause | Fix |
|---|---|---|
| `gemi_greece` "not configured: GEMI_API_KEY" | The workflow maps secrets into the sweep one by one and GEMI was never added (the adapter post-dates the sweep). Render and `.env` were always fine — the page shows the sweep's verdict, not the deployment's configuration | `GEMI_API_KEY` mapped in `source-health.yml`; the repository secret must exist for it to take effect (same for `DATA_GOV_IN_API_KEY`, which was mapped but never created) |
| `climatetrace` "required local artifact absent: gem/ownership.zip" | `data/gem/` is gitignored; production downloads it on demand, a fresh checkout has nothing, and the probe deliberately refuses to start a download itself | A workflow step fetches the 2 MB zip from GitHub's CDN before the sweep (allowed to fail — the probe then skips exactly as before) |
| Three probes with no anchor LEI (`abr_australia`, `malta_mbr`, `mca_india`) | The notes said no suitable GLEIF record existed. All three notes were wrong: CBA's own record is at ASIC (RA000014) as an ACN, Bank of Valletta's at RA000443 as `C 2833`, Infosys's at RA000394 with the CIN verbatim | Anchors added; the ABR probe now probes CBA by ACN (which is how the pipeline reaches it); the Malta subject is Bank of Valletta rather than an anonymous CRN. The drift check now covers all 24 identifier-dispatched sources |

## Snapshot and curated sources need a *staleness* check, not a liveness check

For `cac_nigeria`, `eiti_bo`, `eiti_soe` and the bulk parquet adapters the failure mode isn't a
500 — it's the snapshot silently ageing out, or the upstream bulk file moving. Their probe should
also assert an upstream **freshness HEAD**: if the bulk file's `Last-Modified` is more than N days
newer than our snapshot, report `degraded: refresh due`. That turns the "curated snapshots go
stale silently" trap into an actual alarm. Phase C.

---

## Second pass — 2026-08-22

### Both provenance gaps closed

- **`eiti_soe` was over-claiming, not under-claiming.** The original note said it resolved `stub`;
  in fact, when payment rows are fetched live it resolved **`live`** — on the strength of the
  payments alone, while the bundle's central assertion (*this company is state-owned*) comes from
  a committed index built on `meta.source_snapshot`. It now records a snapshot observation on the
  index match, so the worst-liveness rule reports the bundle as only as fresh as its stalest part.
  The mirror image of the Ariregister bug: same missing observation, opposite direction of error.
- **`bce_belgium` recorded nothing at all** and would have resolved `stub` the day the source was
  switched on. It now records a snapshot on a DB hit, in both `search()` and `fetch()`. No
  retrieval time is claimed: `scripts/extract_bce.py` treats KBO's `meta.csv` as informational and
  doesn't persist the extract date, and the file's mtime says nothing about the register.
  *Follow-up: persist KBO's own extract date in a meta table so the snapshot can carry a real one.*

### GLEIF dispatch-drift check — built

`check_dispatch_drift()` fetches each probe's `anchor_lei` from GLEIF and asserts the anchor's
`registeredAt.id` is still in the adapter's `ra_codes`, then runs the adapter's own
`normalise(registeredAs)` and compares the result with the probe's identifier. Anchors were
resolved live against GLEIF, so each pairing is verified rather than assumed.

That the normalisers are load-bearing is not hypothetical: GLEIF returns Norway's registration
number as `'923 609 016'` with spaces and Croatia's zero-padded to nine digits (`'080000604'`
against the adapter's eight). The check runs them for real rather than assuming they still fit.

**9 of 23 identifier-dispatched sources are covered.** The rest have no anchor LEI yet and are
listed in the report as *not covered* rather than counted as passing — same honesty as the
credential skips. Adding an anchor is a one-line change per source.

### `expect_fields` filled — and the first choice was wrong

Filling them from the first run's observed field names immediately produced three failures that
were *my* error, and the error is instructive: `legal_name` is present in many bundles because the
adapter **echoes the GLEIF name in as a display fallback**, not because the register supplied it.
Asserting it proves nothing — it is exactly what makes the Lithuania 403 read as a successful
lookup. Every `expect_fields` entry is now a field only the source itself can supply.

### Two more bad probe subjects found by asserting fields

- **`ur_latvia`** — regcode `40003009556`, taken from a test fixture, is not in the register. It
  returned an empty entity, no officers and `is_stub: False`: the hollow-answer shape again, this
  time from a dead fixture rather than a dead source. Latvia itself is fine (Latvenergo returns 22
  entity fields and 5 officers). Subject moved to Latvenergo.
- **`rpo_slovakia`** — IČO `31320155` resolves to a *dissolved branch* of VÚB banka rather than the
  live parent, which is worth investigating on its own. And `address` is `None` for every active
  entity tried (SPP, Slovenská pošta, Slovnaft, Slovak Telekom), so it is either absent upstream or
  unparsed and cannot be asserted. Subject moved to SPP.

**The lesson worth keeping: a probe identifier lifted from a test file is not a verified subject.**
Both of these, and the original Lithuanian code, came from test fixtures that were fabricated or
stale. Probe subjects need checking against the live register once.

### Current state — 21 ok · 1 failed · 17 skipped

The one failure is Lithuania, still genuine and still unresolved (see above). *Resolved in Phase 325 (12 Oct 2026): the 403 was a Cloudflare challenge on every datacentre address, production included, and the national portal's copy is geo-fenced to Lithuania; `jar_lithuania` now reads a weekly index of the register's open data built off-datacentre, on the `index` tier with `requires_files`.*

## Third pass — 2026-08-22 (Phase C)

### Week-over-week BODS statement counts

Each probe's answer is mapped through its BODS mapper and counted by record type, plus a histogram
of relationship interest types. Counts, not content: the artifact carries integers, never
statements, so nothing licence-restricted or personal is written down.

**The interest histogram replaced a single "beneficial ownership" bucket**, because the first
version was wrong in a way worth recording: which interest type carries beneficial ownership
varies by source. Estonia's ten beneficial owners map to `otherInfluenceOrControl`, not
`beneficialOwnershipOrControl`, so a bucket watching only the latter reported zero BO for a source
that carries plenty. Counting every type is both more honest and more informative.

The diff reports **collapses**, not movement — a drop to zero or past half the previous count. A
company genuinely filing a new PSC has to read as ordinary variation, or the check becomes noise
and stops being read. Verified against a synthetic previous run: an interest type going 2 → 0 is
reported, while person statements going 3 → 14 is correctly ignored.

**A drop beside a failed read gets one sweep's grace.** On 28 Dec 2026 one HTTP 502 on Corporations
Canada's directors call took `person` from 11 to 0 on a row already marked degraded, and failed the
run. Such a drop is now listed as not confirmed (`statement_collapses_unconfirmed`), the counts from
before it are kept as the baseline, and it fails the run if it is still there at the next
comparison. A drop on a source that answered in full fails at once, as before. Whether the grace has
been used is read from **the last published report, green or red** (the `source-health-latest`
release), not from the green run the counts are compared with: while another source keeps the sweep
red, the green run never changes, and until 29 Dec 2026 the same drop was excused every week.

Last week's counts come from **the previous successful run's artifact**, downloaded through the
Actions API. That can legitimately come back empty — 90-day retention, or a failed previous run —
and the report then says *"no comparison available"* explicitly, because a missing baseline must
never read as "nothing changed".

### Snapshot ageing

Snapshot and curated sources don't fail with a 500; they age out in silence. Each now declares a
`snapshot_max_age_days`, checked against the date the index itself declares (`built`, `harvested`,
`source_snapshot`) — never a file mtime, which records when git wrote the file locally and says
nothing about the register. Past the limit the source reports `degraded: refresh due`. Limits are
deliberately generous (180–240 days): a prompt to re-run the builder, not an SLA.

A `freshness_url` field exists for HEADing an upstream bulk file's `Last-Modified`, but none of the
three committed indexes has a stable file URL to point at — they're built from portals and APIs —
so they rely on the age check.

### Dispatch-drift coverage: 9 → 20 of 23

Eleven more anchors resolved against GLEIF, each verified by running the adapter's own
`normalise(registeredAs)` and checking it produces the probe's identifier. Where the probe subject
was still a generic test-fixture identifier it was realigned to the anchor (ČEZ Energy, Proximus,
Canadian National Railway, Ryanair Finance, Ørsted Services, OMV Austria E&P, Ignitis grupė, Neste,
Nestlé).

Three stay uncovered, deliberately, with the reason recorded on the probe: `abr_australia` (the
only ASIC-registered GLEIF records matching CBA are aircraft-leasing SPVs — a worse subject than
none), `mca_india` (the Indian records carrying an MCA number are small private companies, not
Infosys), and `malta_mbr` (no GLEIF record found at RA000443). Trading a good probe subject for
drift coverage would be a bad bargain.

## Phasing

| Phase | Scope | Status |
|-------|-------|--------|
| **A** | Probe table, both offline guards, sweep script, weekly workflow, rolling issue. | **Built 2026-08-21** |
| **B** | Add the credentials as repository secrets; lower `MAX_SKIPPED_FOR_CREDENTIALS` in the same commit as each. Decide the Lithuania 403. Fill `expect_fields` for the 15 credential-gated sources — they have never run, so there are no observed shapes to fill from until the secrets exist. | **The only phase left.** Both provenance gaps it listed are closed |
| **C** | Dispatch-drift check, `expect_fields`, week-over-week statement diff, snapshot ageing, 20 of 23 anchors. | **Complete 2026-08-22** |
| **D** | Publish `source-health.json` as a public data-source status page. | **Built 2026-09-03 (Phase 161)** — the workflow uploads `source-health.json`, `.md` and a rolling `source-health-history.json` (26 runs) to the `source-health-latest` release; `GET /source-health` reads them back hourly; `/sources` shows a sweep summary strip and, on every card, the sweep's word, when it was checked, and a *Health details* disclosure (last eight sweeps, freshness, latency, statement count, reason, known gap) that opens unasked on anything not plainly healthy. |

## Credentials to add (Phase B)

`ABN_GUID` · `BOLAGSVERKET_API_KEY` + `BOLAGSVERKET_CLIENT_SECRET` · `COMPANIES_HOUSE_API_KEY` ·
`CORPORATIONS_CANADA_API_KEY` · `CORPORATION_CANADA_V1_API_KEY` · `CVR_DENMARK_API_KEY` · `DATA_GOV_IN_API_KEY` ·
`FIRMENBUCH_API_KEY` · `INPI_USERNAME` + `INPI_PASSWORD` · `NZBN_API_KEY` ·
`OPENCORPORATES_API_KEY` · `OPENSANCTIONS_API_KEY` (covers `everypolitician` too) ·
`SUDREG_CLIENT_ID` + `SUDREG_CLIENT_SECRET` · `WIKIRATE_API_KEY` (or `WIKIRATE_PUBLISHABLE_KEY` + `WIKIRATE_API_TOKEN` for the REST API) · `ZEFIX_USERNAME` +
`ZEFIX_PASSWORD`

The workflow already maps all of them; each one added lifts its source out of
`skipped — not configured` with no code change. A missing secret is `skipped`; a 401/403 is
`fail` — key expiry is a real failure mode this catches rather than swallows.

## Relationship to `live-smoke.yml`

Keep it. `test_live_smoke.py` is the **deep tier** — full search → fetch → BODS-validate on five
open sources. The sweep is the **broad tier** — all 39, shallower, provenance-aware. Don't merge
the assertions: the deep tier's value is that it's deep.

## Silent green, case 2 and 3: EITI and EITI SOE — closed 2026-08-23

Both 403 from GitHub runners, and both still reported **ok**: they answer from their committed
indexes, and their probes declare `allow_empty=True`, so a payments list emptied by a refusal was
indistinguishable from a company that genuinely reported none. Visible only in the run log.

Both adapters now record a degradation when the live enrichment call fails. The classification
still stands — that is what the index is for — but the report and `degraded_sources` say plainly
that the payment rows are missing rather than absent.

**The sweep now reads the degradation channel, not a per-adapter bundle key.** Each probe runs
inside `degradation.recording()` as well as `provenance.recording()`, so *any* adapter that records
a degradation is reported amber automatically, with no per-source wiring in the sweep and no marker
for it to know about. The two channels answer different questions: provenance says **how current**
the payload is, degradation says **whether the source actually answered**.

Identical observations now collapse in the recorder. EITI fetches revenue per matched
organisation, so one 403 recorded the same sentence four times — a `degraded_sources` list with
four identical rows reads as four problems.

## What the sweep cannot see: fresh-process blindness

Found the hard way on 2026-08-23. INPI 401'd on every French lookup in production while the weekly
sweep reported it healthy — and both were right.

The adapter fetches a Bearer token once per process and holds it. Its refresh-on-401 path was dead
code (a double-checked-locking guard handed the expired token straight back), so INPI worked from
deploy until the first token expiry and failed on every lookup after that until the service
restarted. **The sweep starts a fresh process every run**, so it always takes the first-login path
and could never reach the expiry path at all.

The general shape: **the sweep validates adapter ↔ upstream, in a process seconds old, using CI's
credentials.** It cannot see anything whose cause is elapsed uptime, a stale in-process cache, or
the deployed service's own configuration. Those are real production failure modes and the weekly
green tick says nothing about them.

Two mitigations, neither of which the sweep can provide on its own:

1. **Unit tests for expiry paths** — where an adapter caches a credential, the refresh path needs
   an offline test that seeds a stale value. Now in place for INPI
   (`tests/test_inpi_token_refresh.py`); Bolagsverket and Sudreg were checked and are fine, both
   tracking `expires_at` from `expires_in` with a safety margin.
2. **A thin probe of the deployed API** — the option declined at the start of this work, worth
   revisiting now there is concrete evidence. Hitting `/lookup` on the live service exercises the
   long-lived process and its real environment, which is precisely the gap above. It answers a
   different question from the sweep rather than replacing it.

## Cadence — settled

**Weekly.** Considered running the key-free tier daily (it's ~21 round-trips, well under a minute)
and decided against: up to seven days of silent breakage is acceptable for these sources, and a
daily job on upstreams that publish weekly or monthly is noise for its own sake. Revisit only if a
real incident goes unnoticed for a week.

## The guard that existed and never fired — Phases 229 and 230 (2026-09-21)

Ticket: [Source health: run the index-tier probes weekly, and sweep every adapter for the
provenance gap](https://app.notion.com/p/3dd7f3dc292881f48602f2c21dbbd6fc). Two pieces of work,
one failure class: **a source that is functional and still produces misleading output**, and a
guard that exists but never fires. Both Romanian instances were found by reading live production
output, not by any test.

### Phase 229 — a behavioural audit, offline, on every PR

`tests/test_source_probes.py` reads the adapters' *source code*: an httpx client built without a
`record_` call nearby. That check is worth keeping and it is not enough, for a specific reason —
**`onrc_romania` would have passed it**. The module did call a provenance helper and the adapter
did set `SourceHit.liveness`, but the read path the lookup takes recorded nothing, so every ONRC
card badged real Trade Register rows "Placeholder data — no live source was contacted" (PR #275).
Grepping every adapter for `provenance.record_`, an HTTP helper or a cache helper reports 0 of 47
missing a path. The check has to run the read path.

`opencheck/sources/provenance_audit.py` does. For each registered adapter it runs that adapter's
own probe read path inside a `provenance.recording()` scope, with the network blocked and counted,
and reads the recorder — never `SourceHit.liveness`, which is the field that made the static check
pass for the wrong reason. About three seconds for the whole registry, so it gates every PR rather
than waiting for Monday.

What an offline run can and cannot conclude, stated precisely:

| Situation | Verdict |
|---|---|
| A request left the adapter while the recorder was empty | **Defect**, regardless of upstream. `build_client()` records `live` when the client is *constructed*, and the adapters that build their own record one explicitly before the request — so this needs no network to decide |
| A local store or committed fixture answered | **Fully graded** — resolved liveness vs `expect_liveness` |
| A real answer with nothing recorded at all | **Defect** — the ONRC shape |
| The adapter returned a stub bundle, or a blocked request sent it down its failure path | **Not comparable** — the weekly sweep grades it for real |

A liveness that *matches* while the network was blocked still counts, and that is not a loophole:
resolution takes the **worst** liveness across a fetch and `live` is recorded at construction, so
a source that resolves to what its probe expects having been refused the network resolves the same
way when the network answers. A *mismatch* under a block may describe the block, so it is reported
rather than failed — and `OFFLINE_COMPARED` pins, by id, the eight sources that must stay fully
graded, because a source sliding from graded to ungraded is exactly the kind of quiet coverage loss
this whole area is about. `MIN_REQUEST_TIME_CHECKS` does the same for the request-time rule: 26
adapters issue a request under the block today, and a guard nobody reaches is a guard that passes.

Two traps the ticket named, both real:

- `Recorder.resolve(is_stub=True)` short-circuits to stub whatever was recorded, so a harness
  passing the wrong `is_stub` reports a false clean. `is_stub_bundle()` is now the pipeline's own
  rule in one place, read by the audit and by the sweep.
- The bulk-artifact exemption (ClimateTRACE's GEM download is a request with no provenance claim
  to make) is **one table**, `BULK_ARTIFACT_FETCHERS`, read by the AST guard and by the
  request-time rule. Two lists would mean an exemption true of one check and not the other.

The harness is proved to fail, twice, by reintroducing each bug as it happened: dropping
`cac_nigeria`'s `record_curated` (the ONRC shape) and dropping `record_live` under `ariregister`
(the Estonia shape).

### Phase 230 — the index tier is exercised, and a skip says what it left unevaluated

`onrc_romania` and `meip` both declare `expect_liveness={"snapshot"}` and both skipped **every
week** since they shipped: each answers from a SQLite store that is a build artifact, not a repo
file. The report said "not tested", which was honest and easy to read past — the one assertion
this job exists to make was being evaluated by nobody.

Both stores are now GitHub release assets and the sweep runs on a GitHub runner, so
`scripts/warm_bulk_stores.py` fetches them in one step (1.3 MB gzipped + 29 MB). It calls
`warm_index()` and `warm_meip_db()` — **the functions production calls at boot** — rather than a
`curl`, so the destination resolves through each module's own `db_path()`, which is what
`requires_files` looks for. One path, not a second opinion; `test_source_health_provenance.py`
pins that they agree.

Decisions, and why:

- **A failed download does not red the run** (Stephen, 21 Sept 2026). `requires_files` stays as
  the fallback, the step is `continue-on-error`, and the probe skips as before. The workflow's own
  header says a transient upstream blip must never block a merge, and a monitor that is
  permanently red for a CDN hiccup stops being read. What changes is that the skip is now
  **named**: a "Not exercised for want of a local artifact" section, separate from the credential
  one because the two are fixed in different places, each row stating the `expect_liveness` that
  went unevaluated.
- **The sweep resolves provenance exactly as the pipeline does**, `is_stub` included. It did not,
  and the gap ran the wrong way: an adapter that records a live observation and then returns a stub
  bundle read "live" to the sweep and "Placeholder data" to the reader — the sweep being the last
  place that would notice. The verdict now separates three things one line collapsed into
  "resolved 'stub'": a stub bundle, nothing recorded at all, and the wrong thing recorded, with a
  distinct `::error::` for each of the first two.

First run of the two index probes, 21 Sept 2026: `onrc_romania` **ok / snapshot**, `meip`
**degraded / snapshot — "snapshot is 629 days old (limit 480), refresh due"**. That second one is
the age check doing its job, not a regression: MEIP's reference date is 31 Dec 2024 and the next
annual edition is overdue. Widening the threshold to make it green would be the silent-green
failure this whole file exists to prevent.

## Silent green, case 4: a rebuild that is refused — Phase 329 (2026-10-13)

Phase 322 fixed `asp_moldova` and, in fixing it, created the fourth instance of this file's
recurring shape: **a source that is functional and still produces misleading output.**

What happened first is the ordinary kind of break. From the 12 Oct 2026 export ASP writes the
liquidation column on every row, empty for an active company; the builder read any value there as a
liquidation date, excluded all 303,482 rows, and wrote an index holding no companies. Production
replaced a 119,258-company index with the empty one and told every Moldovan lookup the company was
not in the register's export. The sweep caught it the same morning — `fail`, *missing/empty expected
field(s): company, officers, founders*, with a BODS collapse to zero on all five statement types.
Assertions 4 and 5 both fired, which is the system working.

The fix added a floor: a rebuild yielding fewer than half the companies it would replace is refused,
and the index already in place goes on answering. That is right for a reader — last week's Moldova
beats none — and it moves this failure out of the sweep's reach:

| | Before Phase 322 | After Phase 322 |
|---|---|---|
| A changed export | index emptied | rebuild refused, previous index kept |
| What a lookup returns | "not in the export" | last week's real answer |
| Resolved liveness | `snapshot` | `snapshot` |
| `expect_fields` | all three empty → **fail** | all three present → **ok** |
| BODS counts | 2/3/4 → 0 → **collapse** | unchanged → **no signal** |
| Only remaining alarm | — | `snapshot_max_age_days=21`, up to three weeks later |

Every assertion the probe makes is satisfied by a source whose every subsequent export is being
refused. The register moves on, the answers do not, and nothing says so until the age check trips —
by which time three Mondays of refusals have gone unremarked. A tolerated empty and a tolerated
stale are the same trap in different clothes; this file has the first three cases and this is the
fourth.

**The fix is the degradation channel, and it needs no sweep wiring at all** — the point of the
Phase 229/230 design. `sync_index` now distinguishes `refused` (the export was read and not
believed) from `failed` (it could not be fetched or read), carrying `IndexCollapsed`, a subclass so
that callers catching `IndexBuildError` are unaffected. `fetch` and `search` read that outcome back
and record a degradation when the answer comes from an index that was kept, so the sweep reports
amber automatically and `degraded_sources` says plainly that the answer predates the newest export.
Provenance still says `snapshot`, which is true, and the two channels keep answering their separate
questions: how current the payload is, and whether the source actually answered.

**What the sweep can and cannot see here, stated precisely.** The sweep starts cold: no index to
keep, so `_min_companies_for({})` is a floor of one company and a collapsed export still fails
outright, exactly as on 12 Oct. The refusal path belongs to a warm instance — production, or any
process with last week's file — so the degradation is the only way that state reaches a report. This
is the fresh-process blindness above in a new place: the sweep validates adapter ↔ upstream in a
process seconds old, and "the rebuild has been refused for three weeks" is a fact about elapsed
state, not about the adapter or the upstream. Reading a green `asp_moldova` row still does not mean
production rebuilt this week; the amber row is what says it did not.

**The same idea arrived twice in the same week, which is worth noticing.** Phase 325 gave the new
`jar_lithuania` builder `MIN_ROWS` and `BuildRefused` — a file with fewer than 150,000 registered or
200,000 deregistered records is refused rather than written. Same reasoning, different exposure:
that builder is hand-run (`refresh_jar_lithuania_index.sh`, off-datacentre because the register
challenges every datacentre address), so its refusal is read by a person at the moment it happens,
and a stale index after one shows up as the probe's own `snapshot_max_age_days=21` amber. ASP's floor
sits inside an automatic weekly `sync_index` with nobody watching, which is why it needed a channel
of its own. Two floors, one visible by who runs it and one visible because it now says so.

**Not done, and deliberately.** `onrc_romania`, `chilecompra` and `meip` rebuild from bulk stores
with no row-count floor at all, so each can still replace a good index with a collapsed one — which
is the 12 Oct failure, not this one. Worth a look, and a different piece of work from making a
refusal visible.

## Sibling: the findings regression (Phase 277)

This sweep asserts each source is alive and correctly badged. What the engine *concludes* from those sources is asserted weekly by the findings regression, against a golden set of LEIs in production. See [findings-regression.md](findings-regression.md).

## When the monitor itself goes quiet — Phase 278 (2026-10-02)

The 21 and 28 Sept checks read the published report at 10:00 UTC on a Monday, found last week's, and concluded the 07:30 cron had never fired. It had — every week. The Actions run list (event `schedule`) shows the scheduled sweep starting at 08:10 on 24 Aug, then 15:16, 13:37, 14:19, 14:26 and 15:46 on the five Mondays after. Every scheduled workflow in the repo moved the same way at the same time (drift checks, live smoke, securities refresh, PSC graph, entity-pages DB: all six to eight hours late since the end of August), which matches community reports of GitHub scheduler delays from 26–27 Aug 2026. GitHub documents `schedule` as best-effort: it can be delayed under load and dropped outright. Nothing in the workflow file was wrong. The red runs on 28 Sept were genuine source failures (`cvr_denmark` HTTP 500, `sec_edgar`), raised by the final "Fail the job if the sweep did" step after the report had published.

The lesson is not about this delay but about the class: the monitor had no way to say it had stopped. `stale` on `/source-health` only ever meant "the asset could not be re-read just now". So the API now stamps every served report with `age_days`, measured at request time from `generated_at`, and `overdue: true` once that passes eight days (`OVERDUE_AFTER_DAYS`) — a week plus a day, which absorbs an eight-hour-late Monday and flags a skipped one by the Tuesday after. The age is computed outside the hourly cache, so it advances while the cached copy does not, and it depends on nothing in GitHub. The sources page shows a warn-tone line above the cards ("The weekly sweep has not published since … — N days ago") and keeps the verdicts: last month's sweep is still evidence, just labelled as old.

Anything that reads the report on a clock should judge "has a sweep published this week?", not "has it published by 10:00".

## The amber that measured the runner: `asp_moldova` warmed before the sweep (2026-10-19)

`asp_moldova` read degraded on 21 Sept (both runs) and 28 Sept (both runs), ok on 5 Oct, and failed
on 12 Oct. The 12 Oct fail was the export's shape and is Phase 322's. The September ambers were
something else: stub liveness, all-zero statement counts and a latency of ~45.3 s every time, with the
reason "the weekly export is still being downloaded and indexed". That latency is `_BUILD_WAIT_S`.
The index is the one bulk store the warm step did not cover, because it is not a release asset — the
adapter builds it from the register's own weekly XLSX on dataset.gov.md — so on a cold runner the
probe's first `fetch()` started the download and build and gave up after 45 s. Measured on
19 Oct 2026 against that day's export (39 MB): resolve 0.5 s, download 2 s, build 23 s from a
residential connection; 45 s for the build alone was measured on Render in September. A GitHub
runner's route to Chişinău decides which side of 45 s it lands, which is why 5 Oct was green with no
code change. The row was reporting the runner, not the register; production, which warms at boot
with no clock, answered throughout.

`scripts/warm_bulk_stores.py` now runs `asp_moldova.warm_index()` with the others, and the workflow
sets `OPENCHECK_ALLOW_LIVE` on that step because `sync_enabled()` reads it — without it the outcome is
`not_configured`, nothing is written, and the step's warning names the source (pinned by a test).
The file goes where `index_path()` says, the temp directory, not `data_root()`; both steps run on one
runner, and the path test checks the warm-up hands over that very function. The probe then finds a
snapshot under seven days old, `sync_index` keeps it, and the 45 s wait is not entered. Nothing about
the probe's assertions changed. From here, an amber of the September shape means the warm step itself
failed — read its log line `asp_moldova: …` first.
