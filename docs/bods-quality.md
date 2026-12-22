# BODS quality sweep (Phase 316)

A weekly run that checks the **BODS statements production publishes**: whether
they validate against BODS v0.4, and whether their dates and provenance say
what OpenCheck's rules (see [dates.md](dates.md) and
[identifiers.md](identifiers.md)) require. It is the third
sibling of the source-health sweep ([source-health-plan.md](source-health-plan.md)),
which asks whether every adapter answers, and the findings regression
([findings-regression.md](findings-regression.md)), which asks what the risk
engine concludes.

Why it exists: the BODS dates audit of 9 Oct 2026 found that for 41 sources
every deepened statement had been dated today with no `retrievedAt`
(Phase 314), and that PRH and CRO had answered HTTP 500 on `/deepen` for days
(Phase 315). Both other sweeps were green throughout: neither reads the
statements. The first run of this one, before it merged, found four more
defects in production, fixed in the same phase (below).

## Moving parts

| Part | Where |
|---|---|
| Checks, diff, report | `backend/opencheck/bods_quality.py` |
| Runner (CLI) | `backend/scripts/bods_quality.py` |
| Weekly workflow | `.github/workflows/bods-quality.yml` (Mondays 09:17 UTC + Run workflow) |
| Published report | `bods-quality-latest` release: `bods-quality.json`, `bods-quality.md`, `bods-quality-history.json` (26 runs of per-class counts and, since 8 Dec 2026, the per-source dating table) |
| Triage | the weekly Claude scheduled task "OpenCheck BODS quality: weekly triage of the sweep" (Tuesdays, below) |
| Offline tests | `backend/tests/test_bods_quality.py` |

## What it reads

- `GET /lookup?refresh=true` for every LEI in the findings golden set
  (`backend/findings_golden/`), one a minute: the statements of every deepened
  source, with `source_liveness` beside them, so the rules that depend on how
  a source was read can be applied.
- `GET /deepen` for every source-health probe subject `/deepen` can address
  (`probes.PROBES` entries that name a `deepen_id`, or have a one-argument
  `fetch` or `fetch_by_lei`, minus inactive sources and OpenAleph, whose
  `fetch` takes an entity id). A source reached by several identifiers at once,
  as the procurement sources are, needs the `deepen_id`: without one the sweep
  reads clean for a source it never saw. A source with a mapper and no subject
  is named, with the reason, in `NOT_DEEPENED` in
  `backend/tests/test_bods_quality.py`, and a new one fails the test. This is
  what exercises each register. A deepen carries no liveness, so a probe's
  single `expect_liveness` value stands in for it.

## The checks

**Failures** — the statement is invalid or asserts something false:

| Class | Meaning |
|---|---|
| `schema` | A lib-cove-bods JSON Schema error. |
| `bods_additional` | A lib-cove-bods additional check, except the unknown-identifier-scheme advisory (the exclusion `test_bods_libcovebods.py` makes). |
| `date_in_future` | `statementDate`, a founding/dissolution/birth date or an interest date after the day of the run. |
| `statement_after_publication`, `retrieved_after_publication` | The claim, or OpenCheck's download, dated after the statement was published. |
| `start_after_end` | An interest that ends before it starts. |
| `bulk_dated_today` | A statement from a `snapshot` or `curated` source dated the day of the run that no cut can have dated: no `source.retrievedAt` (nothing declared — the Phase 314 conftest rule, applied to production), or, on a lookup, a source that declared no `source_as_of` (dated by its build alone). A deepen dated today with a `retrievedAt` may be a cut the register published that morning — ASP Moldova exports on Mondays, the sweep's day — and is not flagged (Phase 324). |
| `lookup_failed`, `deepen_failed` | The API returned an error for a subject that should map — the Phase 315 PRH/CRO class. A 502 or 504 (the register did not answer OpenCheck in time) is asked once more, 30 seconds later, before it counts; a 500 is never retried. |
| `declaration_subject_not_subject` | A `declarationSubject` that is no party's `recordId` in the bundle, a source whose statements name more than one subject (the pre-phase shape, every party naming itself), or a named subject that does not name itself. BODS v0.4: every statement about a declared network carries the subject's `recordId` as its `declarationSubject`; OpenCheck publishes one network per source bundle, its subject the looked-up company as that source records it. |
| `stale_statement_id` | An OpenCheck statement whose `statementId` is not the content-addressed id of its `recordDetails` and `recordStatus` — an edit after the mapper that bypassed `refresh_statement_id`. Since the content-addressed statementId phase a statement's id is derived from its `recordId` and a digest of its content, so a record that changes gets a new `statementId` and an unchanged one keeps its id (BODS v0.4: a `statementId` is unique per statement, a `recordId` is stable across a record's versions). Another publisher's statements are not checked. |
| `annotation_pointer_invalid` | An OpenCheck statement carrying an annotation whose `statementPointerTarget` is not a JSON Pointer that resolves on that statement. lib-cove-bods runs its own `annotation_statement_pointer_target_invalid` check on entity statements only, so a bad pointer on a relationship statement passed every check until this one — the ЄДР founder-share notes carried a sentence as their target. The same rule runs on every mapper in the test suite. |

**Warnings** — honest but weaker than it should be, or a known backlog. Since
Phase 317 the provenance warnings apply only to statements **OpenCheck
published** (`publicationDetails.publisher.name` starting "OpenCheck"):
another publisher's statements served verbatim — the stored Open Ownership
bundles, `meip` — are immutable and keep their own blocks.

| Class | Meaning |
|---|---|
| `cut_as_retrieval` | `retrievedAt` at midnight on the statement's own date, for a snapshot source that declared no separate `source_as_of`: the pre-Phase-314 conflation. Lookups only. |
| `no_retrieved_at` | A statement from a source that was read, with no `source.retrievedAt`. |
| `no_source_id` | A `source` block without `opencheckSourceId`. |
| `source_type` | `source.type` disagrees with `OFFICIAL_REGISTER_SOURCES`. |
| `ended_not_closed` | Every interest of a relationship has ended, but `recordStatus` is not `closed`. Since Phase 317 the relationship factory closes these itself, so any count here is a mapper building statements by hand. |
| `deepen_empty` | `/deepen` answered 200 for a probe subject with **no** statements, so no other rule saw anything and the source would read clean unchecked (Phase 327). The message says why, from the response's `raw`: not read (`is_stub` — no key, no live access, or it did not answer), the register's own "no record", a record dropped by the name check, or answered but mapped nothing. MCA India warns every week until `DATA_GOV_IN_API_KEY` is configured; a rate-limited KvK warns the week it happens. |

The report also carries, per source, how many statements it published, how
many carry `retrievedAt`, how many are dated by the retrieval day, and how many
distinct `statementDate` values they use. A source with every statement dated
by its retrieval day is the signature the dates audit removed; it is a number
to watch, not a rule to fail.

Since 8 Dec 2026 the diff also names every source whose share of statements
dated by the retrieval day **rose** or **fell** by 10 percentage points or more
since the last published run (`DATING_SHIFT_POINTS`), with the counts behind
each share, and the sources that published statements on one side only. The
history file keeps each run's dating table, so a slow drift is visible across
the 26 runs it holds. A rise is the one to read: a source sliding back towards
dating every statement the day it was read.

## Week over week

The diff is per `check|source` against the last **published** report: new,
resolved and changed counts. No published report means "no comparison
available", never "nothing changed". The job reports first and fails last:
any failure reds the run, with the report attached.

## Cadence

GitHub fires this repository's Monday schedules hours late. The Actions run
list, read on 9 Oct 2026, shows the 07:30 source-health cron starting between
13:37 and 16:17 UTC since August, and the findings regression's 08:30 one at
17:16. So the triage task runs on **Tuesday morning**, and treats a report
whose `generated_at` is more than three days old as "the sweep did not publish
this week" — which is itself the finding.

## The weekly triage task

A Claude scheduled task reads the published report every Tuesday and:

1. checks the run published this week (else reports that and stops);
2. reads the diff, and for every **new** or **grown** `check|source` pair
   reproduces one example against production (`/deepen`, or the statement in
   the report) and identifies the mapper or adapter at fault in the repo;
3. raises or updates one ticket per defect in the OpenCheck Tasks database in
   Notion, with the evidence and a proposed fix — never a duplicate of an open
   ticket for the same pair;
4. for a defect with a clear, contained fix, builds it on a branch with a
   test, runs the backend suite, and leaves it as a git bundle for review — it
   never pushes or merges;
5. writes a short dated note to the project (`claude/bods-quality-check-<date>.md`)
   with what was new, what was resolved and what it did.

There is no known backlog since Phase 317: a warning that appears is new.

## First run (9 Oct 2026, before merge)

45 deepen subjects, 927 statements. Fixed in this phase:

- **ANAF Romania** and **Firmenbuch** published `address.country` as a bare
  code (`"RO"`, `"AT"`); BODS v0.4 wants a jurisdiction object. Both now go
  through `_addr`, as do ONRC's representative addresses.
- **Firmenbuch** dates of birth arrive as `YYYYMMDD` and were passed through
  verbatim into `birthDate`, which the schema rejects. `_at_date_iso` now
  reads `YYYYMMDD` and `MM.YYYY`, and returns no date rather than an invalid one.
- **ΓΕΜΗ** published a sitting director's scheduled term expiry (2028) as
  `endDate`, asserting the interest had ended. A future `dtTo` now goes into
  the interest's details ("term runs to …"); only a past one is an `endDate`.
- **EITI SOE** asserted `beneficialOwnershipOrControl: true` with a state body
  as the interested party (lib-cove-bods
  `interest_beneficial_ownership_interested_party_not_person`). It is now
  `false`; `STATE_CONTROLLED` reads the `controlByLegalFramework` shape, not
  the flag.

Left as warnings for dates-audit Phase D: `ended_not_closed` on NZ Companies
(42), RPVS (14), SEC EDGAR (1) and Wikidata, and `no_source_id` on the stored
Open Ownership GLEIF and UK PSC bundles (519).

**Resolved in Phase 317** (dates-audit Phase D): `ended_not_closed` closes in
`make_relationship_statement` (NZ Companies 42, RPVS 14 and SEC EDGAR 1, checked
against the production payloads), and the 519 `no_source_id` warnings on the
Open Ownership bundles are out of scope — they are OO's statements, not
OpenCheck's. See [Ended relationships](dates.md#ended-relationships-phase-317).

**After Phase 317** (9 Oct 2026, 14 subjects): no failures and one warning,
`cut_as_retrieval` on the EITI organisation index, whose `meta.generated` was a
bare day. Phase 318 stamps it to the second and refreshes the index.
