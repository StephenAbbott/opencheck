# Time Machine — change-over-time spec (draft)

**Status:** shipped as the History tab (Phase 190) · **Owner:** Stephen · **Last updated:** 2026-09-09

A "Time Machine" / History view for OpenCheck that surfaces a simplified
timeline of **notable** changes to an entity's ownership, control and identity,
drawn from sources that publish historical data — starting with **GLEIF** and
**Companies House (UK PSC)**, and designed to extend to any future source.

Since Phase 190 it is a check mode of its own, `?mode=history`, rather than a
panel under a source card. See "Where it renders" below for why that move was
overdue.

The point is not the timeline widget (Structuriser and Stephen's own
[bods-timeline](https://github.com/StephenAbbott/bods-timeline) already do
single-source reconstruction). OpenCheck's distinct claim is **multi-source
change on one axis** — GLEIF's corporate-tree moves *and* Companies House PSC
moves for the same entity, reconciled through one model — and a live demo of the
**temporal half of [BODS v0.4](https://standard.openownership.org/en/0.4.0/)**
that almost nobody shows: `statementDate`, the stable `recordId` +
`recordStatus` (new/updated/closed) lifecycle, and interest
`startDate`/`endDate`. (`replacesStatements` was removed in 0.4 — versioning is
carried by the shared `recordId`.)

## Goals

- A per-entity timeline of notable ownership / control / identity changes.
- Live, general capability — works for any looked-up entity, not a curated demo
  subject (v1 decision).
- Source-agnostic core: a third source that publishes history maps into the same
  model with no changes to the renderer or the notability logic.
- Honest provenance — never present a change as more precise (in date or
  certainty) than the source actually supports.

## Non-goals (v1)

- Inferred narratives ("Owner A *replaced* Owner B"). We show **raw events**
  first and earn the right to infer later (Fork 2).
- A full BODS temporal *publishing* pipeline. We synthesise a timeline view; we
  do not (yet) republish a versioned BODS dataset.
- Reconstructing history for sources that only expose a current snapshot.

## Key finding that shapes the design

Both launch sources expose a **typed modification stream** per entity, queryable
live — they are *not* two different problems:

- **Companies House** — filing-history API returns discrete, pre-categorised
  events (CS01, PSC07, TM01, NM01, …) with real filing/effective dates.
- **GLEIF** — the modification-history endpoint
  (`/lei-records/{lei}/.../history`, exposed via the GLEIF MCP
  `gleif_get_modification_history_by_lei`) returns **field-level**
  modifications: `modificationType` (UPDATE/INSERT/DELETE), the exact `field`
  path, a `date`, and `valueOld` / `valueNew`. Query `record_type=LEI` for the
  entity record and `record_type=RR` for relationship (parent) changes.

So GLEIF needs **no snapshot-hoarding and no diffing** — it already hands us
old→new field transitions. Detection therefore reduces to **a per-source
allowlist** over a shared event model.

### The noise is the product

Heineken N.V. (`724500K5PTPSST86UQ23`) over 3+ years returned 15 GLEIF
modifications and **not one** was substantive: 5× `NextRenewalDate`, 7×
`LastUpdateDate`, an `EntityCreationDate` timezone-precision fix on an 1873 date,
and an `EntityCategory` backfill. The teaching parallel writes itself:

> A GLEIF `NextRenewalDate` update with nothing else == a Companies House CS01
> "confirmed, no change." Same administrative noise, different registry.

Filtering that noise *is* the feature. The allowlist is not a refinement bolted
on later — it is the core.

## Core model: `ChangeEvent` (raw-first)

**Decision:** a `ChangeEvent` carries the **raw registry change**, faithful to
the source, one row per modification (including the noise). Notability is a
*derived classification* (`tier`) computed on top, and the renderer suppresses /
shows by tier. This keeps the full audit trail and lets us offer "show
everything, including the noise" without re-querying or re-deriving.

```jsonc
{
  "source_id": "gleif",              // emitter: "gleif" | "companies_house" | …
  "subject_id": "<recordId>",        // OpenCheck stable recordId of the entity/relationship the change is about
  "record_type": "entity",           // "entity" | "relationship"

  // --- raw, source-faithful ---
  "raw_change_type": "UPDATE",       // GLEIF: UPDATE/INSERT/DELETE; CH: filing category code
  "raw_field": "/lei:.../lei:LegalName", // GLEIF field path; CH: filing type/description
  "value_old": "OLD CO LTD",         // null on INSERT / first observation
  "value_new": "NEW CO PLC",         // null on DELETE
  "raw_payload_ref": "<id/url>",     // link back to the source record / filing

  // --- derived classification ---
  "change_type": "LEGAL_NAME_CHANGE",// controlled codelist (see below); null if unmapped/noise
  "tier": 3,                         // 1 = ownership/control moved, 2 = identity/status, 3 = admin noise, 4 = board turnover
  "boosted": false,                  // true when a boost rule lifts an otherwise-Tier-3 event
  "boost_reason": null,              // e.g. "co-occurs with SANCTIONED within 30d"

  // --- temporal + provenance ---
  "event_date": "2025-12-09",        // best available date for the change
  "date_basis": "recorded",          // "effective" (CH filing) | "recorded" (GLEIF publish date) | "snapshot_window"
  "date_confidence": "medium",       // high | medium | low
  "date_range": null                 // [from, to] when date_basis == "snapshot_window"
}
```

Notes:

- `raw_*` fields are never dropped — a Tier-3 / unmapped event is still a valid
  `ChangeEvent`; it just won't render by default.
- `change_type` is the **source-agnostic codelist** (below). Each source maps
  its raw vocabulary into it. A third source only has to write that mapping.
- `date_basis` is how we stay honest (see Provenance).

## Notability — the allowlists

`tier` and `change_type` are assigned by a per-source allowlist. Everything not
on an allowlist defaults to `tier: 3, change_type: null` (kept, hidden).

### Tier 1 — ownership / control actually moved

Maps to **relationship** `recordStatus` + interest `startDate` / `endDate`.

| `change_type` | GLEIF (`record_type=RR`) | Companies House |
|---|---|---|
| `OWNER_ADDED` | RR INSERT / RelationshipStatus→ACTIVE | psc01–05 (PSC notified) |
| `OWNER_REMOVED` | RR DELETE / RelationshipStatus→INACTIVE | psc07 (PSC ceased) |
| `CONTROL_BAND_CHANGED` | — (GLEIF has no %) | natures-of-control band crossing **25 / 50 / 75 / 100%** only |
| `CONTROL_NATURE_CHANGED` | — | ownership-of-shares ↔ voting-rights ↔ right-to-appoint |
| `PARENT_CHANGED` | StartNode/EndNode change; direct vs ultimate parent | — |
| `REPORTING_EXCEPTION_CHANGED` | ReportingException ↔ has-parent (NO_KNOWN_PERSON, NON_CONSOLIDATING, …) | — |
| `SHARES_FILED` | — | — (Israel: a share transfer, allotment or shareholder update recorded by the Corporations Authority — "recorded; parties not published") |

### Tier 2 — entity identity / status changed

Maps to **entity** `recordStatus: updated` + `statementDate`.

| `change_type` | GLEIF field (`record_type=LEI`) | Companies House |
|---|---|---|
| `STATUS_CHANGED` | `EntityStatus` (ACTIVE→INACTIVE) | company_status (Active→Dissolved/Liquidation) |
| `SUCCESSION` | `SuccessorEntity` / `SuccessorLEI`; `EntityExpirationReason` | merger / reconstruction filings |
| `LEGAL_NAME_CHANGE` | `LegalName` | NM01 / change of name |
| `LEGAL_FORM_CHANGE` | `LegalForm` | re-registration (Ltd↔PLC) |
| `JURISDICTION_CHANGE` | `LegalJurisdiction` | — |
| `REGISTRATION_RETIRED` | `RegistrationStatus` → RETIRED/MERGED/ANNULLED | dissolution / gazette |
| `ADDRESS_CHANGE` *(judgement)* | `LegalAddress` / `HeadquartersAddress` | AD01 |

### Tier 3 — administrative noise (kept, suppressed by default)

- **GLEIF:** `LastUpdateDate`, `NextRenewalDate`, `InitialRegistrationDate`,
  `ManagingLOU`, `ValidationSources`, `EntityCreationDate` precision fixes,
  `EntityCategory` backfills, `RegistrationStatus → LAPSED` (see boost rule).
- **Companies House:** CS01 confirmation statement with no delta, accounts
  filings, PSC statement housekeeping, address re-formatting, and an officer's
  own particulars changing (`CH01`–`CH04`, `288c`) — nobody joined or left the
  board, so it belongs here rather than in Tier 4.

### Tier 4 — who sits on the board (Phase 194, its own opt-in stream)

Turnover, and only turnover: `OFFICER_APPOINTED` and `OFFICER_RESIGNED`.

- **Companies House:** `AP01`–`AP04` and `TM01`/`TM02`; pre-2009, the bare
  `288` form whose event is only in the description the register wrote
  ("New director appointed", "Director resigned"), which is read rather than
  discarded — without it, 42% of a long-lived company's board filings say
  nothing. The officer's name comes from `description_values.officer_name`,
  which the register publishes only from the electronic era; an older filing
  records that a director left and never which one, and the tab says so.

**Why a fourth tier and not a promotion to Tier 2.** An appointment is not a
beneficial ownership change — a director is appointed to run a company, not
because they own it — and there are far more of them than there are notable
rows: Lloyds Bank PLC has 246 appointments and resignations against 10 notable
changes. In the notable stream they would bury what the tab leads on; in the
administrative stream (where they sat until Phase 194, untyped and unnamed)
they are unfindable. **The tier numbers are identifiers, not a rank** — `tier`
is published on `/history` and a client filters `tier === 3` for the
administrative stream, so board changes took the next free number rather than
renumbering what that filter selects. `TIER_RANK` in `timeline/model.py` is
the order to render in.

A Companies House filing carries no officer id, so a board row names a person
without being able to link to one. Linking rows to the person nodes the graph
draws needs the officers list, which does carry the id — a later ticket.

## Boost rule (Fork 1 — start static, this is the next step)

Notability has a **static base tier** plus an optional **boost** when an
otherwise-Tier-3 event co-occurs (within a time window) with another signal —
notably one of OpenCheck's existing **risk signals**. Examples:

- `RegistrationStatus → LAPSED` (Tier 3 alone) **+** a `SANCTIONED` /
  `RELATED_SANCTIONED` signal within ~30 days → surface as boosted.
- A cluster of ≥N changes in a short window → surface the cluster.

A boosted event keeps its base `tier` but sets `boosted: true` +
`boost_reason`, so the renderer can lift it without losing the classification.
This couples Time Machine to the risk engine — a deliberate, opt-in dependency.

## BODS v0.4 mapping

GLEIF's change log is **already update-structured**, so the mapping is close to
mechanical, and it answers "how do we structure the entity record so changes are
recorded as updates":

| ChangeEvent | BODS v0.4 |
|---|---|
| `raw_change_type` INSERT / UPDATE / DELETE | statement `recordStatus` = `new` / `updated` / `closed` |
| `event_date` | `statementDate` (= when GLEIF *recorded* it; provenance only) |
| `subject_id` | the shared, stable `recordId` (same value across the whole series) |
| Tier-1 add / remove | relationship statement + interest `startDate` / `endDate` |

**Critical rule — relationship interest dates ≠ the modification date.** For a
Level-2 relationship, the BODS interest `startDate` / `endDate` must come from
the GLEIF **`RelationshipPeriod`** (ACCOUNTING_PERIOD / RELATIONSHIP_PERIOD),
**not** from the modification `date`. The Morrisons dry-run proves why: GLEIF
first *published* the Market Bidco parent on **2023-11-25**, but the relationship
period shows consolidation began **2021-11-01** — a ~2-year reporting lag. Put
the economic date (2021-11-01) on the interest and keep the recording date
(2023-11-25) as `event_date` / provenance.

**Only the RELATIONSHIP_PERIOD dates the interest** (settled 23 Nov 2026). GLEIF
files an ACCOUNTING_PERIOD (and sometimes a DOCUMENT_FILING_PERIOD) beside it,
and its end is the end of the accounts that evidence the link, not of the link.
The log's paths carry no period index, so `relationship_periods` pairs each
`StartDate` / `EndDate` with the `PeriodType` that follows it in document order
(the log read oldest first), finds a later update by the value it replaces, and
gives no dates when the log cannot be paired. Until then the History tab took
the earliest start and the latest end across all periods, and EIDE SEAFOOD AS's
current ultimate parent read "from 2022-12-30 to 2023-12-31". The rows say
"Consolidating parent recorded / removed" and "Consolidated by its ultimate
(direct) parent", name the parent from the Golden Copy mirror beside its LEI,
and never show GLEIF's codelist value.

**OpenCheck already has half the spine.** `_stable_id(source_id, local_id)` is
deterministic, so the same entity already gets a **stable `recordId` across
observations**. What's missing today is (a) letting `statementDate` reflect each
modification's date rather than "now", and (b) computing `recordStatus` from the
change instead of always emitting `new`.

*Update (Phase 100):* (a) is now partly done. `statementDate` is no longer
"now" — it is the register's own declaration date where the source publishes
one (GLEIF `registration.lastUpdateDate`, Companies House PSC
`notified_on`/`ceased_on`, SEC 13D/13G filing date), falling back to the
retrieval date from Phase 99 and only then to today. For GLEIF that is exactly
the "each modification's date" this section asks for, since `lastUpdateDate`
moves with each LEI record update. (b) is untouched — `recordStatus` is still
`new` everywhere except ceased Companies House PSCs.

**Interop check before we encode this ourselves:** Open Ownership's
[`bodspipelines` GLEIF mapping](https://github.com/openownership/bodspipelines/tree/main/bodspipelines/pipelines/gleif)
already encodes the GLEIF lifecycle into `recordId` / `recordStatus` for the
published [GLEIF-in-BODS datasets](https://bods-data.openownership.org/source/gleif_version_0_4/).
We should match its conventions so OpenCheck's timeline output stays
interoperable with those datasets rather than inventing a parallel encoding.

## Provenance & date honesty (Fork 3)

Be explicit that the two sources differ in date meaning and certainty; never
render them as the same precision:

- **Companies House** → `date_basis: "effective"`, `date_confidence: "high"` —
  real filing / effective dates.
- **GLEIF** → `date_basis: "recorded"`, `date_confidence: "medium"` — the `date`
  is *when GLEIF published the change*, which can lag the real-world event
  (e.g. a name change recorded months later). Show what GLEIF says, labelled as
  GLEIF-recorded.
- **Future snapshot-only source** → `date_basis: "snapshot_window"`, populate
  `date_range`, render as a band, not a dot.

## Extensibility contract

To add a source to Time Machine:

1. Emit `ChangeEvent`s from the source's history endpoint (raw fields always
   populated).
2. Provide a mapping from the source's raw vocabulary → the `change_type`
   codelist + `tier`.
3. Set `date_basis` / `date_confidence` honestly.

The renderer, the tier suppression, the boost engine and the BODS mapping are
**unchanged**. The codelist is the contract.

## Where it renders (Phase 190)

The timeline is **the History tab** — `?mode=history`, the third topic tab,
between Subsidiaries and Climate & ESG.

Until Phase 190 it rendered behind a "Changes over time" button on each source
card whose source emits history. That was wrong in a way worth recording,
because the mistake is easy to repeat: the timeline is **entity-scoped and
all-source**, so every one of those five buttons mounted the same component
with the same LEI and rendered *the same merged timeline*. A report could show
it five times, each copy captioned by a source that had contributed only part
of it, and none of the five had a URL. `assemble.py` merges by design; a
per-source affordance for a merged artifact was always going to say something
untrue about what it opened.

What the tab adds beyond a home:

* **A coverage sentence built from the numbers** (`lib/historyMode.ts`), in the
  Subsidiaries tab's voice: how many registers publish a change log, how many
  changes that came to, over what span, and how many of them more than one
  register recorded. Corroboration is the merge's own evidence and is worth
  stating.
* **The scarcity said out loud.** Five of the registers OpenCheck reads keep a
  change log; the rest answer only about *now*. FATF R.24/R.25 ask registers to
  hold beneficial ownership records for at least five years, and in practice
  most keep changes of name, address and status far better than changes of
  ownership. A thin timeline is nearly always a record-keeping fact rather than
  a fact about the company, and the tab says so above the rail rather than
  leaving silence to be read as evidence.
* **Ten rows, then a control.** Notable histories are short (GSK 10, Shell 5,
  BP 3) but the administrative stream underneath is not — GSK's is 1,121 — and
  it used to render in one press.
* **A link per row.** `/history` grew `registry_numbers` in Phase 190 for this:
  the four national registers each address the company by their own number, and
  without it a New Zealand, Estonian or Danish row could be shown and not
  sourced.

## Emitters (current)

Nine sources feed the timeline. GLEIF's modification log is `recorded`; the
registers that publish dated, effective-from records give
`date_basis: "effective"` / `date_confidence: "high"`, and Latvia's
beneficial-owner and officer tables, which carry only the day the register
entered the row, give `recorded` / `high`:

| Emitter | Source of history | Date basis | Notes |
|---|---|---|---|
| `gleif` | field-modification change log (LEI + RR records) | recorded | the original; corporate-tree + identity diffs |
| `companies_house` | filing-history API (typed categories) | effective | UK PSC / filing events |
| `nz_companies` | NZBN `FullEntity` + `/history/*` endpoints | effective | directors/shareholders + name/status/address |
| `ariregister` | The register's X-Road SOAP history (credentialed), and the `registrikaardid` open-data file in the daily index (no credentials) | effective | Estonian registry-card + beneficial-owner history; every numbered card entry (type and date) in the administrative stream — and, when the SOAP history was not read, the card's status, name and succession entries as notable rows; the general data's dated status changes (dissolution decisions, bankruptcies) and mergers, divisions and transformations, naming the other companies. Since the Estonia–Latvia emitters phase the person rows are **tiered by role**: shareholders (`OSAN`, `O`, `S`), founders and beneficial owners are Tier-1 owner events; board members, procurists, liquidators, partners and the supervisory board are Tier-4 officer events, and so is a beneficial-owner-list row coded `J` / `C` — a board or council member the register names because no owner was identified, worded "named on the beneficial-owner list because no owner was identified", never as an owner; auditors and the share registrar are Tier-3 rows. A row ending the day the next row of the same party and role begins is one re-registration — `CONTROL_BAND_CHANGED` naming both sizes when the holding changed, an administrative row when it did not (a Nasdaq CSD account moved between types), `OFFICER_DETAILS_CHANGED` for an office renewed — never a remove + add pair, and a Nasdaq account prefix is stripped from the holder's name |
| `cvr_denmark` | CVR / Datafordeler bitemporal records (`virkningFra`/`virkningTil`) | effective | name / legal form / status / registered-seat address |
| `ny_dos` | the All Filings, status, name and address rows the adapter fetch returns (Phase 263) | effective (CEO rows `snapshot_window`) | New York filings, status and name history; chief executive changes between two statements |
| `ur_latvia` | UR's open data on data.gov.lv (CC0, no key): the lookup's tables plus six dated event tables read on the `/history` path only | effective; `recorded` for beneficial owners and officers | **Additions only for people** — UR publishes no end date on any people table, so the emitter says when each *current* shareholder, stockholder, beneficial owner and officer was entered and never a departure, and the tab says so. Former names dated by the day each ended; termination, liquidations, reorganisations (naming the other company), insolvency proceedings opened and ended, suspensions as Tier 2; securing measures and a depository's dematerialised-shares row as Tier 3 |
| `bodacc` | BODACC, France's official bulletin of company notices (opendatasoft Explore v2.1, `annonces-commerciales`, keyless, Licence Ouverte 2.0), read live per SIREN and cached a day (the BODACC ticket, 11 Nov 2026) | effective for a judgment (the judgment's date), recorded otherwise (the publication day) | Every notice about the company — as the subject, or as the **seller** of a business — is one row, linked to its notice on bodacc.fr (`record_url`). Collective proceedings opened, converted, extended, resumed, closed or under a plan; conciliation; professional recovery; a removal from the register and a dissolution are Tier-2 `STATUS_CHANGED`; a change of name `LEGAL_NAME_CHANGE` with the new company name; a universal transfer of assets `SUCCESSION`; a sale **`BUSINESS_SOLD`** (Tier 2, a relationship row) naming the buyer by SIREN and name only where the buyer is a company. Everything else — other modifications, purchases, a new establishment, the registration, accounts filed, claims filed in a procedure, a withdrawn notice — is Tier 3. **No person is ever named** (sole traders, directors, liquidators, `complementJugement`): the reader copies notices by allowlist. Personal-bankruptcy and management-ban judgments are left out. A rectificatif replaces the notice it corrects; an annulation withdraws it. BODACC rows never merge with each other (`assemble._DISCRETE_SOURCES`): an opening and a closure inside the 400-day window stay two rows. A BODACC that did not answer is `registers_unavailable`, said on the tab, never an empty log; a SIREN past 1,000 notices is `registers_truncated` |
| `ica_israel` | the Israel Corporations Authority's change log (`ica-changes` on data.gov.il, CC BY) in the daily index, carried past its one-year window from build to build | recorded | **The thinnest record of any emitter**: each row says that a request of one type had its status updated on one day — not the day it was filed: a request whose status moves comes back under the new day — never what it changed to. Winding-up, liquidation, revival and strike-off requests are Tier-2 `STATUS_CHANGED`, mergers `SUCCESSION`, a change of name `LEGAL_NAME_CHANGE` — each with `value_new` the request ("Change of name (…) recorded"), never a status or name reached. Share transfers, allotments and shareholder updates are Tier-1 `SHARES_FILED`, one entry each, worded "recorded; parties not published" (Stephen, 11 Nov 2026; "recorded", not "filed", since 12 Nov 2026). Directors added or removed are Tier-4 with no person. Charges, officers, capital, articles, the annual report and corrections are Tier 3. `registers_kept_since` names the day OpenCheck's copy starts; the tab says an empty timeline before it is a log not kept |
| `sirene` | INSEE's Sirene register: the legal unit's history periods (`periodesUniteLegale`), which the `sirene` adapter's ordinary `/siren/{siren}` read returns (needs `INSEE_SIRENE_API_KEY`) | effective; `recorded` (low) for INSEE's processing dates | Each period compared with the one before; only a change from one real value to another is an event — INSEE's `changement…` flags are not read (blank → value is the first time INSEE recorded it; the société-à-mission flag fires with no change). Name `LEGAL_NAME_CHANGE`, A ↔ C `STATUS_CHANGED`, legal form `LEGAL_FORM_CHANGE` — all Tier 2. Head-office moves (the new SIRET, no address), activity within one NAF version, trading name, and ESS / société à mission N ↔ O are Tier 3; a NAF version switch is a recode and dropped. A change dated 1 January up to 2008 or any 25 December is INSEE's yearly processing: the tab says "recorded by INSEE in <year>". A sole trader's name is never kept (Stephen, 11 Nov 2026) |

**Denmark is the cheapest emitter to date.** CVR is bitemporal by design, so the
full validity history is *already* in the lookup bundle's `_raw_*` blocks — the
adapter fetches every `virkning` period and only collapses to the current state
at the summary step. The emitter reconstructs transitions (sekvens-0 legal names,
legal form, status from the preserved `_raw_virksomhed` list, registered-seat
address) with **no extra API call** and skips no-op re-registrations; `branche`
(industry) recodes are kept raw-first as Tier-3 admin noise.

## Worked example — Wm Morrison Supermarkets (recommended demo subject)

`213800IN6LSRGTZSOS29` — the 2021 Clayton, Dubilier & Rice take-private. The
single best demo entity found: a real ownership change visible **live** in both
GLEIF record history and GLEIF relationship history, all key-free.

**What the allowlist correctly surfaces (notable):**

| Date (GLEIF-recorded) | `change_type` | Tier | Detail |
|---|---|---|---|
| 2021-12-09 | `LEGAL_NAME_CHANGE` | 2 | "WM MORRISON SUPERMARKETS **P L C**" → "… **LIMITED**" — the take-private fingerprint |
| 2022-01-11 | `LEGAL_FORM_CHANGE` | 2 | ELF `B6ES` (PLC) → `H0PO` (private limited) |
| period from 2021-11-01 | `OWNER_ADDED` | 1 | new direct parent **MARKET BIDCO LIMITED** (`549300RKU7UEPSC42U63`, CD&R vehicle), `IS_DIRECTLY_CONSOLIDATED_BY` |

The parent's own direct/ultimate parent is a **reporting exception** (CD&R funds
have no LEI) — the timeline ends honestly at "top of the public tree."

**What it correctly suppresses (noise):** of ~55 LEI-record modifications, only
the three above are notable. The rest: `NextRenewalDate` ×7, `LastUpdateDate`
×9, `@xml:lang` inserts, `EntityCreationDate` (1940) backfill, `EntityCategory`
backfill, a `LAPSED`→`ISSUED` renewal cycle (Jan 2022), and address `Region`
recodes (GB-UKM→GB-ENG→GB-BRD). Noise ratio ≈ 95%.

**Two gotchas the dry-run surfaced — now folded into the rules above:**

1. **LegalForm encoding changes are false positives.** A 2018 modification
   moved the form from free-text `8888` + OtherLegalForm "PUBLIC LIMITED
   COMPANY" to ELF code `B6ES` — *still PLC*, just better encoded. A naive
   "LegalForm changed → notable" rule fires wrongly here. **Guard:** map ELF
   codes to a form *class* and only flag when the class actually changes (the
   real PLC→Ltd is the *2022* `B6ES`→`H0PO` event, not the 2018 recode).

2. **Relationship dates lag by years** (see the critical rule under BODS
   mapping). Use the period start, not the publish date.

**Cross-source bonus:** the relationship's `ValidationReference` fields are
literal Companies House filing-history PDF URLs
(`find-and-update.company-information.service.gov.uk/company/00358949/…`) — GLEIF
Level-2 is corroborated *by* CH filings. As a *change* it's noise, but it's a
ready-made provenance link between the GLEIF and CH halves of the same timeline.

## Seventh emitter — Latvia (dated current records, additions only)

The Estonia–Latvia emitters ticket (3 Nov 2026) set out to add two registers
and found one already there: Estonia has fed the timeline since the
registry-card phases, so its share of the ticket became the role re-tiering
in the table above. Latvia is the new emitter, and it is the first whose
source publishes **no removals**. Measured on 3 Nov 2026: the
`beneficial_owners` (200,381 rows), `members` (186,250), `stockholders`
(22,491) and `officers` (283,108) tables on data.gov.lv carry current rows
only — no `date_to`, no ended rows, no change log; a removed party leaves the
next day's file and rows are edited in place (1,908 member, 5,412 BO and
27,098 officer rows have `last_modified_at` after `registered_on`). UR's own
open-data documentation names no history files beyond the name history, and
the paid route (UR information services, resellers) is not openly licensed —
the KvK rule. Diffing the daily files would reconstruct removals from now on,
but only by OpenCheck storing person names over time, which the watchlist
deliberately does not do; a count-only Latvian delta for the watchlist's
register tier is a separate ticket.

**What the role re-tiering left on the wrong tier** (the History-tiering
follow-up, 4 Nov 2026). Two things, both checked against every person-role
code in the register's vocabulary (47, read off the daily index of 25 Oct
2026) and the real SOAP and REST history of Eesti Energia AS and Bolt
Technology OÜ:

- **`O`, the OÜ shareholder off the card, was in no role table**, so it fell
  to the administrative stream — every private limited company's shareholder
  history sat on Tier 3 (Bolt Technology OÜ: 643 rows). `YHLLV`, a
  cooperative member with additional liability, was on the board stream while
  `YHL` was ownership. Both are ownership now, and a test pins the stream of
  all 47 codes and that every shareholder role the ended-ownership reader
  counts is ownership here too.
- **`J` / `C` beneficial-owner-list rows are the board stream** (Stephen):
  the register names the person because no owner reached the threshold, the
  mapper marks the interest `beneficialOwnershipOrControl: false`, and Tier 1
  says ownership moved. Eesti Energia: 36 of its 42 BO history rows. The
  same person becoming an owner the day the designation ends is a designation
  ending and an owner arriving, never a re-registration of one row.

Partners (`TOSAN`, `UOSAN`, `EUSOS`, `EUSOS2`) stay on the board stream, as
the mapper types them (Stephen), although the ownership-chain walk follows a
corporate partner as a holder.

So `timeline/ur_latvia.py` is the New Zealand shape with one side missing:

| UR table | ChangeEvent | Tier | Date |
|---|---|---|---|
| `members` (SIA), `stockholders` (AS) | `OWNER_ADDED` — share count and nominal value in `counterparty` | 1 | `date_from` (effective); `registered_on` (recorded) where none |
| `beneficial_owners` | `OWNER_ADDED` | 1 | `registered_on` (recorded) |
| `officers` | `OFFICER_APPOINTED` — position, governing body, representation rights | 4 | `registered_on` (recorded) |
| `register` `terminated` / `closed` | `STATUS_CHANGED` | 2 | `terminated` |
| `register` `registered` | administrative row (as a CH incorporation filing) | 3 | `registered` |
| `historical_names` | `LEGAL_NAME_CHANGE`, each former name to the next by date, the last to the current name | 2 | `date_to` |
| `liquidations` | `STATUS_CHANGED`, the grounds in `raw_field` | 2 | `date_from` |
| `reorganizations` | `SUCCESSION`, the other company's number as `counterparty`, "into" from the source side and "from" on the final side | 2 | `registered` |
| `maksatnespejas-procesi` | `STATUS_CHANGED` opened, and ended with the resolution | 2 | `proceeding_started_on` / `proceeding_ended_on` |
| `suspensions-prohibitions` | `STATUS_CHANGED`, the authority's decision in `raw_field` | 2 | `date_from` |
| `securing-measures` | administrative row — a prohibition on disposing of shares or reducing capital, the case and institution in `raw_field` | 3 | `date_from` |
| a `DEPOSITORY` stockholder row | administrative row — shares held in dematerialised form, holders not named | 3 | `date_from` |

Two readings of the register are kept honest by the frontend: a `recorded`
row with no GLEIF source reads "as entered by the register" rather than "as
recorded by GLEIF" (`basisLabel` in `lib/historyMode.ts`), and
`REGISTER_READ_NOTES.ur_latvia` says beside the register list that a
shareholder, beneficial owner or officer who has left does not appear. The
historical names come from UR's daily raw file
(`dati.ur.gov.lv/register/register_name_history.csv`, cached a day) for the
lookup and the timeline alike, because the CKAN datastore's copy stopped
being reloaded on 24 March 2025; the CKAN copy is the fallback when the
download fails. The six event tables are fetched by
`UrLatviaAdapter.fetch_timeline_data` on the `/history` path only, never per
lookup, and a table that does not answer is named in `unavailable` and logged
rather than read as empty.

## Third emitter — New Zealand (dated-record reconstruction)

New Zealand is a third *shape* of source, which is exactly what the
source-agnostic model was built to absorb. GLEIF is a field-diff stream
(`recorded` dates), Companies House a typed filing stream (`effective` dates);
**New Zealand is dated current-and-historic records** that we reconstruct events
from — and the dates are real effective dates, so NZ events are
`DateBasis.EFFECTIVE` / `DateConfidence.HIGH` (no snapshot-window guessing).

The NZBN `FullEntity` (already fetched for the NZ source) plus three dated
history endpoints feed `timeline/nz_companies.py` → `nz_change_events()`, which
emits `ChangeEvent`s directly (passed to the assembler via `extra_events`, since
there's no raw stream to classify):

| NZ record | ChangeEvent |
|---|---|
| `shareAllocation[].shareholder[]` `appointmentDate` / `vacationDate` (current) | `OWNER_ADDED` (+ `OWNER_REMOVED`), interest start/end; share % in `counterparty` |
| `historicShareholder[]` (`appointmentDate` + `vacationDate`) | `OWNER_ADDED` + `OWNER_REMOVED` |
| `roles[]` directors (`startDate` / `endDate`) | `OWNER_ADDED` / `OWNER_REMOVED` (control; role in `counterparty`) |
| `/history/entity-names` | `LEGAL_NAME_CHANGE` (transition from prior name) |
| `/history/entity-statuses` | `STATUS_CHANGED` |
| `/history/addresses` (per address type) | `ADDRESS_CHANGE` |

Notes: shareholders are ownership and directors are control, but the codelist
has no director-specific type — both use `OWNER_ADDED`/`OWNER_REMOVED` (Tier 1)
with the role + share % carried in `counterparty` (e.g. *"John Doe — director"*,
*"Jane Smith — shareholder (60.0%)"*). Identity history endpoints give dated
transitions (the earliest entry is the original state, not a change). NZ is
gated on `NZBN_API_KEY` and entered from the NZ source card's "See timeline"
button — which is what makes the timeline useful for NZ entities, since for them
GLEIF is mostly admin noise and Companies House is empty. NZ ownership events
stay their own entries (different identifiers from GLEIF parents / CH PSCs);
name/status changes can corroborate GLEIF's via the existing entity de-dup.

Follow-on: a per-entity deep link on the NZ source chip (v1 shows the label
only), and promoting directors to a distinct control change type if the generic
"Owner / parent" label proves confusing in testing.

## Open questions / next steps

1. **Codelist freeze.** Lock the `change_type` values and the two allowlists
   above (Stephen to edit). This is the editable artifact.
2. **CH band-crossing logic.** Confirm we map *only* statutory band crossings
   (25/50/75/100%), not raw percentage wobble.
3. **Boost engine scope.** Decide the co-occurrence window and which risk
   signals are eligible to boost.
4. **OO `bodspipelines` reconciliation.** Confirm the recordId / recordStatus
   conventions to match for interop.
5. **API shape.** Likely `GET /history?lei=` (and `?company_number=`),
   returning `ChangeEvent[]` + a `tier`-filtered default view; lazy, never on
   the main lookup — same pattern as `/securities`.
6. **Cheapest test.** Run GLEIF + CH history for one entity that *did* change
   ownership (not Heineken) and hand-verify the allowlist catches the real
   moves and drops the noise, before building the renderer.
