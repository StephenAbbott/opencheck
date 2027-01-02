# Development notes: risk engine

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Frontend: Risk signal system

**`frontend/src/components/risk/RiskChip.tsx`**: `RISK_PRESENTATION` maps signal codes to `{label, classes}`. `CONFIDENCE_DOT`: `high`=`●`, `medium`=`◐`, `low`=`○`.

**Signal codes and colours** (bg / text):
- `SANCTIONED`, `RELATED_SANCTIONED` → rose (#ffe4e6 / #be123c)
- `SANCTIONS_CONTROLLED`, `RELATED_SANCTIONS_CONTROLLED` → deep rose (#ffe4e6 / #9f1239) — OpenSanctions `sanction.control`; deliberately the same rose family as SANCTIONED one shade darker, **not** the red of `FATF_BLACK_LIST` (#fee2e2 / #991b1b): an earlier red-50/red-800 pass was indistinguishable from FATF on the rendered share card. Sits between SANCTIONED and SANCTIONS_LINKED in both colour and `SIGNAL_STYLE.severity` (7 / **6** / 3). Chip label mirrors OpenSanctions' own display name, "Sanction ownership or control"; `og_image.py` carries the shorter "Sanction control" because the long form truncates in the share card's fixed-width pill
- `SANCTIONS_OWNERSHIP_TEST` (Phase 342) → the deep sanction-control rose (`SANCTION_CONTROL_CLASSES`, shared with `SANCTIONS_CONTROLLED`), graph severity 6, mark "50"; `SANCTIONS_OWNERSHIP_TEST_POSSIBLE` → slate context palette, severity 0, mark "50?". Labels name a test ("Sanctions 50% test met" / "…: may meet"), never "Sanctioned"
- `SANCTIONS_LINKED`, `RELATED_SANCTIONS_LINKED` → amber (#fef3c7 / #b45309)
- `EXPORT_CONTROLLED`, `RELATED_EXPORT_CONTROLLED` → deep rose (#ffe4e6 / #9f1239), severity **5** — a listing of the party itself, above DEBARMENT (4), below SANCTIONS_CONTROLLED (6). `EXPORT_CONTROL_LINKED` (+related) → amber, severity 3; `EXPORT_RISK` (+related, upstream label "Trade risk") → orange, severity 2. No suppression within the export family — upstream declares no superset relationship (Phase 118)
- `COUNTER_SANCTIONED`, `RELATED_COUNTER_SANCTIONED` → slate (#f1f5f9 / #334155) — OpenSanctions `sanction.counter`. Deliberately **outside** the rose/amber sanctions ramp, not merely a lighter rose: the Phase 105 failure was a counter-designation by a non-democratic regime reading as a shade of "Sanctioned", and any red or amber reproduces it. Graph `SIGNAL_STYLE.severity` is **2** — below `SANCTIONS_LINKED` (3), inverting the structural ranking on purpose, since the graph stacks worst-severity-wins and a counter-listing must never outrank a signal with an actual compliance consequence. `RiskChip.test.ts` fails the build if either chip's classes match `/rose/` or `/amber/`
- `FATF_BLACK_LIST` → red (#fee2e2 / #991b1b)
- `PEP`, `RELATED_PEP` → violet (#f5f3ff / #6d28d9)
- `COMPLEX_CORPORATE_STRUCTURE` → retired Phase 272; slate context palette for stored reports only
- `FATF_GREY_LIST` → orange dark (#fff7ed / #9a3412)
- `EU_TAX_NON_COOPERATIVE` (Phase 319) → cyan, the `oo.taxlist` token tier (#ecfeff / #155e75), graph severity 1 — Annex I of the EU tax list; a tax-governance list with no AML EDD obligation, so deliberately outside the rose/red/orange AML ramp. Annex II is not read. See `docs/risk-signals.md`
- `NON_EU_JURISDICTION` → slate context palette (orange on the og share card)
- `OFFSHORE_LEAKS` → amber (#fef3c7 / #92400e)
- `TRUST_OR_ARRANGEMENT` → indigo (#eef2ff / #4338ca). **Never a foundation**, as the subject or above it (Stephen, 29 Dec 2026, on the AMLR Chapter IV ticket): the words are out of `_TRUST_LEGAL_FORM_FRAGMENTS`, and `_FOUNDATION_FORM` keeps one out even where a source types it an arrangement. The layered-chain element and `structure_arrangements` read the same function
- `COMPLEX_OWNERSHIP_LAYERS` → sky (#f0f9ff / #0369a1)

**Signal→BODS node mapping** (evidence fields) — owned by `frontend/src/lib/signalScope.ts`, **not** by `BODSGraph.tsx`. Add a new evidence shape there and every consumer picks it up:
- `SANCTIONED`, `PEP` → `evidence.statement_id` (added in Phase 45 via `_bods_stable_id(source_id, hit_id)` in `risk.py`)
- `RELATED_SANCTIONED`, `RELATED_PEP`, and a related party's `OFFSHORE_LEAKS` (icij) → `evidence.subject_statement_id`, plus `evidence.subject_statement_ids[]` when the party spans several statements. Since Phase 282 a related-party screen emits **one signal per party per upstream record** naming every statement of the deduped party (`related_targets.attach_to_party`), never one copy per statement — a consumer that needs "which statements" reads the list, and anything counting signals counts parties
- `TRUST_OR_ARRANGEMENT`, `NOMINEE`, `STATE_CONTROLLED` (Phase 240) → `evidence.matches[].statement_id`
- `NON_EU_JURISDICTION`, `FATF_BLACK_LIST`, `FATF_GREY_LIST`, `EU_HIGH_RISK_THIRD_COUNTRY`, `EU_TAX_NON_COOPERATIVE` (Phase 319), `SUBSIDIARY_LISTED_JURISDICTION` (Phase 273) → `evidence.jurisdictions[].statement_id`. Since Phase 273 the list signals hold only the subject and its owners (`position`: `subject` / `above`); subsidiaries are in the slate context note
- `COMPLEX_OWNERSHIP_LAYERS` → `evidence.longest_path[]` (array of statementIds, subject first — the chain runs upwards from it) plus `evidence.subject_statement_id`

**Signal scoping across render sites (Phase 109)** — `RELATED_*` signals are assessed against the **merged** bundle late in `_lookup_pipeline` and ride on the top-level `risk_signals` event; a `/deepen` response carries only that source's own findings. So the three `BodsGraphExplorer` render sites see different lists, and the two per-bundle ones saw no cross-source signals at all: a node the risk panel called sanctions-linked rendered unbadged, i.e. as "checked and clean".

`lib/signalScope.ts` closes that gap. `scopeCrossSourceSignals(signals, statements)` keeps a signal only when its code starts with `RELATED_` **and** `signalStatementIds()` intersects the bundle's `statementId`s; `buildSignalMap()` (moved here from `BODSGraph.tsx`) is built on the same mapping, so the filter and the badge renderer cannot drift — that drift was the bug. Wiring: `App.tsx` → `QuickCheckPanel` → `SourceBucketCard subjectSignals` → `HitRow` → `DeepenBlock` (merged with `detail.risk_signals` via `mergeSignals`, plus a caption naming the count); `FullCheckPanel` → `SubsidiaryNetwork signals`. `EsgPanel`'s `DeepenBlock` defaults to `[]` — deliberate, it has no subject-level list.

Scoping is **RELATED_\* only, on purpose**. Subject-level codes stay out because their evidence is computed over the merged graph: a source bundle usually holds only a fragment of a `longest_path`, so badging `COMPLEX_OWNERSHIP_LAYERS` there would assert something untrue of the graph on screen (same for `FATF_*` via `jurisdictions[]`). `signalScope.test.ts` pins that exclusion — widening it should require editing a test, not relaxing a predicate.

**"As filed" annotations (Phase 108)** — `frontend/src/lib/annotations.ts` holds the pure logic plus a **module-scoped** toggle store (`getAsFiled` / `setAsFiled` / `subscribeAsFiled`, read in components via `useSyncExternalStore`). Deliberately not per-card React state: a lookup renders many source cards and they must switch together. Default is OpenCheck's reading, and the toggle only renders when `annotatedFieldCount(statements) > 0`. `annotationsAt()` matches the RFC6901 pointer **exactly** — never a prefix — so an annotation on `/recordDetails/interests/0/type` cannot be attributed to interest 1 or to the whole interest. Unescape `~1` before `~0` or a field named `a~1b` addresses `a/b`. Wired into `PersonStatementCard` (birthDate) and `RelationshipStatementCard` (interest types); add new call sites by passing the annotation array to `<AnnotatedValue>`.

---

## Ended relationships in the risk engine (Phase 220)

`risk.py` reads `bods/lifecycle.py` (`statement_lifecycle`) through two
helpers: `_ended_relationship_ids(bods)` and `former_party_ids(bods)`.
Stephen's decisions (17 Sept 2026), which are what the code implements:

- **Structural signals keep ended relationships, and say so.** No signal is
  dropped or re-graded; where an ended link is part of what a signal counted,
  its summary gains "including ended relationships" (`risk.INCLUDING_ENDED`)
  and its evidence gains `includes_ended_relationships: true` +
  `ended_relationship_statement_ids`. **The keys are absent — not `false` —
  when nothing ended contributed**, so a current-only signal is unchanged.
  Covered: `COMPLEX_OWNERSHIP_LAYERS` (the DFS prefers, between equally long
  paths, the one with fewer ended links; a current record for the same pair
  makes the link current), `STATE_CONTROLLED` (qualified only
  when a state owner has no current holding; the overlay anchors on a current
  holding first), `NON_EU_JURISDICTION` (qualified when a non-EU party is
  reachable *only* through an ended link — `_upstream_entity_ids(...,
  current_only=True)`), textual `NOMINEE`, and `OPAQUE_OWNERSHIP` (an
  unspecified-reason relationship that ended, or a withheld party that is
  former). `_subject_entity_id` asks the whole graph for a unique sink first
  and the current graph only when that is ambiguous — current-first made a
  subject's ended owner the sink.
- **The verdict repeats the qualifier** (the ended-owner ticket, 22 Dec 2026).
  `verdict.py` reads `includes_ended_relationships` and never re-derives it:
  the layer sentence takes it from the chain it counts, a risk clause only when
  *every* signal behind it carries the flag. A new sentence built from a
  structural signal must do the same.
- **Related-party screens keep former parties and call them "former".**
  `cross_check._collect_targets` and `icij_check._collect_targets` set
  `target["former"]`; the summary reads "Former related party / entity"
  (`cross_check.related_party_label`), evidence carries `former: true` (absent
  otherwise), and so does OpenAleph's screening entry and EveryPolitician's
  row finding (`finding_everypolitician(..., former=)`).
- **"Former" is anchor-free and conservative**: the interested party of at
  least one relationship, every such relationship ended, and not the subject
  of any current relationship. It never invents a former party; it can miss
  one (a former owner that still has current owners of its own in the bundle).
  The looked-up company is never former — it is never an interested party.
- **Left alone on purpose:** the structured `NOMINEE` path still skips a
  ceased Companies House PSC (`ceased_on`), an older decision;
  `TRUST_OR_ARRANGEMENT` and the FATF / EU high-risk lists read entity
  statements, not relationships.
- **Nothing to change in `/signalstats` or the picker cards**: no code, no
  confidence and no source changed, and both read codes only. The narrative
  model does see the new wording, through each signal's summary.

Tests: `tests/test_risk_ended_relationships.py` (both ended shapes, the
BANK SADERAT PLC shape — one closed PSC record).

---

## OFFSHORE_LEAKS is gated by date and jurisdiction, never by ICIJ's flag (Phase 237)

`icij_check.py`. Found by the Opus 5.5 check (DQ-3): CLP HOLDINGS LIMITED
(Jersey, founded 2021) carried a **high** OFFSHORE_LEAKS off a Panama Papers
intermediary whose documents end in 2015, because ICIJ's `match: true` set the
confidence. Things that will be re-derived otherwise:

- **`match: true` decides nothing** — not the score threshold, not the
  confidence. It stays on `evidence["icij_match"]`.
- **The node's country and cutoff come from the reconcile `extend` service**:
  `POST /api/v1/reconcile` with an `extend` form field (`{"ids": [...],
  "properties": [{"id": "country_codes"}, ...]}`) — not `queries`. Rows give
  `country_codes` and `valid_until` ("The Panama Papers data is current through
  2015"); `jurisdiction` / `incorporation_date` were empty on every node sampled
  (24 Sept 2026). Asked only for candidates that passed the name gates.
- **Date gate:** the party's `foundingDate` (entity) or `birthDate` (person)
  year after the leak's last year → the match is dropped. Cutoff = ICIJ's
  `valid_until`, else `_LEAK_CUTOFF_YEARS`, whose dataset-wide entries are the
  *latest* sub-collection year or the publication year, so the table can only
  keep what the precise cutoff would drop. The subject's date is the
  **earliest** across its identity set. An unknown leak is not date-gated, and
  the evidence says so.
- **Only a jurisdiction match makes it high, and only for entities**: the
  party's BODS `jurisdiction` country (`US-DE` → `US`) or address country among
  the node's `country_codes`. Persons are always `medium` (Stephen, 24 Sept
  2026). A failed extend call is **not** a `DegradedSource` — matches stay
  medium, the safe direction.
- **The gates are on the evidence**: `gates` (sentences such as "gate passed:
  incorporation 1972-11-03 ≤ leak cutoff 2015", "jurisdiction HK = HK",
  "name-only match: capped at medium"), `date_gate`, `jurisdiction_gate`.

---

## Trade risk is not export control (the trade-risk headline ticket, 23 Dec 2026)

- `export.risk` is OpenSanctions' "Trade risk", set mostly by campaign groups'
  and researchers' lists. Never word it as an export-control finding; only
  `export.control*` topics are that.
- OpenSanctions does not say which dataset set a topic. `trade_risk.py` holds
  the seven that set this one. **Being on a list is not carrying the tag**:
  Shell PLC is in UANI's registry without `export.risk`, so the topic is
  always the trigger and the list only names its origin.
- **A record's `datasets` are not listings** (26 Dec 2026): they include
  registers, GLEIF and securities files. The card counts them as datasets and
  names a list only beside the topic it sets (`findings.finding_opensanctions`,
  `trade_risk.lists_for`, `debarment.list_titles`).
- A new upstream dataset that sets the topic reads "does not show which list"
  until it is added to `TRADE_RISK_LISTS`.
- **A campaign or research group's list is context** (Stephen, 24 Dec 2026),
  under codes of its own, `TRADE_RISK_REPORTED` and
  `RELATED_TRADE_RISK_REPORTED`: a code has one `kind`. The line is
  OpenSanctions' `publisher.official`, held as `TradeRiskList.official`. A tag
  whose list is unknown stays `EXPORT_RISK`, risk. `trade_risk.claims` makes
  the split, for a record on both kinds too. OpenAleph's records name no
  dataset; its collection title is the list (`datasets_for_collection`).

## Signals are counted by one rule (the signal-count ticket, 7 Dec 2026)

`opencheck/signal_tally.py` + `frontend/src/lib/signalTally.ts`, cases in
`frontend/src/lib/signalTallyCases.json` (run by both suites),
`tests/test_signal_tally.py`. Énergie Éolienne PPAW 2 Inc. read 0 / 2 / 2 / 7 /
10 risk signals on the verdict, page, share card, MCP and Markdown: each
surface counted its own way, and only the verdict knew that a low name-only
match is not a finding (Phase 293). Since Phases 247/282 one person against
five upstream records is five signals, so instance counts and summary-text
merges both inflate.

- **Never count signals by hand.** Risk = distinct `kind: risk` codes that are
  not name-only leads (`verdict.is_name_only_lead`); leads = parties, the
  company's own name included (`verdict.lead_party_keys`); context = distinct `kind: context` codes. Read
  `tally()` / `tallySignals()`; `split()` / `lead_groups()` to list them.
- A new surface that prints a count adds an assertion to
  `test_every_surface_gives_the_same_count`. A change to the lead rule edits
  `verdict.py`, `signalTally.ts` and the case file together.
- Batch CSV's last column is `name_only_leads` (after `disclosure`).

## The risk engine's input contract (Phase 239)

The FATF, EU high-risk-third-country and non-EU checks match
`recordDetails.jurisdiction.code` against ISO lists, and GLEIF and a register
corroborate only a number both label with a scheme. Three defects reached
production because nothing checked those inputs: `bods_gleif` / `bods_uk_psc`
(and `scripts/extract_bods_subgraphs.py`) wrote v0.3's
`incorporatedInJurisdiction` and `risk._entity_jurisdiction` read it at the
statement's top level, so no Open Ownership bundle entity reached the checks
(Bank Saderat PLC drew no FATF black-list signal for its Iranian parents);
Wikidata fell back to the Q-ID as a country code (Rosneft `"Q159"`); and the
GLEIF mapper exported most registration numbers with `scheme: ""`.

- **The contract is `bods/validator.py::jurisdiction_input_issues`**, run on
  every statement every source mapper yields anywhere in the suite by the
  Phase 214 guard (`tests/_entity_subtype_guard.py`, which now also wraps
  iterator returns — the passthrough mappers returned `iter(list)` and were
  never checked). `code` is optional; where present it is ISO 3166-1 alpha-2
  or 3166-2. A source that cannot resolve a country gives the name alone,
  **never a stand-in**. `map_meip` is exempt from the scheme rule only
  (`PUBLISHER_VERBATIM`: the OECD's identifiers are the OECD's).
  `test_mapper_contract.py::test_every_registered_source_mapper_was_checked`
  runs last on a full run and fails if a registered source's mapper produced
  no statement anywhere in the suite.
- **Address types are scoped by record kind (Phase 274).** A person allows
  `residence | service | alternative`, an entity `registered | business |
  alternative` (`bods/validator.py::VALID_ADDRESS_TYPES_BY_RECORD`, pinned to
  the vendored schema). The same guard runs `address_type_issues` on every
  mapped statement (`map_meip` exempt). When a source does not say what an
  address is for, use `alternative`, not `registered` — the FtM mapper's
  `registered` on people reached production as a schema error.
- **One resolver for a country name** (the country-lookup ticket, 4 Nov
  2026): `bods/countries.py::country_code` — one alias table (`ALIASES`),
  then an ISO 3166-2 subdivision → its country, then pycountry. `statements.
  _country_code`, `statements._country_obj`, `residence.resolve_country` and
  Wikidata's label fallback are wrappers; they agree on the code and differ
  only in what they return (a bare code, a Country with pycountry's ISO name,
  a residence country with its common name). Until then "Russia" had no code
  in either statements helper and "Turkey" none in `_country_code`, so a
  Russian or Turkish party whose country was filed as a name drew no FATF /
  non-EU / tax-list signal. **Add a spelling to `ALIASES`, never a table in a
  mapper**; "Korea" and "Channel Islands" stay uncoded. A jurisdiction that
  should keep its subdivision ("US-DE") must be read before the resolver —
  the FtM path does (`_ftm_jurisdiction`). Companies House and OpenCorporates
  nationalities are demonyms ("British", "Iranian") and stay name-only: a
  demonym is not a country name and is not read here.
- **One reader for an entity's jurisdiction:** `bods/jurisdiction.py` (`read`
  accepts the v0.4 key and both v0.3 placements; `upgrade` renames in place).
  `bods_data.load_bundle` upgrades the committed `data/cache/bods_data/`
  extracts on read — the files themselves still carry the v0.3 key.
- **Wikidata reads P297** for the P17 country and each P27 citizenship
  (nested `OPTIONAL` in `_FETCH_QUERY`, same row count). `_wikidata_country`:
  P297, then pycountry on the label (summaries cached before the change), then
  the name alone.
- **GLEIF RA → scheme** (`gleif_registration_scheme`): every RA code an adapter
  dispatches on maps to **the scheme that adapter's own mapper writes** (the
  "scheme follows the number" rule — `test_every_ra_code_an_adapter_dispatches_on_has_a_scheme`
  fails when an adapter claims an unmapped RA). Anything else takes **the RA
  code itself** as the scheme (Stephen, 24 Sept 2026) — never `REG-<country>`,
  which `register_hops` aliases to a country's one register. `is_ra_scheme()`
  (backend `ra_codes.py`, frontend `reconcile.ts`) lets an RA-code scheme
  bridge on jurisdiction + number exactly as the blank scheme did.
  RA000466 files the NZBN on most records → `NZ-NZBN` by value. EE is
  `EE-ARIREGISTER` and SE `SE-BLV` on both sides now (were `EE-RIK` / `SE-ON`;
  ariregister's own subject used `EE-KMKR`, which is the VAT number).
  `registeredAs` is written without spaces when it is all digits once they go
  (`normalise_registered_as`), and with single spaces otherwise (Malta's
  `C 83807`). `CA-CC` (`CA-CORP` until Phase 257) is in
  `register_hops._NO_COUNTRY_ALIAS`: the federal register cannot stand in for
  a provincial number.
- Adding RA codes to `_GLEIF_RA_TO_ORG_ID` **adds FullCheck register hops**
  (`register_hops` derives them from the table) — nineteen more schemes in
  Phase 239, each with its `REG-<country>` alias where the country has one hop.

---

## State owners and STATE_CONTROLLED (Phase 240)

`risk._state_ownership_signals` + `merge_state_signals` (one code until the
state-shareholder ticket below split it in three),
`bods/state_bodies.py`, `sources/wikidata.py`, `bods/mappers/ftm.py`. Found by
the Opus 5.5 check (DQ-5): Equinor's three 67% owners and Rosneft's
government owners were all `registeredEntity`, so the signal never fired, and
Equinor's listed owners summed past 200%. Stephen's decisions (24 Sept 2026)
and the things that will be re-derived otherwise:

- **Three classifiers, no name matching.** Wikidata owners through `P279*` to
  ministry / government agency / government / executive branch
  (`_CLASS_ROOTS_QUERY`, cached per class; a business, company or SOE class
  wins over any government class, and "government organization" is not a
  root — SOEs sit under it). FtM `PublicBody` and the `gov.*` topics **except
  `gov.soe`, `gov.igo`, `gov.head`, `gov.religion`** — OpenSanctions tags
  ministries `gov.soe` too, but the topic means an enterprise. And any owner,
  from any source, whose `XI-LEI` GLEIF files as `RESIDENT_GOVERNMENT_ENTITY`,
  read from the Golden Copy mirror (`entity_pages.get_store()`, a local read —
  no mirror, no change): `classify_government_entities()` runs at the three
  places a source bundle is mapped and assessed (`deepen`, `_safe_deepen`, the
  FullCheck hop), copies what it changes, sets `entityType.details` and a
  `transformation` annotation recording what the source typed it, and leaves
  MEIP's verbatim statements alone (`VERBATIM_SOURCES`).
  FINANSDEPARTEMENTET (`549300L0BT3FJTN9MX24`) is the case: a `Company`
  tagged `gov.soe` in OpenSanctions, `STATE_GOVERNMENT` in GLEIF.
- **Wikidata end dates are read** (`P580`/`P582`):
  an owner whose every statement ended is emitted with `endDate` and drawn as
  ended — kept, not dropped. The ownership cache key is `ownership-v2/`.
- **Only owners above the subject count** (`_upstream_entity_ids` from
  `_subject_entity_id`): a state owning one of the subject's subsidiaries, or
  a ministry looked up itself, is not state control of the subject.
- **Grouped in the signal, never merged in the graph.** `STATE_CONTROLLED` is
  merged across sources by `merge_state_signals`: it **pools** every source's `evidence.matches` (one per state
  node, so every node keeps its badge) and regroups them by the state's ISO
  code into `state_holdings` — one sentence per state, "Norway, 67% —
  FINANSDEPARTEMENTET (OpenSanctions); Ministry of Trade, Industry and
  Fisheries (Wikidata); formerly …". No identity between the bodies is
  claimed; a party with no country code is its own holding. "Including ended
  relationships" now means a *state* with no current holding, not a body.
- **Post-deploy:** the curated Rosneft (and possibly Ørsted) card may start
  showing `STATE_CONTROLLED` once Wikidata answers — check production and run
  the curated-narrative regen checklist before editing `EXAMPLE_LEIS`.

Tests: `tests/test_state_owners_phase240.py`, on the Equinor and Rosneft
shapes as read from Wikidata, OpenSanctions and GLEIF on 24 Sept 2026.

---

## One record is one signal, however it was reached (the listed-several-times ticket, 26 Dec 2026)

`opencheck/signal_fold.py`, called at the end of `_merge_signals`. The published
rule is in `docs/risk-signals.md`, "One signal per record". Traps:

- **It runs last.** `merge_derived_pep`, the joint-ownership and sanctions
  screens all read the unfolded list. A rule that runs on the *answer* and weighs
  each match (`sanctions_ownership.designated_parties`) must unfold it with
  `members()`, or a name-only match disappears behind a confirmed one.
- **The winner never lends its confidence.** A confirmed match and a name-only
  one fold only when the names agree: this is the Ahrens / Åhrén rule again.
- **Withheld sources are a group of their own.** A provider's export drops
  signals that rest on its proprietary source; folded into one, the public match
  would go with it.
- **Leads are counted by party *and* record** (`verdict.lead_party_keys`, a
  list function because two statements join through a third thing).
  `lib/signalTally.ts` mirrors it; the shared cases are `signalTallyCases.json`.
- A title after a comma ("ROXBURGH, Charles Fergusson, Sir") is stripped by
  `names.strip_person_prefixes`, never when it is the surname ("LORD, James").
  `name_similarity` does not use it, so no score moved.

## PEP signals: one per upstream record, own-role PEPs are context (Phase 247)

`opencheck/pep_merge.py`, called on the cross-check + OpenAleph signals
**before** `_merge_signals` (so `/signalstats` counts the merged number) in
`_lookup_pipeline` and `_build_report`; `routers/expand.py` merges only.
Found by the Opus 5.5 check (DQ-7, DQ-8): Equinor carried 38 `RELATED_PEP`
for 13 people, and Shell's verdict asserted a PEP over nothing but "Possible
name match only" chips. Things that will be re-derived otherwise:

- **EveryPolitician returns OpenSanctions' entity id; OpenAleph's id is that
  id + `.` + 40 hex** (the collection signature). `upstream_record_id()`
  reads both through `sources.lineage.derived_from`. Grouping is
  `(upstream id, normalised related-party name)` — across person statements,
  so the two Anders Opedal nodes share one chip and
  `evidence.subject_statement_ids` (read by `signalScope.ts`) keeps both
  badges. The winner is the highest confidence, ties to the upstream source.
  **Only `RELATED_PEP`** — the sanctions family is untouched.
- **Own-role PEPs** (Stephen, 25 Sept 2026: keep, label, context): when every
  position on the OpenSanctions record is at the subject, the signal becomes
  `RELATED_PEP_SUBJECT_ROLE`, `kind: "context"` — a new code rather than a
  flag on `RELATED_PEP`, so the chip, the graph badge (slate, severity 0), the
  OG card, the narrative label and the verdict all read it correctly by
  construction. Positions come from `positionOccupancies[].post[]` via
  `REGISTRY["opensanctions"].fetch` (cached, one call per record, max 25). The
  organisation is matched by **name on either side of the comma** —
  `no_brreg` writes "Chairman, EQUINOR ASA", `dk_pep` writes "Ørsted A/S,
  board of directors (vice chairman)" — because OpenSanctions holds Equinor
  twice and the positions point at the LEI-less `Organization`. A failed read
  leaves the signal as it was (`pep_role_checked: false`), never a
  degradation.
- **The verdict's "possible" forms apply to name-match clauses only** (PEP,
  related sanctions/export/debarment, offshore leaks, counter-sanctions) —
  not to state ownership, jurisdiction or opacity (Stephen, 25 Sept 2026).
  `VERDICT_TEMPLATE` = 3; bump it again on any rewording.
- **`/person-check` uses `cross_check.match_confidence` too**: a signal's
  confidence is the lower of the rule's and the match's, and an
  uncorroborated one opens "Possible name match only".
- **Curated cards:** Ørsted's and Eesti Energia's `RELATED_PEP` medium chips
  still hold (Julia King; Jürgen Ligi) — re-check after deploy, and run the
  curated-narrative regen checklist, since Ørsted's other six board members
  become context.

Tests: `tests/test_pep_merge_phase247.py`, on the Equinor / Ørsted shapes read
from OpenSanctions and OpenAleph on 25 Sept 2026.

**AMLA category and former status (the AMLA PEP-category ticket, 18 Dec
2026).** The same record read keeps each occupancy's dates and status
(`evidence.pep_occupancies`). Only `gov.head` with `gov.national` names the
higher-risk category (Section 6, para 14): a mayor carries `gov.head` too; never categorise ministers from the post's name
(Stephen: their topics are shared with civil servants; revisit in 2027 when
OpenSanctions expands its PEP data). `pep_former_since` needs every occupancy
ended with a full date. Tests: `tests/test_pep_amla_category.py`.

**PEP wording (the PEP-wording ticket, 24 Dec 2026).** `pep_wording.py` holds
the words, `frontend/src/lib/pepRelation.ts` the same labels (parity test).
`role.rca` without `role.pep` keeps the code and changes the words and label
(`evidence.pep_relation`); a new surface that prints a PEP label must call
`label_for` / `associateLabel`. `unexplained_note` needs the **full** record: a
search result never carries `positionOccupancies`, and a linked post can have
no topics (French municipal councillors), so test for the occupancy, not its
topics. Tests: `tests/test_pep_wording.py`.

**Joint beneficial owners with a PEP (the AMLA joint-BO ticket, 18 Dec 2026).**
`opencheck/joint_bo.py` runs after `consolidate_pep_signals` at all three call
sites in `routers/lookup.py` and appends `JOINT_BO_WITH_PEP` context signals
(statement-scoped in `_merge_signals`). Corroborated `RELATED_PEP` only; both
interests current and `beneficialOwnershipOrControl: true`, never a role or
an officer; no note on an entity with a state owner (the Eesti Energia trap).
Tests: `tests/test_joint_bo.py`.

---

## STATE_CONTROLLED states one accumulated share per state (Phase 338)

`opencheck/ownership_math.py` (pure: `Edge`s in, an interval out) +
`risk._state_accumulated` / `_figures_of` / `_holding_clause`. From the
"Learn from T-Rank MCP server" research ticket (15 Oct 2026); Stephen's
decisions on the Phase 338 ticket. Things that will be re-derived otherwise:

- **GROW, per source.** Within one source's bundle the state's bodies (one
  ISO code) collapse into one owner and its integrated ownership of the
  subject is computed — multiply along a path, add across paths, give a
  company's own shares back to its other holders (T-Rank's published method).
  Current relationships only. **Sources are never added together**: agreeing
  figures are given once, differing ones each listed with their sources
  (decision 3). One source naming one stake twice (direct holdings > 100%)
  gives no figure, `reason: shares_exceed_100` — never 134%.
- **Intervals, never stand-ins.** Bands carry both ends (`exclusiveMinimum`
  is read — Phase 240 dropped it); a path with no stated share makes the
  figure "at least X%" (decision 2); a cycle that will not settle gives no
  figure. The figure is stated alone, never "majority" (decision 1).
- **A party's own `share` is only a share in the subject.** An indirect party
  carries `via` / `via_names` and the sentence says "…, through X"; Phase 240
  printed the intermediate company's share as the state's.
- `_share_of` prefers a `shareholding` interest's share (cash rights), then
  any stated share. Evidence adds `state_accumulated[]` (pooled by
  `merge_state_signals`, one per state × source) and, per holding,
  `figures[]` / `accumulated[]`; `shares` is kept as the list of figure texts.
- **No `SIGNAL_RULES` bump**: codes and confidence are unchanged, and the
  watchlist and findings regression compare those, not summaries. The curated
  narratives quote summaries — regenerate all six after deploy.
- `integrated_ownership` is written for reuse (the FullCheck path figure is a
  separate ticket) and is wired nowhere else in this phase.

## A minority state stake is a shareholder, not control (the state-shareholder ticket, 24 Dec 2026)

`opencheck/state_control.py` + `risk._state_code_for` / `_state_signal` /
`merge_state_signals`. Volkswagen was flagged `STATE_CONTROLLED`, "a
controlling owner is a state", on Lower Saxony's 11.8%. Stephen: state
controlled at 50% or on stated control rights (risk); below that a state
shareholder with the share (context); no share, "State ownership, share not
stated" (context). Things that will be re-derived otherwise:

- **Three codes, one per state, chosen after pooling.** The three are one
  group in `_merge_signals` (`STATE_OWNERSHIP_CODES`): the parties and figures
  of every source are pooled, then each state's holding is sorted. Equinor's
  Wikidata owner with no share does not add a second chip beside GEM's 67%.
  Two states can be in two codes; one state never is.
- **Read on the low end, inside one source.** `state_control.Holdings` reuses
  the sanctions rule's graph (`so._source_graphs`, `so._limb_for`), so a
  controlled company's stake counts in full: 60% of 60% is control, and the
  sentence says "with control at every level of the chain" beside the 36%.
  50% exactly counts, as the ticket says, though the OECD's and EITI's
  definitions both say majority.
- **`otherInfluenceOrControl` is not a control right.** It is what Wikidata's
  "owned by" with no share maps to (Registerenheten i Brønnøysund, Rosneft).
  Nor is `rightsGrantedByContract`, or GLEIF / MEIP consolidation.
- **`edr_ukraine`'s `controlByLegalFramework` is not read** as control. The ЄДР
  uses `EXECUTIVE_POWER` for state enterprises and for holdings of 25% or
  more, and does not say which.
- **An ended holding keeps its code** and "including ended relationships", as
  Phases 220 and 240 decided, unless the same state has a current holding.
- **Bodies naming one stake twice** (direct holdings over 100%) are read one
  body at a time, never added.
- `evidence.state_holdings[].control` lists how: `majority_of_shares`,
  `majority_of_votes`, `control_at_every_level`, `stated_control_right`.
- **Rosneft lost the finding.** GEM has Rosneftegaz at 40.4% and does not
  link it to the state, and Wikidata gives no share. A source that links the
  two would bring it back; the code does not guess.
- `risk.py` imports `state_control` lazily (it imports `sanctions_ownership`,
  which imports `risk`).

Tests: `tests/test_state_shareholder.py`.

## The sanctions 50% rule, computed per regime (Phase 342)

**A person's percentage in Nigeria's register is the most they hold, never the
least** (the MTN Nigeria ticket, 28 Dec 2026). `_source_graphs` sets the low end
of such a stake to 0, so it can make "may meet" and never "meets"; the row
carries `claimed_by` and the holder reads "73.39% as filed". It applies whether
or not another source names a parent: the filing can be wrong where nobody else
says so. A company filed there is read as anywhere else. Like any range, it
raises nothing when the person is matched on the name only. The person's own
`RELATED_SANCTIONED` signal is unchanged.

`opencheck/sanctions_ownership.py`. Whether the parties a lookup found
designated hold enough of the company to meet OFAC's, the EU's or the UK's
*ownership* test, from the shareholdings the sources state. T-Rank's 50% rule
(Eqs 1–5): sum the designated holdings, mark a company that crosses the
threshold as caught, let its holdings count **in full** (never multiplied),
repeat to a fixed point. Stephen's decisions on the Phase 342 ticket:

- **Two codes, defined in `risk.py`.** `SANCTIONS_OWNERSHIP_TEST` (risk) when
  the **low ends** meet a regime's test with counted parties only;
  `SANCTIONS_OWNERSHIP_TEST_POSSIBLE` (context) when only the high ends do (a
  band, an unstated share) or a name-only match would tip it. At most one per
  lookup; `source_id` "opencheck", `hit_id` the subject, `evidence.statement_id`
  the subject's anchor statement. Built in both lookup pipelines from the
  pre-merge signal lists and passed into `_merge_signals`.
- **Regimes** (`REGIMES`): OFAC ≥50% aggregated (`us_ofac_sdn` only); EU ≥50%
  aggregated (`eu_fsf`, `eu_journal_sanctions`, `eu_sanctions_map`); UK >50%,
  one designated person at a time with the companies *it* catches
  (`gb_hmt_sanctions`, `gb_fcdo_sanctions`). A party counts only for the
  regimes its datasets name. Exclusive band ends are honoured (`Stake`).
- **Who counts.** `RELATED_SANCTIONED` from OpenSanctions whose evidence carries
  `identifier_match` or non-empty `corroboration`. Name-only parties are listed
  (`name_only`, `if_confirmed`), never summed. The subject's own listing is not
  an owner.
- **The cross-check carries what this needs** (`cross_check._listing_evidence`):
  `datasets` (the hit's OpenSanctions datasets) and `identifier_match` (the
  party's cluster identifiers — `_pool_identifiers` over every statement of the
  party — share a value with the hit id, `referents` or an FtM identifier
  property, normalised, at least 6 characters). Subject-level `SANCTIONED`
  carries `datasets` too.
- **What it reads.** Current `shareholding` interests only, per source (never
  added across sources), GLEIF and MEIP excluded (the Phase 339 lists), one
  stake per holder per company per source (larger reading, never added). It
  borrows bundle helpers from `integrated_ownership` but never its multiplied
  figure (AST test).
- **Limits**: `NOT_COMPUTED` (control by agreement or in practice, OFAC
  licences) is printed
  wherever the result is: the chip's table (`SignalEvidence` →
  `SanctionsOwnershipTable`, `lib/sanctionsOwnership.ts`), the FullCheck
  integrated-ownership band note, the PDF/Markdown "Sanctions ownership test"
  section, and `opencheck_owners.sanctions_ownership_test`. Saved reports keep
  the frozen signal. The verdict clause is risk-code only.
- `SIGNAL_RULES` is 4 for these codes; golden anchor
  `findings_golden/persia-international-bank.json` (Bank Mellat >50% per
  Companies House, matched on its OpenSanctions id). The frontend fixture
  `lib/sanctionsOwnershipFixture.json` is pinned by the backend test — regenerate
  it from `_fixture_now()` when the evidence shape changes.
- **One holding filed twice counts once (the double-count ticket, 23 Dec
  2026).** The two rules are in `ownership-and-mcp.md`. Here an indirect stake
  is also reduced by the stakes of the *caught* companies it runs through
  (`_stakes_in`), because those count in full: every sum, figure and holder
  row goes through that function, so never sum `graph.shares` directly.
- **A direct and an indirect share in one filing are a range** (24 Dec 2026,
  `ownership-and-mcp.md`): the sum is the high reading only, so it can make
  "may meet" and never "meets". Of 2,425 Ukrainian companies tested as if such
  an owner were designated, 386 went from "not met" to "may meet" for OFAC and
  none to "meets".
- `SANCTIONS_CONTROLLED` is unchanged.
- **Canada is the fourth regime** (the Canadian sanctions 50% rule ticket,
  12 Nov 2026; Stephen's decisions on the ticket). SEMA s.2.1 / JVCFOA
  s.2.01: 50% or more, aggregated (GAC's 2026 guidance), lists
  `ca_dfatd_sema_sanctions` + `ca_sema_sanctions_news` only (never
  `ca_facfoa`, `ca_listed_terrorists`, UN). `Regime.votes` / `Regime.board`
  are True for Canada alone: `votingRights` is a second limb, summed on its
  own and **never added to shares**; `appointmentOfBoard` is read only on the
  high reading, so board power makes "may meet" and never "meets". A row
  that rests on votes or board carries `limb`. The EU and UK stayed
  shares-only until 23 Dec 2026 (next bullet). `SIGNAL_RULES` 7. No Canada-only golden case: on 12 Nov 2026 no
  Canada-only party was an owner on an OpenSanctions ownership edge. Bank
  Mellat is on Canada's list, so the Persia International Bank anchor meets
  all four.
- **EU and UK control is "may meet", never "meets"** (Stephen, 23 Dec 2026,
  reversing the shares-only choice). `Regime.control` is True for the EU and
  the UK; `_control` runs their control test only when the ownership test is
  not met on either reading, one holder at a time (two holders' votes are not
  control unless they act together), votes strictly over half even for the EU
  (`votes_majority`: a 25–50% band must not flag), and the row carries
  `test: "control"`. OFAC never reads votes or board power (FAQ 398).
  `_source_graphs` therefore drops a UK chain's summary relationship like the
  other figures: before, that summary with no share gave every regime a false
  "hold shares, but no share is stated". The cost, on purpose: a party on
  OFAC's list only that tops a chain by votes or board power no longer reads
  "may meet" for OFAC. `SIGNAL_RULES` 10.
- **Phase 346 — OFAC's examples are the tests.** FAQ 401's five structures
  and FAQ 399's aggregation case run through the module in
  `test_sanctions_ownership_phase346.py`; keep them passing before any change
  to `_caught`. `NOT_COMPUTED` names FAQ 402 (ended holdings), FAQ 398's
  ownership-or-control programmes and the SSI list (out of scope, decided
  15 Oct 2026); `OFAC_SOURCES` lists the three pages checked.

## Identity verification overdue is context, and early filing is a fact inside it (the early-filing ticket, 16 Dec 2026)

`IDENTITY_VERIFICATION_OVERDUE` (`backend/opencheck/identity_overdue.py`,
fired from `assess_bundle`'s Companies House path) says that an officer or
individual PSC of the subject has no verification statement after the
register's own due date. Decisions Stephen took on the Notion ticket "Consider
an early filing risk signal", after a test on the bulk files and 710 companies:

- **Context only.** 15% of active private limited companies had an individual
  PSC in this state on 16 Dec 2026. Do not move it to `kind="risk"`, and do not
  add a risk escalation for "overdue plus early filing" before the March 2027
  re-run (scheduled) has been read and Stephen has decided.
- **No standalone early-filing signal.** Confirmed early filers (the paper by
  Bomare, Collin and Nappert) were overdue at 19.5% against 7 to 8% for
  controls, but no more than ordinary companies with the same due window
  (17.5%). The early statement is `evidence.early_filing` and a sentence in
  the summary, only when the signal fires and the filing history was read
  whole (`ch_filings.history_of(...).complete`).
- **The annotation is the source.** The mapper writes
  `identityVerification.status: "overdue"` on the role and the person
  (`bods/identity_verification.py`); the signal, the export and the
  BackgroundCheck sentence all read it. The due date is the register's
  `appointment_verification_statement_due_on`, never computed. Resigned
  officers, ceased PSCs and companies whose status is not `active` are skipped.
- **Time.** `identity_verification.today()` is the one clock; tests fix it.
  A fixture with a due date in the past and an `active` profile now yields an
  annotation and a signal.
- The September rule "nothing renders an unverified state" still holds for a
  statement that is not yet due, and there is still no mark: overdue is words
  (the context chip, the BackgroundCheck sentence), never a tick variant.

## A company at Companies House's default address is context (the default-address ticket, 30 Dec 2026)

`REGISTERED_OFFICE_DEFAULT_ADDRESS` (`backend/opencheck/default_address.py`,
fired from `assess_bundle`'s Companies House path) says the subject's registered
office is one of the registrar's three default addresses.

- **Context only, and a recheck on the watchlist.** It is the one context code
  whose appearance is not a note (`watchlist_materiality.CONTEXT_RECHECK`,
  Stephen, 30 Dec 2026), because a strike-off can follow.
- **The rule is the register's words, or PO box and postcode together.** Never
  the postcode alone. Read the address through `is_default_address`; the card
  sentence and the BODS annotation do.
- **The sentence says where the office is, not when it moved.** Companies
  House's code list has a filing description for the move
  (`default-companies-house-registered-office-address-applied`), but none of
  nine live companies read on 30 Dec 2026 had that filing.
- **`registered_office_is_in_dispute` is evidence, never the trigger.** It was
  true on all nine. What else sets it is not documented.
- The address in the BODS export stays as filed, with a `commenting` annotation
  saying it is not one the company gave.
- The three addresses live in one table, from the Registrar's Rules, Volume 6.
  The registrar can change them.

## How many companies share the registered address (the shared-address ticket, 30 Dec 2026)

`SHARED_ADDRESS` (`backend/opencheck/shared_address.py`, fired from
`assess_bundle`) reads one number from `address_counts.sqlite`, built monthly by
`scripts/build_address_counts.py` (`refresh-address-counts.yml`).

- **Bulk files only.** Stephen ruled out running a check per LEI to collect
  addresses. A register with no bulk address file gets no count.
- **The signal is at 100, the card from 10** (Stephen, 30 Dec 2026). Context,
  never a finding: 40% of Irish and 35% of UK LEI companies are at 100 or more.
- **One key function for both sides.** The builder and the lookup call
  `address_keys`. Change a key and you must bump `SCHEMA_VERSION`, or old
  counts read with new keys match nothing. After the bump the signal is silent
  until the workflow has run.
- **A count is "at least", and silence is never "not shared".** An address
  that names no building has no key, or a municipality ("Klaipėdos m. sav.")
  would count as one address.
- **Irish addresses are counted at their Eircode where the same words carry one
  elsewhere.** 37% of live companies have no Eircode. A spelling filed under
  several Eircodes joins none, and words with no building number count only
  when an Eircode backs them.
- **The subject only.** `routers/expand.py` drops `SUBJECT_ONLY_CODES`, or a
  FullCheck would show a chip for every company it adds.
- **The file holds hashes and numbers**: no address, name or company number.
  Keep it that way; it is a public release asset.
- A register that cannot be read keeps last month's counts. One whose live
  companies fell by more than a fifth stops the build.

## A shared birth year never rescues a different name (the Ahrens / Åhrén ticket, 23 Dec 2026)

- `cross_check.person_match_basis` is the one place that says what a person
  match rests on, for the OpenSanctions, EveryPolitician and OpenAleph screens
  and `/person-check`. Never call `corroborating_attributes` directly to rate
  a match: it reports what is shared, not whether that confirms anything.
- Two name rules with two jobs. `names.person_names_conflict` (loose) decides
  whether a match is **dropped**; `names.person_name_differs` (strict on the
  family name) decides whether anything may **confirm** it. A stricter drop
  would lose real transliterations, so tighten the second, not the first.
- `_SPELLING_FOLDS` joins spellings of one sound and never adds or drops a
  consonant. A new fold needs a pair in `SAME` **and** the `DIFFERENT` list in
  `tests/test_name_differs.py` still passing. A real variant the folds miss
  becomes a lead, unless the record lists that spelling among its names:
  every name on the record is compared.
- `shared_records.mark_contested` runs inside `consolidate_pep_signals`,
  before the PEP merge, and covers every code. `are_different_people` is slow
  to say so on purpose: one director spelt two ways by two sources must not
  demote their own match.
- An exact name with nothing else in common (`medium`) is a lead since
  2 Jan 2027: see "A name-only match never makes the headline".

## A legal form never carries a company match (the lookalikes fix, 24 Dec 2026)

- `names.organisation_names_match` is the organisation gate for the
  OpenSanctions and OpenAleph screens: the distinctive tokens agree **and** the
  names are `NAME_MATCH_THRESHOLD` similar without their legal forms. An
  identifier match skips it, as it skips every name gate.
- Measured on 24 Dec 2026: it drops 100 of the 101 possible matches among 700
  Ukrainian companies (the one left is Мрія / Марія), none of 3 in Cyprus and 2
  of 42 at 20 large companies ("ENI IN AMENAS LIMITED B.P", an export risk
  report, is the one real loss).
- Accepting an exact subset of words instead would keep 55 of the 101
  ("Центр" against "Баварія Центр"), so it was not done.

## A company's name alone is never `high` (the company-name ticket, 24 Dec 2026)

- `corroborating_attributes` reads a country for every entity, not only a
  corporate officer; `match_confidence` caps an entity with no corroboration
  at `medium`. A new screen that matches companies by name sets
  `name_match_only` and words the sentence with `NO_COMPANY_CORROBORATION`.
- **Medium, not low** (the ticket says "cap at medium"). Since 2 Jan 2027 the
  rung no longer decides: a company matched on its name alone is a lead
  either way. Only a company named solely as an officer is `low`.
- **The 50% test does not count a country** (`sanctions_ownership.match_basis`).
  Counting it moved Rosneft from "may meet" to "meets" for Canada on live
  records (Rosneftegaz plus a depository's 10.7%). Whether it should is
  Stephen's open decision; if it changes, bump `watchlist.SIGNAL_RULES`.
- OpenAleph's screen reads identifiers for companies only. Its id for an
  OpenSanctions record is that record's id plus a signature
  (`_is_upstream_record`).
- A subject screened by name carries its own identifiers and countries
  (`_subject_targets`). Clauses about the company itself have no "possible"
  form: `SANCTIONS_LINKED` read by LEI is `medium` and is not a doubt about
  identity, and a name-only match never reaches the clause.

## A name-only match never makes the headline (the name-only ticket, 2 Jan 2027)

- Stephen's rule: where nothing but the name agrees, the match is a lead
  **whatever its confidence**. `verdict.is_name_only_lead` reads
  `evidence.name_match_only` (and ICIJ's jurisdiction gate for a person),
  never the confidence. Do not put a confidence test back.
- It covers companies and the looked-up company's own name as well as people.
  Leads on the company's own name are one party, `SUBJECT_PARTY`, and
  `lead_phrase` / `leadPhrase` say "the company itself".
- A country in common is more than the name, so ICIJ person matches with one
  (`medium`) stay in the headline as "possible" (MACPAC LIMITED).
- Everything that asks "is this a finding?" reads the one function: the tally,
  `joint_bo`, the accuracy test, the findings regression and its `card_drift`
  check. A homepage example card lists findings only.
- A new name screen sets `name_match_only`, and a new code it can raise goes
  in `_LEAD_FAMILY` and `LEAD_CODES` (`signalTally.ts`), or its name-only
  matches are findings.

## A register's end date beats an open role elsewhere (the former-directors ticket, 23 Dec 2026)

`backend/opencheck/register_roles.py` reads Wikidata and OpenCorporates roles
about the subject against the register's own officer list. The published rule is
in `docs/dates.md`, "Roles read against the register". Traps:

- **It runs before anything reads a bundle**: in `_lookup_pipeline`, between the
  deepen gather and the loop that records each bundle, so the screens, the
  export, saved reports and BackgroundCheck all see one role. `/deepen` does the
  same when it is given `gb_coh`; the page passes it from the hit.
- **Absence proves less than an end date.** It counts only for a Wikidata board
  seat (`BOARD_ROLES`) and only on a whole list. A chief executive who is not a
  director is not on a register's list of directors. `_list_is_whole` calls a
  list cut at the page cap whole, which is right for the cache and wrong here.
- **When in doubt, change nothing.** A shared family name with nothing to settle
  it leaves the role open; closing a serving director's role is the worse error.
- **Only the PEP match becomes context.** A sanctions, export-control or
  debarment match on a former party stays a finding (Stephen, 17 Sept 2026).
- **No register to read** is `mark_no_end_date`: a Wikidata role nobody confirms
  is marked "Wikidata records no end date" and changes no signal. See
  `docs/dev-notes/sources/wikidata.md`.
- **Another register** joins with a reader in `_READERS` and its own derived key
  in the two call sites. It must publish leaving dates or its whole current list.
