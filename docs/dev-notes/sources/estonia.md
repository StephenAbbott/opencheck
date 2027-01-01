# Development notes: estonia

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## RIK is Riigi Digikeskus since 1 January 2027 (the RIK rename ticket, 30 Dec 2026)

The Centre of Registers and Information Systems (RIK) became **Riigi
Digikeskus (Govtech Estonia)** on 1 January 2027. Same registry code
(70000310), same contracts, terms and services. What follows for OpenCheck:

- **Text a reader sees uses the new name**, with "formerly the Centre of
  Registers and Information Systems (RIK)" in the attribution line, or says
  "the register". `RIK` stays in comments, class names (`RikError`), the
  `/signalstats` key `ariregister_rik`, these notes and the status history: it
  is a short name, and renaming a key would break readers.
- **Left alone on purpose**: GLEIF's own name for `RA000181`
  (`data/gleif_ra_names.json` follows GLEIF's list), the org-id fixture, and
  the blog posts (written before the rename). The company register's name in
  `jurisdictions.json` comes from the Notion table.
- **No address has changed yet.** On 30 Dec 2026 rik.ee said it stays up "a
  few more months" and will then redirect to a new site; nothing was published
  about the `*.rik.ee` service hosts (`ariregister`, `avaandmed.ariregister`,
  `ar-rest`, `ariregxmlv6`, `abiinfo`). If they move, **do not count on a
  redirect for the credentialed services**: the REST client has
  `follow_redirects=False` and the SOAP call is a `POST`. Change `REST_BASE`,
  `_SOAP_URL`, `_BASE_URL`, `DATASET_URL`, the builder's `BASE_URL` /
  `PAGE_URL`, the record links in the mapper and `register_links.py` (and its
  frontend mirror) from an address the agency has published, never a guess.

## Estonia is an index first, the page second (Phase 330)

`sources/ariregister.py`, `scripts/build_ariregister_index.py`,
`.github/workflows/refresh-ariregister-index.yml`, `bods/mappers/estonia.py`,
`sources/schemas/ariregister.py`. Stephen's decisions (13 Oct 2026): one
source id, index first with the print page as the fallback for a code the
index lacks (not the ticket's "two sources" option — the page is not richer:
Eesti Energia AS reads 0 shareholders on either, because both list
shareholders only for an OÜ); strip personal identification codes from the
page path; a daily GitHub-workflow rebuild. Things that will be re-derived
otherwise:

- **Four files, one snapshot, streamed** (nine since the rulings phase —
  see the section below). `lihtandmed.csv` (companies) and
  the `kaardile_kantud_isikud` / `osanikud` / `kasusaajad` JSON arrays
  (officers, shareholders, beneficial owners), ≈2.2 GB unzipped. The JSON is
  read with `raw_decode` over a rolling buffer **by cursor, never by slicing
  the buffer per object** (that is O(n²): 380,000 × 1 MB copies, ten minutes
  to never finishing). On 13 Oct 2026: 379,664 entities, 525,454 / 392,472 /
  410,543 rows; every people file held exactly the CSV's entity set. RIK
  writes the files minutes apart (13 Nov 2026: companies 14:35 GMT, the rest
  14:37–14:40), so a company entered in between can be in the later files
  only: the builder leaves such a code out, counts it in
  `meta.codes_not_in_companies_file` and refuses only past
  `MAX_STRAY_CODES` (25) distinct codes. ≈195 MB SQLite, ≈85 MB gzipped —
  relational tables with a `vocab` table for the Estonian wording of every
  code and the hash as 16 bytes; per-row zlib blobs made it 388 MB / 247 MB
  because gzip cannot compress compressed rows.
- **The host rate-limits back-to-back downloads**: Cloudflare HTTP 429,
  body `Error code: 1015`, on the second file. `download_all` spaces the four
  by `DOWNLOAD_SPACING_S` and retries a 429 after a minute; the body must
  start with `PK` whatever the status. The same 17 bytes are what the print
  page answers when it rate-limits.
- **The cut is the files' `Last-Modified` day** (kept beside each download as
  a `.last-modified` sidecar; `--cut` overrides, the zip member stamp is the
  last resort), and the four must agree — a download that straddles the
  ~09:30 GMT regeneration would pair yesterday's owners with today's
  companies. **A fixture cut of today reads as "no cut" to the conftest
  guard**; test indexes use a past day.
- **`lopp_kpv` is empty on every row of every file**: the files are current
  rows only. Ended holdings exist only on the page path; the mapper still
  puts `endDate` on every interest and `make_relationship_statement` closes
  it (Phase 317).
- **The shareholders file does carry Nasdaq CSD entries** (`kontrolli_allikas`
  `V1` "NASDAQ andmed", 10,823 rows) — said in the interest's `details` as the
  entry's source, with its date. `osaluse_omandiliik` `Y`/`K`/`KY` (joint /
  common ownership of one share) is said there too.
- **Country codes are alpha-3 with IOC-style strays** (`DEN`, `GER`, `LAT`,
  `NED`, `POR`, `SUI`, `MON`, `BUL`, `IVB`, `UAE`, `SLO`, `ROM`, `SIN`,
  `CHI`, `LIB`, `ISV`, `SKN`) — `_EE_COUNTRY_FIXUPS`; `XXK` (Kosovo), `ANT`,
  `XXX`, `~` resolve to nothing and the row keeps the register's country
  name alone, never a stand-in. The pre-330 mapper would have written the
  raw alpha-3 into `nationalities[].code`; it never fired because the page
  gives no country.
- **`isikukood_hash` is the person's local id, never an identifier.** It is
  the same UUID for the same person on all three lists of one company, so a
  director-shareholder-owner is one node (passed as `EE-ARIREGISTER-HASH`,
  which `make_person_statement` moves to an `identifying` annotation — Phase
  255). The page path has no hash, so there the same person is three nodes,
  as before. A foreign legal person's `valis_kood` has no stated scheme: it
  keys the entity (`foreign-<country>-<code>`) and is said in a `commenting`
  annotation, not asserted; its country becomes the entity's jurisdiction.
- **BO manner-of-control codes** (`_EE_BO_CONTROL_MAP`): `O` direct and `K`
  indirect participation → `shareholding` with `directOrIndirect`; `X` →
  `votingRights` indirect; `Y` → `appointmentOfBoard`; `J` / `C` (a board or
  council member named because no owner reaches the threshold) →
  `seniorManagingOfficial` with `beneficialOwnershipOrControl: false` (record kind `kasusaaja_fallback`, 20 Oct 2026 — named, not owners; the finding says "no owner identified, N named"); `S` beneficiary → `rightsToProfitOrIncome`; `Z`
  founder's-rights holder and `F` other means → `otherInfluenceOrControl`.
  The register's Estonian text rides in `details`. `lahknevusteade_esitatud`
  (a discrepancy report filed, 460 rows) is a `commenting` annotation on the
  interest — the register publishes the flag, not the report.
- **Registry-card roles that are no interest are skipped**: `KISIK` contact
  person, `ORP` / `ARP` share registrar (Nasdaq CSD), `MDKPI`, `DOKH`.
  `KOAS` (a state agency's superior authority, a legal person) is mapped —
  it is the control relationship a `stateBody` has. The three public-body
  legal forms are `stateBody` (`_EE_STATE_BODY_FORMS`); state enterprises
  stay `registeredEntity` (Phase 240).
- **A miss on the index goes to the page, and the three outcomes differ**:
  the page answers → `tier: page`, `index_miss: true`, dated live, the
  finding says so; the page redirects away → a note card (`not_found`,
  `COVERAGE_NOT_IN_REGISTER`), no degradation; the page fails (429, timeout)
  → a note card **and** a degradation. Without an index the page behaves as
  it did before Phase 330 (a failure is a stub). Nothing touches the response
  `Cache` (the Phase 325 rule). The probe expects `snapshot` **or** `live`
  with no `requires_files`: either tier answering is the adapter working, and
  the provenance audit's record_live fence (PR #153) still bites on the page
  path in a test environment with no index.
- **No daily Render redeploy.** The workflow replaces the asset; the backend
  compares its `Last-Modified` at boot (`warm_index`) — on Render's free tier
  that is most days. `snapshot_max_age_days=10`.
- The index holds no people's street or e-mail addresses (the files do), and
  the page path's personal codes are stripped once they have said "person";
  `AriregisterBundle` refuses a bundle carrying one.

### The persons outside the registry card (the fifth file)

`ettevotja_rekvisiidid__kandevalised_isikud.json.zip` (list key
`kaardivalised_isikud` — RIK's spelling) → the `off_card_person` table,
index schema **2** (a schema-1 index is still read, with an empty off-card list — `INDEX_SCHEMA_VERSIONS_READ`); bundle key `off_card_persons`, empty on the page path.
Measured 16 Oct 2026 (434,083 rows on 296,427 entities): founders `A`
370,119 + `B` 35,074; supervisory board `N` 10,691 + chairs `E` 2,252;
**AS shareholders `S` 3,323** (1,780 legal persons, 1,543 natural — every
one with a percentage, 3,296 from Nasdaq CSD `V1`): the shareholders Phase
330 said no file carries; audit firms `D` 9,217, `J` revident 1,368, `M`
698; `P` 374, `V` 282, `R` 228, `L` 457. No `lopp_kpv` anywhere. Stephen's
decisions (16 Oct 2026):

- **`N`/`E` → `boardMember`/`boardChair`** with "supervisory board
  (nõukogu)" in the label — BODS has one board pair, so the label says
  which board. Serving-only, like every officer.
- **`S` is a shareholding, mapped by the OÜ row's rule**
  (`_ee_shareholding_interest`, shared by the three shareholder-shaped
  rows), details prefixed "Shareholder of a public limited company
  (aktsionär), as recorded by the register". The finding counts it as a
  shareholder, so an AS with a registered sole shareholder no longer reads
  "no shareholders on file". Relationship local ids are `as-<kirje_id>`
  (the off-card file's `kirje_id`s are their own series).
- **Founders are ownership history, never a current share.** A founder
  still on a *current* shareholding (hash / registry code / foreign key
  matched; an ended holding does not count) gets a `commenting`
  annotation on that holding ("Also recorded as a founder …"); one no
  longer holding gets a `shareholding` record with `startDate`,
  `recordStatus: closed` and **no `endDate`** (the register publishes
  none — the CAC rule), local id `fnd-<kirje_id>`. On the real files
  263,123 founders are current holders, ~133,000 are former, 9,138
  (foreign, no hash) carry no key and become closed records that the
  name-keyed merge (the `isikukood_hash` ticket) can later fold. Closed
  records are ended to the risk engine and to integrated ownership, so a
  founding contribution never inflates a figure.
- **Auditors and the rest are not an interest** and are not mapped; they
  stay in the raw bundle. Neither founders nor auditors are counted in
  the finding; "N on the supervisory board" is said only where there is
  one.

### Ownership chains inside the index (the chains phase)

`walk_chain` / `holdings_of` in `sources/ariregister.py`, `_map_ariregister`
→ `_ee_company_statement` + `_ee_company_parties` in `bods/mappers/estonia.py`,
`_ariregister_block` in `subsidiaries_declared.py`,
`_ee_foreign_register_identifier` in the mapper. Stephen's ticket (16 Oct
2026): upward hops, reverse holdings, cross-border hops on foreign codes.
Things that will be re-derived otherwise:

- **The walk is in the adapter, the Companies House shape.** On the index
  tier `fetch` BFS-walks every corporate holder — OÜ shareholder rows, AS
  shareholder rows (`S`) and partner officer rows (`TOSAN`/`UOSAN`/`EUSOS`/
  `EUSOS2`) with an Estonian `isikukood_registrikood` — up to
  `CHAIN_MAX_DEPTH` (6) and `MAX_RELATED_COMPANIES` (25), cycle-safe, the
  subject never in `related_companies`. `bundle["chain"]` says what stopped:
  `unfollowed[]` with `foreign` (a `valis_kood` — the index is Estonia only),
  `not_in_index`, `depth`, `cap`. The mapper emits each related company's
  full entity statement and its parties (`include_founders=False` — a related
  company's founders are not the subject's history), on one `isikukood_hash`
  node where a person recurs, so integrated ownership computes the chain
  figure in the first lookup (the fixture's cycle settles at 23.07%). The
  finding gains two short clauses — "N more companies followed up the chain;
  M owners not followed" — split because the 140-char cap drops a long one.
  `opencheck_owners`' grow still follows LEIs only; a FullCheck downward
  register hop is a separate ticket.
- **Reverse holdings are the Subsidiaries tab's fifth list**, never graph
  nodes: `holdings_of(code)` reads the three holder tables' reverse side
  (the builder's partial indexes `*_holder` on `isikukood_registrikood`; an
  index built before them still answers, by scan, until the daily rebuild)
  and `_ariregister_block` keys the LEI to its registry code through the
  GLEIF mirror (`registeredAt.id == RA000181`), **mirror first**: a
  non-Estonian subject is "not covered" whether or not the Estonian index is
  loaded; no mirror or (for an Estonian subject) no index is `available:
  false`. Rows carry `register_id: {scheme: "EE-ARIREGISTER", id}` — a
  register-lookup key, never an LEI — and `country` is alpha-3 like the
  other lists. `DeclaredRow.register_id`, `DeclaredSourceId "ariregister"`,
  `LIST_LABEL`, `LIST_COUNT` 5. `test_subsidiaries_declared.py` stubs a
  mirror that knows no LEI.
- **A foreign code is an identifier only in shape.** The files state no
  scheme for `valis_kood`; `_ee_foreign_register_identifier` reads it as a
  number on its country's register only where `register_hops` has exactly
  one hop for the country (the `REG-<alpha2>` alias), the scheme is in
  `_EE_FOREIGN_CODE_SHAPES` and the hop-normalised code matches that
  register's shape — the hops' own `normalise` mostly tidies (`ur_latvia`
  accepts `ABC`). A leading country prefix (`LV40003…`) is removed. The
  annotation says the identifier is derived; the local id stays
  `foreign-<country>-<code>`. A code that fails is the pre-phase behaviour:
  jurisdiction and an annotation, no identifier. A derived scheme is what
  lets `_register_one_layer` follow the owner across the border.

### Ended ownership from the register's history (the full-history phase)

`sources/ariregister_history.py` (read, join, strip, cache),
`_ee_history_statements` in `bods/mappers/estonia.py`. Every bulk file is
current rows only; the history is in the credentialed SOAP service the Time
Machine already reads. Measured on real responses (16 Oct 2026): Bolt
Technology OÜ has 460 ended shareholder rows = 164 holders (84 still hold
shares; 387 rows are a holding re-registered when its size changed);
Eesti Energia AS 13 ended AS-shareholder rows and 31 ended BO entries.
Stephen's decisions (16 Oct 2026) and the things that will be re-derived
otherwise:

- **One closed relationship per party per company** (`hist-sh-<key>` /
  `hist-bo-<key>`), each register row one interest with its own share and
  dates; closed by `make_relationship_statement` because every interest
  ended (Phase 317). A current holder's earlier holdings are a separate
  closed record beside the current one — the graph pools the pair. Officers
  and supervisory boards stay serving-only; founders are the off-card
  file's.
- **Ended rows only; `kirje_id` is the join.** Every *current* SOAP row's
  `kirje_id` is the bulk row's (Bolt 183/183 shareholders; Eesti Energia
  11/11 BOs), so current rows are skipped. A SOAP row carries the raw
  personal code, not the hash: the code joins an ended row to the same
  person's current row (`kirje_id` → index hash) on any list — exact, no
  name matching — and groups a former-only person's rows; then it is
  dropped. **Nothing derived from a code is published** (a hash of an
  11-digit code is reversible by enumeration): a former-only person is
  keyed `hist-<first kirje_id>`. Rows with no code join on name + birth
  date to an index row where one matches, else stand alone. A **natural
  person's foreign code is dropped too** (a Lithuanian asmens kodas is 11
  digits) — the bulk index carries none — while a legal person's foreign
  code stays (it is the cross-border hop). The schema refuses either kind on
  a natural person. Each record's `commenting` annotation says which join.
- **Dated by the register, not the cut.** `map_ariregister` dates a
  history statement by the latest end date among its rows
  (`_EE_HISTORY_DATE`, popped before yield); everything else keeps the cut.
- **Read on every Estonian lookup, index tier only, subject only.** The
  page fallback already lists the ended holdings it has and has no
  `kirje_id`. A successful read is cached per registry code for a day
  (`ariregister/history-v1/<code>`), **after stripping** — no code reaches
  the disk. A failure, or a BO history that did not answer, is never cached.
  Offline (`allow_live` off) reads nothing and says nothing; no credentials
  or a failure records a `source_read` degradation and the finding says
  "ownership history not read". The finding counts "N ended ownership
  records" right after the counts (it falls off the 140-char cap on a long
  sentence; the degradation is what must not).
- **Provenance is unchanged**: the SOAP call records live/cached, and the
  recorder keeps the worst — snapshot — so the bundle stays the dated
  snapshot. Integrated figures are unchanged (closed records are
  `formerly`, no figure); related-party screens rank current parties before
  former ones, so former holders never displace a current one under the cap.
- **Part 2, the card entries**, is its own section below.

### Registry-card entries on the History tab (the card-entry phase)

`ettevotja_rekvisiidid__registrikaardid.json.zip` (the sixth file,
`CARDS_FILE`) → the `card_entry` table, read by `ariregister.card_entries`
and emitted by `timeline/ariregister.py::card_entry_events`. Measured
16 Oct 2026: 2,161,627 entries on 379,829 entities (620 MB unzipped); for
Eesti Energia AS (57) and Bolt Technology OÜ (50) exactly the entries the
SOAP card log returns. Things that will be re-derived otherwise:

- **Packed, one row per company** (`code`, `entries` = `"type,no,entry,
  ISO day,kind"` joined by `;`, `CARD_ENTRY_FIELDS` on both sides): as one
  row per entry it would be the biggest table in the file. The entry type's
  Estonian wording goes to `vocab` (`card_entry`). No schema bump: an index
  built before the table answers `None` (`no such table`).
- **Every entry is an administrative (Tier 3) row**, labelled in English
  with the register's term (`CARD_ENTRY_LABELS`; an unlisted type reads as
  the register's words, a type with none — 9998/9999, written when the
  non-profit register moved over in January 2018 — as "type N, no
  description published"), dated `effective`. **Only when the SOAP history
  was not read** (no credentials, or it failed) are the status, name and
  succession entry types (`CARD_ENTRY_NOTABLE`) notable rows — then the card
  is the only Estonian history; when it was read, the same change is already
  a notable row with its before and after.
- Read in `timeline/service.py` for any Estonian code, credentials or not,
  off the event loop. The SOAP card log in `history.card_entries` is not
  emitted (it is the same list).

### The general data (üldandmed) (the üldandmed phase)

`ettevotja_rekvisiidid__yldandmed.json.zip` (the seventh file,
`GENERAL_FILE`; 1.5 GB unzipped, current rows only — no history) → the
`general` table (+42 MB, +7.6 MB gzipped on 16 Oct 2026), read by
`ariregister.general_record` into the bundle's `general`. Stephen's
decisions (16 Oct 2026) and the things that will be re-derived otherwise:

- **Columns for what most companies carry** (capital + currency + date,
  `bo_obliged` = `esitab_kasusaajad`, `bo_absence_reported` =
  `lahknevusteade_puudumisest`, main EMTAK/NACE with the wording in
  `vocab('emtak')`, the latest annual report's year end and employees, the
  count of reports), **one JSON `extra`** for the rare lists (succession,
  status changes, activity periods, a branch's parent, `EVREG` predecessor
  notes, shares without nominal value). Contact details (`sidevahendid`),
  real estate and contact persons' addresses are not carried.
- **Free texts are scrubbed** (`scrub_text`): an eleven-digit number that
  could be a personal code is replaced unless the words before it call it a
  registry code — a Latvian company is eleven digits too, and a bankruptcy
  ruling against a sole trader names the person by code.
- **No BO filed is a finding, not a signal** (Stephen): with no BO rows the
  count reads "beneficial owners due, none published" or "beneficial owners not
  required" — short, because the sentence's cap drops what follows. The
  build counts the first kind (`meta.bo_obliged_none_filed`, printed by the
  refresh workflow). Not obliged on 16 Oct 2026: KÜ 25,679, FIE 24,605,
  KOVAS 1,529, TÜH 1,144, FIL 475, …, and 16 AS.
- **Succession partners** (Stephen: statements + annotation): the codes are
  read after "registrikood"/"reg. nr" (76% of divisions, 97% of mergers),
  and any other eight-digit number only when the index holds it. A partner
  the index holds is an entity statement keyed on its code with a
  `commenting` note — **no relationship** (the ClimateTRACE successor rule)
  — or, when it is already in the chain, the note rides on its register
  record; one the index lacks (most absorbed companies are deleted) is said
  only in the subject's note. Direction is never inferred from the text.
  Transformations (`YMB`, 13,595) name no other company.
- **`KUST` is not a dissolution**: its six rows are re-registration notes
  ("deletion entry made in connection with a change of seat"), so no
  `dissolutionDate` is read from the general data. Deleted companies are
  not in the files at all.
- **`evks_registreeritud` is empty on every row**; the share registrar is
  read from the card's `ARP`/`ORP` role instead: the count reads
  "shareholders kept at Nasdaq CSD" when none are in the open data, and a
  note on the statement says so either way.
- **A branch** (`valismaa_ariyhing`, 475): the parent is an entity with its
  jurisdiction (alpha-3 through `_ee_country`) and the registration number
  read by `_ee_foreign_entity` (a derived identifier where the shape fits),
  related to the branch by `otherInfluenceOrControl`, details saying the
  branch is part of it, no BO flag.
- History: `timeline/ariregister.py::general_events` — status changes and
  successions are Tier 2, dated as entered, partners as counterparty.

### Rulings and commercial pledges (the rulings phase)

`ettevotja_rekvisiidid__maarused.json.zip` (`RULINGS_FILE`, 1.8 GB
unzipped) → `ruling`; `ettevotja_rekvisiidid__kommertspandid.json.zip`
(`PLEDGES_FILE`) → `pledge` — one JSON row per company each, read by
`ariregister.rulings` / `pledges` into the bundle's `rulings` / `pledges`.
Stephen's decisions (16 Oct 2026) and the things that will be re-derived
otherwise:

- **A finding sentence and BODS notes, never a signal.** The rulings
  describe the company's standing with the register; no code, no
  `/signalstats` count, no verdict clause, no share card.
- **Kept types** (`RULING_TYPES`, the same set in the builder and the
  adapter, pinned): the annual-report warnings and fines X1/X2/HM/HP/H/H2,
  the published deletion warning KAA, the annual-report deficiency ruling
  M3, and every compulsory-dissolution warning (Y3/Y2O/Y2A/GY/KI/G1/G2T/
  I2/Z1). Status `J` (in force) only — `L` is "deficiencies remedied", the
  answered majority (95,760 of 106,757 X2). Always worded
  (`EE_RULING_LABELS`, `EE_RULING_SHORT`), never a code.
- **A filed report answers a report ruling.** The register keeps a paid
  fine "in force"; `rulings_in_force` sets aside an annual-report ruling
  when the company has filed a report for a year ending within 18 months
  before it (`general.last_report_end`). Dissolution warnings stand. 16 Oct
  2026: 148,469 kept, 100,163 on 19,162 companies shown.
- **The finding**: the latest ruling, short and dated, replaces the
  "in the register since" lead ("Deletion warning 12 March 2026; …"); under
  a liquidation or bankruptcy lead, or when it would push the counts past
  the 140-character cap, it follows the counts. The note on the company
  lists every shown ruling with its number. `BANNED_VOCABULARY`
  (knowability) is pinned on every word.
- **Pledges** (8,068 current on 4,945 companies, EEK on pre-2011 pledges as
  filed): one `commenting` note per pledge — amount, rank, date, pledgee —
  and "N commercial pledges" near the end of the finding. A pledgee is a
  creditor, **never a relationship or a party**. A natural-person pledgee
  (35) is stored as `{kind: "F"}` and worded "a private individual": the
  file carries the person's code, which the builder drops. Share pledges in
  `osanikud` are not read (128 entities, personal codes in the text).
- No schema bump: an index built before the tables answers `None`.

### One client for RIK's credentialed services (the shared-client phase)

`sources/ariregister_rest.py`. The REST key (`ARIREGISTER_REST_API_KEY`) and
the SOAP credentials are **one contract partner**, and RIK's terms give that
partner **one simultaneous query** and **50,000 answers a day** — across both
services and every OpenCheck user. Nothing calls `ar-rest.rik.ee` or
`ariregxmlv6.rik.ee` except through this module. Things that will be
re-derived otherwise:

- **One `asyncio.Lock` per event loop** (the `ny_dos` `_bucket()` rule),
  held for the length of one request. `get_json` holds it across the
  login and the call; SOAP's `fetch_timeline_data` wraps each `POST` in
  `contract_slot(service)` (its `gather` now runs one after the other). A
  caller that waits longer than `ARIREGISTER_QUEUE_WAIT_S` is refused as
  `busy`.
- **A daily budget, charged per request sent**, on the register's day
  (Europe/Tallinn): `ARIREGISTER_DAILY_BUDGET`, 40,000 by default, capped at
  50,000. In memory — a deploy restarts it — hence the headroom. A spent
  budget refuses before sending (`budget`).
- **The token**: `GET /keyLogin/` with the key in the `apiKey` **header**
  (a query parameter is a 401; an unknown key is **404** `{"detail": "API
  Key not found"}` — read as the key refused, never as "no record"). Cached
  per process; a 401 on a call (`JWT verification failed`) logs in again
  once. Every call sends `acceptLanguage: eng` (`en` is a 422),
  `apiVersion: V1` and the shared User-Agent (RIK held Python urllib's
  default agent past 30 s on 17 Oct 2026).
- **Three exceptions**: `RikNotFound` only for 404 with `code: 4043`;
  `RikUnavailable` (cause → `reason` in the degradation vocabulary, `detail`
  a fixed sentence from `DETAILS`) for everything else — `budget`, `busy`,
  401/403/404-other/422, 429, 5xx, timeout, network, a non-JSON body;
  `RikNotConfigured` without a key or with live calls off. The client
  caches nothing; a caller caches only a stripped success.
- **SOAP failures now say why.** `fetch_timeline_data` returns the dict
  whenever credentials are set, with `None` for a call that did not answer
  and `unavailable: {"detail"|"bo": cause}`; `read_history` words a
  `busy`/`budget` cause as `rate_limited` (`NOT_READ_LIMITED`) with the
  client's sentence.
- **`/signalstats` → `ariregister_rik`**: today's `sent_today` /
  `remaining_today`, `outcomes` by `service|outcome`, `refused` by
  `service|budget|busy`, the queue. Closed vocabularies (`SERVICES`,
  `OUTCOMES`, `REFUSALS`); a new caller adds its service name to
  `SERVICES` first.
- **Personal data.** REST answers carry `identityCode` (relatedPersons),
  `entityCode` (representationRights) and shareholders' e-mail and street
  address. `get_json` hands the body to its caller, which may join on a
  code and must drop it; `personal_data_paths(bundle)` must yield nothing
  before a bundle leaves the adapter (key-based, plus an exact personal-code
  value under a code key — free text is not scanned, because a Latvian
  registry code has the same shape).
- Fixtures: `tests/fixtures/ariregister_rest/`, real answers of 17 Oct 2026
  with the token replaced and lists cut to two rows.


### An index miss is read from REST (the deleted-companies phase)

`sources/ariregister_rest_company.py` (`bundle_from_rest`), `_rest_tier` in
`sources/ariregister.py`. Stephen's decisions (17 Oct 2026): **every** code
the index does not hold goes to `GET /company/{code}` (`COMPANY_QUERY`:
every section, `onlyValid=false`) when the REST key is set — a deleted
company (the files carry none) or one entered after the cut; a code the
index holds never calls REST; a deleted company says "Deleted" in the
verdict. Things that will be re-derived otherwise:

- **Three outcomes, as the page had**: the company (`tier: rest`,
  `index_miss`, dated live; a success is cached a day under
  `ariregister/rest-company-v1/<code>`); RIK's 404 `code: 4043` → a note
  card, no degradation; any `RikUnavailable` (spent budget, busy slot, 5xx,
  timeout…) → a note card **and** a degradation, never cached. No key: the
  page, as before. No index: the page, as before.
- **The bundle is built by allowlist** into the index's row vocabulary
  (`kirje_id`, `isiku_tyyp`, `isiku_roll`, `algus_kpv`/`lopp_kpv`, the
  `osaluse_*` fields…). A natural person's `identityCode` groups their rows
  into one `person_key` (`rest-<lowest recordId>`) and is then dropped; a
  legal person keeps an eight-digit Estonian registry code and its
  `foreignCode`. `bundle_from_rest` raises if `personal_data_paths` finds
  anything. Free texts go through `scrub_text` — a copy of the builder's,
  pinned equal by a test.
- **Current rows are the current lists; ended shareholdings are history**
  (`history.read: True`, `bo_read: False`) in the full-history phase's
  shape, so `_ee_history_statements` draws one closed record per party.
  Founders are kept without their end date (the off-card rule); officers
  stay serving-only.
- **REST has no beneficial owners** (that service needs a named viewer):
  `bo_not_read` → the finding says "beneficial owners not read" and the
  company statement carries a note, never "none published".
- **Deletion**: status `K` → `dissolution_date` = `deletionDate`, passed as
  `since` to `apply_register_status`. Former names (a name with an end date
  that is not the current name; a repeated name is one name) are
  `alternateNames` + `former_name_annotation`. Succession partners exclude
  the subject's own code.
- **The finding**: a deleted company's sentence is lead, history, BO,
  pledges, form ("Deleted from the register on 18 August 2017; 15 ended
  ownership records; beneficial owners not read; Private limited company.")
  — its lists are empty by definition. A live company newer than the cut
  leads "Entered on <day>, after the open data's cut".
- **The verdict's status sentence is every register's** (`verdict.status_sentence`,
  `VERDICT_TEMPLATE` 6): a `terminal` register status opens the verdict
  "Deleted on <day>, according to <source>." where the register's own word
  is "deleted", else "Dissolved …". Liquidation and live say nothing there.
  `frontend/src/lib/subjectProfile.ts` `statusWord` says "Deleted" on the
  chip by the same rule.
- Fixtures `rest_company_10078240.json` / `rest_company_11336737.json`:
  real answers of 17 Oct 2026, every personal code replaced by a fake
  starting `3`, people's addresses and e-mails removed.
### The history's people from REST (the REST-history phase)

`rest_person_rows` / `history_from_rest` in `sources/ariregister_history.py`,
`fetch_timeline_data(card_source=)` and `HISTORY_QUERY` in
`sources/ariregister.py`, `_rest_events` in `timeline/ariregister.py`.
`GET /company/{code}` (`onlyValid=false`) returns the rows SOAP
`detailandmed_v2` returns, under the same `recordId` — Eesti Energia AS 163
rows, 147 ended, on both (17 Oct 2026). Stephen's decision (17 Oct 2026),
after the comparison found REST names a **corporate** party by its name
today ("Bolt Holdings OÜ") where SOAP names it as filed ("Taxify Shareholder
SPV OÜ", "Lihtkonto: Rahandusministeerium"), and words places in English:

- **The ownership graph's history reads REST** (`card_source="rest"`, used
  by `read_history`) when `ARIREGISTER_REST_API_KEY` is set; the **History
  tab keeps SOAP** (`card_source="soap"`, the default, used by
  `timeline/service.py`) and takes REST only without SOAP credentials.
  Without the key both read SOAP, as before.
- **Beneficial-owner history stays on SOAP** (REST's needs a named viewer).
  With the key and no SOAP credentials the BO cause is `not_configured`
  (`BO_NOT_CONFIGURED`), said as a `not_configured` degradation; the
  holdings are still shown.
- **The join and the strip are the SOAP path's.** `rest_person_rows` reads
  REST into SOAP's field names (numbers as `%.6f`, like SOAP) and
  `_history_from_rows` does the rest; `keep_codes=True` only inside the
  module — the Time Machine reads rows without a natural person's codes.
  Cache key `ariregister/history-v2/<code>`. No fallback from a failed REST
  read to SOAP: it is said, like any failure.
- **Parity is pinned** (`tests/test_ariregister_rest_history.py`, real
  answers for Eesti Energia AS and Bolt Operations OÜ with fake codes): the
  same rows and fields, the same ended holdings, and statements identical
  apart from provenance and a legal person's spelling. REST's statuses are
  the current one and the first entry (no dated `staatused`): a deletion
  reads as SOAP has it; a liquidation's back-and-forth is not rebuilt.
- REST's card log (`registryCards`) gives every entry where SOAP's `kanded`
  with `kandmed=0` gives some; neither is emitted (the index's file is).

### Every company a legal person was named on (the legal-person-relations phase)

`sources/ariregister_relations.py`, `ee_legal_person_relations` + `GET
/legal-person-relations?code=&country=EST` in `routers/person_check.py`,
`opencheck_person_positions(scheme="EE-ARIREGISTER" |
"EE-ARIREGISTER-FOREIGN", id, country)`, `lib/legalPersonRelations.ts` +
`components/cdd/EstonianLegalPersonRelations.tsx`. RIK's `GET
/company/companyRelations` (`legalPersonCode`, `legalPersonCodeCountry`
alpha-3, `onlyValid=false`, `pageSize`) lists every company a **legal
person** has been named on, deleted companies included (Eesti Energia AS,
17 Oct 2026: 25 companies, 13 deleted, 113 ended relations). Stephen's
decisions (17 Oct 2026) and the things that will be re-derived otherwise:

- **Legal persons only, on demand only.** Fetched on click — the
  Subsidiaries tab's "Former and deleted holdings (e-Business Register)"
  control (under the fifth list, or alone when the index has no list) and an
  Estonian entity statement in the Data drawer — and by the MCP tool. Never
  per lookup: the contract's daily budget is shared. Hidden on a saved
  report. **Listed, never drawn**: no BODS, no node.
- **Current holdings in live companies are shown too**, beside the former
  and deleted ones (Stephen: test in production; take them out if the
  repeat of the fifth list reads wrong). Companies with a current non-founder
  role come first; a founder row is history, never "current".
- **One page of `PAGE_SIZE` (500)**, `total` from the answer, `truncated`
  said (Nasdaq CSD SE, `LVA 40003242879`: 8,562 — share-registrar `ORP`/`ARP`
  rows). The MCP tool shows 100 and says so.
- **RIK answers 204 with no body** for a code on no company:
  `rik.get_json` returns `None` (counted `answered`) and the list is empty.
- **Reduced before the cache** (`ariregister/relations-v1/<country>/<code>`,
  a day): company name, code, status (`EE_STATUS_LABELS`), legal form only
  for the codes the `/company` answer confirmed (`LEGAL_FORMS`: 1 AS, 5 OÜ),
  per relation the role in the mapper's words (`role_label` →
  `ee_person_role_label`), dates and share. The company's e-mail, phone,
  web site and address history are dropped; a personal-code-shaped value in
  the reduced rows raises. A failure is raised (`RikUnavailable`) and never
  cached; the route words it as `status: unavailable` with the client's
  reason, never as an empty list.
- Counted as service `company_relations` in `/signalstats` →
  `ariregister_rik`.

### A person's other companies, on the register's person key (the person-index phase)

`companies_for_hash` in `sources/ariregister.py`, `_ee_person_appointments`
in `routers/person_check.py`, `opencheck_person_positions` in the MCP server,
`lib/estonianPerson.ts` + `components/cdd/EstonianPersonCompanies.tsx`.
Stephen's decisions (16 Oct 2026):

- **Keyed on `isikukood_hash` only — never a name search.** The route is
  `/person-appointments?scheme=EE-ARIREGISTER-HASH&id=<uuid>` (the Companies
  House `officer_id` path is unchanged); anything but a UUID is a 400, and a
  personal code's shape is refused by `parse_person_hash`. A hash on no list
  is an empty list; no index is `is_stub`.
- **The fields the register publishes**: company, form, status, which list,
  role (worded by `ee_person_role_label`, the mapper's own labels), since,
  share. No addresses (the index holds none). One row per company × list ×
  role; `PERSON_COMPANIES_LIMIT` (500) rows, `total_results` counts all.
- **Listed, never drawn.** `bods` is `[]`; the graph is unchanged. The
  control sits on a BackgroundCheck card (`person.identifiers`) and on an
  Estonian person statement in the Data drawer (`estonianPersonHashOf`),
  fetches on click, and is absent on a saved report.
- **Four partial indexes** (`*_person` on `isikukood_hash`) — no schema bump:
  an index built before them answers by scan until the daily rebuild.
- **Current rows only**: a deleted company and an ended role are not listed,
  and the caveat says so (the REST-API ticket can close that).
- **A Nasdaq CSD account prefix is never part of a name** (the account-prefix
  fix, 20 Oct 2026). Every path files some holders as "Omanikukonto: X" (owner
  account) or "Lihtkonto: X" (simple account) — the files, the page, REST and
  SOAP history. `map_ariregister` runs `_ee_strip_statement_name` on every
  statement it yields: the name loses the prefix and a `transformation`
  annotation (`/recordDetails/names` or `/recordDetails/name`) keeps the filed
  text. Annotation only, never in `details`, never a signal (Stephen). It
  runs after the ids are built, so ids and joins are unchanged; a new path
  needs nothing as long as its statements go through `map_ariregister`.
  `sweep_estonia.py check` fails on a prefixed name.
- **The page path merges by name, within one company.** The print page has
  no hash, so `_ee_merge_page_people` (page tier only) gives natural persons
  whose `ee_name_key` matches — case, accents, hyphens, spacing and a Nasdaq
  CSD "Omanikukonto:" / "Lihtkonto:" prefix set aside — one node, named with
  the registry card's spelling, and a `commenting` annotation on the person
  saying which lists were joined and why. Works on a copy; the bundle is
  untouched.

---

## The Estonia dataset is built from local data (sweep_estonia.py)

`backend/scripts/sweep_estonia.py` builds the `dataset-estonia-<cut>` release
from the two SQLite files production reads — the Golden Copy mirror and the
e-Business Register index — with no API calls (`--refresh-mirror` is the one
download: GLEIF's delta, applied by `mirror_refresh.apply_delta`). Things that
will be re-derived otherwise:

- **Statements come from the lookup's own code paths**:
  `GleifAdapter._snapshot_bundle` + `map_gleif`, and
  `AriregisterAdapter._index_bundle` + `map_ariregister`, each inside a
  provenance scope. Never hand-build a statement here.
- **A GLEIF edge is published once, from the child.** A lookup keys one
  relationship record `<child>:direct-parent:<parent>` from the child's bundle
  and `<parent>:direct-child:<child>` from the parent's — two ids — so the
  build drops every bundle's children. A foreign company consolidated by an
  Estonian one keeps only its edges to Estonian parents.
- **The register layer is the upward closure, uncapped**: every LEI holder's
  RA000181 code and every Estonian corporate shareholder above it, each mapped
  as its own subject without the chain walk or the SOAP/REST history. A
  company's own record outranks a shareholder row's thin statement under the
  same id (`assemble` ranks primaries first).
- **`register-missing.csv` cannot reach zero**: the open data carries no
  deleted company, and GLEIF keeps a deleted company's LEI active (19 Oct
  2026: 429, all deleted; 414 LAPSED). They keep their GLEIF statements.
- `check` must pass before a release: no dangling reference, no registry code
  under `EE-KMKR`, no valid personal code in a person's identifiers or
  annotations, no person's street address, no name starting with a Nasdaq CSD
  account prefix, and every `declarationSubject` follows the
  one-record-one-network rule. `--libcove` adds lib-cove-bods
  (~8 minutes on the full file).
- **`declarationSubject` (the bulk-script stamping ticket, 25 Oct 2026).**
  Each GLEIF and register bundle is stamped as its own network
  (`stamp_bundle`, the lookup's rule) and its subject's `recordId` written to
  `gleif-subjects.txt` / `register-subjects.txt` in the work directory.
  `assemble` then settles every party shared by several networks to one of
  them — `bods.declaration.settle_party`: a subject names itself, any other
  party the lowest `recordId` among the networks whose relationships
  reference it (Stephen: one record per party, so a person stays one node).
  Assemble and check read the subject files and **refuse a work directory
  without them**: the check must take the networks from the build, because
  the pre-phase shape (every party naming itself) satisfies any rule read
  back from the file. The laundromat build applies the same helpers to its
  raws (re-stamping old ones with `stamp_merged`) and counts breaches in its
  manifest instead of refusing. `docs/identifiers.md` says it for readers.
- The Neo4j zip is `bods-neo4j to-csv` + `backend/scripts/estonia_demo_queries.cypher`;
  the RDF is `export_rdf_bulk.py` with **no** `--fallback-license` (every
  statement names its source).

---

## Estonian adapter (ariregister) — hard-won constraints

**SOAP/X-Road API at `ariregxmlv6.rik.ee` — read-only history queries are now ALLOWED (narrowed ban).** The original blanket ban was written for the Phase 37 *paid* contract, which authenticated (HTTP 200) but returned zero rows for every query (RIK confirmed that contract type didn't grant data access). That premise is now false: the **free open-data API contract** credentials obtained 2026-05-29 (`ARIREGISTER_USERNAME` / `ARIREGISTER_PASSWORD`) **do** return data. Confirmed live via `scripts/spike_ariregister_history.py` (Bolt returned 744 dated rows + a 50-entry registry-card log).

- **The live `/lookup` still uses the no-auth public scraper** in `fetch()` (see below) — do NOT route the lookup through SOAP.
- **The Time Machine (history only) uses SOAP**, read-only: `AriregisterAdapter.fetch_timeline_data()` calls `detailandmed_v2` (`ainult_kehtivad=0`, full registry-card history) + `tegelikudKasusaajad_v2` (beneficial-owner history), and `timeline/ariregister.py` maps the dated blocks into `ChangeEvent`s (NZ-emitter shape; `DateBasis.EFFECTIVE`/`HIGH`). Endpoint: `https://ariregxmlv6.rik.ee/`, producer namespace `http://arireg.x-road.eu/producer/`.
- **JSON dates are epoch-second floats and `{}` means "no end"** — the emitter requests XML (ISO dates, self-closing empties) for deterministic parsing; the epoch path is handled defensively in `_iso()`.
- **Shareholder history reaches back long before 1 Sept 2023.** That date is when the card's own `OSAN` role began; the off-card `O` list has carried dated rows far longer (Bolt Technology OÜ's ended holdings start in 2013, read 16 Oct 2026). Both come back from `detailandmed_v2`, and since the full-history phase the lookup draws the ended ones — see "Ended ownership from the register's history" below.
- **BO access restriction POSTPONED on its 2026-07-10 start date** (https://news.err.ee/1610074816/ — the Ministry of Finance is revising the draft regulation; current public access remains, no new date announced). BO events stay deliberately isolated in `_bo_events()` in `timeline/ariregister.py` so the whole branch can be dropped when the restriction eventually lands (issues #22/#28 track it; a first removal shipped in `77e7b65` and was reverted when the postponement was announced — the revert commit shows exactly what to re-apply).
- **Render**: the Time Machine Estonia branch only lights up when `ARIREGISTER_USERNAME` / `ARIREGISTER_PASSWORD` are set on Render (in addition to `.env` locally). Without them, `fetch_timeline_data()` returns `None` and the timeline silently omits Estonian events.

**Current lookup approach (Phase 330)**: an index of RIK's open-data files first, the public print page second — one source id, one mapper. The page details that still apply to the fallback:
- **Main endpoint**: `GET https://ariregister.rik.ee/eng/company/{reg_code}/company_print_json`
- **Search endpoint**: `GET https://ariregister.rik.ee/eng/api/autocomplete?q={query}` → JSON — used only when there is no index (the index answers name searches itself)
- **GLEIF RA code**: `RA000181` (NOT RA000198 — the table below has a typo, RA000181 is confirmed from live GLEIF data)
- **HTML structure**: Bootstrap label/value rows (`col-md-4 text-muted` / `col font-weight-bold`). Tables identified by header keywords.
- **Officer role mapping**: English labels → Estonian codes (e.g. "Management board member" → `JUHL`, "Procurist" → `PROK`, "Liquidator" → `LIKV`)
- **Person type detection**: 11-digit code starting with 1-6 = natural person (F); 8-digit = legal entity (J). **The personal code is then dropped** (Phase 330) — it never leaves the adapter.
- **BO control mapping**: "Indirect ownership" → `K`, "Direct ownership" → `O`, "Voting rights" → `H`
- **Not found detection**: If `str(r.url)` does not contain `/eng/company/`, the server redirected away (company not found)
- **The page rate-limits datacentre callers**: HTTP 429 with the 17-byte body `Error code: 1015` (Cloudflare), 2 of 4 requests from the cloud on 13 Oct 2026. The weekly sweep from GitHub Actions still reads it.
- `ARIREGISTER_USERNAME` / `ARIREGISTER_PASSWORD` are NOT used by the lookup, but ARE read by `fetch_timeline_data()` for the SOAP history path (see the narrowed-ban note above)

---
