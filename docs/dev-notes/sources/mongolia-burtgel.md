# Development notes: mongolia burtgel

## Mongolia is a live read of the state register's open data API (the Mongolia ticket, 10 Dec 2026)

`sources/burtgel_mongolia.py`, `bods/mappers/mongolia.py`, `_bh_burtgel_mongolia`,
the `burtgel_mongolia` regime in `bods/bo_regimes.py`. Pre-build findings and
Stephen's five decisions (10 Dec 2026) are on the Notion ticket "Mongolia
beneficial ownership open data (General Authority for State Registration)".
Things that will be re-derived otherwise:

- **The bulk CSVs hold no ownership.** opendata.burtgel.gov.mn publishes 18
  daily CSVs (CC BY 4.0, no key) but no relationships or interests file; the
  API counts 3.1M relationships and serves them only per company from
  `/api/v1/entity?id=<7-digit register number>`. So this is a live read, not an
  index tier. If a relationships file ever appears, an index becomes possible.
- **Anonymous access.** Every read endpoint has no security in
  `/openapi/v1.json` and answers `x-access-tier: anonymous`. `pageSize` above
  20 and deep paging answer 400; a 402 means "needs a key". Paid plans exist,
  so the tier could tighten: the weekly probe (Mobicom, 2072572) asserts
  `relationships` and goes red if it does (Stephen chose "build and watch").
- **Two numbers.** The 7-digit register number is `MN-REG` (OpenCheck's own
  scheme: org-id.guide has no Mongolian register list) and the 10-digit state
  registration number `MN-SRN`. GLEIF files either under RA000454 and RA000952
  (46 and 8 of 60 Mongolian LEIs on 10 Dec 2026), so both RA codes are
  value-schemed (`_MN_RA_CODES`). A 10-digit key is resolved through
  `/api/v1/entities?q=` and followed only on one exact `stateRegNumber` match.
  `MN-SRN` is a register hop but never the `REG-MN` alias (`_NO_COUNTRY_ALIAS`).
- **The portal's JSON is BODS-shaped, not BODS.** Codelist values are kept as
  published; the mapper builds statements with the factories. Beneficial owner
  rows pass the register's own `beneficialOwnershipOrControl` through (true on
  people, false on chain entities); holdings, founders and officers carry no
  flag (`omit`, the Latvian rule). `sequence` is kept in `details` as the chain
  position and is **not** turned into hops: the register does not say which
  party holds which.
- **What is kept.** All beneficial owner rows; founders and shareholders capped
  at 50, active first (Khan Bank lists 8,300 retail shareholders, 6.6 MB);
  serving officers only (Phase 192); migration placeholders ("migration-р
  хоосон ирсэн", ids with `хоосон@`) dropped and counted. The bundle, not the
  raw answer, is cached for a day.
- **Nationality** comes from `/api/v1/person`, read only for active beneficial
  owners who are people (at most 10). `MN_NATIONALITY_CODES` codes only names
  that clearly name one country (from persons.csv, 10 Dec 2026); anything else
  is the name alone (the code-list rule).
- **Search is Cyrillic only.** "Mobicom" finds nothing on the portal, so a
  Latin query is not sent. The adapter is in `register_search.LIVE_SOURCES`.
- **Data quality seen:** a Dutch BV recorded as a citizen (`partyType`
  person) is mapped as the register says; the same foreign company number is
  written two ways. Neither is "improved".
