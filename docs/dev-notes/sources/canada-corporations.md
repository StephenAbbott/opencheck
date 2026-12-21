# Development notes: canada corporations

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Canada is an index first, the API second (the Canada index-tier ticket, 9 Nov 2026)

`sources/corporations_canada.py`, `scripts/build_corporations_canada_index.py`,
`.github/workflows/refresh-corporations-canada-index.yml`,
`bods/mappers/canada.py`. Stephen's seven decisions are on the Notion ticket.
Things that will be re-derived otherwise:

- **Four daily CSVs, no key** (open.canada.ca "Federal Corporations", served
  from CloudFront, one `Last-Modified` ≈ 11:06 UTC = the cut; the builder
  refuses files more than a day apart). The **whole register**, dissolved
  included: 1,578,206 corporations on 8 Nov 2026, ~366 MB. The files carry no
  dissolution date, successor, name history or directors.
- **The corporation number includes its check digit** and has no leading
  zero: GLEIF's `035818-5` is `358185`. `normalise_corp_id` drops the hyphen
  **and leading zeros** (the old adapter kept the zero and missed). 4–8 digits
  are all valid — `register_links` used to demand 8.
- **A BN filed under RA000072** (`123456789RC0001`, 9 records) becomes
  `BN<9 digits>`: `resolve_bn` answers the one corporation with that BN, else
  the one active one, else refuses (`COVERAGE_BN_UNRESOLVED`, a note card).
  16,351 BNs are shared, at most one active. The GLEIF hit never asserts
  `ca_corp_id` for a BN filing. **No name gate** (45 mismatches, all renames).
- **On an index hit the API is still called** — the record for dated
  activities (1-day cache), directors on the gateway only (key required, 7-day
  cache, a 404 is `put_absent`). With no key the record comes from the keyless
  legacy endpoint (`ised-isde.canada.ca/cc/lgcy/api`, same body, no
  directors); a failed gateway call falls back to it. An API failure beside an
  index record is a `source_read` degradation; with no index record either it
  is `source_fetch` and a stub. **A failure is never a stub card or a cached
  absence.** A code in neither is a note card (`COVERAGE_NOT_FOUND`).
- **Status in the register's words** (`Status Detail` first): `status_class`
  reads "Dissolution Pending" / "Discontinuance Pending" as pending, an
  "Intent to Dissolve Filed" as live, dissolved / amalgamated / discontinued as
  terminal. An amalgamated record carries no amalgamation activity, so no
  date is invented. Amalgamation partners are not mapped (follow-up).
- **Not on the persistent disk** (it was full on 4 Nov 2026): the default
  data-root path, re-downloaded at boot. Nothing touches the response `Cache`
  for the index (the Phase 325 rule); the API record and directors do.

## Individuals with significant control come from the Federal Corporation API (the Canada ISC ticket, 17 Dec 2026)

`sources/corporations_canada.py::_get_isc`, `bods/mappers/canada.py::_cc_isc_statements`,
`tests/test_corporations_canada_isc.py`. The spec comparison, the whole-register
test and Stephen's four decisions are on the Notion ticket; the public write-up
is the `corporations-canada-isc` profile and the `canada-isc-bods` crosswalk in
the BODS Registry.

- **A second API, a second key.** The Federal Corporation API (November 2026,
  `…/cc/api/v1`) takes the header `user_key` (underscore) and its own
  subscription, `CORPORATION_CANADA_V1_API_KEY`. The older gateway API takes
  `user-key` and `CORPORATIONS_CANADA_API_KEY`. Neither key works on the other.
  Without the new key nothing is asked and nothing is degraded (`isc_read`
  False); the card then says nothing about individuals with significant control.
- **Hybrid on purpose.** One call, `GET /corporations/{id}?include=isc`, cached
  a day; only `controlStatements` is kept. The daily open-data index and the
  older record stay: the new API's `expanded` bulk file was four months old,
  its bulk metadata answers 501, `updatedSince` answers 500 and
  `page.totalElements` only repeats the page size (all 17 Dec 2026), and the
  new record has no name history or dated activities. Directors still come
  from the older v2 call; the new API's list is only the fallback (next
  section).
- **The served statements are read, never passed through.** They are BODS 0.4
  in structure and fail the 0.4 schema two ways: `subject` and
  `interestedParty` are `{"description": "<recordId>"}` (BODS takes the string;
  `_cc_party_ref` reads both forms, for the day it is corrected), and a
  person's address `country` has a code and no name. They also carry no
  `source` or `publicationDetails`, and the entity statement holds only the
  `CA-CC` identifier. So the mapper builds OpenCheck statements with the
  factories and keeps the register's `statementDate` on each.
- **A declaration moves to a relationship.** "No individual", "cannot
  identify" and "exempt" are served in `unspecifiedEntityDetails` on the
  corporation's own entity statement, with the register's code
  (`NO_INDIVIDUALS`, `NONE_IDENTIFIABLE`, `PUBLIC_CORP`, `REPORTING_ISSUER`,
  `CROWN_CORP`) in `description`. The mapper writes a relationship whose
  interested party is unspecified with that reason, which is where BODS and
  `disclosure.entries_from_statements` look. No interest is invented.
- **A withheld individual** is served as an `anonymousPerson` tied to no
  relationship (81 of 2,389 with no `recordId`): an unspecified party with
  `interestedPartyExemptFromDisclosure`, and no interest, because which
  interest each holds is not served.
- **Interests.** `shareholding` and `otherInfluenceOrControl`; the share is
  always a band (25–50, 51–75, 76–100, rarely 0–24 and 0–100) and is copied as
  `minimum` / `maximum`. `details` is a code (`INDIVIDUALLY`, `JOINTLY`,
  `IN_CONCERT`, `UNKNOWN`) and becomes words; `UNKNOWN` is dropped. A missing
  `directOrIndirect` (95,176 interests) is `unknown`, never assumed direct.
  `beneficialOwnershipOrControl` is the register's own where it sets it; where
  it leaves it off (control in fact beside a shareholding) the regime's
  `isc_individual` policy states true. The API does not say whether a band is
  of votes or of value, and names no intermediaries.
- **A person's key is per corporation.** The same individual under two
  corporations has two `recordId`s, so the person's local id includes the
  corporation number and nothing is merged across corporations here.
- **Addresses are shown in full** (Stephen, 17 Dec 2026): the register
  publishes an address for service, or the residential address when none was
  given, and the bundle's raw statements reach the Data drawer unchanged.
- **Nothing served is not a finding.** A not-for-profit or cooperative has no
  statements, and so has a CBCA corporation that has not filed; the API does
  not tell them apart, so the row sentence stays silent and the disclosure
  status reads "None on record".
- **The regime entry is a draft** (`bo_regimes.py`): no threshold is stated
  because the Act's wording has not been read into it.


## Directors: the older API first, the Federal Corporation API as fallback (the directors ticket, 20 Dec 2026)

`sources/corporations_canada.py::_get_directors`, `_get_isc`,
`_federal_directors_of`; tests in `tests/test_corporations_canada_isc.py`. The
26-corporation comparison is on the Notion ticket "Corporations Canada: read
directors from the new Federal Corporation API"; Stephen chose this shape.

- **Same people, thinner names.** On 26 corporations the two lists named the
  same directors in 25. The Federal Corporation API (`board.directors`) has
  `givenName` / `familyName` only: **no middle name** (15 of 66 directors had
  one, so "W. John Decooman" reads "W. Decooman"), **no director `uuid`**, and
  address codes without names. One corporation (12690942) had one director
  fewer there. **Neither API serves appointment dates.**
- **So the v2 call stays first.** The ISC call now asks
  `include=isc,directors` (no extra request) and caches the directors with the
  statements, in the v2 shape (`firstName` / `lastName` / `serviceAddress`).
  They stand in only when the v2 call was **not read**: it failed, or there is
  no older key. A v2 404 is a definitive "none on file" and is never
  overridden. A fallback is marked `directors_via: "federal"` with
  `directors_note` saying middle names are missing, and is **not** a
  degradation: a list was read.
- **A federal body with no `board`** says nothing about directors, so it is no
  fallback; a v2 failure then stays the `source_read` degradation it always
  was. Never "no directors".
