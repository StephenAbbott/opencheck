# Development notes: gleif

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## GLEIF RA codes for active adapters

> **Every row below was re-verified live against the GLEIF Registration Authority
> API on 2026-08-28.** The previous version of this table was wrong in **nine**
> of eighteen rows (IE, LV, LT, FR, BE, AT, PL, SK, SG) — in every case the
> adapter source was right and the table was wrong, so the table has been
> corrected to match the adapters. **Trust the adapter constant, not this
> table**, and re-verify against GLEIF before relying on any code here.

| Country | Adapter | RA code | Verified |
|---|---|---|---|
| UK | companies_house / gleif | `RA000585` England & Wales · `RA000586` Northern Ireland · `RA000587` Scotland | 2026-08-28 — ⚠️ see the `gleif.py` bug note below |
| Netherlands | kvk | `RA000463` — Business Register (KvK) | 2026-08-28 |
| Norway | brreg | `RA000472` — Register of Business Enterprises (Foretaksregisteret) | 2026-08-28 — ⚠️ ambiguous; the adapter describes *Enhetsregisteret*, which is `RA000473`. `RA000270`, also named in `brreg.py`, **does not exist** in the GLEIF RA list |
| Ireland | cro | `RA000402` — Companies Register (CRO) | 2026-08-28 — table previously said RA000215 (wrong) |
| Latvia | ur_latvia | `RA000423` — Commerce Register (Uzņēmumu Reģistrs) | 2026-08-28 — table previously said RA000327 (wrong) |
| Lithuania | jar_lithuania | `RA000430` — Register of Legal Entities (Registrų centras) | 2026-08-28 — table previously said RA000330 (wrong). 2026-10-12: all 5,083 GLEIF records under it file a bare nine-digit code; 5,082 resolve against the Phase 325 index (3,422 of 3,423 ISSUED) |
| France | inpi | `RA000189` — Register of Companies (Sirene, INSEE) · `RA000192` — Registre du Commerce et des Sociétés (Infogreffe) · `RA001129` — Registre national des entreprises (INPI) | 2026-09-11 — 149,237 active FR LEIs under RA000189, 8,145 under RA000192, **both carry the SIREN in `registeredAs`**, plain (`552032534`) or grouped in threes (`542 051 180`) depending on the LEI issuer — 391 sampled, no other shape. Both dispatch INPI and both map to `FR-INSEE` since Phase 205 (only RA000189 did before). `RA_BY_COUNTRY["FR"]` stays RA000189; `search_by_local_id` widens a French scope to every French code and both spellings. `RA000190` = AMF fund codes, not a company register. **RA001129 was added in GLEIF RA list v1.9 (30 Sept 2026, Phase 265)** with no LEI filed under it; it dispatches INPI, maps to `FR-INSEE`, and is searched with the other two — by the backend resolver and, since Phase 265, by the frontend picker (`sameNumberAuthorities` on the FR entry of `raCodes.ts`, parsed by `test_ra_codes.py`). Check the first records it carries are SIRENs |
| Sweden | bolagsverket | `RA000544` — Companies Register (Bolagsverket) | 2026-08-28 (also verified 2026-06-12; RA000523 in earlier notes was wrong) |
| Estonia | ariregister | `RA000181` — Commercial Register | 2026-08-28 (ignore any reference to RA000198) |
| Belgium | bce_belgium | `RA000025` — Crossroad Bank of Enterprises | 2026-08-28 — table previously said RA000143 (wrong) |
| Austria | firmenbuch | `RA000017` — Commercial Register (BM für Justiz) | 2026-08-28 — table previously said RA000128 (wrong) |
| Poland | krs_poland | `RA000484` — National Court Register (KRS) | 2026-08-28 — table previously said RA000439 (wrong) |
| Slovakia | rpo_slovakia / rpvs_slovakia | `RA000526` — Business Register (Ministerstvo spravodlivosti) | 2026-08-28 — table previously said RA000476 (wrong). `registeredAs` is the bare eight-digit IČO (re-checked 2026-09-28); scheme `SK-ICO` since Phase 257 |
| Singapore | acra_singapore | `RA000523` — Business Registry (ACRA) | 2026-09-10 — 12,292 of 13,326 active SG LEIs register under it, **all with the UEN in `registeredAs`** (table previously said RA000509, wrong). VCC sub-funds (`T21VC0144D-SF001`) are filed here too but ACRA publishes no sub-fund rows, so `normalise_uen` rejects them. Other SG authorities: `RA000524` MAS, `RA000669` Registry of Societies, `RA000781` Charity Portal, `RA000996` OPERA |
| Canada | corporations_canada | `RA000072` — Corporate Registry (federal; provinces are RA000073–RA000085) | 2026-08-28. `registeredAs` carries the check digit after a hyphen (`1709920-7`; re-checked 2026-09-28), which `normalise_corp_id` folds to `17099207`; scheme `CA-CC` since Phase 257 |
| Denmark | cvr_denmark | `RA000170` — Central Business Register (Erhvervsstyrelsen) | 2026-08-28 |
| Croatia | sudreg_croatia | `RA000156` — Croatian Court Registry (Sudski registar) | 2026-08-28 |
| Czechia | ares | `RA000163` — Commercial Register (Ministerstvo spravedlnosti); `RA000164` to `RA000167` — associations, foundations, institutes, public benefit companies | 2026-08-28 — ⚠️ ambiguous; the adapter is named for **ARES**, which is `RA000168` (Register of Economic Entities, Ministerstvo financí) |
| Cyprus | cyprus_drcor | `RA000161` — Companies Section (DRCOR) | 2026-08-28 |
| Finland | prh | `RA000188` — Business Information System (PRH) | 2026-08-28 |
| Malta | malta_mbr | `RA000443` — Registry of Companies (MBR) | 2026-08-28 |
| Switzerland | zefix | `RA000548` in the adapter | 2026-08-28 — ⚠️ **mismatch**: `RA000548` is the *UID-Register* (Bundesamt für Statistik, covers CH **and** LI). Zefix, the commercial register, is `RA000549` |
| Australia | abr_australia | `RA000014` — Register of Companies (ASIC) · `RA000013` — Australian Business Register (ATO) | 2026-08-28 |
| New Zealand | nz_companies | `RA000466` — Companies Register (Companies Office) | 2026-08-28 (near-miss neighbour: `RA000749` NZ Business Number Register) |
| Brazil | cnpj_brazil | `RA000681` — National Registry for Legal Entity (Receita Federal / CNPJ) | 2026-08-28 (state Juntas Comerciais are RA000036–RA000062). `registeredAs` is punctuated (`33.856.394/0001-33`; re-checked 2026-09-28); scheme `BR-CNPJ` since Phase 257 |
| India | mca_india | `RA000394` — Companies Register (MCA21) | 2026-08-28 |
| Nigeria | cac_nigeria | `RA000469` — Company Registry (Corporate Affairs Commission) | 2026-09-16 — all 30 set LEIs re-checked, `registeredAs` = RC (also verified 2026-08-12, 2026-08-28; Africa's first public BO register). Offline curated example set of 30 LEI-anchored companies (`data/cac_nigeria_psc.json`, Phase 213); a live adapter is deferred pending CAC / Oasis Management engagement. LEI-keyed dispatch (not an RA deriver); asserts only the CAC-published RC number (`ng_cac_rc`), not the derived LEI. |
| Greece | gemi_greece | `RA000685` — General Commercial Registry (G.E.MI.), businessregistry.gr | 2026-08-28 — 20 of 25 sampled Greek LEI records use it |
| Hong Kong | cr_hongkong | `RA000388` — Companies Registry · `RA000389` — Business Registration Office (Inland Revenue Department) | 2026-09-10 — 600 active HK records sampled: 63% RA000388, 20% RA000389, **both carry the 8-digit BRN in `registeredAs`** (a few RA000389 records hold the 16-digit BR certificate number or a hyphenated form; the BRN is the first eight digits). `RA000390` = SFC fund codes, not a company register. Scheme `HK-BRN`, not org-id's `HK-CR` (the old CR No.). **Not in `RA_BY_COUNTRY`**: one country code would have to pick one of the two authorities and `/resolve-national-id` would then miss the other's companies — the Phase 140 failure shape |
| Moldova | asp_moldova | `RA000451` — State Register of Legal Entities (ASP) · `RA000950` — National Commission for Financial Markets · `RA000951` — National Bank of Moldova | 2026-09-15 — all 55 legal-address MD records: 50 RA000451, 2 each RA000950/RA000951, 1 RA999999 (the National Bank, no number); **all three real codes carry the 13-digit IDNO** in `registeredAs`, check digit weights 7-3-1. One record (`16479`, Mogo Loans SRL) is not an IDNO. `filter[entity.jurisdiction]=MD` also matches `US-MD` (Maryland) — filter on `entity.legalAddress.country`. Scheme `MD-IDNO`. **Not in `RA_BY_COUNTRY`**, for the same reason as Hong Kong |
| Serbia | apr_serbia | `RA000517` — Business Registers Agency (APR) | 2026-09-17 — all 304 GLEIF records with jurisdiction RS: 295 RA000517, 6 RA999999, 2 RA000684 (Securities Commission fund numbers), 1 RA000518 (APR's entrepreneurs register); **every RA000517 record files the 8-digit matični broj**, no zero-padding needed. 141 of 146 ISSUED records resolve against the 31 Aug 2026 cut (misses: 2 sole traders, the Chamber of Commerce, 2 RA999999 state bodies). Scheme `RS-APR` (org-id.guide). In `RA_BY_COUNTRY` — one authority |
| United States — District of Columbia | dlcp_dc | `RA000601` — DC Corporations Division (DLCP) | 2026-09-18 — 502 of the 726 GLEIF records with jurisdiction `US-DC` use it (the rest: RA999999 ×209, RA888888 ×4, RA000602 ×4, others ×7), **every one with the Corporations Division file number in `registeredAs`**. The file number is an opaque string in at least six live shapes (`000347`, `L00005029230`, `L21249`, `N00008414776`, `P00454`, `US-DC-LL012601299`) — never normalise it. 487 of 500 resolve against the register; by LEI status `ISSUED` 144/145, `LAPSED` 322/333, `RETIRED` 22/23, the misses being lapsed LEIs on legacy identifiers. **A name check is mandatory**: GLEIF files `L21249` for American Foreign Policy Council and DLCP's `L21249` is CONNIE-19 STREET LLC. Scheme `US-DC` — the ISO 3166-2 subdivision code the BODS mapper already stamps on a DC entity reached through GLEIF, so the two corroborate rather than each asserting an identifier the other lacks. **Not in `RA_BY_COUNTRY`**: the US has fifty-odd company registers and `US` cannot mean DC's; for the same reason `US-DC` is in `register_hops._NO_COUNTRY_ALIAS`, so no `REG-US` alias is built from it |
| United States — New York | ny_dos | `RA000628` — Corporation and Business Entity Database (Department of State, Division of Corporations) · `RA000747` — Registry of insurance companies (Department of Financial Services) | 2026-09-29 — all 16,819 GLEIF records with jurisdiction `US-NY`: 13,442 RA000628, 3,050 RA999999, 55 RA000747, 33 RA888888; ISSUED 3,921 of 4,848 under RA000628. **RA000628 also appears on 53 records in other jurisdictions** — foreign companies authorised in New York (Quantexa Inc, `US-DE`, `5215193`) — so the deriver keys on the RA code, never the jurisdiction. `registeredAs` is the bare DOS ID, 1–9 digits, unpadded on both sides. Resolution over the ISSUED records: 3,878 agree on the current name, 8 more only on a former name, 23 resolve only in the All Filings family (dissolved, or newer than the snapshot), **8 are wrong numbers** (Salt City FCU files `8512`, THE MUNICIPAL WASTE PAPER RECEPTACLE COMPANY) → note card, 4 are in no DOS dataset. RA000747 files an **NAIC code**, not a DOS ID: it maps to its own RA code in `_GLEIF_RA_TO_ORG_ID` so the US-state jurisdiction fallback cannot label it `US-NY` and hop it to DOS. Scheme `US-NY` (the DC rule); in `register_hops._NO_COUNTRY_ALIAS`; **not in `RA_BY_COUNTRY`** |
| United States — Florida | sunbiz_florida | `RA000603` — Florida Department of State, Division of Corporations | 2026-10-29 — 12,885 GLEIF records file under it (3,079 ISSUED); `registeredAs` is the 6- or 12-character document number, except five ISSUED records that filed the company's EIN (`59-1234567`), matched on the FEI. 3,054 ISSUED agree on the current name, 25 more on an event-recorded name; the 15 ISSUED general-partnership / LLP numbers are in files OpenCheck does not read. Scheme `US-FL`; in `register_hops._NO_COUNTRY_ALIAS`; **not in `RA_BY_COUNTRY`** |
| United States — Connecticut | ct_sots | `RA000600` — Connecticut Secretary of the State | 2026-11-12 — 2,585 GLEIF records (684 ISSUED, 1,619 LAPSED, 276 RETIRED, 6 DUPLICATE), every one a seven-digit zero-padded business ID; 2,572 US-CT and 13 foreign businesses registered in Connecticut (UBS AG, CH). All 684 ISSUED resolve: 682 on the current name, 1 on a recorded former name, 1 a wrong number (note card). Scheme `US-CT`; in `register_hops._NO_COUNTRY_ALIAS`; **not in `RA_BY_COUNTRY`** |
| United States — Pennsylvania | pa_dos | `RA000632` — Department of State, Bureau of Corporations and Charitable Organizations | 2026-11-12 — 2,153 ISSUED records; `registeredAs` is the bare filing number (the dataset pads to ten digits). 1,836 resolve, 1,832 agree on the name. Scheme `US-PA`; in `register_hops._NO_COUNTRY_ALIAS`; **not in `RA_BY_COUNTRY`** |
| Taiwan | gcis_taiwan | `RA000551` — Ministry of Economic Affairs (經濟部) · `RA001009` — Financial Supervisory Commission | 2026-10-29 — all 1,784 GLEIF records with legal address TW: RA000551 504 ISSUED (492 GENERAL, 12 BRANCH), RA001009 ~240 ISSUED, almost all FUND, RA999999 ~670. **RA000551 files the bare 8-digit Unified Business Number** on every record but three (2 ANNULLED 9-digit, 1 failing the check digit); 500 of 504 ISSUED resolve to a company record (a branch, two limited partnerships and one with no director rows do not). **RA001009 files funds' tax numbers — not in the company register (25 of 25), not dispatched.** RA000551 also sits on HK/SG/CH/GB/US-DE-jurisdiction records (foreign companies' Taiwan branches), so the deriver keys on the RA code. Scheme `TW-CR` (org-id); in `RA_BY_COUNTRY` — one authority |
| Japan | nta_japan | `RA000412` — Commercial and corporate registration (Ministry of Justice) · `RA001075` — Corporate Number (National Tax Agency) | 2026-11-16 — **RA000412 files the 12-digit 会社法人等番号** (written bare or `0210-01-021865`), which the corporate number is with its check digit prefixed (`japanese_corporate_number`); RA001075 files the 13-digit corporate number itself. Both map to `JP-JCN` by value (`_GLEIF_VALUE_SCHEMED_RA`), with a `transformation` note when the 12 digits were converted. `RA000413` (FSA fund codes) is not a company register and is never dispatched. In `RA_BY_COUNTRY` as RA000412, RA001075 a `sameNumberAuthorities` entry on the picker |

### ✅ FIXED 2026-08-28: Scotland/Northern Ireland, and two more RA maps

GLEIF's Companies House codes are `RA000585` England & Wales, **`RA000586`
Northern Ireland**, **`RA000587` Scotland** — confirmed against real records
(THON MARITIME LTD, `registeredAs "SC651281"`, sits under `RA000587`).
`RA000591` is **The Pensions Regulator**, not a company registry.

Fixed, with `backend/tests/test_ra_codes.py` and two canaries in
`test_gleif_bridge.py` pinning it:

1. **`routers/search.py::_ch_ra_code`** now returns `RA000587` for `SC`/`SO`/`SF`
   and `RA000586` for `NI`/`NC`/`R0`. It previously mapped SC to Northern
   Ireland's code and NI to the Pensions Regulator's, so the Companies House →
   LEI bridge silently found no LEI for either nation.
2. **`sources/gleif.py::_CH_RA_CODES`** — deleted. It carried the same wrong
   mapping as dead code, referenced nowhere. A second copy is how the first
   survived.
3. **`bods/mapper.py`** — `RA000587` added to the RA → org-id scheme map, which
   had 585 and 586 but not 587, so Scottish entities carried no `GB-COH`
   scheme.
4. **`routers/lookup.py::_RA_BY_COUNTRY`** — nine wrong codes (IE, LV, LT, FR,
   BE, AT, PL, SK, SG), the same nine this table had. NZ and GR added.
5. **`frontend/src/lib/raCodes.ts`** — **eleven of twenty wrong**, including
   Norway pointing at India's MCA (`RA000394`) and Sweden at Singapore's ACRA
   (`RA000523`). Both had already been corrected here and in the backend
   months earlier without this file being touched.

**Why it survived:** every wrong value was a real RA code belonging to a
different authority, so the reverse lookup filtered on a registry the company
was not registered at and returned nothing. It failed **closed** — a missed
match looks like an absent company, not like a bug.

### ⚠️ Phase 141: never read a country map directly — call `ra_code_for()`

Phase 140 fixed the *values* in all four copies and left the *shape*, and the
shape was the rest of the bug. The Companies House prefix rule lived in
`routers/search.py` and the country map in `routers/lookup.py`, so only the
`/search` bridge consulted both. `/resolve-national-id` — the endpoint behind
the MCP tool **and** the frontend country picker — read the flat map, so
`country="GB"` scoped a Scottish or Northern Irish number to England & Wales
and returned nothing. Found by live production testing after #177 merged, not
by the code review that produced #177.

**`backend/opencheck/ra_codes.py` is now the single source.** It holds
`RA_BY_COUNTRY`, the `SUB_REGISTRIES` prefix table, and `ra_code_for(country,
number)`. `routers/lookup.py` and `routers/search.py` re-export their old names
for compatibility but neither owns the data any more.

- **Always pass the number**, not just the country. `RA_BY_COUNTRY["GB"]`
  answers "which registry is this country's", which is a different question
  from "which registry is this company in", and for GB the two differ for every
  Scottish and Northern Irish company.
- **`frontend/src/lib/raCodes.ts` mirrors it** — `raCodeFor()` plus a
  `subRegistries` declaration per entry. `backend/tests/test_ra_codes.py`
  parses that file and fails if the codes or the prefix rules diverge, and
  pins that `components/SearchPanel.tsx` (App.tsx until Phase 246) calls
  `raCodeFor()` rather than reading `entry.raCode`.
- **`COUNTRY_OPTIONS` is derived from `RA_CODES`**, not hand-listed. The
  hand-listed version had silently dropped New Zealand, and Greece was never
  added to the frontend at all when the ΓΕΜΗ adapter shipped — so two working
  backend mappings could not be selected. An absent option raises nothing.
- Adding a country: add it to `RA_BY_COUNTRY` and to `RA_CODES`, and add it to
  `VERIFIED` in `test_ra_codes.py` with a live-GLEIF check. A country whose
  companies split across authorities also needs a `SUB_REGISTRIES` entry, its
  frontend mirror, and prefix cases in the test — `test_only_gb_declares_sub_registries`
  fails until the test file acknowledges the new one.

### Flags that did NOT survive verification

Recorded so they are not "re-found" later:

* **`zefix.py` is correct.** `CH_RA_CODES` is a frozenset containing **both**
  `RA000548` and `RA000549`, and `gleif.py` imports it. Live GLEIF splits Swiss
  entities across both (RA000549 ≈ 29/50, RA000548 ≈ 13/50) with different
  `registeredAs` formats (`CHE-482.520.153` vs `CHE157821489`); `normalise_uid`
  handles both. An earlier flag here came from a grep that returned only the
  first match in the file.
* **`brreg.py` is correct.** `RA000270` appears only inside a comment saying it
  is *not* used for Norwegian entities. Live GLEIF: `RA000472` ≈ 48/50,
  `RA000473` ≈ 2/50.
* **Czechia is correct.** `ares.py` dispatches on `RA000163` (Commercial
  Register, Ministry of Justice), which live GLEIF confirms as dominant
  (45/50). `RA000168` — literally named "ARES" — appeared once, on a
  municipality. The adapter is named after the *API it queries*, not the
  register it dispatches on. Since 30 Dec 2026 it also dispatches on
  the registers of associations (`RA000164`, "Federal Register" in GLEIF's
  list), foundations (`RA000165`), institutes (`RA000166`) and public benefit
  companies (`RA000167`): the same IČO on all 464 LEIs, and ARES answered for
  444. `RA000168` (2,103 LEIs, mostly funds and municipalities) is not
  dispatched: ARES did not know most of the unit funds sampled.

Re-verify with the GLEIF RA endpoint before changing any of them:
`https://api.gleif.org/api/v1/registration-authorities` — but note the raw
`filter[country]` query parameter is **silently ignored** and returns the
unfiltered global list, which is how the wrong codes got in here. Use the GLEIF
MCP tool's `country=` argument, or read `registeredAt.id` off real `lei-records`
filtered by `entity.legalAddress.country`.

---

## The LEI's own registration status is not the company's (Phase 242)

`opencheck/lei_registration.py` + `lib/subjectProfile.ts`
(`leiRegistrationChip`, `leiRegistrationLine`). Found by the Opus 5.5 check
(DQ-4): American Foreign Policy Council (`549300W96W2VKSMVDF81`) has been
LAPSED since 19 Oct 2017 and only the SEO entity page said so.

- **Read once, from the anchor.** `_resolve_ctx` reads GLEIF's
  `registration` block off the record it already holds — live API, Golden
  Copy mirror and snapshot all carry it — into `ctx.lei_registration`; a
  curated Open Ownership bundle has none, so the live identifier call fills
  it. It rides on the `subject_profile` event as `lei_registration`, frozen
  with the run, so a saved report says what GLEIF recorded that day.
- **Never liveness.** `register_status` (from `entity.status`) is unchanged;
  `mapper.py`'s comment that LEI status ≠ entity status stands. Nothing here
  reaches `risk.py` or the verdict.
- **Only GLEIF's own dates** (Stephen, 24 Sept 2026). GLEIF has no "last
  validated" field. A lapse is dated by `nextRenewalDate` — the renewal that
  was missed; no other status gets a `since`. `lastUpdateDate` is "GLEIF last
  updated the record", never a validation (AFPC's reads 2026, nine years
  after the lapse).
- **ISSUED is stated, not flagged.** The `context`-tone chip beside the LEI
  (subject card, batch row) renders only when `flag` (status ≠ ISSUED); the
  identity-band row "LEI registration", the MCP `profile`, the batch row's
  `lei_registration` + two CSV columns, and the report's Identifiers table
  always state it. The MCP `summary` and every non-ISSUED sentence say it is
  the LEI record's status, not the company's.

---

## GLEIF's ISIN file behind /securities, and where the GLEIF budget goes (Phase 258)

`opencheck/isin_index.py`, `opencheck/gleifstats.py`; design in
`docs/securities.md`. Things that will be re-derived otherwise:

- **The table is built on the server** from GLEIF's daily keyless zip
  (`mapping.gleif.org/api/v2/isin-lei/latest`) — at boot when absent, then
  when GLEIF names a newer file (every six hours; fifteen minutes after a
  failure). No release asset, nothing committed. Staged into a scratch table
  and read back `ORDER BY lei, isin`, so the input need not be sorted and
  memory stays ~50 MB; written beside the old file and `os.replace`d.
- **`counts` holds the count on its own** — never derive a count by
  decompressing `chunks` (636,388 ISINs for one LEI).
- **An LEI the table lacks is `total: 0`, not a miss** — the file is GLEIF's
  complete mapping. Only a table that is absent, wrong-schema or older than
  `OPENCHECK_ISIN_INDEX_MAX_AGE_DAYS` sends `/securities` to the Phase 253
  cached live call. `isin_list_source` says which answered.
- **ISIN order, not GLEIF's** (Stephen, 28 Sept 2026): the live API's order is
  unstable; a sorted list keeps pages and saved reports stable.
- **The suite never downloads it**: `conftest.py` sets
  `OPENCHECK_ISIN_INDEX_SYNC=0` and points the path at a file that does not
  exist, so a developer's locally built table cannot leak into tests.
- **Every GLEIF request is counted where it leaves** — the throttled
  transport — by route (`gleifstats.ROUTES`, set by `ClientScopeMiddleware`
  from the path) and by GLEIF endpoint (`ENDPOINTS`, from the URL), with
  `sent` / `http_429` / `refused_held_for_lookups` / `refused_rate_limited`.
  Served as `/signalstats` → `gleif`, with `isins_share` (the Golden Copy
  gate's number), `securities_served` and the table's `isin_index` status.
  Closed vocabularies only: an unknown route, endpoint or outcome is folded
  or dropped, never a new key. A route that calls GLEIF is `other` until it
  is added to `_PATH_ROUTES`.
- **`GleifRateLimitedError.reason`** — `held_for_lookups` when the Phase 234
  reserve refused (nothing sent), `rate_limited` in the penalty box or when
  the budget ran out; `gleif_throttle.unavailable_reason(exc, status=)` maps
  any failure to the three reasons. `/securities` and `/subsidiaries`
  (`unavailable_reason` + a `degraded_detail` naming the cause) both read it.
  Share cards say nothing about GLEIF to a reader — a refused teaser name
  renders the LEI-only card — so for them the counter is the whole record.

---

## GLEIF Legal Entity Events in the BODS (Phase 305)

`opencheck/bods/gleif_events.py`, read by `_gleif_entity_statement`. Stephen's
decisions (8 Oct 2026) and the measurements behind them (7 Oct 2026 Golden
Copy), which will be re-derived otherwise:

- **GLEIF no longer fills `entity.expiration`** — null on all 254,762
  INACTIVE records in the mirror and on the live API. Before this phase no
  GLEIF statement carried a `dissolutionDate`. An `expiration.date` GLEIF
  does give still wins.
- **`dissolutionDate` comes from the latest COMPLETED event in
  `TERMINAL_TYPES`, and only when `entity.status` is INACTIVE.** The status
  gate is the rule, not a precaution: 2,825 ACTIVE records carry a completed
  merger (the acquirer's side), 456 an absorption, 864 a dissolution. An
  IN_PROGRESS or withdrawn event never sets it. 253,926 of 254,762 INACTIVE
  records are dated; the 836 left have no completed terminal event with a date.
- **The calendar day is `event_day`, not a `[:10]` trim.** GLEIF stores the
  filer's local midnight as UTC (22:00Z 319k, 23:00Z 210k, 18:30Z 58k,
  16:00Z 53k); a UTC time at or after 12:00 is the next day. Westlake
  Pharmacy Services: GLEIF `2024-10-24T22:00:00Z`, Companies House 25 October
  2024. The watchlist feed words events with the same rule (`event_day` in
  `routers/watch.py`, `eventDay` in `lib/watchlist.ts`, one case table pinned
  on both sides by `test_gleif_events.py`). Never trim an event timestamp.
- **One `commenting` annotation per material event, any status** — every type
  except `EXCLUDED_TYPES` (address and other-name changes; the watchlist's
  `CORPORATE_EVENT_EXCLUDED` is the same object). The sentence states type,
  status and day, with GLEIF's exact timestamp beside it; the
  `gleifLegalEntityEvent` property carries GLEIF's fields plus `effectiveDay`.
  Target: `/recordDetails/dissolutionDate` for the event that dated it,
  `/recordDetails/name` for a legal name change (v0.4 names are plain
  strings, so a dated name is impossible), `/recordDetails` otherwise.
- **The watchlist absorbs the newly read date once.** Snapshots carry
  `dissolution_reading` (2); a baseline without it, with no date, compared
  with a date on or before the day it was taken, is not a change. Bump it if
  the reading changes again.
- Event type/status words live in `gleif_events.EVENT_TYPE_WORDS` /
  `EVENT_STATUS_WORDS`; `routers/watch.py` re-exports them and
  `lib/watchlist.ts` keeps a copy the test parses.

## A refused GLEIF anchor keeps its cross-references, and says when it cannot

From the "GLEIF rate limiter refusing a third of stream/export calls" ticket
(investigated 15 Oct 2026; findings on the ticket). `sources/gleif.py`,
`routers/lookup.py::_resolve_ctx`, `routers/export.py`. Things that will be
re-derived otherwise:

- **A refusal is never sent** (`refused_rate_limited` is counted before any
  request) and **one refusal fails the whole live anchor**: the four calls are
  all-or-nothing, so the bundle goes to the stale cache, then the Golden Copy
  snapshot (`snapshot_source: "fallback"`). `_gather_cancelling` cancels the
  other calls at the first failure; plain `gather` left them queueing for
  budget whose answers were thrown away.
- **The snapshot has no mapping-file ids** (`ocid`, `spglobal`, `bic`,
  `mic`, `qcc` — `CROSSREF_ATTRS`), and OpenCorporates is dispatched only on
  `ctx.ocid`. The fallback copies them from the cached Level 1 record at any
  age (`_merge_crossrefs`, shared with the mirror top-up); without one the
  bundle carries `crossrefs_available: false` and
  `crossrefs_unavailable_reason` (the degradation reason vocabulary), and
  `_resolve_ctx` records a `gleif` / `source_read` degradation with
  `GLEIF_CROSSREFS_DETAIL` — so the verdict says "one source answered only in
  part" instead of the report silently lacking OpenCorporates. A live record
  carries no flag; a top-up skipped because live mode is off names no reason.
- **An LEI export defaults to `deepen_top=5`** (`LEI_EXPORT_DEEPEN_TOP`), the
  stream's and `/lookup`'s, REST and MCP alike. The replay cache is keyed
  `LEI:deepen_top`; at 3 every download after a QuickCheck ran a second full
  pipeline and exported a shallower graph than the report on screen. A `q`
  export keeps 3.
- **Mirror-first is on in production** (`render.yaml`, with
  `OPENCHECK_GLEIF_LIVE_CONFIRM`); the config default stays `false`, so tests
  and local runs are live-first unless they set it. A store-served anchor
  carries the direct children to the live path's cap (`_DIRECT_CHILDREN_PAGE_CAP`
  × 100), not one page of 100. Go back to live-first by setting the
  `render.yaml` value to `"false"`; nothing else changes.
