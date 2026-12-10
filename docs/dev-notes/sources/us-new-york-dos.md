# Development notes: us new york dos

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## New York DOS (ny_dos) — the All Filings family (Phase 263)

`sources/ny_dos.py`, `bods/mappers/us_ny.py`, `timeline/ny_dos.py`. Stephen's
decisions (29 Sept 2026): the weekly **All Filings** family, not the monthly
Active Corporations snapshot; the CEO as a person, **name and role only**;
History in the same phase; a wrong DOS ID is a **note card**. Things that will
be re-derived otherwise:

- **Four SODA queries per entity**, together, on `corpid_num` (the DOS ID):
  `63wc-4exh` All Filings, `3gg2-jgnp` status history, `ekwr-p59j` name
  history, `2tms-hftb` addresses — `addr_type` 3 (CEO) and 4 (principal
  executive office) only. Cached together on the DOS ID alone and only when
  all four answered (Phases 228 and 262); the name gate runs over the cache.
- **Assumed-name filings are not the entity's.** They sit in All Filings under
  a separate sequential numbering that collides with DOS IDs (`293750` MILK AND
  HONEY PRODUCTIONS, `293751` JUSTALK…; Corning's `49779` carries a 1983
  "ASSUMED NAME CORP INITIAL FILING" for J & M COFFEE SHOP).
  `entity_filings_of()` drops them; every reader goes through it or through
  `summarise()`, the one reading of the rows.
- **The Active Corporations snapshot drops dissolved companies**, which is why
  it was rejected: LENTOR CAPITAL LLC (`5810913`) dissolved on 24 July 2026
  with an ISSUED LEI and is in the status history, not the snapshot.
- **Foreign entities.** A foreign entity DOS records as Inactive only lost its
  authority in New York: not terminal, no `dissolutionDate`, and its
  `foundingDate` is `for_inc_date` (home incorporation), never the New York
  authority date. DOS's two-letter `juris` codes include non-ISO ones (`EN`,
  `EW`, `WL`, `QU`); `jurisdiction_of()` returns None for them and the code
  goes to `entityType.details` in words.
- **The CEO** is `seniorManagingOfficial`, no `beneficialOwnershipOrControl`
  (no BO regime, so no `bo_regimes.py` entry). A trailing comma-clause made
  only of title words is removed ("CHAN KENG LOKE, PRESIDENT"); placeholders
  ("VACANT VACANT", "THE CORPORATION") are no one. On History, CEO changes
  are the Tier-4 board stream dated `SNAPSHOT_WINDOW` between two statements
  (DOS publishes no appointment date) — the tab words it "approximate".
  `ny_ceo_statement_id` is shared by the mapper and the emitter.
- **The bucket is per event loop** (`_bucket()`): the four reads contend for
  it, and an `asyncio.Lock` that has been waited on binds to its loop.
- `SOCRATA_APP_TOKEN` (optional) goes in the `X-App-Token` header, never the
  URL. Licence `OPEN-NY-Terms` — commercial use yes, attribution not required
  (given anyway).

---
