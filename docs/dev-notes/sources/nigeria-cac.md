# Development notes: nigeria cac

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Nigeria CAC BOR (cac_nigeria) — the v1 API (Phase 213)

The register's site was redesigned in September 2026 (Angular, `/api/v1`). The
August harvest's `POST /api/bor-search/get_psc` endpoints now answer **404**.
`scripts/build_cac_nigeria_index.py harvest` uses the new ones; every item here
cost debugging time.

- **Not BODS.** The homepage advertises "BODS-JSON" exports and shows a sample
  that is not valid BODS in any version (`statementID`, `shareValue`). The API
  returns CAC's own JSON; `report.json` is the printable report as JSON. Do not
  look for a BODS endpoint without re-reading the front-end bundle first.
- **Search is a substring match.** `searchTerm=771` returns 2,553 companies,
  `size` caps at 100, and `rcNumber` is `"RC 2457"` for some companies and bare
  digits for others. Search `"RC <n>"`, then the name; accept only an exact
  digits-only RC.
- **`/companies/{id}/psc` returns email, phone, full date of birth and ID
  number to anonymous callers.** The harvester copies `_PSC_FIELDS` — an
  **allowlist**. Never switch it to a denylist; `test_raw_harvest_holds_no_personal_contact_or_identity_fields` pins it.
- **Flag → CAMA condition** (confirmed row-by-row against `report.json`):
  `pscHoldsSharesOrInterest` 1, `pscVotingRights` 2, `pscRightToAppoint` 3,
  `pscSignificantInfluence` 4 (company), `pscExerciseSignificantInfluence` 5
  (trust or firm). `null` reads as NO.
- **Row `status` is history.** ACTIVE is current; INACTIVE rows are earlier
  filings (Dangote Cement: 8 INACTIVE + 1 ACTIVE). `map_cac_nigeria` builds a
  current owner's relationship from ACTIVE rows only and closes an owner with
  none — `recordStatus: closed`, **no `endDate`** (none is published).
- **Corporate owners' names are not in v1.** Only `surname`/`firstname`/
  `otherName` exist; a corporate PSC whose name CAC stores elsewhere is blank
  (NNPC's MOPI/MOFI rows — named by the August API — read "N/A (Not Provided)"
  even in CAC's PDF). Blank rows carry `governingLaw`/`register` and no
  nationality. They map to `unknownEntity` "Unnamed corporate owner", one party
  per row — **never `anonymousEntity`**, which would fire the opaque-ownership
  signal against a company that withheld nothing.
- Some filings now name an executive holding the parent's stake (MTN Nigeria:
  Ralph Mupita 73.39%). Carried as filed.

---
- **A percentage in each column is two interests** (the direct and indirect
  ticket, 24 Dec 2026). Until then the direct one was kept and the indirect
  one dropped: Abdulrazaq Isa's 10.96% direct and 40.2% indirect of
  `2549003SWUXG6GFAMT35` read as 10.96%. The figure is now 40.2–51.16%
  (`ownership-and-mcp.md`). Some rows repeat one number in both columns
  (49 and 49; NIPCO's 120 and 120, still carried as no share).
