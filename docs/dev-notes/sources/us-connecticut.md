# Development notes: us connecticut

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Connecticut is a live read of data.ct.gov (the Connecticut SOTS ticket, 12 Nov 2026)

`sources/ct_sots.py`, `bods/mappers/us_ct.py`, `finding_ct_sots`,
`_bh_ct_sots`. Measured on the 684 ISSUED `RA000600` LEIs (12 Nov 2026).
Things that will be re-derived otherwise:

- **Three Socrata datasets, three calls**: Business Master `n7gp-d28j` by
  `accountnumber` (the business ID, seven digits zero-padded — GLEIF files it
  padded), then Principals `ka36-64k6` and Name Change History `enwv-52we`
  together by the Master row's 18-character `id`. Cached a day only when all
  three answered; a business the Master lacks is cached as an answer (a note
  card). No index tier: a query answers in under a second.
- **Allowlisted `$select`**: never a principal's `residence*` /
  `business_street*` / e-mail / phone, the business e-mail or the mailing
  address; the Agents dataset (`qh2m-n44y`, e-mails and residences) is not
  read. `CtSotsBundle`'s row schemas refuse those columns.
- **Principals are name and designation only.** Director → `boardMember`,
  Officer → `seniorManagingOfficial`; a blank designation (84% of rows: an
  LLC's members and managers or a partnership's partners — the register does
  not say which) is `seniorManagingOfficial` worded `UNDESIGNATED_DETAILS`,
  never ownership, never `beneficialOwnershipOrControl`. A principal with no
  first or last name and a legal-form token is an entity with no identifier
  and no jurisdiction (Phase 295). Repeated rows (one person at two
  addresses) merge and their designations union.
- **Name gate** against the current name and every recorded old/new name
  (`names_agree`); a mismatch (`0637799`: GLEIF 38 TOWN LINE ROAD LP, the
  register RIVER RIDGE APARTMENTS LP) is a note card. `RA000600` also sits on
  foreign businesses registered in Connecticut (UBS AG, CH), so the deriver
  keys on the RA code.
- **Status**: domestic Dissolved / Forfeited / Revoked / Merged /
  Consolidation / Cancelled / Converted Out are terminal, dated by
  `dissolution_date`; a foreign business's ended registration is never
  terminal (unknown liveness; the finding says it ended in Connecticut), and
  its CT registration date is not a `foundingDate`. A two-letter
  `formation_place` is read as a US state only (`country_code("DE")` is
  Germany).
- **Licence `CT-Open-Data`**: all three datasets are Public Domain on
  data.ct.gov — Principals and Name Change History since 20 Nov 2026, when the
  Secretary of the State set them in answer to Stephen's request. Filing
  History (`ah3s-bes7`) carries no licence field and is treated as Public
  Domain (Stephen, 20 Nov 2026, without asking again); Agents (`qh2m-n44y`)
  carries none and is not read.
- **History tab** (the Connecticut History ticket, 20 Nov 2026):
  `fetch_timeline_data` is the lookup's cached bundle plus the Filing History
  on `account` = Master `id`, read for the tab only (never the lookup), cached
  a day under `ct_sots/filings-v1/<id>` when it answered; a failure is
  `filings_unavailable` → `registers_unavailable["ct_sots"]`, and the renames
  still show. Organizer and incorporator columns are never selected (the
  schema refuses them). `timeline/ct_sots.py`: renames from Name Change
  History, with an amendment filed or effective that day folded in; ending,
  restoring and moving filings Tier 2 (foreign businesses worded as ending
  only their Connecticut registration); a merger certificate is
  `SUCCESSION` only on a domestic business the Master records as Merged or
  Consolidation (it never names the other business), and such a business
  with no certificate on its own record (it was filed on the survivor's)
  still gets one `SUCCESSION` row from the Master, dated by
  `dissolution_date` or left undated; a Notice of Intent to
  Dissolve is Tier 3; **annual reports are one grouped row** (Stephen); the
  rest Tier 3. Filing types are mapped on the pair (category, type) with the
  category as fallback; the "\ufffd" categories and literal "None" are
  cleaned. `_registration_numbers` carries the business ID tenth;
  `_unpack` pads a shorter tuple.
- Scheme `US-CT`; in `register_hops._NO_COUNTRY_ALIAS`; not in
  `RA_BY_COUNTRY`. No record link (service.ct.gov has no per-business
  address); `source.url` is the SODA query. Optional `SOCRATA_APP_TOKEN`
  (header).
