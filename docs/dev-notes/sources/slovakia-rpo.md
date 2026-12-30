# Slovakia: the Register of Legal Persons (RPO)

`sources/rpo_slovakia.py`, `scripts/build_rpo_slovakia_index.py`,
`.github/workflows/refresh-rpo-slovakia-index.yml`, `bods/mappers/slovakia.py`.

## Slovakia is an index of the bulk export first, the API second (the Slovak name search ticket, 30 Dec 2026)

- **The name search never returned a Slovak company, even when the register
  answered.** The adapter took an IČO only from an identifier typed "IČO", and the
  register gives no type. The tests passed because their fixtures were invented.
  Fixtures here must be copied from the register. The address was wrong the same
  way: always empty.
- **The API cannot carry a search.** It answers HTTP 429 to a server that asks too
  often (no `Retry-After`; no limit found in writing), sends every match whatever
  `limit` says, and takes 1 second or 6 for the same request.
- **The bulk export** is a public bucket (`BUCKET` in the builder): a full set each
  month, and each day a file of the records changed, whole, kept about 45 days.
  The builder applies the days after its base's cut and reads the full set when it
  cannot. A record is replaced by `id`.
- **An IČO can name several records** (1,558 do). 31320155 is VÚB and two dissolved
  branches; the API lists a branch first, so VÚB read as dissolved. `best_record`
  chooses for both paths.
- **Sole traders are out of the index** (1.66M of 2.36M records; `is_person` in the
  builder). The API still answers for one of their numbers. All 3,988 ISSUED LEIs
  filed under RA000526 were in the index on 30 Dec 2026.
- **Former names are searched** (the `former` column, `name_fts.former_rowids`): at
  most three rows after those whose current name matches.
- **The legal form is cut from the end of a typed name** (`_FORM_AT_END`): "a", "s",
  "r" and "o" are in most names, and reading them took 0.7 s.
- **In the export and not read:** legal form, legal status (liquidation,
  bankruptcy), statutory bodies, shareholders, activities.
