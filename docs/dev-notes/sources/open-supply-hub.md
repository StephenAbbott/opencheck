# Development notes: open supply hub

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Production locations from GLEIF's OS ID file — context, never ownership (the Open Supply Hub ticket, 8 Dec 2026)

`opencheck/production_locations.py`, the `osid-lei` spec in
`gleif_mappings.py`, `lib/productionLocations.ts` +
`components/cdd/ProductionLocationsCard.tsx`; findings on the Notion ticket
"Investigate Open Supply Hub API / incorporate new LEI mapping". Things that
will be re-derived otherwise:

- **Three columns, one table more.** `MappingSpec.detail_column` /
  `detail_values` keep the level (`Site` / `Parent`) in a `details` table,
  created only for such a spec, read by `pairs_with_detail`; a row with
  another level is skipped. `fills_record=False`: the live record's
  `openSupplyHub[].entityLevel` is null (8 Dec 2026), so the file never fills
  it and the level is read from the file alone.
- **One frozen event**, `production_locations`, after `form13f`, LEI
  pipeline only; folded as recorded into `LookupResponse.production_locations`
  and one entry in `LOOKUP_EVENT_HANDLERS`. No payload when the file names
  no location: the file covers ~70,000 of Open Supply Hub's 2.5 million, so
  absence says nothing.
- **Never ownership**: a `Parent` link is "named as the location's parent
  company". No BODS, no identifier on an entity statement (an OS ID names a
  facility), no relationship, no signal, no coverage count. The AST guard in
  `test_production_locations.py` fails if a risk, verdict, ownership, BODS,
  narrative or source module imports it; the words are parsed from the
  TypeScript by the same file.
- **Facility details are Step 2**: Open Supply Hub's API needs a paid or
  granted key and its terms (OS ID shown prominently, no data brokers, a
  12-month non-compete) must be settled before any facility field is read.
