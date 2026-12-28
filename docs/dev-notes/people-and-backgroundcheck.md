# Development notes: people and backgroundcheck

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## New Zealand associations live on the BackgroundCheck card (19 Oct 2026)

`nz_associations.person_associations` + `GET /nz-associations/person`,
`lib/nzPerson.ts`, `components/cdd/NzPersonCompanies.tsx`. Until 19 Oct 2026
the Companies Entity Role Search enrichment was a company-wide panel on
QuickCheck's NZ source card (`NzAssociations.tsx`, deleted); it is now one
control per person on BackgroundCheck, the shape of the Estonian
"Companies on the register" control. Things that will be re-derived otherwise:

- **Name-keyed, so still graded.** Estonia keys a person on the register's
  person key; NZ's Role Search takes a name, so every row keeps its
  `MatchConfidenceChip`, the address-matched / name-only split and the
  alternative-address wording. Never present an NZ row as the same person.
- **The name must be a role holder of the company, as filed.** The filing's
  address grades every match, and the check keeps the endpoint from being a
  free name search; anything else is `available: false`. The card's anchor is
  `ConnectedPerson.nzRoleHolder` (`lib/backgroundCheck.ts`): the company's
  `NZ-COH`, else `NZ-NZBN`, and the name from the nz_companies person
  statement — not the merged display name, which may be another source's
  spelling.
- One Role Search call per person, cached on company + name; a cached
  company-wide result answers with no call. `GET /nz-associations` (whole
  company, up to 60 searches) stays in the API — the only place corporate
  shareholders' other companies are now reachable.
- The QuickCheck NZ card says where the list went (`NZ_PEOPLE_NOTE`), not on
  a saved report.

---

## A person check says what each match rests on (the Karen Pierce ticket, 23 Dec 2026)

- `match_level` on `/person-check` is `strong` only when something beyond the
  name agrees (`cross_check.person_match_basis`). `same_name` and
  `similar_name` rest on the name alone; without a birth year nothing is
  strong. They still raise signals: an exact name on a sanctions list is
  something a reviewer must adjudicate, and the signal says it is only a name.
- Years that were not compared are `birth_year_compatible: null`, never true.
- The signals go through `pep_merge.consolidate_pep_signals`, like a lookup's.
  `merge_derived_pep` reads the asked-for name from `evidence.match` on a
  plain `PEP`, which only this check writes, so a company report's own `PEP`
  signals are not touched.
- `cross_source_links` here needs two different sources. `reconcile` still
  returns a lone Wikidata item, which the entity report wants.

---

## BackgroundCheck merges people on identifiers first (20 Oct 2026)

`groupPersonRecords` in `frontend/src/lib/backgroundCheck.ts`, pinned by
`personIdentityMerge.test.ts`. Stephen's decision (20 Oct 2026, the
"person-source data quality" ticket, the precondition for Phase F): a shared
identifier merges; name + birth year merges only when both sides have a year;
a name alone merges only within one source; nothing merges across two values
of `ONE_PERSON_PER_VALUE_SCHEMES` (`ee-ariregister-hash`, `wikidata`), and
`clusterPeople.scorePair` never offers such a pair. Companies House officer
ids stay out of that set on purpose: one person can hold several. A new
person source that publishes a register-issued person key should add its
scheme there. `frontend/scripts/cluster-eval.mjs` runs the real modules
(`npx vite-node`) against captured bundles — use it to measure a change on
Unilever, HSBC and Tallink before shipping.

---

## A shared surname never groups two people (the grouped-relatives ticket, 28 Dec 2026)

`clusterPeople.ts` decides what BackgroundCheck offers as "Possibly one
person". Until 28 Dec 2026 it scored the letters of the whole name, so MACPAC
LIMITED's three Kershaws were one group. The rules now, pinned with that family
in `clusterPeople.test.ts`:

- **Names are compared word by word.** Every word of the shorter name needs its
  own word in the longer one. `differ` is never offered without a shared
  identifier; `close` (one word a letter or two apart, or a middle name used
  alone) only when the birth years agree and the months do not disagree.
- **Birth dates.** Years more than one apart rule a pair out, whatever the
  name: a father and son can share one. One year apart, or a different month in
  one year, is still offered when the names agree, is stated on the evidence
  line, and is never a strong match.
- **A shared company or nationality is shown, never scored.** Everyone on the
  page is connected to the same company.
- **No group holds two records whose names or birth dates rule each other
  out.** "J. Smith" goes with Jane or John, not both. Two Wikidata items of one
  name are the exception: they may both be listed beside the record they might
  match (Unilever's Fernando Fernandez).
- `SPELLING_FOLDS` is a subset of the backend's `_SPELLING_FOLDS`. Never add a
  fold that joins two given names (Julia / Julie).

---
