# Development notes: eiti

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## EITI: three databases, three ID systems

Three EITI endpoints are live at once and the adapters split across them. Every
item here cost real debugging time.

| Endpoint | What it serves | Used by |
|---|---|---|
| `eiti.org/api/v2.0` | payments + the organisation index | `eiti` |
| `soe-database.eiti.org` | the old flat summary data — **still live** | `eiti_soe` |
| `eiti-database.eiti.org` | the new Datasette-backed global database | `eiti_assessment` |

### Datasette 1.0-alpha gotchas (the new database)

- **SQL lives at `/eiti_database/-/query.json?sql=`.** The legacy
  `/eiti_database.json?sql=` **302-redirects** there, so a client without
  `follow_redirects=True` silently gets nothing back — not an error, nothing.
- **`sql_time_limit_ms` times out even `select count(*)`** on the wide views:
  `view_companies`, `view_commodities`, `view_countries`,
  `view_country_commodity_pairs`. **Query the narrow tables, never the wide
  views.**
- **1,000-row page cap.** Follow the `next` token; do not trust `_size=max`.
  `build_eiti_assessment_index.py::_fetch_all` pages with LIMIT/OFFSET and then
  asserts the harvested row count against `count(*)`, so a changed cap can never
  silently truncate a harvest again — that failure cost an earlier SOE build
  5,156 of its 5,332 companies.

### Table naming is a four-layer pipeline

`raw_*` → `resolved_*` → `clean_*` → `metadata_*` → `view_*`

> **`raw_*` values are JSON-encoded, quotes included.** A LEI arrives as
> `"\"549300071188HIDJEB11\""` — `length()` is **22**, not 20. This is why a
> naive validity check reports zero valid LEIs when there are three. Strip it
> before comparing anything (`_unjson()` in the assessment builder).

Pick the table by what it actually carries, not by what it is named:
`raw_company_assessment_subsidiaries` has the implementing country and the
assessment year; `metadata_company_relationships` describes the same edges with
`country_of_operation_iso3` NULL and `assessment_year` 0.

### Two traps worth naming

- **On the old host the SOE view name cannot be percent-encoded.**
  `SOE%20List` returns **404**. Datasette's own encoding for the space is
  `~20`, which is what `build_eiti_soe_index.py`'s `SOE_LIST_URL` uses and which
  still returns 200 (re-verified 2026-09-04); `SOE+List` also works. **Do not
  "fix" the `~20` to `%20`.**
- **The company IDs were regenerated between the two databases and are not
  portable.** Old `eiti_id_company` is a **UUIDv4** (random, unprefixed); new is
  a **UUIDv5** (name-based SHA-1) prefixed `eiti_id_company:`, alongside a
  **UUIDv7** surrogate row key. The v5 is a *deduplication* key, not an identity
  assertion — 12,009 distinct normalised names collapse to 10,116 ids — which is
  why `eiti_assessment` asserts no identifier of any kind. Anything that stored
  an old v4 id cannot look it up in the new database.

### What EITI does and does not publish as an identifier

`legal_entity_id` is a real column in `metadata_companies`, populated for
**3 companies of 10,116**; the Company Assessment reference sheet has the column
on all 124 rows but 121 hold the literal string `"Not available"`. There is no
OpenCorporates id in the new database at all, and `metadata_company_id_references`
holds one row (GB / Companies House). So an EITI `identification` value being a
national registry number is an *assumption*, not something the data states.

### EITI International's Zambian identifications are TPINs (Phase 306)

GLEIF files a Zambian company's PACRA number; EITI files its ZRA TPIN, so
`registeredAs` never joins the ZM bucket. `_build_derived` reads `zm_tpin`
from the `eiti_zambia` portal index (`tpin_for_lei` — the Phase 298 name
match, read from that index rather than a second crosswalk so the two cannot
drift), the `us_ein` pattern. The hit asserts `zm_tpin`, the key the
`eiti_zambia` card asserts; the bundle's `matched_via` says which key joined.
**One number, several spellings:** EITI files `1,001,602,517` and
`1001602517` for Kansanshi, `01285743` and `1285743` for Equinor UK (212
numbers in 16 buckets). `_organisations()` reads every spelling's records —
grouped on digits for an all-digit number, on itself for a lettered one
(`SC123456` ≠ `00123456`) — and an exact spelling wins the match.

### One more, learned the hard way

EITI spells the same company differently in its own two sheets and the UUIDv5
dedup does not collapse the variants: `Anglo American`/`AngloAmerican`,
`ArcelorMittal`/`Arcelor Mittal`, `Barrick Gold`/`BARRICK`,
`Staatsolie`/`Staatsolie maatschappij Suriname N.V`. Canonicalise on a spaceless
key before joining EITI to EITI.

---
