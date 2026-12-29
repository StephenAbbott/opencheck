# Development notes: lithuania jar

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Lithuania JAR is a weekly index built off-datacentre (Phase 325)

`sources/jar_lithuania.py`, `scripts/build_jar_lithuania_index.py`,
`scripts/refresh_jar_lithuania_index.sh`, `bods/mappers/lithuania.py`.
Things that will be re-derived otherwise:

- **No datacentre can read JAR.** The register's site *and* its open-data
  files (`registrucentras.lt/aduomenys/?byla=…`) are behind a Cloudflare
  JavaScript challenge (`403`, `cf-mitigated: challenge`) on every datacentre
  address — Render, GitHub Actions, the cloud — with any User-Agent. The
  national portal's copy (`data.gov.lt`, `get.data.gov.lt`, the Spinta API) is
  FortiWeb geo-fenced to Lithuania (`Attack ID 20000018`), refused even to a
  UK residential browser. A home connection is not challenged. So the index is
  built off-datacentre by `refresh_jar_lithuania_index.sh` (plain `python3`,
  standard library only; `gh` to upload) and shipped as the
  `jar-lithuania-index` release asset; `warm_index()` downloads it at boot. It
  cannot be a GitHub workflow.
- **The whole register, not an LEI slice** (550,828 entities, 58 MB, 17.6 MB
  gz): `LT-JAR` is a FullCheck register hop and `opencheck_register_lookup`
  reaches LEI-less Lithuanian companies.
- **A wrong `?byla=` name answers HTTP 200 with the SPA's HTML shell.** The
  builder checks `text/plain` and the header row; it also refuses records ≠
  physical lines − 1 (the ONRC quote trap), short files, two cut dates and
  repeated or malformed codes, and writes nothing when it refuses.
- **The register withholds names by form**: in the open data the name column
  holds the form name for every `810/811` sole proprietorship and `210/211/
  220/221` partnership (170,258 entities). The builder stores NULL where name
  == form name (the data's rule, not a list); the bundle uses GLEIF's legal
  name, `name_withheld: true`, and the mapper adds a `transformation`
  annotation on `/recordDetails/name`.
- **No name gate** on the code join — mismatches are GLEIF holding an old
  name (the ONRC CUI precedent).
- **Status by `stat_kodas`** (`STATUSES`): 0 live; liquidation / bankruptcy /
  being reorganised, merged or divided out pending; the deregistered file
  terminal with `isreg_data` as `dissolutionDate`; the rest `unknown`.
  `stateBody` only for budget-funded forms (`STATE_BODY_FORMS`); state
  enterprises stay `registeredEntity` (Phase 240).
- **273 entities are deregistered before their registration date** in the
  register's own data. The mapper keeps `dissolutionDate`, drops
  `foundingDate`, and says so in an annotation (libcove
  `statement_entity_dissolution_before_founding_date`).
- Nothing touches the response `Cache`: a miss belongs to one build of the
  index. The pre-325 scraper cached its 403 card as the answer (fixed in the
  first commit of the phase, before the scraper was retired).
- **The name search reads `entity_fts`** (`sources/name_fts.py`, 28 Dec 2026),
  added by the builder after its `VACUUM`; an index without it answers by a
  scan, which can pass the 1.5 s `register_search` allows. Pull `main`
  before the refresh script, or the new file lacks it.
