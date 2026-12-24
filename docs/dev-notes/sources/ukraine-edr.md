# Development notes: ukraine edr

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Ukraine's ЄДР is an index tier with beneficial owners (the EDR wiring, 29 Oct 2026)

`sources/edr_ukraine.py`, `scripts/build_edr_ukraine_index.py`,
`scripts/refresh_edr_ukraine_index.sh`, `bods/mappers/ukraine.py`. Phase 206
built the adapter and left it unregistered because "a 967 MB index cannot live
on Render"; Phase 180's persistent disk made that false, and the source is now
wired in the `jar_lithuania` shape. Things that will be re-derived otherwise:

- **data.gov.ua refuses the download from every datacentre address** (HTTP
  403, Cloudflare — the cloud and a GitHub runner alike; a ranged GET from a
  home connection answers 206), while its CKAN API answers everywhere. So the
  index is built by hand with `refresh_edr_ukraine_index.sh` (download →
  build `--gzip` → `replace_release_asset.sh`) and shipped as the
  `edr-ukraine-index` asset; `warm_index` downloads it at boot when absent or
  changed (`EDR_UKRAINE_DB_URL`), onto `/var/data`. It cannot be a workflow.
  `/var/data` holds it only because render.yaml sets `EDR_UKRAINE_DB_FILE`
  (15 Dec 2026): without it `db_path()` is the data root, on the
  container's ephemeral disk, so every deploy re-downloaded ~1 GB and one
  failed download took Ukraine off every lookup, silently, until the next
  deploy. `warm_index` keeps a present file when the asset check fails.
- **The index is the ownership graph, not the register** (`--tier graph`):
  live entities with a BO record, a corporate founder or a state authority,
  plus every founder target — ~800,000 of 2.0M, ~1 GB. A code outside it is a
  **note card** (`not_found`, `COVERAGE_NOT_IN_INDEX` says what the index
  holds), never a degradation; a `sqlite3.Error` is a `source_read`
  degradation; no index is `covers_lei` False and the source is not announced.
  The reader requires `meta.schema_version == INDEX_SCHEMA_VERSION` ("1").
- **Three authorities file the EDRPOU** — `UA_RA_CODES` (RA000567, RA001026,
  RA001027), one `LookupDeriver` over the set; `RA_BY_COUNTRY["UA"]` is
  RA000567 and the picker's UA entry names the other two as
  `sameNumberAuthorities`, which `GleifAdapter.search_by_local_id` widens to
  (the French arrangement). `UA-EDR` is a FullCheck register hop by
  construction.
- **A founder row naming a class of people is an unspecified party.**
  "ФІЗИЧНІ ОСОБИ", "НЕВІДОМІ ОСОБИ", "ПРИВАТНІ ОСОБИ В КІЛЬКОСТІ 112 ОСІБ",
  "АКЦІОНЕРИ", "ІНШІ АКЦІОНЕРИ", "НЕВИЗНАЧЕНА ОСОБА", "ЗАГАЛЬНА КІЛЬКІСТЬ
  АКЦІОНЕРІВ …", "ТРИ ФІЗИЧНІ ОСОБИ"… (3,086 of the 1,029,088 codeless
  founder rows on 27 Oct 2026) → `interestedParty.unspecified` with
  `informationUnknownToPublisher` and the register's words (the Phase 199
  GEM placeholder rule), never a person statement — a phantom person would
  reach the graph and the related-party screens. `founder_is_placeholder`
  is the one place that decides it.
- **A codeless founder named by its legal form is an entity.** The register
  types no founder; a foreign company ("КЛАРІКС КЕПІТАЛ ЛІМІТЕД", 261 rows;
  "… ЛТД", "… B.V.") carries no EDRPOU and until the wiring was emitted as a
  **person** — 17,212 rows on the related-party screens. `founder_is_organisation`
  matches whole legal-form tokens (`_UA_ORG_TOKENS`, Cyrillic transliterations
  and Latin forms; "РАДА" and "СПІЛКА" left out — they are also names) and
  makes it an entity with no identifier and **no jurisdiction** (the register
  files no country; Phase 295). Measured: no three-word person-shaped name
  is flagged.
- **Nothing here reconstructs a withheld field** (addresses, locations, KVED
  — Law 4576-IX). The pre-2022 Open Ownership Ukraine data carries BO
  addresses and must never be joined in to fill them.
- **Cross-source name matching is weaker for Ukrainian persons**: the BO
  string carries name, citizenship, influence and percentage — no birth
  date, so the `cross_check` birth-year corroboration can never fire. The
  patronymic gate (the ЄДР name-gate ticket, 31 Oct 2026) is the answer:
  `cross_check._patronymic_compatible` drops a person match only when both
  names carry a patronymic and none of the record's names or its
  `fatherName` names the same father, after `names._father_key` folds the
  Ukrainian and Russian spellings of one given name together (Stephen:
  reject *clear* conflicts only — OpenSanctions spells many Ukrainian
  patronymics in Russian, and a strict string rule would drop true sanctions
  matches). Every person target, on the OpenSanctions, EveryPolitician and
  OpenAleph screens; `person_token_agreement` (ICIJ) folds the same
  spellings. Agreement is never corroboration — still "name match only".
- **An annotation's pointer comes first.** `transformation(target,
  description)` takes the pointer first and both are strings; the two
  founder-share notes had them swapped (and built the pointer from a joined
  path, which `pointer()` escaped to `/~1recordDetails~1…`) until the ЄДР
  percentage-note fix. Pass both by keyword. The conftest mapper guard and
  the BODS quality sweep (`annotation_pointer_invalid`) now fail any
  annotation whose `statementPointerTarget` does not resolve on its own
  statement — lib-cove-bods checks entity statements only.
- The `bo_regimes` entry is `verified` (Stephen, 29 Oct 2026); founders
  `omit` the flag and are emitted (a percentage only where the hryvnia
  holdings reconcile to the declared capital within 1 %, annotated as
  OpenCheck's arithmetic); `EXECUTIVE_POWER` → `stateBody` +
  `controlByLegalFramework` → `STATE_OWNERSHIP_UNSTATED` (context) since 24 Dec
  2026: the role covers state enterprises and holdings of 25% or more alike.

---
