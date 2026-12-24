# OpenCheck OKF — update log

## 2026-12-23
* **Update**: [Person check](/api/person-check.md) says what each match rests on (`match_level`), when birth years were not compared, and that links join two or more sources. Reviewed again by human:StephenAbbott on 2026-12-23.

## 2026-12-16
* **Update**: The [glossary](/glossary.md) is now generated from `opencheck/glossary.py`, where each definition is written once. It gained OpenCheck's own vocabulary (risk and context signals, degraded source, possible name match, coverage, disclosure status, knowability, integrated ownership, records compared, the two dates on a statement) and a row for every signal code, and each definition cites the authority behind it. The same text is the page at https://opencheck.world/glossary.
* **Update**: Moved the bundle to OKF v0.2. Every concept now carries `generated` (who wrote it and when it last changed), `status` and a `sources` list in place of `timestamp` and a `# Citations` section; the generated [source](/sources/) and [licensing](/licensing/matrix.md) concepts attribute each claim to a source with a footnote. `verified` is written only from two records: a person's review, and the weekly source-health sweep, which makes a source the latest sweep did not fail read as machine-confirmed. The glossary was the first concept with a recorded review: Stephen read its definitions on 16 December 2026.
* **Review**: All 105 concepts were reviewed by human:StephenAbbott on 2026-12-16 and now read as human-reviewed. Each review lapses after 12 months (`stale_after`).
* **Update**: Concept titles that left an acronym unexplained now spell it out (for example "GLEIF — Global Legal Entity Identifier Foundation"). The names shown on opencheck.world are unchanged.
* **Creation**: Added concepts for the three adapters a check does not query ([Open Ownership GLEIF](/sources/bods_gleif.md), [Open Ownership UK PSC](/sources/bods_uk_psc.md), [BrightQuery](/sources/brightquery.md)), marked draft or deprecated.
* **Tooling**: `generate_okf.py --check` now parses the YAML and checks the v0.2 fields; `opencheck/okf.py` is the one reader shared by the generator, the viewer and the tests.

## 2026-06-14
* **Initialization**: Created the OpenCheck Open Knowledge Format (OKF v0.1) bundle — [project overview](/overview.md), [architecture](/architecture.md), [glossary](/glossary.md), the [BODS v0.4](/standards/bods.md) and [LEI-anchoring](/standards/lei-anchoring.md) standards, the [API endpoints](/api/), and auto-generated per-[source](/sources/) and [licensing](/licensing/matrix.md) concepts.
* **Tooling**: Added `backend/scripts/generate_okf.py` (the enrichment agent) to regenerate the source and licensing concepts from the live registry, with a `--check` conformance validator.
