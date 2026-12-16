# OpenCheck OKF — update log

## 2026-12-16
* **Update**: Moved the bundle to OKF v0.2. Every concept now carries `generated` (who wrote it and when it last changed), `status` and a `sources` list in place of `timestamp` and a `# Citations` section; the generated [source](/sources/) and [licensing](/licensing/matrix.md) concepts attribute each claim to a source with a footnote. No concept carries `verified` yet: none has a recorded review, so all read as unverified.
* **Tooling**: `generate_okf.py --check` now parses the YAML and checks the v0.2 fields; `opencheck/okf.py` is the one reader shared by the generator, the viewer and the tests.

## 2026-06-14
* **Initialization**: Created the OpenCheck Open Knowledge Format (OKF v0.1) bundle — [project overview](/overview.md), [architecture](/architecture.md), [glossary](/glossary.md), the [BODS v0.4](/standards/bods.md) and [LEI-anchoring](/standards/lei-anchoring.md) standards, the [API endpoints](/api/), and auto-generated per-[source](/sources/) and [licensing](/licensing/matrix.md) concepts.
* **Tooling**: Added `backend/scripts/generate_okf.py` (the enrichment agent) to regenerate the source and licensing concepts from the live registry, with a `--check` conformance validator.
