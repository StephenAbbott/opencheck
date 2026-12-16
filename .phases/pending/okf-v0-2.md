---
title: The OKF bundle is version 0.2, and every concept says where it came from.
readme: The Open Knowledge Format bundle moved to OKF v0.2, so each concept names who wrote it, when it last changed and the sources behind each claim.
tests: backend +40
---
Databricks' Unity Ontology lists the Open Knowledge Format among the formats it will import, and a catalogue that imports a concept reads the v0.2 provenance and trust fields to decide how far to trust it; a v0.1 bundle would arrive as undated, unsourced text. This is Phase 1 of the plan on the Notion ticket "Update OKF bundles to v0.2": the conformant bundle from data OpenCheck already holds.

Every concept now carries `status`, `generated: {by, at}` and a `sources` list in place of `timestamp` and a `# Citations` section. The generated source concepts and the licensing matrix attribute each claim with a footnote keyed to a `sources` id (the register's page, the adapter, the licence text, the licensing matrix). Dates are the last commit to the adapter, read from git, so a regeneration rewrites only the concepts whose code changed; in CI's shallow checkout the generator keeps the committed dates and the drift check ignores them.

`opencheck/okf.py` is now the one reader of the bundle, used by the generator, the viewer and a new `tests/test_okf.py`. `generate_okf.py --check` parses the YAML and checks the v0.2 fields, footnote parity included. The viewer shows status and trust badges, each concept's sources and a trust filter, and draws lineage edges from `sources`.

Trust is recorded, never assumed. `verified` is written from two committed records only, and a test compares every concept with them. A person's review goes in `opencheck/data/okf_reviews.json` through `scripts/okf_review.py` (the process is `docs/okf-review.md`); it gives the human-reviewed tier and a `stale_after` twelve months after the review date. The weekly source-health sweep goes in `opencheck/data/okf_machine_checks.json` through a new workflow, `okf-machine-checks.yml`, which commits the record and the regenerated bundle to `main` each Monday; a source the latest sweep did not fail reads as machine-confirmed. On the first record 79 source concepts are machine-confirmed and none is human-reviewed.

The three adapter modules outside the registry (the Open Ownership bulk files for GLEIF and UK PSC, and BrightQuery) now have concepts marked `draft` or `deprecated` with the reason, so a reader does not assume a check queries them.

Left out: `usage_count` and `last_modified` on external pages, which have no honest data behind them. Attested Computations remain on the ticket.

The bundle is linked from `/llms.txt` and the home page's Markdown. To check in production: `/llms.txt` names the knowledge bundle, and the "OKF machine checks" workflow runs green on its first Monday (or by hand).
