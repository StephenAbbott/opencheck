---
title: The OKF bundle is version 0.2, and every concept says where it came from.
readme: The Open Knowledge Format bundle moved to OKF v0.2, so each concept names who wrote it, when it last changed and the sources behind each claim.
tests: backend +32
---
Databricks' Unity Ontology lists the Open Knowledge Format among the formats it will import, and a catalogue that imports a concept reads the v0.2 provenance and trust fields to decide how far to trust it; a v0.1 bundle would arrive as undated, unsourced text. This is Phase 1 of the plan on the Notion ticket "Update OKF bundles to v0.2": the conformant bundle from data OpenCheck already holds.

Every concept now carries `status`, `generated: {by, at}` and a `sources` list in place of `timestamp` and a `# Citations` section. The generated source concepts and the licensing matrix attribute each claim with a footnote keyed to a `sources` id (the register's page, the adapter, the licence text, the licensing matrix). Dates are the last commit to the adapter, read from git, so a regeneration rewrites only the concepts whose code changed; in CI's shallow checkout the generator keeps the committed dates and the drift check ignores them.

`opencheck/okf.py` is now the one reader of the bundle, used by the generator, the viewer and a new `tests/test_okf.py`. `generate_okf.py --check` parses the YAML and checks the v0.2 fields, footnote parity included. The viewer shows status and trust badges, each concept's sources and a trust filter, and draws lineage edges from `sources`.

Decided: no concept carries `verified`, and a test enforces it, because nothing records a review yet and a trust tier every concept gets for free tells a consumer nothing. `usage_count`, `stale_after` and external `last_modified` are left out for the same reason. The review record, the live-smoke verification, concepts for unregistered adapters and Attested Computations remain on the ticket.

The bundle is linked from `/llms.txt` and the home page's Markdown. To check in production: `/llms.txt` names the knowledge bundle.
