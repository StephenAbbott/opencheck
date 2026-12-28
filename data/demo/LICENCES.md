# Data Licences — OpenCheck Demo Graph

The demo graph in this directory (`data/demo/`) is assembled from two
published BODS v0.4 datasets produced by Open Ownership. Both are
**freely shareable**, including in conference talks, blog posts, and
derivative works.

---

## UK PSC data — Crown copyright

Source: [UK Companies House — Persons with Significant Control (PSC) data](https://find-and-update.company-information.service.gov.uk/)
Distributed as BODS v0.4 by Open Ownership: [bods-data.openownership.org/source/uk_version_0_4](https://bods-data.openownership.org/source/uk_version_0_4/)

Terms: **[Crown copyright](https://www.gov.uk/government/publications/companies-house-accreditation-to-information-fair-traders-scheme/public-task-copyright-and-crown-copyright)**

The register is not under the Open Government Licence. Companies House
"imposes no rules or requirements on how the information on the public
register is used". Users take their own advice on third-party copyright and
cannot reproduce the Crown insignia. Open Ownership publishes its BODS
conversion under CC0 1.0. Suggested credit:

> Crown copyright, Companies House. Companies House imposes no rules or requirements on how the information on the public register is used.
> Converted to BODS by Open Ownership.

---

## GLEIF Level 1 & Level 2 data — Creative Commons Zero (CC0 1.0)

Source: [Global Legal Entity Identifier Foundation (GLEIF)](https://www.gleif.org/)
Distributed as BODS v0.4 by Open Ownership: [bods-data.openownership.org/source/gleif_version_0_4](https://bods-data.openownership.org/source/gleif_version_0_4/)

Licence: **[Creative Commons Zero v1.0 Universal (CC0 1.0)](https://creativecommons.org/publicdomain/zero/1.0/)**

CC0 dedicates the data to the public domain. No attribution is legally
required, though acknowledging GLEIF and Open Ownership is good practice.

---

## Combined demo graph

The `data/demo/*.jsonl` files merge GLEIF and UK PSC BODS statements per
entity. The combined output carries both sets of terms: Crown copyright (for the PSC
portion) and CC0 (for the GLEIF portion). Neither restricts reuse — the combined graph is freely shareable.

**Suggested attribution for talks / slides:**

> Ownership data: Companies House (Crown copyright) + GLEIF (CC0),
> distributed in BODS v0.4 format by Open Ownership.
> Graph assembled by OpenCheck (github.com/StephenAbbott/opencheck).

---

## Pipeline code — NOT included here

The Open Ownership pipelines that originally produced the BODS bulk output
([bods-uk-psc-pipeline](https://github.com/openownership/bods-uk-psc-pipeline),
[bods-gleif-pipeline](https://github.com/openownership/bods-gleif-pipeline))
are licensed under **AGPL-3.0**. That code is **not** incorporated into
OpenCheck. OpenCheck only consumes their published BODS output as data,
on the Crown copyright / CC0 terms above. No AGPL obligations
apply to OpenCheck or to the demo graph.

---

## AuraDB / hosted Neo4j — decision deferred

See `CLAUDE.md` § "Phase 8 — AuraDB deferral" for the recorded decision
and named revisit trigger.

---

## Live-export Neo4j zips (curated examples not in the bulk demo set)

Three of the homepage's curated examples are **live lookups**, not part of the
bulk demo graph above: Eesti Energia AS (`5493005044RTLQ5RZU70.zip`),
Ørsted A/S (`W9NG6WMZIYEU8VEDOG48.zip`) and Eli Lilly and Company
(`FRDRIPF3EKNDJ2CQJL29.zip`) in `data/demo/neo4j/`. Each is a point-in-time
snapshot of `GET /export?lei=<LEI>&format=jsonl` converted with
`bods-neo4j to-csv`, and combines sources beyond UK PSC / GLEIF — including
sources with **non-commercial** (OpenSanctions, CC-BY-NC-4.0) or conditional
(OpenCorporates OC-Terms) licences. The Crown copyright / CC0 terms in this file do
**not** cover those three zips: each carries its own `LICENCES.md` inside the
archive with the per-source matrix and the combined-use verdict.
