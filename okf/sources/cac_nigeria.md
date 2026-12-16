---
type: Data Source
title: Nigeria CAC — Corporate Affairs Commission, Persons with Significant Control register
description: 'Beneficial ownership (Persons with Significant Control) from Nigeria''s Corporate Affairs Commission public register — Africa''s first public beneficial ownership register. Curated example set: 30 LEI-anchored Nigerian companies harvested from the CAC''s public register, with each filing''s status, and mapped to BODS v0.4. Not a live feed — the CAC''s official API is restricted to Nigerian government agencies.'
resource: https://bor.cac.gov.ng
tags: [cdd, national-register, Public register (bor.cac.gov.ng), commercial-conditional]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:27:11Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://bor.cac.gov.ng
  title: Nigeria CAC — Persons with Significant Control register
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/cac_nigeria.py
  title: OpenCheck cac_nigeria adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: cac_nigeria
license: Public register (bor.cac.gov.ng)
commercial_use: conditional
category: cdd
national_register: true
---

# Overview

Beneficial ownership (Persons with Significant Control) from Nigeria's Corporate Affairs Commission public register — Africa's first public beneficial ownership register. Curated example set: 30 LEI-anchored Nigerian companies harvested from the CAC's public register, with each filing's status, and mapped to BODS v0.4. Not a live feed — the CAC's official API is restricted to Nigerian government agencies. Official national company / beneficial ownership register.[^register]

- **Source id:** `cac_nigeria`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes


# Licensing

- **Licence:** `Public register (bor.cac.gov.ng)` — Public register (bor.cac.gov.ng)
- **Commercial use:** conditional · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Corporate Affairs Commission (CAC), Federal Republic of Nigeria — bor.cac.gov.ng
- Bespoke or unrecognised licence — verify terms before re-use.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_cac_nigeria`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Nigeria CAC — Persons with Significant Control register
[^adapter]: OpenCheck cac_nigeria adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
