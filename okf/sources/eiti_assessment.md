---
type: Data Source
title: EITI Company Assessment (Extractive Industries Transparency Initiative)
description: EITI's assessment of its supporting companies against nine expectations, including whether the company discloses its beneficial owners and publishes a list of controlled subsidiaries — plus the declared subsidiary list itself. Records a company's disclosure posture, not its ownership. Snapshot of the EITI global database, resolved to LEIs offline and reviewed by hand.
resource: https://eiti-database.eiti.org/
tags: [esg, aggregator, EITI content-use policy (free reuse with attribution), commercial-conditional]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:27:11Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://eiti-database.eiti.org/
  title: EITI Company Assessment
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/eiti_assessment.py
  title: OpenCheck eiti_assessment adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: eiti_assessment
license: EITI content-use policy (free reuse with attribution)
commercial_use: conditional
category: esg
national_register: false
---

# Overview

EITI's assessment of its supporting companies against nine expectations, including whether the company discloses its beneficial owners and publishes a list of controlled subsidiaries — plus the declared subsidiary list itself. Records a company's disclosure posture, not its ownership. Snapshot of the EITI global database, resolved to LEIs offline and reviewed by hand. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `eiti_assessment`
- **Category:** esg (environmental, social & governance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `EITI content-use policy (free reuse with attribution)` — EITI content-use policy (free reuse with attribution)
- **Commercial use:** conditional · **Attribution:** required · **Share-alike:** no
- **Attribution line:** EITI International Secretariat, eiti.org
- Bespoke or unrecognised licence — verify terms before re-use.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_eiti_assessment`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: EITI Company Assessment
[^adapter]: OpenCheck eiti_assessment adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
