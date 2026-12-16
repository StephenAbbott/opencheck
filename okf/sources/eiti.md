---
type: Data Source
title: EITI — Extractive Industries Transparency Initiative
description: Company-level payments to governments (taxes, royalties, licence fees) disclosed under the EITI Standard by 65+ implementing countries, with GFS revenue classification.
resource: https://eiti.org/
tags: [esg, aggregator, EITI open data (free reuse with attribution), commercial-yes]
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
  resource: https://eiti.org/
  title: EITI — Extractive Industries Transparency Initiative
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/eiti.py
  title: OpenCheck eiti adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: eiti
license: EITI open data (free reuse with attribution)
commercial_use: 'yes'
category: esg
national_register: false
---

# Overview

Company-level payments to governments (taxes, royalties, licence fees) disclosed under the EITI Standard by 65+ implementing countries, with GFS revenue classification. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `eiti`
- **Category:** esg (environmental, social & governance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `EITI open data (free reuse with attribution)` — EITI open data (free reuse with attribution)
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** EITI International Secretariat, eiti.org
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_eiti`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: EITI — Extractive Industries Transparency Initiative
[^adapter]: OpenCheck eiti adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
