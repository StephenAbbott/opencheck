---
type: Data Source
title: EITI State-Owned Enterprises Database (Extractive Industries Transparency Initiative)
description: 194 state-owned enterprises reported through the EITI across 39 implementing countries, 2017–2024, with a state-ownership classification, sectors, audited-financial-statement links and stock listings. Surfaces a state-ownership context signal by LEI. EITI publishes no LEI, OpenCorporates id or national registration number for any of them, so coverage is limited to the enterprises whose names match GLEIF exactly.
resource: https://eiti-database.eiti.org/eiti_database/view_soeList
tags: [cdd, aggregator, EITI open data (free reuse with attribution), commercial-yes]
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
  resource: https://eiti-database.eiti.org/eiti_database/view_soeList
  title: EITI State-Owned Enterprises Database
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/eiti_soe.py
  title: OpenCheck eiti_soe adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: eiti_soe
license: EITI open data (free reuse with attribution)
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

194 state-owned enterprises reported through the EITI across 39 implementing countries, 2017–2024, with a state-ownership classification, sectors, audited-financial-statement links and stock listings. Surfaces a state-ownership context signal by LEI. EITI publishes no LEI, OpenCorporates id or national registration number for any of them, so coverage is limited to the enterprises whose names match GLEIF exactly. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `eiti_soe`
- **Category:** cdd (customer due diligence / compliance)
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
statements by OpenCheck's mapper (`opencheck.bods.map_eiti_soe`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: EITI State-Owned Enterprises Database
[^adapter]: OpenCheck eiti_soe adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
