---
type: Data Source
title: ESTMA — Extractive Sector Transparency Measures Act payments to governments (Canada)
description: Payments to governments in Canada and abroad — taxes, royalties, fees, production entitlements, bonuses, dividends and infrastructure payments — reported each year by extractive companies under Canada's Extractive Sector Transparency Measures Act, from Statistics Canada's weekly republication of every report. The file is keyed by the ESTMA ID and carries no LEI; OpenCheck links 704 ESTMA entities to LEIs through a hand-reviewed name crosswalk.
resource: https://natural-resources.canada.ca/minerals-mining/services-mining-industry/extractive-sector-transparency/links-estma-reports
tags: [esg, aggregator, StatCan-Open-Licence, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-23T08:31:01Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://natural-resources.canada.ca/minerals-mining/services-mining-industry/extractive-sector-transparency/links-estma-reports
  title: ESTMA payments to governments (Canada)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/estma.py
  title: OpenCheck estma adapter
  author: team:opencheck
  last_modified: 2026-12-23T08:31:01Z
- id: licence
  resource: https://www.statcan.gc.ca/en/reference/licence
  title: Statistics Canada Open Licence
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: estma
license: StatCan-Open-Licence
commercial_use: 'yes'
category: esg
national_register: false
---

# Overview

Payments to governments in Canada and abroad — taxes, royalties, fees, production entitlements, bonuses, dividends and infrastructure payments — reported each year by extractive companies under Canada's Extractive Sector Transparency Measures Act, from Statistics Canada's weekly republication of every report. The file is keyed by the ESTMA ID and carries no LEI; OpenCheck links 704 ESTMA entities to LEIs through a hand-reviewed name crosswalk. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `estma`
- **Category:** esg (environmental, social & governance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `StatCan-Open-Licence` — Statistics Canada Open Licence[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Source: Statistics Canada, Extractive Sector Transparency Measures Act (ESTMA) data (dataflow STC:DF_ESTMA), collected by Natural Resources Canada. Reproduced under the Statistics Canada Open Licence.
- Commercial use permitted with acknowledgement of Statistics Canada as the source.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_estma`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ESTMA payments to governments (Canada)
[^adapter]: OpenCheck estma adapter
[^licence]: Statistics Canada Open Licence
[^licence-matrix]: OpenCheck licensing compatibility matrix
