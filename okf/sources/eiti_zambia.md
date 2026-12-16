---
type: Data Source
title: Zambia EITI data portal (Extractive Industries Transparency Initiative)
description: Zambia Revenue Authority tax receipts, the EITI reconciliation payment report, employment, mining rights and WARMA water-permit offences from the Zambia EITI portal, for Zambian LEI holders matched to the portal by name (12 of 69 Zambian LEIs). Rows are keyed on the ZRA TPIN; GLEIF files the PACRA number, so the link is a name match made offline.
resource: https://portal.zambiaeiti.org/
tags: [esg, aggregator, 'ZEITI Open Data Policy (2016) — open data, no named licence', commercial-yes]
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
  resource: https://portal.zambiaeiti.org/
  title: Zambia EITI data portal
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/eiti_zambia.py
  title: OpenCheck eiti_zambia adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: eiti_zambia
license: ZEITI Open Data Policy (2016) — open data, no named licence
commercial_use: 'yes'
category: esg
national_register: false
---

# Overview

Zambia Revenue Authority tax receipts, the EITI reconciliation payment report, employment, mining rights and WARMA water-permit offences from the Zambia EITI portal, for Zambian LEI holders matched to the portal by name (12 of 69 Zambian LEIs). Rows are keyed on the ZRA TPIN; GLEIF files the PACRA number, so the link is a name match made offline. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `eiti_zambia`
- **Category:** esg (environmental, social & governance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `ZEITI Open Data Policy (2016) — open data, no named licence` — ZEITI Open Data Policy (2016) — open data, no named licence
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Zambia Extractive Industries Transparency Initiative (ZEITI), portal.zambiaeiti.org; data from the Zambia Revenue Authority, the Ministry of Mines and Minerals Development and WARMA
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_eiti_zambia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Zambia EITI data portal
[^adapter]: OpenCheck eiti_zambia adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
