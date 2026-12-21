---
type: Data Source
title: CRO — Companies Registration Office Ireland
description: Irish company data from the Companies Registration Office (CRO), sourced via the CRO Open Data Portal (CC BY 4.0). Provides entity details for all registered Irish companies.
resource: https://cro.ie/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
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
  resource: https://cro.ie/
  title: CRO — Companies Registration Office Ireland
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/cro.py
  title: OpenCheck cro adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: cro
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Irish company data from the Companies Registration Office (CRO), sourced via the CRO Open Data Portal (CC BY 4.0). Provides entity details for all registered Irish companies. Official national company / beneficial ownership register.[^register]

- **Source id:** `cro`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `ie_crn`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Companies Registration Office of Ireland, available under CC BY 4.0 via the CRO Open Data Portal (opendata.cro.ie).
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_cro`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: CRO — Companies Registration Office Ireland
[^adapter]: OpenCheck cro adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
