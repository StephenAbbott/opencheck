---
type: Data Source
title: Bolagsverket — Swedish Companies Registration Office
description: 'Swedish company data from Bolagsverket''s open data (värdefulla datamängder): name, organisation number, postal address, registration date, and any deregistration, bankruptcy or liquidation. Read from a weekly index of the bulk file, which leaves out sole traders; a number the index lacks is asked of the API. It publishes no officers or beneficial owners.'
resource: https://www.bolagsverket.se/
tags: [cdd, national-register, SE-PSI, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-29T22:38:46Z
verified:
- by: human:StephenAbbott
  at: 2026-12-29T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-28T18:07:57Z
stale_after: 2027-12-29T00:00:00Z
sources:
- id: register
  resource: https://www.bolagsverket.se/
  title: Bolagsverket — Swedish Companies Registration Office
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/bolagsverket.py
  title: OpenCheck bolagsverket adapter
  author: team:opencheck
  last_modified: 2026-12-29T22:38:46Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: bolagsverket
license: SE-PSI
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Swedish company data from Bolagsverket's open data (värdefulla datamängder): name, organisation number, postal address, registration date, and any deregistration, bankruptcy or liquidation. Read from a weekly index of the bulk file, which leaves out sole traders; a number the index lacks is asked of the API. It publishes no officers or beneficial owners. Official national company / beneficial ownership register.[^register]

- **Source id:** `bolagsverket`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `se_org_number`

# Licensing

- **Licence:** `SE-PSI` — SE-PSI
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from Bolagsverket (Swedish Companies Registration Office), published as open PSI data.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_bolagsverket`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Bolagsverket — Swedish Companies Registration Office
[^adapter]: OpenCheck bolagsverket adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
