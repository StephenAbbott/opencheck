---
type: Data Source
title: Sudski registar — Croatian Court Register
description: Croatian company data from the Sudski registar (Court Register) public API, including legal name, MBS and OIB identifiers, legal form, status, founding date, registered seat and share capital.
resource: https://sudreg.pravosudje.hr
tags: [cdd, national-register, HR-OpenData, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-04T17:05:13Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://sudreg.pravosudje.hr
  title: Sudski registar — Croatian Court Register
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/sudreg_croatia.py
  title: OpenCheck sudreg_croatia adapter
  author: team:opencheck
  last_modified: 2026-12-04T17:05:13Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: sudreg_croatia
license: HR-OpenData
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Croatian company data from the Sudski registar (Court Register) public API, including legal name, MBS and OIB identifiers, legal form, status, founding date, registered seat and share capital. Official national company / beneficial ownership register.[^register]

- **Source id:** `sudreg_croatia`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `hr_mbs`

# Licensing

- **Licence:** `HR-OpenData` — HR-OpenData
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Sudski registar (Court Register), Ministry of Justice and Public Administration of the Republic of Croatia, published as open data via data.gov.hr.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_sudreg_croatia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Sudski registar — Croatian Court Register
[^adapter]: OpenCheck sudreg_croatia adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
