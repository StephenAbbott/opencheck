---
type: Data Source
title: New Zealand Companies Register and New Zealand Business Number (NZBN)
description: 'New Zealand company data from the NZBN API (Companies Office / MBIE): entity details, directors, shareholders with share allocations, and the ultimate holding company.'
resource: https://companies-register.companiesoffice.govt.nz/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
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
  resource: https://companies-register.companiesoffice.govt.nz/
  title: New Zealand Companies Register (NZBN)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/nz_companies.py
  title: OpenCheck nz_companies adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: nz_companies
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

New Zealand company data from the NZBN API (Companies Office / MBIE): entity details, directors, shareholders with share allocations, and the ultimate holding company. Official national company / beneficial ownership register.[^register]

- **Source id:** `nz_companies`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `nz_company_number`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the New Zealand Companies Register / NZBN (Ministry of Business, Innovation and Employment) via the NZBN API, licensed CC BY 4.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_nz_companies`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: New Zealand Companies Register (NZBN)
[^adapter]: OpenCheck nz_companies adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
