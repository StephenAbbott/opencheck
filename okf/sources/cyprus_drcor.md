---
type: Data Source
title: Cyprus DRCOR — Department of Registrar of Companies and Intellectual Property
description: 'Cyprus''s register of companies, business names, partnerships and overseas companies, published as open data by the Department of Registrar of Companies and Intellectual Property and read from a monthly index of its three CSV files: name, type and sub-type, registration date, the register''s status with its date, the registered office, and the officials — directors, secretaries, partners, authorised persons. No shareholders or beneficial owners are published.'
resource: https://www.companies.gov.cy/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-14T09:57:24Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.companies.gov.cy/
  title: Cyprus DRCOR — Registrar of Companies
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/cyprus_drcor.py
  title: OpenCheck cyprus_drcor adapter
  author: team:opencheck
  last_modified: 2026-12-14T09:57:24Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: cyprus_drcor
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Cyprus's register of companies, business names, partnerships and overseas companies, published as open data by the Department of Registrar of Companies and Intellectual Property and read from a monthly index of its three CSV files: name, type and sub-type, registration date, the register's status with its date, the registered office, and the officials — directors, secretaries, partners, authorised persons. No shareholders or beneficial owners are published. Official national company / beneficial ownership register.[^register]

- **Source id:** `cyprus_drcor`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `cy_he`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the Department of Registrar of Companies and Intellectual Property (Republic of Cyprus), published on data.gov.cy under CC BY 4.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_cyprus_drcor`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Cyprus DRCOR — Registrar of Companies
[^adapter]: OpenCheck cyprus_drcor adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
