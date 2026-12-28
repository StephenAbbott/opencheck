---
type: Data Source
title: ЄДР — Unified State Register of Legal Entities (Ukraine)
description: Ukrainian company register published as open data by the Ministry of Justice on data.gov.ua, read from a local index of the weekly export. Carries founders with their hryvnia holdings, heads and signatories, governing-body members, and beneficial owners — or the register's stated reason for their absence. Addresses and activity codes are withheld at source under martial law.
resource: https://usr.minjust.gov.ua/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-04T17:05:13Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-28T18:07:57Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://usr.minjust.gov.ua/
  title: ЄДР — Unified State Register of Legal Entities (Ukraine)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/edr_ukraine.py
  title: OpenCheck edr_ukraine adapter
  author: team:opencheck
  last_modified: 2026-12-04T17:05:13Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: edr_ukraine
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Ukrainian company register published as open data by the Ministry of Justice on data.gov.ua, read from a local index of the weekly export. Carries founders with their hryvnia holdings, heads and signatories, governing-body members, and beneficial owners — or the register's stated reason for their absence. Addresses and activity codes are withheld at source under martial law. Official national company / beneficial ownership register.[^register]

- **Source id:** `edr_ukraine`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `ua_edrpou`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the Unified State Register of Legal Entities, Individual Entrepreneurs and Public Organisations, published by the Ministry of Justice of Ukraine on data.gov.ua under a Creative Commons Attribution 4.0 licence.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_edr_ukraine`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ЄДР — Unified State Register of Legal Entities (Ukraine)
[^adapter]: OpenCheck edr_ukraine adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
