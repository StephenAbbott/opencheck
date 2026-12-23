---
type: Data Source
title: Taiwan company register (Ministry of Economic Affairs, GCIS open data)
description: 'Taiwan company data from the Ministry of Economic Affairs'' GCIS open data platform: the company''s name, status, capital and registered address, and its directors and supervisors with the holdings the Company Act requires them to disclose — including the companies that hold board seats through representatives.'
resource: https://data.gcis.nat.gov.tw/
tags: [cdd, national-register, OGDL-Taiwan-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-23T10:29:08Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://data.gcis.nat.gov.tw/
  title: Taiwan company register (MOEA GCIS)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/gcis_taiwan.py
  title: OpenCheck gcis_taiwan adapter
  author: team:opencheck
  last_modified: 2026-12-23T10:29:08Z
- id: licence
  resource: https://data.gov.tw/license
  title: Open Government Data License, version 1.0 (Taiwan)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: gcis_taiwan
license: OGDL-Taiwan-1.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Taiwan company data from the Ministry of Economic Affairs' GCIS open data platform: the company's name, status, capital and registered address, and its directors and supervisors with the holdings the Company Act requires them to disclose — including the companies that hold board seats through representatives. Official national company / beneficial ownership register.[^register]

- **Source id:** `gcis_taiwan`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `tw_ubn`

# Licensing

- **Licence:** `OGDL-Taiwan-1.0` — Open Government Data License, version 1.0 (Taiwan)[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Ministry of Economic Affairs, Administration of Commerce (經濟部商業發展署) [2026] [公司登記基本資料-應用一; 公司登記董監事資料集]. Released under the Open Government Data License, version 1.0 (https://data.gov.tw/license); users may use it subject to the licence's terms.
- Use for any purpose, commercial included, sub-licensable and compatible with CC BY 4.0. Attribution in the licence's Exhibit form is a condition: without it the licence is void from the start.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_gcis_taiwan`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Taiwan company register (MOEA GCIS)
[^adapter]: OpenCheck gcis_taiwan adapter
[^licence]: Open Government Data License, version 1.0 (Taiwan)
[^licence-matrix]: OpenCheck licensing compatibility matrix
