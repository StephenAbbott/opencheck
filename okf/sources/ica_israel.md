---
type: Data Source
title: Israel Corporations Authority — Registrar of Companies and Partnerships
description: 'Israel''s registers of companies and partnerships, published daily as open data on data.gov.il by the Israel Corporations Authority and read from an index of the two files: Hebrew and English names, type, status and sub-status, incorporation date, registered address, and for a company the violating-company mark, the government-company flag and the last annual report filed. No directors, shareholders or partners are published.'
resource: https://www.gov.il/en/departments/israeli_corporations_authority
tags: [cdd, national-register, data.gov.il open data (free use with attribution; partnerships CC BY), commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T11:47:52Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.gov.il/en/departments/israeli_corporations_authority
  title: Israel Corporations Authority — Registrar of Companies and Partnerships
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/ica_israel.py
  title: OpenCheck ica_israel adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: ica_israel
license: data.gov.il open data (free use with attribution; partnerships CC BY)
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Israel's registers of companies and partnerships, published daily as open data on data.gov.il by the Israel Corporations Authority and read from an index of the two files: Hebrew and English names, type, status and sub-status, incorporation date, registered address, and for a company the violating-company mark, the government-company flag and the last annual report filed. No directors, shareholders or partners are published. Official national company / beneficial ownership register.[^register]

- **Source id:** `ica_israel`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `il_roc`

# Licensing

- **Licence:** `data.gov.il open data (free use with attribution; partnerships CC BY)` — data.gov.il open data (free use with attribution; partnerships CC BY)
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the Israel Corporations Authority (רשות התאגידים) — the companies and partnerships databases (מאגר חברות, מאגר שותפויות), published on data.gov.il.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_ica_israel`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Israel Corporations Authority — Registrar of Companies and Partnerships
[^adapter]: OpenCheck ica_israel adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
