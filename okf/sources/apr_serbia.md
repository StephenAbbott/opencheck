---
type: Data Source
title: APR — Business Registers Agency company register (Serbia)
description: 'Serbia''s register of companies (Регистар привредних друштава), published monthly by the Agencija za privredne registre (Business Registers Agency) through its open-data API. Business name, registration number (matični broj), legal form, status — active, in liquidation, in bankruptcy or in forced liquidation — founding date, municipality and activity code. No addresses and no people: no directors, shareholders or beneficial owners. Deleted companies and entrepreneurs are not published.'
resource: https://www.apr.gov.rs/
tags: [cdd, national-register, SODL-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T11:47:52Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.apr.gov.rs/
  title: APR — Business Registers Agency company register (Serbia)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/apr_serbia.py
  title: OpenCheck apr_serbia adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence
  resource: https://data.gov.rs/sr/terms
  title: Data License — Serbian Open Data Portal (SODL 1.0)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: apr_serbia
license: SODL-1.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Serbia's register of companies (Регистар привредних друштава), published monthly by the Agencija za privredne registre (Business Registers Agency) through its open-data API. Business name, registration number (matični broj), legal form, status — active, in liquidation, in bankruptcy or in forced liquidation — founding date, municipality and activity code. No addresses and no people: no directors, shareholders or beneficial owners. Deleted companies and entrepreneurs are not published. Official national company / beneficial ownership register.[^register]

- **Source id:** `apr_serbia`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `rs_mb`

# Licensing

- **Licence:** `SODL-1.0` — Data License — Serbian Open Data Portal (SODL 1.0)[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Register of Business Entities published by the Agencija za privredne registre (Serbian Business Registers Agency) at https://openapi.apr.gov.rs/api/opendata/companies, under the Serbian Open Data Portal licence (SODL 1.0). Downloaded on the cut date shown on each record; OpenCheck adds a Serbian Latin transliteration of Cyrillic names and maps the register's status to a liveness class.
- Reuse by anyone for commercial and non-commercial purposes, including copying, distribution and merging with other data, free of charge. Attribution names the publishing public body, the download date and address, and any changes made.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_apr_serbia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: APR — Business Registers Agency company register (Serbia)
[^adapter]: OpenCheck apr_serbia adapter
[^licence]: Data License — Serbian Open Data Portal (SODL 1.0)
[^licence-matrix]: OpenCheck licensing compatibility matrix
