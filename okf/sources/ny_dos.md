---
type: Data Source
title: New York Department of State — Division of Corporations
description: 'New York entity records from the Department of State''s Division of Corporations, looked up by DOS ID: every filing, the status after each one, every name the entity has held, and the chief executive officer a corporation names on its biennial statement.'
resource: https://data.ny.gov/Economic-Development/Corporations-and-Other-Entities-All-Filings/63wc-4exh
tags: [cdd, national-register, OPEN-NY-Terms, commercial-yes]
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
  resource: https://data.ny.gov/Economic-Development/Corporations-and-Other-Entities-All-Filings/63wc-4exh
  title: New York Department of State — Division of Corporations
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/ny_dos.py
  title: OpenCheck ny_dos adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://data.ny.gov/download/77gx-ii52/application/pdf
  title: OPEN-NY Terms of Use (data.ny.gov)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: ny_dos
license: OPEN-NY-Terms
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

New York entity records from the Department of State's Division of Corporations, looked up by DOS ID: every filing, the status after each one, every name the entity has held, and the chief executive officer a corporation names on its biennial statement. Official national company / beneficial ownership register.[^register]

- **Source id:** `ny_dos`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `us_ny_dos_id`

# Licensing

- **Licence:** `OPEN-NY-Terms` — OPEN-NY Terms of Use (data.ny.gov)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Corporations and Other Entities: All Filings, Entity Status History, Name Status History and Address datasets — New York State Department of State, Division of Corporations, State Records and Uniform Commercial Code, via data.ny.gov, used under the OPEN-NY Terms of Use.
- “So long as you are not doing anything malicious with NYS data, you may use it as you wish, subject to no other requirements.” No attribution, share-alike or pre-approval; a revocable licence, with the State's disclaimer of warranties and liability. OpenCheck attributes the Department of State anyway (terms read 29 Sept 2026).

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_ny_dos`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: New York Department of State — Division of Corporations
[^adapter]: OpenCheck ny_dos adapter
[^licence]: OPEN-NY Terms of Use (data.ny.gov)
[^licence-matrix]: OpenCheck licensing compatibility matrix
