---
type: Data Source
title: Malta Business Registry (MBR)
description: Maltese company data from the Malta Business Registry (MBR) Open Data API (CC BY 4.0). Provides core entity details — name, status, legal form, registered office and registration date — for companies on the Maltese register.
resource: https://mbr.mt/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-04T17:05:13Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://mbr.mt/
  title: Malta Business Registry (MBR)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/malta_mbr.py
  title: OpenCheck malta_mbr adapter
  author: team:opencheck
  last_modified: 2026-12-04T17:05:13Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: malta_mbr
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Maltese company data from the Malta Business Registry (MBR) Open Data API (CC BY 4.0). Provides core entity details — name, status, legal form, registered office and registration date — for companies on the Maltese register. Official national company / beneficial ownership register.[^register]

- **Source id:** `malta_mbr`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `mt_crn`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Malta Business Registry, available under CC BY 4.0 via the MBR Open Data API (openapi.baros.mbr.mt).
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_malta_mbr`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Malta Business Registry (MBR)
[^adapter]: OpenCheck malta_mbr adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
