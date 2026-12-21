---
type: Data Source
title: ARES — Administrative Register of Economic Subjects (Czechia)
description: Czech ARES business register (Administrativní registr ekonomických subjektů), aggregating data from the commercial register (Obchodní rejstřík), trade licence register, and other sub-registers.  Published by the Ministry of Finance under CC BY 4.0.
resource: https://ares.gov.cz/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-21T12:10:00Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://ares.gov.cz/
  title: ARES (Czechia)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/ares.py
  title: OpenCheck ares adapter
  author: team:opencheck
  last_modified: 2026-12-21T12:10:00Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: ares
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Czech ARES business register (Administrativní registr ekonomických subjektů), aggregating data from the commercial register (Obchodní rejstřík), trade licence register, and other sub-registers.  Published by the Ministry of Finance under CC BY 4.0. Official national company / beneficial ownership register.[^register]

- **Source id:** `ares`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `cz_ico`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from ARES (Administrativní registr ekonomických subjektů), published by the Ministry of Finance of the Czech Czechia (Ministerstvo financí ČR) under CC BY 4.0. Source: ares.gov.cz.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_ares`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ARES (Czechia)
[^adapter]: OpenCheck ares adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
