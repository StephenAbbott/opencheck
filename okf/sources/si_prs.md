---
type: Data Source
title: AJPES — Agency for Public Legal Records and Related Services, Slovenian Business Register (PRS)
description: 'Slovenia''s Business Register (Poslovni register Slovenije), kept by AJPES and read from an index of its open file on podatki.gov.si: name, ten-digit registration number, legal form, the registering authority and the registered address (a sole trader''s settlement and postcode only). The file publishes no status, dates, officers, shareholders or beneficial owners.'
resource: https://www.ajpes.si/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T11:47:52Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.ajpes.si/
  title: AJPES — Slovenian Business Register (PRS)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/si_prs.py
  title: OpenCheck si_prs adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: si_prs
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Slovenia's Business Register (Poslovni register Slovenije), kept by AJPES and read from an index of its open file on podatki.gov.si: name, ten-digit registration number, legal form, the registering authority and the registered address (a sole trader's settlement and postcode only). The file publishes no status, dates, officers, shareholders or beneficial owners. Official national company / beneficial ownership register.[^register]

- **Source id:** `si_prs`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `si_maticna`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the Slovenian Business Register (Poslovni register Slovenije), AJPES, published on podatki.gov.si under CC BY 4.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_si_prs`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: AJPES — Slovenian Business Register (PRS)
[^adapter]: OpenCheck si_prs adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
