---
type: Data Source
title: Mongolia — General Authority for State Registration
description: 'Mongolia''s legal-entity register from the General Authority for State Registration (Улсын бүртгэлийн ерөнхий газар): company identity and status, ultimate owners (эцсийн өмчлөгч), founders, shareholders and officers, read live by register number.'
resource: https://opendata.burtgel.gov.mn/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-10T22:09:46Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://opendata.burtgel.gov.mn/
  title: Mongolia — General Authority for State Registration
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/burtgel_mongolia.py
  title: OpenCheck burtgel_mongolia adapter
  author: team:opencheck
  last_modified: 2026-12-10T22:09:46Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: burtgel_mongolia
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Mongolia's legal-entity register from the General Authority for State Registration (Улсын бүртгэлийн ерөнхий газар): company identity and status, ultimate owners (эцсийн өмчлөгч), founders, shareholders and officers, read live by register number. Official national company / beneficial ownership register.[^register]

- **Source id:** `burtgel_mongolia`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `mn_reg`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the General Authority for State Registration of Mongolia (Улсын бүртгэлийн ерөнхий газар), opendata.burtgel.gov.mn, CC BY 4.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_burtgel_mongolia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Mongolia — General Authority for State Registration
[^adapter]: OpenCheck burtgel_mongolia adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
