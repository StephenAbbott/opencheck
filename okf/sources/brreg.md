---
type: Data Source
title: Brønnøysundregistrene — Norwegian Register Centre
description: Norwegian company data from the Enhetsregisteret (Central Coordinating Register for Legal Entities), including entity details and role-holders, and facts about the latest annual accounts filed with the Regnskapsregisteret.
resource: https://www.brreg.no/en/
tags: [cdd, national-register, NLOD-2.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:27:11Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.brreg.no/en/
  title: Brønnøysundregistrene — Norwegian Register Centre
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/brreg.py
  title: OpenCheck brreg adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: brreg
license: NLOD-2.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Norwegian company data from the Enhetsregisteret (Central Coordinating Register for Legal Entities), including entity details and role-holders, and facts about the latest annual accounts filed with the Regnskapsregisteret. Official national company / beneficial ownership register.[^register]

- **Source id:** `brreg`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `no_orgnr`

# Licensing

- **Licence:** `NLOD-2.0` — Norwegian Licence for Open Government Data 2.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from Brønnøysundregistrene via the Enhetsregisteret and the Regnskapsregisteret, licensed under NLOD 2.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_brreg`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Brønnøysundregistrene — Norwegian Register Centre
[^adapter]: OpenCheck brreg adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
