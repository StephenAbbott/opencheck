---
type: Data Source
title: CVR — Det Centrale Virksomhedsregister (Danish Central Business Register)
description: Danish Central Business Register (CVR) — the authoritative register of all Danish businesses, maintained by Erhvervsstyrelsen (the Danish Business Authority). Accessed via the Datafordeler GraphQL API (non-restricted entity data).
resource: https://datacvr.virk.dk/
tags: [cdd, national-register, Danish Open Government Data (CVR brugervilkår), commercial-yes]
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
  resource: https://datacvr.virk.dk/
  title: CVR — Det Centrale Virksomhedsregister
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/cvr_denmark.py
  title: OpenCheck cvr_denmark adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: cvr_denmark
license: Danish Open Government Data (CVR brugervilkår)
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Danish Central Business Register (CVR) — the authoritative register of all Danish businesses, maintained by Erhvervsstyrelsen (the Danish Business Authority). Accessed via the Datafordeler GraphQL API (non-restricted entity data). Official national company / beneficial ownership register.[^register]

- **Source id:** `cvr_denmark`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `dk_cvr`

# Licensing

- **Licence:** `Danish Open Government Data (CVR brugervilkår)` — Danish Open Government Data (CVR brugervilkår)
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Indeholder data fra Det Centrale Virksomhedsregister (CVR), Erhvervsstyrelsen / Danish Business Authority. Data distribueret via Datafordelerens CVR GraphQL API.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_cvr_denmark`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: CVR — Det Centrale Virksomhedsregister
[^adapter]: OpenCheck cvr_denmark adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
