---
type: Data Source
title: OpenSanctions
description: Sanctions lists, PEPs, debarments, and regulatory actions from the OpenSanctions open-source database.
resource: https://www.opensanctions.org/
tags: [cdd, aggregator, CC-BY-NC-4.0, commercial-no]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-15T08:14:02Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.opensanctions.org/
  title: OpenSanctions
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/opensanctions.py
  title: OpenCheck opensanctions adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:14:02Z
- id: licence
  resource: https://creativecommons.org/licenses/by-nc/4.0/
  title: Creative Commons Attribution-NonCommercial 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: opensanctions
license: CC-BY-NC-4.0
commercial_use: 'no'
category: cdd
national_register: false
---

# Overview

Sanctions lists, PEPs, debarments, and regulatory actions from the OpenSanctions open-source database. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `opensanctions`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity, person
- **Requires API key:** yes
- **National register:** no


# Licensing

- **Licence:** `CC-BY-NC-4.0` — Creative Commons Attribution-NonCommercial 4.0[^licence]
- **Commercial use:** no · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Data from OpenSanctions.org, licensed CC BY-NC 4.0.
- NON-COMMERCIAL only; attribution required; no commercial re-use.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_opensanctions`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: OpenSanctions
[^adapter]: OpenCheck opensanctions adapter
[^licence]: Creative Commons Attribution-NonCommercial 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
