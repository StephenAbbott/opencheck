---
type: Data Source
title: GLEIF — Global Legal Entity Identifier Foundation
description: Legal entity information from the Global Legal Entity Identifier Foundation.
resource: https://search.gleif.org/#/search/
tags: [cdd, aggregator, CC0-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-23T14:01:02Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://search.gleif.org/#/search/
  title: GLEIF
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/gleif.py
  title: OpenCheck gleif adapter
  author: team:opencheck
  last_modified: 2026-12-23T14:01:02Z
- id: licence
  resource: https://creativecommons.org/publicdomain/zero/1.0/
  title: Creative Commons Zero v1.0 (public domain)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: gleif
license: CC0-1.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Legal entity information from the Global Legal Entity Identifier Foundation. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `gleif`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC0-1.0` — Creative Commons Zero v1.0 (public domain)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Contains LEI data from GLEIF, available under CC0 1.0.
- Public-domain dedication; no restrictions, no attribution required.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_gleif`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: GLEIF
[^adapter]: OpenCheck gleif adapter
[^licence]: Creative Commons Zero v1.0 (public domain)
[^licence-matrix]: OpenCheck licensing compatibility matrix
