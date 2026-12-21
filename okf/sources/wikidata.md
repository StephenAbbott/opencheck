---
type: Data Source
title: Wikidata
description: A free and open knowledge base that can be read and edited by both humans and machines.
resource: https://www.wikidata.org/wiki/Wikidata:Main_Page
tags: [cdd, aggregator, CC0-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-14T12:19:37Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.wikidata.org/wiki/Wikidata:Main_Page
  title: Wikidata
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/wikidata.py
  title: OpenCheck wikidata adapter
  author: team:opencheck
  last_modified: 2026-12-14T12:19:37Z
- id: licence
  resource: https://creativecommons.org/publicdomain/zero/1.0/
  title: Creative Commons Zero v1.0 (public domain)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: wikidata
license: CC0-1.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

A free and open knowledge base that can be read and edited by both humans and machines. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `wikidata`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity, person
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC0-1.0` — Creative Commons Zero v1.0 (public domain)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Wikidata structured data, CC0 1.0.
- Public-domain dedication; no restrictions, no attribution required.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_wikidata`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Wikidata
[^adapter]: OpenCheck wikidata adapter
[^licence]: Creative Commons Zero v1.0 (public domain)
[^licence-matrix]: OpenCheck licensing compatibility matrix
