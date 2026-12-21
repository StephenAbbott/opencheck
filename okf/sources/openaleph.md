---
type: Data Source
title: OpenAleph
description: The open source platform that securely stores large amounts of data and makes it searchable for easy collaboration.
resource: https://openaleph.org/
tags: [cdd, aggregator, per-collection, commercial-conditional]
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
  resource: https://openaleph.org/
  title: OpenAleph
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/openaleph.py
  title: OpenCheck openaleph adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: openaleph
license: per-collection
commercial_use: conditional
category: cdd
national_register: false
---

# Overview

The open source platform that securely stores large amounts of data and makes it searchable for easy collaboration. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `openaleph`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity, person
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `per-collection` — Per-collection (varies)
- **Commercial use:** conditional · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Data from OpenAleph — per-collection license; see each source card for the specific terms.
- Licence varies per OpenAleph collection; check each collection's stated licence.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_openaleph`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: OpenAleph
[^adapter]: OpenCheck openaleph adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
