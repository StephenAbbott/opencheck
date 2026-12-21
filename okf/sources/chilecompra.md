---
type: Data Source
title: ChileCompra — Mercado Público (Chilean public procurement)
description: 'Chile''s public procurement platform, run by the Dirección ChileCompra, published monthly as open data. For a company supplier: its latest tenders (won or bid) and purchase orders with buyer, value, procedure and a link to each on Mercado Público, plus twelve-month totals. Matched on the RUT. Sole traders are not indexed. Procurement activity, not ownership.'
resource: https://www.mercadopublico.cl/
tags: [cdd, aggregator, CC0-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-21T12:10:52Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.mercadopublico.cl/
  title: ChileCompra — Mercado Público (Chilean public procurement)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/chilecompra.py
  title: OpenCheck chilecompra adapter
  author: team:opencheck
  last_modified: 2026-12-21T12:10:52Z
- id: licence
  resource: https://creativecommons.org/publicdomain/zero/1.0/
  title: Creative Commons Zero v1.0 (public domain)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: chilecompra
license: CC0-1.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Chile's public procurement platform, run by the Dirección ChileCompra, published monthly as open data. For a company supplier: its latest tenders (won or bid) and purchase orders with buyer, value, procedure and a link to each on Mercado Público, plus twelve-month totals. Matched on the RUT. Sole traders are not indexed. Procurement activity, not ownership. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `chilecompra`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC0-1.0` — Creative Commons Zero v1.0 (public domain)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Fuente: Dirección ChileCompra — monthly open data on tenders and purchase orders from Mercado Público (datos-abiertos.chilecompra.cl).
- Public-domain dedication; no restrictions, no attribution required.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_chilecompra`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ChileCompra — Mercado Público (Chilean public procurement)
[^adapter]: OpenCheck chilecompra adapter
[^licence]: Creative Commons Zero v1.0 (public domain)
[^licence-matrix]: OpenCheck licensing compatibility matrix
