---
type: Data Source
title: TED — Tenders Electronic Daily (EU procurement)
description: 'EU public procurement notices from Tenders Electronic Daily (OJ S): contract awards where the entity appears as a tenderer or winner, matched on eForms organisation identifiers (eForms era, ≈2024 onwards).'
resource: https://ted.europa.eu/
tags: [cdd, aggregator, 'EU open data — Commission Decision 2011/833/EU (free reuse incl. commercial, with attribution)', commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-15T08:22:31Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://ted.europa.eu/
  title: TED — Tenders Electronic Daily (EU procurement)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/ted_eu.py
  title: OpenCheck ted_eu adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:22:31Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: ted_eu
license: EU open data — Commission Decision 2011/833/EU (free reuse incl. commercial, with attribution)
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

EU public procurement notices from Tenders Electronic Daily (OJ S): contract awards where the entity appears as a tenderer or winner, matched on eForms organisation identifiers (eForms era, ≈2024 onwards). Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `ted_eu`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `EU open data — Commission Decision 2011/833/EU (free reuse incl. commercial, with attribution)` — EU open data — Commission Decision 2011/833/EU (free reuse incl. commercial, with attribution)
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains procurement notice data from Tenders Electronic Daily (TED), © European Union, via ted.europa.eu.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_ted_eu`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: TED — Tenders Electronic Daily (EU procurement)
[^adapter]: OpenCheck ted_eu adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
