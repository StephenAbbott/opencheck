---
type: Data Source
title: ΚΗΜΔΗΣ — Central Electronic Registry of Public Contracts (Greece)
description: 'Public contracts Greek contracting authorities post to ΚΗΜΔΗΣ, the Central Electronic Registry of Public Contracts, read live from its Open Data API (from 2017). For a supplier: its latest and largest contracts with authority, value, period, procedure and a link to each contract document, plus totals. Matched on the tax number (ΑΦΜ) the company''s ΓΕΜΗ record publishes. Contracts won, not ownership.'
resource: https://cerpp.eprocurement.gov.gr/khmdhs-opendata/help
tags: [cdd, aggregator, CC-BY-4.0, commercial-yes]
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
  resource: https://cerpp.eprocurement.gov.gr/khmdhs-opendata/help
  title: ΚΗΜΔΗΣ — Greek public contracts
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/kimdis_greece.py
  title: OpenCheck kimdis_greece adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:22:31Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: kimdis_greece
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Public contracts Greek contracting authorities post to ΚΗΜΔΗΣ, the Central Electronic Registry of Public Contracts, read live from its Open Data API (from 2017). For a supplier: its latest and largest contracts with authority, value, period, procedure and a link to each contract document, plus totals. Matched on the tax number (ΑΦΜ) the company's ΓΕΜΗ record publishes. Contracts won, not ownership. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `kimdis_greece`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains public contract data from ΚΗΜΔΗΣ (Central Electronic Registry of Public Contracts), General Secretariat of Commerce, Hellenic Republic, licensed under CC BY 4.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_kimdis_greece`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ΚΗΜΔΗΣ — Greek public contracts
[^adapter]: OpenCheck kimdis_greece adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
