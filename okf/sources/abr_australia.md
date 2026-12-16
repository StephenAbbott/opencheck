---
type: Data Source
title: Australian Business Register (Australian Business Number Lookup)
description: Australian company and business data — ABN, ACN, entity name and type, ABN/GST status, registered state and postcode, and business (trading) names — from the Australian Business Register's free ABN Lookup web services. Entity-level only; no officer or ownership data.
resource: https://abr.business.gov.au/
tags: [cdd, national-register, CC-BY-3.0-AU, commercial-yes]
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
  resource: https://abr.business.gov.au/
  title: Australian Business Register (ABN Lookup)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/abr_australia.py
  title: OpenCheck abr_australia adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: abr_australia
license: CC-BY-3.0-AU
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Australian company and business data — ABN, ACN, entity name and type, ABN/GST status, registered state and postcode, and business (trading) names — from the Australian Business Register's free ABN Lookup web services. Entity-level only; no officer or ownership data. Official national company / beneficial ownership register.[^register]

- **Source id:** `abr_australia`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `au_acn`, `au_abn`

# Licensing

- **Licence:** `CC-BY-3.0-AU` — Creative Commons Attribution 3.0 Australia
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data sourced from the Australian Business Register (ABR), used under CC BY 3.0 AU. The Australian Taxation Office does not endorse this use.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_abr_australia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Australian Business Register (ABN Lookup)
[^adapter]: OpenCheck abr_australia adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
