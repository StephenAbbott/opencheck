---
type: Data Source
title: ASIC — Australian Securities and Investments Commission company register
description: 'Australia''s company register, read from a weekly index of the Australian Securities and Investments Commission''s open company extract: name, ACN (ARBN for a foreign company), type, class, sub-class, status, registration and deregistration dates, ABN and former names, with ASIC''s banned and disqualified organisations register joined on the ACN. The open data carries no officers, shareholders or beneficial owners; deregistered companies are kept for one year.'
resource: https://data.gov.au/data/dataset/asic-companies
tags: [cdd, national-register, CC-BY-3.0-AU, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:30:39Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://data.gov.au/data/dataset/asic-companies
  title: ASIC company register
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/asic_companies.py
  title: OpenCheck asic_companies adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:30:39Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: asic_companies
license: CC-BY-3.0-AU
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Australia's company register, read from a weekly index of the Australian Securities and Investments Commission's open company extract: name, ACN (ARBN for a foreign company), type, class, sub-class, status, registration and deregistration dates, ABN and former names, with ASIC's banned and disqualified organisations register joined on the ACN. The open data carries no officers, shareholders or beneficial owners; deregistered companies are kept for one year. Official national company / beneficial ownership register.[^register]

- **Source id:** `asic_companies`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `au_acn`

# Licensing

- **Licence:** `CC-BY-3.0-AU` — Creative Commons Attribution 3.0 Australia
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Australian Securities and Investments Commission (ASIC) Company and Banned and Disqualified Organisations datasets, data.gov.au, used under CC BY 3.0 AU (https://creativecommons.org/licenses/by/3.0/au/). ASIC does not endorse OpenCheck or this use.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_asic_companies`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ASIC company register
[^adapter]: OpenCheck asic_companies adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
