---
type: Data Source
title: UK Companies House
description: Legal and beneficial ownership information from the UK corporate registry.
resource: https://find-and-update.company-information.service.gov.uk/
tags: [cdd, national-register, OGL-3.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T13:43:30Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://find-and-update.company-information.service.gov.uk/
  title: UK Companies House
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/companies_house.py
  title: OpenCheck companies_house adapter
  author: team:opencheck
  last_modified: 2026-12-01T13:43:30Z
- id: licence
  resource: https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/
  title: UK Open Government Licence v3.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: companies_house
license: OGL-3.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Legal and beneficial ownership information from the UK corporate registry. Official national company / beneficial ownership register.[^register]

- **Source id:** `companies_house`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity, person
- **Requires API key:** yes
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `gb_coh`

# Licensing

- **Licence:** `OGL-3.0` — UK Open Government Licence v3.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains public sector information licensed under the Open Government Licence v3.0 (Companies House).
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_companies_house`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: UK Companies House
[^adapter]: OpenCheck companies_house adapter
[^licence]: UK Open Government Licence v3.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
