---
type: Data Source
title: UK Companies House
description: Legal and beneficial ownership information from the UK corporate registry.
resource: https://find-and-update.company-information.service.gov.uk/
tags: [cdd, national-register, Crown-Copyright, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-28T15:54:55Z
verified:
- by: human:StephenAbbott
  at: 2026-12-29T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-28T18:07:57Z
stale_after: 2027-12-29T00:00:00Z
sources:
- id: register
  resource: https://find-and-update.company-information.service.gov.uk/
  title: UK Companies House
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/companies_house.py
  title: OpenCheck companies_house adapter
  author: team:opencheck
  last_modified: 2026-12-28T15:54:55Z
- id: licence
  resource: https://www.gov.uk/government/publications/companies-house-accreditation-to-information-fair-traders-scheme/public-task-copyright-and-crown-copyright
  title: Crown copyright, Companies House
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: companies_house
license: Crown-Copyright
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

- **Licence:** `Crown-Copyright` — Crown copyright, Companies House[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Crown copyright, Companies House. Companies House imposes no rules or requirements on how the information on the public register is used (https://www.gov.uk/government/publications/companies-house-accreditation-to-information-fair-traders-scheme/public-task-copyright-and-crown-copyright).
- “Companies House imposes no rules or requirements on how the information on the public register is used.” Users take their own advice on third-party copyright and cannot reproduce the Crown insignia. OpenCheck attributes Companies House anyway (read 28 Dec 2026).

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_companies_house`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: UK Companies House
[^adapter]: OpenCheck companies_house adapter
[^licence]: Crown copyright, Companies House
[^licence-matrix]: OpenCheck licensing compatibility matrix
