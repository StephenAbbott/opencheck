---
type: Data Source
title: ASP — Public Services Agency, State Register of Legal Entities (Moldova)
description: Moldova's State Register of Legal Entities (Registrul de stat al unităților de drept), published every week by the Agenția Servicii Publice as a full open-data snapshot on dataset.gov.md. Company name, IDNO, legal form, registration date, registered address and activity codes, directors with their filed role, and founders with their share of the capital. No beneficial owners; joint-stock companies publish no founders. Liquidated companies, sole traders and peasant farms are not indexed.
resource: https://www.asp.gov.md/
tags: [cdd, national-register, DATASET.GOV.MD-Reuse, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T11:47:52Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.asp.gov.md/
  title: ASP — State Register of Legal Entities (Moldova)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/asp_moldova.py
  title: OpenCheck asp_moldova adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence
  resource: https://dataset.gov.md/ro/about
  title: dataset.gov.md conditions for the reuse of public-sector information
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: asp_moldova
license: DATASET.GOV.MD-Reuse
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Moldova's State Register of Legal Entities (Registrul de stat al unităților de drept), published every week by the Agenția Servicii Publice as a full open-data snapshot on dataset.gov.md. Company name, IDNO, legal form, registration date, registered address and activity codes, directors with their filed role, and founders with their share of the capital. No beneficial owners; joint-stock companies publish no founders. Liquidated companies, sole traders and peasant farms are not indexed. Official national company / beneficial ownership register.[^register]

- **Source id:** `asp_moldova`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `md_idno`

# Licensing

- **Licence:** `DATASET.GOV.MD-Reuse` — dataset.gov.md conditions for the reuse of public-sector information[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the State Register of Legal Entities published by the Agenția Servicii Publice (Public Services Agency) of the Republic of Moldova on dataset.gov.md, reused under the portal's conditions for the reuse of public-sector information.
- No licence on the dataset itself. The Moldovan open data portal's reuse conditions let anyone reproduce, redistribute, adapt and exploit its published data commercially; attribution to the publishing authority is given.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_asp_moldova`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ASP — State Register of Legal Entities (Moldova)
[^adapter]: OpenCheck asp_moldova adapter
[^licence]: dataset.gov.md conditions for the reuse of public-sector information
[^licence-matrix]: OpenCheck licensing compatibility matrix
