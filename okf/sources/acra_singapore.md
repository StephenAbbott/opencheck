---
type: Data Source
title: Singapore ACRA — Accounting and Corporate Regulatory Authority
description: 'Singapore company data from ACRA''s registers on data.gov.sg, looked up by Unique Entity Number: name and former names, entity and company type, status, incorporation date and registered address.'
resource: https://data.gov.sg/collections/2/view
tags: [cdd, national-register, Singapore-OGL-1.0, commercial-yes]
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
  resource: https://data.gov.sg/collections/2/view
  title: Singapore ACRA — Accounting and Corporate Regulatory Authority
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/acra_singapore.py
  title: OpenCheck acra_singapore adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://data.gov.sg/open-data-licence
  title: Singapore Open Data Licence v1.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: acra_singapore
license: Singapore-OGL-1.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Singapore company data from ACRA's registers on data.gov.sg, looked up by Unique Entity Number: name and former names, entity and company type, status, incorporation date and registered address. Official national company / beneficial ownership register.[^register]

- **Source id:** `acra_singapore`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `sg_uen`

# Licensing

- **Licence:** `Singapore-OGL-1.0` — Singapore Open Data Licence v1.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from ACRA Information on Corporate Entities and Entities Registered with ACRA accessed from data.gov.sg, which is made available under the terms of the Singapore Open Data Licence version 1.0 https://data.gov.sg/open-data-licence (the date of access is each record's retrieval date).
- Commercial use permitted with the prescribed attribution statement. Grants no rights over personal data, and none to downstream sub-licensees, who take their own licence from data.gov.sg.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_acra_singapore`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Singapore ACRA — Accounting and Corporate Regulatory Authority
[^adapter]: OpenCheck acra_singapore adapter
[^licence]: Singapore Open Data Licence v1.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
