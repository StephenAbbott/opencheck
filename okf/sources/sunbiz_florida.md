---
type: Data Source
title: Florida Division of Corporations (Sunbiz)
description: 'Florida''s register of corporations, LLCs, limited partnerships and foreign qualifications, read from a quarterly index of the Division of Corporations'' bulk data: name, status with the dated event behind it, filing type, file date, FEI (EIN) number, principal address, registered agent, annual reports, former names and up to six officers. No shareholders or beneficial owners are published.'
resource: https://dos.fl.gov/sunbiz/
tags: [cdd, national-register, FL-Public-Records, commercial-yes]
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
  resource: https://dos.fl.gov/sunbiz/
  title: Florida Division of Corporations (Sunbiz)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/sunbiz_florida.py
  title: OpenCheck sunbiz_florida adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence
  resource: https://dos.fl.gov/sunbiz/other-services/data-downloads/
  title: Florida public records (Fla. Const. art. I §24; Fla. Stat. ch. 119)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: sunbiz_florida
license: FL-Public-Records
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Florida's register of corporations, LLCs, limited partnerships and foreign qualifications, read from a quarterly index of the Division of Corporations' bulk data: name, status with the dated event behind it, filing type, file date, FEI (EIN) number, principal address, registered agent, annual reports, former names and up to six officers. No shareholders or beneficial owners are published. Official national company / beneficial ownership register.[^register]

- **Source id:** `sunbiz_florida`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `us_fl_doc`

# Licensing

- **Licence:** `FL-Public-Records` — Florida public records (Fla. Const. art. I §24; Fla. Stat. ch. 119)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Contains information from the Florida Department of State, Division of Corporations (sunbiz.org) bulk data downloads — Florida public records.
- No licence is stated: the Division of Corporations offers its bulk data free “for informational purposes”, as is. Florida public records are open to anyone for any purpose, and an agency cannot assert copyright in them without statutory authority (Microdecisions, Inc. v. Skinner, 889 So.2d 871, Fla. 2d DCA 2004). OpenCheck attributes the Division anyway (recorded 29 Oct 2026).

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_sunbiz_florida`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Florida Division of Corporations (Sunbiz)
[^adapter]: OpenCheck sunbiz_florida adapter
[^licence]: Florida public records (Fla. Const. art. I §24; Fla. Stat. ch. 119)
[^licence-matrix]: OpenCheck licensing compatibility matrix
