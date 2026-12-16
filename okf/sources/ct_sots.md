---
type: Data Source
title: Connecticut Secretary of the State — Business Registry
description: 'Connecticut business records from the Secretary of the State''s registry on data.ct.gov, looked up by business ID: name, type, status, formation, recorded name changes, and the principals — officers and directors of a corporation, members or managers of an LLC, partners of an LLP — by name and role.'
resource: https://portal.ct.gov/sots/business-services/bulk-data-and-images
tags: [cdd, national-register, CT-Open-Data, commercial-yes]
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
  resource: https://portal.ct.gov/sots/business-services/bulk-data-and-images
  title: Connecticut Secretary of the State — Business Registry
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/ct_sots.py
  title: OpenCheck ct_sots adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://data.ct.gov/Business/Connecticut-Business-Registry-Business-Master/n7gp-d28j
  title: Connecticut open data (data.ct.gov; Public Domain)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: ct_sots
license: CT-Open-Data
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Connecticut business records from the Secretary of the State's registry on data.ct.gov, looked up by business ID: name, type, status, formation, recorded name changes, and the principals — officers and directors of a corporation, members or managers of an LLC, partners of an LLP — by name and role. Official national company / beneficial ownership register.[^register]

- **Source id:** `ct_sots`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `us_ct_business_id`

# Licensing

- **Licence:** `CT-Open-Data` — Connecticut open data (data.ct.gov; Public Domain)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Connecticut Business Registry — Business Master, Principals, Name Change History and Filing History datasets — Connecticut Secretary of the State, via data.ct.gov.
- data.ct.gov marks the three datasets OpenCheck reads Public Domain: Business Master, Principals and Name Change History. The Secretary of the State's Business Services team set the last two to Public Domain on 20 Nov 2026, in answer to OpenCheck's request to confirm their reuse terms. A fourth, Filing History, read for the History tab, carries no licence field; OpenCheck treats it as Public Domain like the other three (decided 20 Nov 2026). data.ct.gov's terms are disclaimers only. OpenCheck attributes the Secretary of the State anyway.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_ct_sots`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Connecticut Secretary of the State — Business Registry
[^adapter]: OpenCheck ct_sots adapter
[^licence]: Connecticut open data (data.ct.gov; Public Domain)
[^licence-matrix]: OpenCheck licensing compatibility matrix
