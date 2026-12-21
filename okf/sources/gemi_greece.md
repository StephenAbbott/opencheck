---
type: Data Source
title: ΓΕΜΗ — Greek General Commercial Registry
description: Greek company data from the General Commercial Registry (ΓΕΜΗ) Open Data API (ODC-BY-1.0). Provides entity details — name, ΑΦΜ, legal form, status, registered office and incorporation date — together with board members and, for private companies and partnerships, partners with their percentage holdings.
resource: https://www.businessregistry.gr/
tags: [cdd, national-register, ODC-BY-1.0, commercial-yes]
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
  resource: https://www.businessregistry.gr/
  title: ΓΕΜΗ — Greek General Commercial Registry
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/gemi_greece.py
  title: OpenCheck gemi_greece adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: gemi_greece
license: ODC-BY-1.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Greek company data from the General Commercial Registry (ΓΕΜΗ) Open Data API (ODC-BY-1.0). Provides entity details — name, ΑΦΜ, legal form, status, registered office and incorporation date — together with board members and, for private companies and partnerships, partners with their percentage holdings. Official national company / beneficial ownership register.[^register]

- **Source id:** `gemi_greece`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `gr_argemi`

# Licensing

- **Licence:** `ODC-BY-1.0` — ODC-BY-1.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Greek General Commercial Registry (ΓΕΜΗ), published by the Κεντρική Υπηρεσία ΓΕΜΗ / Κεντρική Ένωση Επιμελητηρίων Ελλάδος under ODC-BY-1.0 via opendata.businessportal.gr.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_gemi_greece`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ΓΕΜΗ — Greek General Commercial Registry
[^adapter]: OpenCheck gemi_greece adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
