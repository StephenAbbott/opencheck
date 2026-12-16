---
type: Data Source
title: DLCP — Department of Licensing and Consumer Protection Corporations Division (Washington, DC)
description: 'Washington DC company registrations from DLCP''s Corporations Division, looked up by file number: name, status, entity type, address, registered agent, trade names, and the owners and controllers filed on the biennial report under D.C. Code § 29-102.11(a)(6).'
resource: https://opendata.dc.gov/datasets/DCGIS::beneficial-owners/about
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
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
  resource: https://opendata.dc.gov/datasets/DCGIS::beneficial-owners/about
  title: DLCP — Department of Licensing and Consumer Protection Corporations Division (Washington, DC)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/dlcp_dc.py
  title: OpenCheck dlcp_dc adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: dlcp_dc
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Washington DC company registrations from DLCP's Corporations Division, looked up by file number: name, status, entity type, address, registered agent, trade names, and the owners and controllers filed on the biennial report under D.C. Code § 29-102.11(a)(6). Official national company / beneficial ownership register.[^register]

- **Source id:** `dlcp_dc`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `us_dc_file_number`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Corporate Registration, Trade Name and Beneficial Owners data © District of Columbia (Department of Licensing and Consumer Protection / Office of the Chief Technology Officer), via opendata.dc.gov, licensed under Creative Commons Attribution 4.0 https://creativecommons.org/licenses/by/4.0/
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_dlcp_dc`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: DLCP — Department of Licensing and Consumer Protection Corporations Division (Washington, DC)
[^adapter]: OpenCheck dlcp_dc adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
