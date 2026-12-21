---
type: Data Source
title: Charity Commission for England and Wales — Register of Charities
description: 'The register of charities in England and Wales, read from a daily index of the Charity Commission''s full register extract: name, type, registration and removal, reporting status, the company number of a charitable company, working and previous names, asset transfers, the Commission''s regulatory reports, and the current trustees. Charities have no owners; trustees are listed as board members.'
resource: https://register-of-charities.charitycommission.gov.uk/
tags: [cdd, national-register, OGL-3.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T11:47:52Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://register-of-charities.charitycommission.gov.uk/
  title: Charity Commission for England and Wales — Register of Charities
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/ccew.py
  title: OpenCheck ccew adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence
  resource: https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/
  title: UK Open Government Licence v3.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: ccew
license: OGL-3.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

The register of charities in England and Wales, read from a daily index of the Charity Commission's full register extract: name, type, registration and removal, reporting status, the company number of a charitable company, working and previous names, asset transfers, the Commission's regulatory reports, and the current trustees. Charities have no owners; trustees are listed as board members. Official national company / beneficial ownership register.[^register]

- **Source id:** `ccew`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `gb_chc`

# Licensing

- **Licence:** `OGL-3.0` — UK Open Government Licence v3.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains public sector information from the Register of Charities, Charity Commission for England and Wales, licensed under the Open Government Licence v3.0 (https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/).
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_ccew`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Charity Commission for England and Wales — Register of Charities
[^adapter]: OpenCheck ccew adapter
[^licence]: UK Open Government Licence v3.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
