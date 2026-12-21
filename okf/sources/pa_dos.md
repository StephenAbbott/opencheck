---
type: Data Source
title: Pennsylvania Department of State — registered businesses
description: 'Pennsylvania business registrations from the Department of State''s list of active registrations on data.pa.gov, looked up by filing number: name, type of registration, creation date, registered address, and the governors and officers listed, by name and title. The list publishes no status and no owners.'
resource: https://data.pa.gov/Licenses-Certificates/Registered-Businesses-in-PA-Current-by-County-Depa/xvd7-5r2c
tags: [cdd, national-register, PA-Open-Data, commercial-yes]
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
  resource: https://data.pa.gov/Licenses-Certificates/Registered-Businesses-in-PA-Current-by-County-Depa/xvd7-5r2c
  title: Pennsylvania Department of State — registered businesses
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/pa_dos.py
  title: OpenCheck pa_dos adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://data.pa.gov/data-policy
  title: data.pa.gov Data Policy (Public Domain U.S. Government)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: pa_dos
license: PA-Open-Data
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Pennsylvania business registrations from the Department of State's list of active registrations on data.pa.gov, looked up by filing number: name, type of registration, creation date, registered address, and the governors and officers listed, by name and title. The list publishes no status and no owners. Official national company / beneficial ownership register.[^register]

- **Source id:** `pa_dos`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `us_pa_filing_number`

# Licensing

- **Licence:** `PA-Open-Data` — data.pa.gov Data Policy (Public Domain U.S. Government)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Data retrieved from data.pa.gov — Pennsylvania Department of State, Registered Businesses in PA Current by County.
- “Data sets available through data.pa.gov are offered free and without restriction”, as is; the dataset's metadata names the licence Public Domain U.S. Government. Credit is requested, “while not required”. OpenCheck attributes the Department of State anyway (read 12 Nov 2026).

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_pa_dos`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Pennsylvania Department of State — registered businesses
[^adapter]: OpenCheck pa_dos adapter
[^licence]: data.pa.gov Data Policy (Public Domain U.S. Government)
[^licence-matrix]: OpenCheck licensing compatibility matrix
