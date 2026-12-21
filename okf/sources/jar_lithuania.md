---
type: Data Source
title: JAR — Lithuanian Register of Legal Entities
description: 'Lithuania''s Register of Legal Entities (JAR), kept by Registrų centras and published as daily open data: every registered and deregistered entity''s name, code, registered address, legal form, registration date, legal status and deregistration date. Read from a weekly index of the open data. The register withholds the names of sole proprietorships and partnerships; it publishes no officers or beneficial owners.'
resource: https://www.registrucentras.lt/jar/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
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
  resource: https://www.registrucentras.lt/jar/
  title: JAR — Lithuanian Register of Legal Entities
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/jar_lithuania.py
  title: OpenCheck jar_lithuania adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: jar_lithuania
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Lithuania's Register of Legal Entities (JAR), kept by Registrų centras and published as daily open data: every registered and deregistered entity's name, code, registered address, legal form, registration date, legal status and deregistration date. Read from a weekly index of the open data. The register withholds the names of sole proprietorships and partnerships; it publishes no officers or beneficial owners. Official national company / beneficial ownership register.[^register]

- **Source id:** `jar_lithuania`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `lt_code`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Lithuanian Register of Legal Entities (JAR), published by Registrų centras, available under CC BY 4.0. Source: registrucentras.lt.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_jar_lithuania`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: JAR — Lithuanian Register of Legal Entities
[^adapter]: OpenCheck jar_lithuania adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
