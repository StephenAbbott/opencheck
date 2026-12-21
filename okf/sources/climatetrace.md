---
type: Data Source
title: Global Energy Monitor / Climate TRACE
description: 'Global fossil-fuel asset ownership data (GEM) combined with satellite-derived emissions estimates (Climate TRACE). LEI resolution uses the GLEIF-certified GEM Entity ID mapping. Carries the Global Energy Ownership Tracker''s corporate-lifecycle records (from August 2026): dissolved and amalgamated entities with their successors, and joint-venture flags. Enables ESG and climate risk screening by LEI.'
resource: https://globalenergymonitor.org/
tags: [esg, aggregator, GEM-CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-07T12:44:40Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://globalenergymonitor.org/
  title: Global Energy Monitor / Climate TRACE
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/climatetrace.py
  title: OpenCheck climatetrace adapter
  author: team:opencheck
  last_modified: 2026-12-07T12:44:40Z
- id: licence
  resource: https://globalenergymonitor.org/creative-commons-license
  title: Creative Commons Attribution 4.0 International Public License (Global Energy Monitor)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: climatetrace
license: GEM-CC-BY-4.0
commercial_use: 'yes'
category: esg
national_register: false
---

# Overview

Global fossil-fuel asset ownership data (GEM) combined with satellite-derived emissions estimates (Climate TRACE). LEI resolution uses the GLEIF-certified GEM Entity ID mapping. Carries the Global Energy Ownership Tracker's corporate-lifecycle records (from August 2026): dissolved and amalgamated entities with their successors, and joint-venture flags. Enables ESG and climate risk screening by LEI. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `climatetrace`
- **Category:** esg (environmental, social & governance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `GEM-CC-BY-4.0` — Creative Commons Attribution 4.0 International Public License (Global Energy Monitor)[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Global Energy Monitor, CC BY 4.0 (https://globalenergymonitor.org/creative-commons-license). Climate TRACE, CC BY 4.0. GLEIF GEM Entity ID-to-LEI mapping, CC BY 4.0.
- Commercial use permitted with attribution to Global Energy Monitor.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_climatetrace`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Global Energy Monitor / Climate TRACE
[^adapter]: OpenCheck climatetrace adapter
[^licence]: Creative Commons Attribution 4.0 International Public License (Global Energy Monitor)
[^licence-matrix]: OpenCheck licensing compatibility matrix
