---
type: Data Source
title: EveryPolitician
description: EveryPolitician is a global database of political office-holders, from rulers, law-makers to judges and more.
resource: https://everypolitician.org/
tags: [cdd, aggregator, CC-BY-NC-4.0, commercial-no]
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
  resource: https://everypolitician.org/
  title: EveryPolitician
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/everypolitician.py
  title: OpenCheck everypolitician adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://creativecommons.org/licenses/by-nc/4.0/
  title: Creative Commons Attribution-NonCommercial 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: everypolitician
license: CC-BY-NC-4.0
commercial_use: 'no'
category: cdd
national_register: false
---

# Overview

EveryPolitician is a global database of political office-holders, from rulers, law-makers to judges and more. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `everypolitician`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** person
- **Requires API key:** yes
- **National register:** no


# Licensing

- **Licence:** `CC-BY-NC-4.0` — Creative Commons Attribution-NonCommercial 4.0[^licence]
- **Commercial use:** no · **Attribution:** required · **Share-alike:** no
- **Attribution line:** EveryPolitician data, served via the OpenSanctions PEPs dataset. Licensed CC BY-NC 4.0.
- NON-COMMERCIAL only; attribution required; no commercial re-use.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_everypolitician`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: EveryPolitician
[^adapter]: OpenCheck everypolitician adapter
[^licence]: Creative Commons Attribution-NonCommercial 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
