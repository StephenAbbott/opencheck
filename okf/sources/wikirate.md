---
type: Data Source
title: Wikirate
description: Open, collaboratively-researched corporate ESG metric answers (environment, human rights, supply chains, governance) from designers such as the World Benchmarking Alliance and Net Zero Tracker. GODIN member; publishes LEI, Wikidata, OpenCorporates and other identifiers.
resource: https://wikirate.org/
tags: [esg, aggregator, CC-BY-4.0, commercial-yes]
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
  resource: https://wikirate.org/
  title: Wikirate
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/wikirate.py
  title: OpenCheck wikirate adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: wikirate
license: CC-BY-4.0
commercial_use: 'yes'
category: esg
national_register: false
---

# Overview

Open, collaboratively-researched corporate ESG metric answers (environment, human rights, supply chains, governance) from designers such as the World Benchmarking Alliance and Net Zero Tracker. GODIN member; publishes LEI, Wikidata, OpenCorporates and other identifiers. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `wikirate`
- **Category:** esg (environmental, social & governance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** no


# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Wikirate.org, licensed under CC BY 4.0
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_wikirate`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Wikirate
[^adapter]: OpenCheck wikirate adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
