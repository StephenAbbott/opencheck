---
type: Data Source
title: Natural Resource Governance Institute (NRGI) National Oil Company Database
description: 'Comparable figures for 71 national oil companies, 2011–2025, from the Natural Resource Governance Institute: revenue, net income, assets, production, reserves, employees, transfers to government (royalties, income tax, dividends, bonuses, profit petroleum) and whether the reports were audited. The database names companies by a short name and carries no LEI; OpenCheck links 40 of them to LEIs through a hand-reviewed crosswalk. It publishes no ownership, and OpenCheck reads none into it. Edition: December 2025.'
resource: https://www.nationaloilcompanydata.org/
tags: [esg, aggregator, CC-BY-SA-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-10T15:30:57Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.nationaloilcompanydata.org/
  title: NRGI National Oil Company Database
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/nrgi_noc.py
  title: OpenCheck nrgi_noc adapter
  author: team:opencheck
  last_modified: 2026-12-10T15:30:57Z
- id: licence
  resource: https://creativecommons.org/licenses/by-sa/4.0/
  title: Creative Commons Attribution-ShareAlike 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: nrgi_noc
license: CC-BY-SA-4.0
commercial_use: 'yes'
category: esg
national_register: false
---

# Overview

Comparable figures for 71 national oil companies, 2011–2025, from the Natural Resource Governance Institute: revenue, net income, assets, production, reserves, employees, transfers to government (royalties, income tax, dividends, bonuses, profit petroleum) and whether the reports were audited. The database names companies by a short name and carries no LEI; OpenCheck links 40 of them to LEIs through a hand-reviewed crosswalk. It publishes no ownership, and OpenCheck reads none into it. Edition: December 2025. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `nrgi_noc`
- **Category:** esg (environmental, social & governance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC-BY-SA-4.0` — Creative Commons Attribution-ShareAlike 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** yes
- **Attribution line:** Source: Natural Resource Governance Institute, National Oil Company Database (nationaloilcompanydata.org), licensed under CC BY-SA 4.0. NRGI says the data is not intended for use in investment decisions.
- Commercial use permitted with attribution; adapted material must be shared under the same licence (share-alike).

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_nrgi_noc`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: NRGI National Oil Company Database
[^adapter]: OpenCheck nrgi_noc adapter
[^licence]: Creative Commons Attribution-ShareAlike 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
