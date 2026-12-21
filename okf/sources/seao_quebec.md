---
type: Data Source
title: SEAO — Système électronique d'appel d'offres, Québec public contracts
description: 'Contracts awarded by Québec public bodies — government departments and agencies, the education and health networks and municipalities — as published on the Système électronique d''appel d''offres (SEAO), from the Open Contracting Partnership''s Data Registry copy, rebuilt monthly. For a company (by its NEQ): its latest and largest awards with buyer, published value, procurement method and a link to the SEAO notice, plus totals since 2004. Awards won, not ownership. Sole proprietorships are left out.'
resource: https://www.donneesquebec.ca/recherche/dataset/systeme-electronique-dappel-doffres-seao
tags: [cdd, aggregator, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-15T10:04:34Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.donneesquebec.ca/recherche/dataset/systeme-electronique-dappel-doffres-seao
  title: SEAO — Québec public contracts
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/seao_quebec.py
  title: OpenCheck seao_quebec adapter
  author: team:opencheck
  last_modified: 2026-12-15T10:04:34Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: seao_quebec
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Contracts awarded by Québec public bodies — government departments and agencies, the education and health networks and municipalities — as published on the Système électronique d'appel d'offres (SEAO), from the Open Contracting Partnership's Data Registry copy, rebuilt monthly. For a company (by its NEQ): its latest and largest awards with buyer, published value, procurement method and a link to the SEAO notice, plus totals since 2004. Awards won, not ownership. Sole proprietorships are left out. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `seao_quebec`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from "Système électronique d'appel d'offres (SEAO)", published by the Secrétariat du Conseil du trésor on Données Québec under CC BY 4.0, via the Open Contracting Partnership's Data Registry. OpenCheck is not endorsed by the Gouvernement du Québec.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_seao_quebec`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: SEAO — Québec public contracts
[^adapter]: OpenCheck seao_quebec adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
