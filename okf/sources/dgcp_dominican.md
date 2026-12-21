---
type: Data Source
title: DGCP — Dirección General de Contrataciones Públicas (Dominican Republic public procurement)
description: Public contracts Dominican buying units awarded through the DGCP's Portal Transaccional, and the supplier's standing in the Registro de Proveedores del Estado (active, suspended, debarred), read live from the DGCP's open-data API (contracts from 2016). Matched on the RNC GLEIF files, or on the Registro Mercantil number through a weekly index of the DGCP's supplier file, with the name checked. Contracts won, not ownership.
resource: https://datosabiertos.dgcp.gob.do/api-dgcp/docs/index.html
tags: [cdd, aggregator, ODbL-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-15T08:22:31Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://datosabiertos.dgcp.gob.do/api-dgcp/docs/index.html
  title: DGCP — Dominican Republic public procurement
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/dgcp_dominican.py
  title: OpenCheck dgcp_dominican adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:22:31Z
- id: licence
  resource: https://opendatacommons.org/licenses/odbl/1-0/
  title: Open Data Commons Open Database License 1.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: dgcp_dominican
license: ODbL-1.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Public contracts Dominican buying units awarded through the DGCP's Portal Transaccional, and the supplier's standing in the Registro de Proveedores del Estado (active, suspended, debarred), read live from the DGCP's open-data API (contracts from 2016). Matched on the RNC GLEIF files, or on the Registro Mercantil number through a weekly index of the DGCP's supplier file, with the name checked. Contracts won, not ownership. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `dgcp_dominican`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `ODbL-1.0` — Open Data Commons Open Database License 1.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** yes
- **Attribution line:** Contains public procurement data from the Dirección General de Contrataciones Públicas (DGCP) of the Dominican Republic, made available under the Open Database License (ODbL) 1.0.
- Commercial use permitted with attribution; a database derived from it must be offered under the ODbL (share-alike).

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_dgcp_dominican`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: DGCP — Dominican Republic public procurement
[^adapter]: OpenCheck dgcp_dominican adapter
[^licence]: Open Data Commons Open Database License 1.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
