---
type: Data Source
title: Registro Único de Audiencias de Gestión de Intereses — Argentina's register of meetings to influence decisions
description: 'Argentina''s register of meetings held at someone''s request to influence a decision of a senior official of the national executive (Decreto 1172/2003), published by the Ministerio del Interior and read from a monthly index of its yearly files, 2004 onward: how many meetings a company was represented at, when, with which bodies, and the stated reason. People are counted, never named. Context only: a meeting is not ownership or control, and not a finding against the company.'
resource: https://datos.mininterior.gob.ar/dataset/registro-unico-de-audiencias-de-gestion-de-intereses
tags: [cdd, aggregator, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-20T22:27:19Z
verified:
- by: human:StephenAbbott
  at: 2026-12-20T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-28T18:07:57Z
stale_after: 2027-12-20T00:00:00Z
sources:
- id: register
  resource: https://datos.mininterior.gob.ar/dataset/registro-unico-de-audiencias-de-gestion-de-intereses
  title: Registro Único de Audiencias de Gestión de Intereses (Argentina)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/audiencias_argentina.py
  title: OpenCheck audiencias_argentina adapter
  author: team:opencheck
  last_modified: 2026-12-20T22:27:19Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: audiencias_argentina
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Argentina's register of meetings held at someone's request to influence a decision of a senior official of the national executive (Decreto 1172/2003), published by the Ministerio del Interior and read from a monthly index of its yearly files, 2004 onward: how many meetings a company was represented at, when, with which bodies, and the stated reason. People are counted, never named. Context only: a meeting is not ownership or control, and not a finding against the company. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `audiencias_argentina`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no
- **Lookup keys (LEI-anchored dispatch):** `ar_cuit`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Registro Único de Audiencias de Gestión de Intereses, Ministerio del Interior (datos.mininterior.gob.ar), CC BY 4.0; the date of the files read is on each statement.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_audiencias_argentina`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Registro Único de Audiencias de Gestión de Intereses (Argentina)
[^adapter]: OpenCheck audiencias_argentina adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
