---
type: Data Source
title: Colombia RUES — Registro Único Empresarial y Social, chambers of commerce (Confecámaras)
description: 'Colombian company records from the Registro Único Empresarial y Social (RUES), the joined mercantile registers of Colombia''s chambers of commerce, looked up by NIT: name, legal form, status, registration and renewal dates, the chamber and matrícula, and the legal representative named on the record.'
resource: https://www.datos.gov.co/Comercio-Industria-y-Turismo/Personas-Naturales-Personas-Jur-dicas-y-Entidades-/c82u-588k
tags: [cdd, national-register, CC-BY-SA-4.0, commercial-yes]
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
  resource: https://www.datos.gov.co/Comercio-Industria-y-Turismo/Personas-Naturales-Personas-Jur-dicas-y-Entidades-/c82u-588k
  title: Colombia RUES — chambers of commerce (Confecámaras)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/rues_colombia.py
  title: OpenCheck rues_colombia adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://creativecommons.org/licenses/by-sa/4.0/
  title: Creative Commons Attribution-ShareAlike 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: rues_colombia
license: CC-BY-SA-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Colombian company records from the Registro Único Empresarial y Social (RUES), the joined mercantile registers of Colombia's chambers of commerce, looked up by NIT: name, legal form, status, registration and renewal dates, the chamber and matrícula, and the legal representative named on the record. Official national company / beneficial ownership register.[^register]

- **Source id:** `rues_colombia`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `co_rues`

# Licensing

- **Licence:** `CC-BY-SA-4.0` — Creative Commons Attribution-ShareAlike 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** yes
- **Attribution line:** Personas Naturales, Personas Jurídicas y Entidades Sin Ánimo de Lucro — Confecámaras, Registro Único Empresarial y Social (RUES), via datos.gov.co, licensed under CC BY-SA 4.0.
- Commercial use permitted with attribution; adapted material must be shared under the same licence (share-alike).

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_rues_colombia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Colombia RUES — chambers of commerce (Confecámaras)
[^adapter]: OpenCheck rues_colombia adapter
[^licence]: Creative Commons Attribution-ShareAlike 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
