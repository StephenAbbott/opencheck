---
type: Data Source
title: OECE — Organismo Especializado para las Contrataciones Públicas Eficientes, Registro Nacional de Proveedores (Peru)
description: 'The partners and shareholders, legal representatives and governing-body members that each supplier to the Peruvian state declares to the Registro Nacional de Proveedores, kept by OECE (formerly OSCE) and published monthly as open data. A supplier''s self-declaration to a procurement regulator, not a company or beneficial ownership register: no percentages, no supplier name or status, and no document numbers of people (OpenCheck never stores them).'
resource: https://www.gob.pe/oece
tags: [cdd, national-register, ODC-BY-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-04T17:05:13Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.gob.pe/oece
  title: OECE — Registro Nacional de Proveedores, declared legal make-up of suppliers (Peru)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/oece_rnp.py
  title: OpenCheck oece_rnp adapter
  author: team:opencheck
  last_modified: 2026-12-04T17:05:13Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: oece_rnp
license: ODC-BY-1.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

The partners and shareholders, legal representatives and governing-body members that each supplier to the Peruvian state declares to the Registro Nacional de Proveedores, kept by OECE (formerly OSCE) and published monthly as open data. A supplier's self-declaration to a procurement regulator, not a company or beneficial ownership register: no percentages, no supplier name or status, and no document numbers of people (OpenCheck never stores them). Official national company / beneficial ownership register.[^register]

- **Source id:** `oece_rnp`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `pe_ruc`

# Licensing

- **Licence:** `ODC-BY-1.0` — ODC-BY-1.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the Registro Nacional de Proveedores (Personas declaradas en la conformación jurídica de proveedores), Organismo Especializado para las Contrataciones Públicas Eficientes (OECE), Peru, published under the Open Data Commons Attribution License. OpenCheck removes every person's document number and decides from the name and document whether a member is a person or a company.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_oece_rnp`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: OECE — Registro Nacional de Proveedores, declared legal make-up of suppliers (Peru)
[^adapter]: OpenCheck oece_rnp adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
