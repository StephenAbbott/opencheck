---
type: Data Source
title: INPI — Institut national de la propriété industrielle, Registre National des Entreprises (France)
description: French company data from the Registre National des Entreprises (RNE), operated by INPI, sourced via the SIREN number.
resource: https://registre-national-entreprises.inpi.fr/
tags: [cdd, national-register, Licence Ouverte / Open Licence 2.0, commercial-yes]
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
  resource: https://registre-national-entreprises.inpi.fr/
  title: INPI — Registre National des Entreprises
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/inpi.py
  title: OpenCheck inpi adapter
  author: team:opencheck
  last_modified: 2026-12-04T17:05:13Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: inpi
license: Licence Ouverte / Open Licence 2.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

French company data from the Registre National des Entreprises (RNE), operated by INPI, sourced via the SIREN number. Official national company / beneficial ownership register.[^register]

- **Source id:** `inpi`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `siren`

# Licensing

- **Licence:** `Licence Ouverte / Open Licence 2.0` — Licence Ouverte / Open Licence 2.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Registre National des Entreprises (RNE), INPI — Licence Ouverte / Open Licence 2.0.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_inpi`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: INPI — Registre National des Entreprises
[^adapter]: OpenCheck inpi adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
