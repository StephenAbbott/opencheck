---
type: "Data Source"
title: "BORME \u2014 Bolet\u00edn Oficial del Registro Mercantil (Spain)"
description: "Spain's gazette of the acts its Registros Mercantiles inscribe, read from an index of every Section A act published since 1 January 2020: company formations, officers appointed and removed, the sole shareholder of a single-member company, renames, moves, dissolutions and extinctions. Officers are what the acts add up to, not a register extract; no shareholders beyond a sole shareholder and no beneficial owners."
resource: "https://www.boe.es/diario_borme/"
tags: ["cdd", "national-register", "BOE-Reuse-2024", "commercial-yes"]
timestamp: "2026-12-04"
source_id: "borme"
license: "BOE-Reuse-2024"
commercial_use: "yes"
category: "cdd"
national_register: true
---

# Overview

Spain's gazette of the acts its Registros Mercantiles inscribe, read from an index of every Section A act published since 1 January 2020: company formations, officers appointed and removed, the sole shareholder of a single-member company, renames, moves, dissolutions and extinctions. Officers are what the acts add up to, not a register extract; no shareholders beyond a sole shareholder and no beneficial owners. Official national company / beneficial ownership register.

- **Source id:** `borme`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `es_registration`

# Licensing

- **Licence:** `BOE-Reuse-2024` — BOE reuse conditions (Resolución de 27 de junio de 2024)
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Basado en datos de la Agencia Estatal Boletín Oficial del Estado (https://www.boe.es), BORME Sección Primera, under the BOE reuse conditions of 27 June 2024. OpenCheck's reading of the acts; only the signed PDF is official, and the BOE does not sponsor this reuse.
- Commercial reuse permitted, crediting the Agencia Estatal Boletín Oficial del Estado and stating the update date; the reuse must not suggest BOE sponsorship and must comply with data-protection law.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_borme`). Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

# Citations

- https://www.boe.es/diario_borme/
