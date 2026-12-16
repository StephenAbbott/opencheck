---
type: Data Source
title: SII — Servicio de Impuestos Internos company lists and Registro de Empresas y Sociedades (Chile)
description: The legal persons the Servicio de Impuestos Internos lists (name, legal form, término de giro), the partners each company reports to the SII for tax — corporate partners by RUT with their percentage, natural persons aggregated and unnamed — and the constitutions in the Ministry of Economy's Registro de Empresas y Sociedades. Tax records, not a beneficial ownership register. The SII publishes no licence for its lists.
resource: https://www.sii.cl/
tags: [cdd, national-register, SII-Public-Information, commercial-conditional]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-07T23:27:12Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.sii.cl/
  title: SII company lists and Registro de Empresas y Sociedades (Chile)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/sii_chile.py
  title: OpenCheck sii_chile adapter
  author: team:opencheck
  last_modified: 2026-12-07T23:27:12Z
- id: licence
  resource: https://www.sii.cl/sobre_el_sii/terminos_sitio_web.html
  title: SII published lists (public information, no licence) with the RES (CC BY 4.0)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: sii_chile
license: SII-Public-Information
commercial_use: conditional
category: cdd
national_register: true
---

# Overview

The legal persons the Servicio de Impuestos Internos lists (name, legal form, término de giro), the partners each company reports to the SII for tax — corporate partners by RUT with their percentage, natural persons aggregated and unnamed — and the constitutions in the Ministry of Economy's Registro de Empresas y Sociedades. Tax records, not a beneficial ownership register. The SII publishes no licence for its lists. Official national company / beneficial ownership register.[^register]

- **Source id:** `sii_chile`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `cl_rut`

# Licensing

- **Licence:** `SII-Public-Information` — SII published lists (public information, no licence) with the RES (CC BY 4.0)[^licence]
- **Commercial use:** conditional · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the Servicio de Impuestos Internos (SII), Chile: Nómina de personas jurídicas and Composición de sociedades, published on sii.cl as public information, with no licence stated (SII website terms §4: personal, non-commercial reproduction with attribution). Contains information from the Registro de Empresas y Sociedades, Ministerio de Economía, Fomento y Turismo, published on datos.gob.cl under CC BY 4.0. OpenCheck leaves out entities without legal personality and every RUT that is not a legal person's.
- The Registro de Empresas y Sociedades part is CC BY 4.0. The SII publishes no licence for its company lists: asked, it called them public information (Res. Ex. LTNot 0032917, 7 Dec 2026) without addressing reuse, and its website terms (§4) allow reproduction with attribution for personal, non-commercial use only. Verify before commercial reuse or redistribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_sii_chile`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: SII company lists and Registro de Empresas y Sociedades (Chile)
[^adapter]: OpenCheck sii_chile adapter
[^licence]: SII published lists (public information, no licence) with the RES (CC BY 4.0)
[^licence-matrix]: OpenCheck licensing compatibility matrix
