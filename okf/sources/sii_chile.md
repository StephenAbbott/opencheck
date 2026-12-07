---
type: "Data Source"
title: "SII company lists and Registro de Empresas y Sociedades (Chile)"
description: "The legal persons the Servicio de Impuestos Internos lists (name, legal form, t\u00e9rmino de giro), the partners each company reports to the SII for tax \u2014 corporate partners by RUT with their percentage, natural persons aggregated and unnamed \u2014 and the constitutions in the Ministry of Economy's Registro de Empresas y Sociedades. Tax records, not a beneficial ownership register. The SII publishes no licence for its lists."
resource: "https://www.sii.cl/"
tags: ["cdd", "national-register", "SII-Public-Information", "commercial-conditional"]
timestamp: "2026-12-07"
source_id: "sii_chile"
license: "SII-Public-Information"
commercial_use: "conditional"
category: "cdd"
national_register: true
---

# Overview

The legal persons the Servicio de Impuestos Internos lists (name, legal form, término de giro), the partners each company reports to the SII for tax — corporate partners by RUT with their percentage, natural persons aggregated and unnamed — and the constitutions in the Ministry of Economy's Registro de Empresas y Sociedades. Tax records, not a beneficial ownership register. The SII publishes no licence for its lists. Official national company / beneficial ownership register.

- **Source id:** `sii_chile`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `cl_rut`

# Licensing

- **Licence:** `SII-Public-Information` — SII published lists (public information, no licence) with the RES (CC BY 4.0)
- **Commercial use:** conditional · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the Servicio de Impuestos Internos (SII), Chile: Nómina de personas jurídicas and Composición de sociedades, published on sii.cl as public information, with no licence stated (SII website terms §4: personal, non-commercial reproduction with attribution). Contains information from the Registro de Empresas y Sociedades, Ministerio de Economía, Fomento y Turismo, published on datos.gob.cl under CC BY 4.0. OpenCheck leaves out entities without legal personality and every RUT that is not a legal person's.
- The Registro de Empresas y Sociedades part is CC BY 4.0. The SII publishes no licence for its company lists: asked, it called them public information (Res. Ex. LTNot 0032917, 7 Dec 2026) without addressing reuse, and its website terms (§4) allow reproduction with attribution for personal, non-commercial use only. Verify before commercial reuse or redistribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_sii_chile`). Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

# Citations

- https://www.sii.cl/
