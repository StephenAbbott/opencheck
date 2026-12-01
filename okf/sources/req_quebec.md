---
type: "Data Source"
title: "Registre des entreprises du Qu\u00e9bec"
description: "Quebec's enterprise register, read from a twice-monthly index of the Registraire des entreprises' open data: the NEQ, names (current, former and in another language), legal form, registration status, legal regime, constitution date and place, the bankruptcy and unanimous-shareholder-agreement flags, economic activity, head office, and merger, split and continuation records. The open data carries no directors, shareholders or beneficial owners, and no name or address of a sole proprietorship. Licensed for non-commercial use only (CC BY-NC-SA 4.0); it may lag the official register."
resource: "https://www.donneesquebec.ca/recherche/dataset/registre-des-entreprises"
tags: ["cdd", "national-register", "CC-BY-NC-SA-4.0", "commercial-no"]
timestamp: "2026-12-01"
source_id: "req_quebec"
license: "CC-BY-NC-SA-4.0"
commercial_use: "no"
category: "cdd"
national_register: true
---

# Overview

Quebec's enterprise register, read from a twice-monthly index of the Registraire des entreprises' open data: the NEQ, names (current, former and in another language), legal form, registration status, legal regime, constitution date and place, the bankruptcy and unanimous-shareholder-agreement flags, economic activity, head office, and merger, split and continuation records. The open data carries no directors, shareholders or beneficial owners, and no name or address of a sole proprietorship. Licensed for non-commercial use only (CC BY-NC-SA 4.0); it may lag the official register. Official national company / beneficial-ownership register.

- **Source id:** `req_quebec`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `ca_qc_neq`

# Licensing

- **Licence:** `CC-BY-NC-SA-4.0` — Creative Commons Attribution-NonCommercial-ShareAlike 4.0
- **Commercial use:** no · **Attribution:** required · **Share-alike:** yes
- **Attribution line:** Contains data from the Registre des entreprises open data of the Registraire des entreprises du Québec (Données Québec), used under CC BY-NC-SA 4.0 (https://creativecommons.org/licenses/by-nc-sa/4.0/). The open data may lag the official register at Québec.ca; the Registraire des entreprises does not endorse OpenCheck or this use.
- NON-COMMERCIAL only; derivatives must be shared under the same licence.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_req_quebec`). Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

# Citations

- https://www.donneesquebec.ca/recherche/dataset/registre-des-entreprises
