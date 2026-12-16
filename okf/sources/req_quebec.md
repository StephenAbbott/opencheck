---
type: Data Source
title: Registre des entreprises du Québec
description: 'Quebec''s enterprise register, read from a twice-monthly index of the Registraire des entreprises'' open data: the NEQ, names (current, former and in another language), legal form, registration status, legal regime, constitution date and place, the bankruptcy and unanimous-shareholder-agreement flags, economic activity, head office, and merger, split and continuation records. The open data carries no directors, shareholders or beneficial owners, and no name or address of a sole proprietorship. Licensed for non-commercial use only (CC BY-NC-SA 4.0); it may lag the official register.'
resource: https://www.donneesquebec.ca/recherche/dataset/registre-des-entreprises
tags: [cdd, national-register, CC-BY-NC-SA-4.0, commercial-no]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-15T10:04:34Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.donneesquebec.ca/recherche/dataset/registre-des-entreprises
  title: Registre des entreprises du Québec
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/req_quebec.py
  title: OpenCheck req_quebec adapter
  author: team:opencheck
  last_modified: 2026-12-15T10:04:34Z
- id: licence
  resource: https://creativecommons.org/licenses/by-nc-sa/4.0/
  title: Creative Commons Attribution-NonCommercial-ShareAlike 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: req_quebec
license: CC-BY-NC-SA-4.0
commercial_use: 'no'
category: cdd
national_register: true
---

# Overview

Quebec's enterprise register, read from a twice-monthly index of the Registraire des entreprises' open data: the NEQ, names (current, former and in another language), legal form, registration status, legal regime, constitution date and place, the bankruptcy and unanimous-shareholder-agreement flags, economic activity, head office, and merger, split and continuation records. The open data carries no directors, shareholders or beneficial owners, and no name or address of a sole proprietorship. Licensed for non-commercial use only (CC BY-NC-SA 4.0); it may lag the official register. Official national company / beneficial ownership register.[^register]

- **Source id:** `req_quebec`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `ca_qc_neq`

# Licensing

- **Licence:** `CC-BY-NC-SA-4.0` — Creative Commons Attribution-NonCommercial-ShareAlike 4.0[^licence]
- **Commercial use:** no · **Attribution:** required · **Share-alike:** yes
- **Attribution line:** Contains data from the Registre des entreprises open data of the Registraire des entreprises du Québec (Données Québec), used under CC BY-NC-SA 4.0 (https://creativecommons.org/licenses/by-nc-sa/4.0/). The open data may lag the official register at Québec.ca; the Registraire des entreprises does not endorse OpenCheck or this use.
- NON-COMMERCIAL only; derivatives must be shared under the same licence.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_req_quebec`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Registre des entreprises du Québec
[^adapter]: OpenCheck req_quebec adapter
[^licence]: Creative Commons Attribution-NonCommercial-ShareAlike 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
