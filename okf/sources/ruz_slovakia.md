---
type: Data Source
title: RÚZ — Register of Financial Statements (Slovakia)
description: 'Slovak Register of Financial Statements (Register účtovných závierok), published by the Ministry of Finance of the Slovak Republic: which financial statements and annual reports a company filed, with links to the filed documents.'
resource: https://www.registeruz.sk/
tags: [cdd, national-register, CC0-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T14:50:44Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.registeruz.sk/
  title: RÚZ Slovakia
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/ruz_slovakia.py
  title: OpenCheck ruz_slovakia adapter
  author: team:opencheck
  last_modified: 2026-12-01T14:50:44Z
- id: licence
  resource: https://creativecommons.org/publicdomain/zero/1.0/
  title: Creative Commons Zero v1.0 (public domain)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: ruz_slovakia
license: CC0-1.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Slovak Register of Financial Statements (Register účtovných závierok), published by the Ministry of Finance of the Slovak Republic: which financial statements and annual reports a company filed, with links to the filed documents. Official national company / beneficial ownership register.[^register]

- **Source id:** `ruz_slovakia`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `sk_ico`

# Licensing

- **Licence:** `CC0-1.0` — Creative Commons Zero v1.0 (public domain)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Contains data from the Register of Financial Statements (RÚZ), published by the Ministry of Finance of the Slovak Republic under CC0.
- Public-domain dedication; no restrictions, no attribution required.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_ruz_slovakia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: RÚZ Slovakia
[^adapter]: OpenCheck ruz_slovakia adapter
[^licence]: Creative Commons Zero v1.0 (public domain)
[^licence-matrix]: OpenCheck licensing compatibility matrix
