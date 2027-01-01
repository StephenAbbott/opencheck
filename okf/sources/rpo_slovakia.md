---
type: Data Source
title: RPO — Register of Legal Entities, Entrepreneurs and Public Authorities (Slovakia)
description: 'Slovak Register of Legal Persons (Register právnických osôb), operated by the Statistical Office of the Slovak Republic: name, registered address, dates of establishment and dissolution, and registration number, read from a daily index of the register''s bulk export, without sole traders. A number the index lacks is asked of the register''s API.'
resource: https://rpo.statistics.sk/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-30T18:55:18Z
verified:
- by: human:StephenAbbott
  at: 2027-01-01T00:00:00Z
stale_after: 2028-01-01T00:00:00Z
sources:
- id: register
  resource: https://rpo.statistics.sk/
  title: RPO Slovakia
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/rpo_slovakia.py
  title: OpenCheck rpo_slovakia adapter
  author: team:opencheck
  last_modified: 2026-12-30T18:55:18Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: rpo_slovakia
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Slovak Register of Legal Persons (Register právnických osôb), operated by the Statistical Office of the Slovak Republic: name, registered address, dates of establishment and dissolution, and registration number, read from a daily index of the register's bulk export, without sole traders. A number the index lacks is asked of the register's API. Official national company / beneficial ownership register.[^register]

- **Source id:** `rpo_slovakia`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `sk_ico`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Slovak Register of Legal Persons (RPO), published by the Statistical Office of the Slovak Republic (ŠÚ SR), CC BY 4.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_rpo_slovakia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: RPO Slovakia
[^adapter]: OpenCheck rpo_slovakia adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
