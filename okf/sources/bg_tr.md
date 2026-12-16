---
type: Data Source
title: Commercial Register — Bulgaria (Registry Agency)
description: 'Bulgaria''s Commercial Register and Register of Non-Profit Legal Entities, kept by the Registry Agency and published as daily open data: name, legal form, seat, capital, managers, boards, partners, sole owners, procurators, liquidators and beneficial owners. Read from an index of every entry made since 1 January 2021 — a field not changed since then is not in the open data.'
resource: https://portal.registryagency.bg/CR/
tags: [cdd, national-register, CC0-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T11:47:52Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://portal.registryagency.bg/CR/
  title: Commercial Register — Bulgaria (Registry Agency)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/bg_tr.py
  title: OpenCheck bg_tr adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence
  resource: https://creativecommons.org/publicdomain/zero/1.0/
  title: Creative Commons Zero v1.0 (public domain)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: bg_tr
license: CC0-1.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Bulgaria's Commercial Register and Register of Non-Profit Legal Entities, kept by the Registry Agency and published as daily open data: name, legal form, seat, capital, managers, boards, partners, sole owners, procurators, liquidators and beneficial owners. Read from an index of every entry made since 1 January 2021 — a field not changed since then is not in the open data. Official national company / beneficial ownership register.[^register]

- **Source id:** `bg_tr`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `bg_eik`

# Licensing

- **Licence:** `CC0-1.0` — Creative Commons Zero v1.0 (public domain)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Contains data from the Commercial Register and Register of Non-Profit Legal Entities, published by the Registry Agency of Bulgaria (Агенция по вписванията) on data.egov.bg under CC0.
- Public-domain dedication; no restrictions, no attribution required.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_bg_tr`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Commercial Register — Bulgaria (Registry Agency)
[^adapter]: OpenCheck bg_tr adapter
[^licence]: Creative Commons Zero v1.0 (public domain)
[^licence-matrix]: OpenCheck licensing compatibility matrix
