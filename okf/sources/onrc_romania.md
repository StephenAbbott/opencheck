---
type: Data Source
title: ONRC — Oficiul Național al Registrului Comerțului (Romania)
description: 'Romanian Trade Register, published as a monthly open-data dump on data.gov.ro. Carries the company, its registration number in both of the register''s formats, legal form, registered office, status, and its legal representatives with their filed roles and dates of birth. No beneficial ownership: shareholders remain behind the paid certificate.'
resource: https://www.onrc.ro/
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T11:47:52Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.onrc.ro/
  title: ONRC — Oficiul Național al Registrului Comerțului (Romania)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/onrc_romania.py
  title: OpenCheck onrc_romania adapter
  author: team:opencheck
  last_modified: 2026-12-01T11:47:52Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: onrc_romania
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Romanian Trade Register, published as a monthly open-data dump on data.gov.ro. Carries the company, its registration number in both of the register's formats, legal form, registered office, status, and its legal representatives with their filed roles and dates of birth. No beneficial ownership: shareholders remain behind the paid certificate. Official national company / beneficial ownership register.[^register]

- **Source id:** `onrc_romania`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `ro_fiscal_or_reg_id`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information from the National Trade Register Office (Oficiul Național al Registrului Comerțului), published on data.gov.ro under a Creative Commons Attribution 4.0 licence.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_onrc_romania`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: ONRC — Oficiul Național al Registrului Comerțului (Romania)
[^adapter]: OpenCheck onrc_romania adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
