---
type: Data Source
title: FINTRAC — the Financial Transactions and Reports Analysis Centre of Canada's registry of money services businesses
description: 'Canada''s registry of money services businesses — foreign exchange, money transfers, virtual currency, cheque cashing, money orders, crowdfunding and payment services — kept by FINTRAC, Canada''s financial intelligence unit, read from a weekly index of the whole file: for a company, by its jurisdiction and incorporation number, each registration, its status (registered, expired, ceased or revoked), its dates and the services. No name matching, so a foreign MSB or a registration with no Canadian incorporation number has no card. A revocation is a supervisor''s action the registry does not explain; it is stated as context, not a finding.'
resource: https://open.canada.ca/data/en/dataset/8beacccf-3b54-4d12-9cf7-24e2ada90a83
tags: [cdd, aggregator, OGL-Canada-2.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-21T18:58:24Z
verified:
- by: human:StephenAbbott
  at: 2026-12-21T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-28T18:07:57Z
stale_after: 2027-12-21T00:00:00Z
sources:
- id: register
  resource: https://open.canada.ca/data/en/dataset/8beacccf-3b54-4d12-9cf7-24e2ada90a83
  title: FINTRAC Money Services Business registry (Canada)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/fintrac_msb.py
  title: OpenCheck fintrac_msb adapter
  author: team:opencheck
  last_modified: 2026-12-21T18:58:24Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: fintrac_msb
license: OGL-Canada-2.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Canada's registry of money services businesses — foreign exchange, money transfers, virtual currency, cheque cashing, money orders, crowdfunding and payment services — kept by FINTRAC, Canada's financial intelligence unit, read from a weekly index of the whole file: for a company, by its jurisdiction and incorporation number, each registration, its status (registered, expired, ceased or revoked), its dates and the services. No name matching, so a foreign MSB or a registration with no Canadian incorporation number has no card. A revocation is a supervisor's action the registry does not explain; it is stated as context, not a finding. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `fintrac_msb`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no
- **Lookup keys (LEI-anchored dispatch):** `ca_corp_id`, `ca_qc_neq`, `ca_prov_reg`

# Licensing

- **Licence:** `OGL-Canada-2.0` — Open Government Licence – Canada 2.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information licensed under the Open Government Licence – Canada: Money services business registry, Financial Transactions and Reports Analysis Centre of Canada (FINTRAC) (open.canada.ca); the date of the file read is on each statement.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_fintrac_msb`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: FINTRAC Money Services Business registry (Canada)
[^adapter]: OpenCheck fintrac_msb adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
