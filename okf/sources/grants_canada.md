---
type: Data Source
title: Grants and Contributions — the Government of Canada's proactive disclosure of federal grants and contributions
description: 'The grants and contributions federal departments and agencies disclose on open.canada.ca, read from a monthly index of the whole file: for a federal corporation or a charity, by its Business Number, how many agreements, the sum of their published values, the departments and the latest and largest agreements with a link to each. The Business Number is the only link (no name matching), so a provincial company has no card yet; rows about individuals and sole proprietorships are left out. Context only: public funding is not ownership or control, and not a finding against the company.'
resource: https://open.canada.ca/data/en/dataset/432527ab-7aac-45b5-81d6-7597107a7013
tags: [cdd, aggregator, OGL-Canada-2.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-21T20:54:01Z
verified:
- by: human:StephenAbbott
  at: 2026-12-29T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-28T18:07:57Z
stale_after: 2027-12-29T00:00:00Z
sources:
- id: register
  resource: https://open.canada.ca/data/en/dataset/432527ab-7aac-45b5-81d6-7597107a7013
  title: Grants and Contributions — Government of Canada proactive disclosure
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/grants_canada.py
  title: OpenCheck grants_canada adapter
  author: team:opencheck
  last_modified: 2026-12-21T20:54:01Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: grants_canada
license: OGL-Canada-2.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

The grants and contributions federal departments and agencies disclose on open.canada.ca, read from a monthly index of the whole file: for a federal corporation or a charity, by its Business Number, how many agreements, the sum of their published values, the departments and the latest and largest agreements with a link to each. The Business Number is the only link (no name matching), so a provincial company has no card yet; rows about individuals and sole proprietorships are left out. Context only: public funding is not ownership or control, and not a finding against the company. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `grants_canada`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `OGL-Canada-2.0` — Open Government Licence – Canada 2.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information licensed under the Open Government Licence – Canada: Proactive Disclosure - Grants and Contributions, Treasury Board of Canada Secretariat and the disclosing departments (open.canada.ca); the date of the file read is on each statement.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_grants_canada`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Grants and Contributions — Government of Canada proactive disclosure
[^adapter]: OpenCheck grants_canada adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
