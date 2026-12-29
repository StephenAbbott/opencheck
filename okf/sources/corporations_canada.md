---
type: Data Source
title: Corporations Canada — federal register (Innovation, Science and Economic Development Canada)
description: 'Federal Canadian company data from Corporations Canada (Innovation, Science and Economic Development Canada), covering companies incorporated under federal statutes including the Canada Business Corporations Act: a daily index of the Federal Corporations open data (every corporation, dissolved ones included, with its status, governing Act and registered office), the ISED API for each lookup''s dated activities and current directors, and beneficial ownership data from the register of individuals with significant control (ISC), read from the Federal Corporation API, which publishes it using the Beneficial Ownership Data Standard: the named individuals with the band of shares or the control each holds, or the corporation''s declaration that it has none, cannot identify one or is exempt.'
resource: https://ised-isde.canada.ca/site/corporations-canada/en
tags: [cdd, national-register, OGL-Canada-2.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-28T10:40:13Z
verified:
- by: human:StephenAbbott
  at: 2026-12-29T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-29T00:00:00Z
sources:
- id: register
  resource: https://ised-isde.canada.ca/site/corporations-canada/en
  title: Corporations Canada — ISED federal register
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/corporations_canada.py
  title: OpenCheck corporations_canada adapter
  author: team:opencheck
  last_modified: 2026-12-28T10:40:13Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: corporations_canada
license: OGL-Canada-2.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Federal Canadian company data from Corporations Canada (Innovation, Science and Economic Development Canada), covering companies incorporated under federal statutes including the Canada Business Corporations Act: a daily index of the Federal Corporations open data (every corporation, dissolved ones included, with its status, governing Act and registered office), the ISED API for each lookup's dated activities and current directors, and beneficial ownership data from the register of individuals with significant control (ISC), read from the Federal Corporation API, which publishes it using the Beneficial Ownership Data Standard: the named individuals with the band of shares or the control each holds, or the corporation's declaration that it has none, cannot identify one or is exempt. Official national company / beneficial ownership register.[^register]

- **Source id:** `corporations_canada`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `ca_corp_id`

# Licensing

- **Licence:** `OGL-Canada-2.0` — Open Government Licence – Canada 2.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains information licensed under the Open Government Licence – Canada. Source: Corporations Canada, Innovation, Science and Economic Development Canada.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_corporations_canada`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Corporations Canada — ISED federal register
[^adapter]: OpenCheck corporations_canada adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
