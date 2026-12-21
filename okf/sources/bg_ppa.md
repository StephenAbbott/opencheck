---
type: Data Source
title: CAIS EOP — Centralised Automated Information System for Electronic Public Procurement (Bulgaria)
description: 'Public contracts published by the Bulgarian Public Procurement Agency from CAIS EOP, the national e-procurement system every contracting authority uses, rebuilt weekly from the agency''s open data (JSON since 2020, OCDS since 2026). For a company, by its ЕИК: its latest and largest contracts with buyer, value, procedure and signing date, plus totals since 2020. Contracts won, not ownership.'
resource: https://app.eop.bg/today/reporting/open-data
tags: [cdd, aggregator, CC0-1.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-15T08:22:31Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://app.eop.bg/today/reporting/open-data
  title: CAIS EOP — Bulgarian public contracts
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/bg_ppa.py
  title: OpenCheck bg_ppa adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:22:31Z
- id: licence
  resource: https://creativecommons.org/publicdomain/zero/1.0/
  title: Creative Commons Zero v1.0 (public domain)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: bg_ppa
license: CC0-1.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Public contracts published by the Bulgarian Public Procurement Agency from CAIS EOP, the national e-procurement system every contracting authority uses, rebuilt weekly from the agency's open data (JSON since 2020, OCDS since 2026). For a company, by its ЕИК: its latest and largest contracts with buyer, value, procedure and signing date, plus totals since 2020. Contracts won, not ownership. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `bg_ppa`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC0-1.0` — Creative Commons Zero v1.0 (public domain)[^licence]
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** Contains public procurement data published by the Public Procurement Agency of Bulgaria (Агенция по обществени поръчки) from CAIS EOP, dedicated to the public domain under CC0 1.0.
- Public-domain dedication; no restrictions, no attribution required.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_bg_ppa`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: CAIS EOP — Bulgarian public contracts
[^adapter]: OpenCheck bg_ppa adapter
[^licence]: Creative Commons Zero v1.0 (public domain)
[^licence-matrix]: OpenCheck licensing compatibility matrix
