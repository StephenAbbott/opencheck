---
type: Data Source
title: OECD-UNSD Multinational Enterprise Information Platform (MEIP)
description: Group membership from the OECD-UNSD Global Register of the 500 largest multinational enterprise groups and their subsidiaries, as the OECD publishes it in BODS v0.4 (register of 31 December 2024). One edge per membership, from a subsidiary to its group head, with the OECD's hierarchy classification; no shares, no dates, no natural persons. A group head's subsidiaries are listed on the Subsidiaries tab. Annual release; served from a local copy.
resource: https://www.oecd.org/en/data/dashboards/oecd-unsd-multinational-enterprise-information-platform.html
tags: [cdd, aggregator, OECD-Terms, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:27:11Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-28T18:07:57Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.oecd.org/en/data/dashboards/oecd-unsd-multinational-enterprise-information-platform.html
  title: OECD-UNSD Multinational Enterprise Information Platform (MEIP)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/meip.py
  title: OpenCheck meip adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://www.oecd.org/en/about/terms-conditions.html
  title: OECD Terms and Conditions
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: meip
license: OECD-Terms
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Group membership from the OECD-UNSD Global Register of the 500 largest multinational enterprise groups and their subsidiaries, as the OECD publishes it in BODS v0.4 (register of 31 December 2024). One edge per membership, from a subsidiary to its group head, with the OECD's hierarchy classification; no shares, no dates, no natural persons. A group head's subsidiaries are listed on the Subsidiaries tab. Annual release; served from a local copy. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `meip`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `OECD-Terms` — OECD Terms and Conditions[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** OECD-UNSD Multinational Enterprise Information Platform (MEIP), Global Register — © OECD
- OECD data may be reused and redistributed for any purpose with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_meip`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: OECD-UNSD Multinational Enterprise Information Platform (MEIP)
[^adapter]: OpenCheck meip adapter
[^licence]: OECD Terms and Conditions
[^licence-matrix]: OpenCheck licensing compatibility matrix
