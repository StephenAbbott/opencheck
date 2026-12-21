---
type: Data Source
title: AusTender — Australian Government contracts
description: 'Contract notices the Australian Government publishes on AusTender (contracts of AU$10,000 or more), from the Open Contracting Partnership''s Data Registry copy, rebuilt monthly. For a supplier: its latest and largest contracts with agency, value, period, procedure and a link to each notice, plus totals since 2013. Matched on the ABN, or the ABN a company''s ACN implies. Contracts won, not ownership.'
resource: https://www.tenders.gov.au/
tags: [cdd, aggregator, CC-BY-3.0-AU, commercial-yes]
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
  resource: https://www.tenders.gov.au/
  title: AusTender — Australian Government contracts
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/austender.py
  title: OpenCheck austender adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:22:31Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: austender
license: CC-BY-3.0-AU
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Contract notices the Australian Government publishes on AusTender (contracts of AU$10,000 or more), from the Open Contracting Partnership's Data Registry copy, rebuilt monthly. For a supplier: its latest and largest contracts with agency, value, period, procedure and a link to each notice, plus totals since 2013. Matched on the ABN, or the ABN a company's ACN implies. Contracts won, not ownership. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `austender`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC-BY-3.0-AU` — Creative Commons Attribution 3.0 Australia
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains AusTender contract notice data © Commonwealth of Australia (Department of Finance), licensed under CC BY 3.0 AU, via the Open Contracting Partnership's Data Registry.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_austender`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: AusTender — Australian Government contracts
[^adapter]: OpenCheck austender adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
