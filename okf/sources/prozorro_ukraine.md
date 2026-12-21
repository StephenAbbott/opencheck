---
type: Data Source
title: Prozorro — Ukrainian public procurement
description: 'Public contracts Ukraine publishes on Prozorro, read daily from Prozorro''s API by OpenCheck. For a supplier: its latest and largest contracts with buyer, value, procedure and a link to each contract on Prozorro, plus totals over the active and terminated contracts changed since the harvest began, a period the card states. Contracts with natural persons are not read. Matched on the EDRPOU. Contracts signed, not ownership.'
resource: https://prozorro.gov.ua/
tags: [cdd, aggregator, CC-BY-4.0, commercial-yes]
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
  resource: https://prozorro.gov.ua/
  title: Prozorro — Ukrainian public procurement
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/prozorro_ukraine.py
  title: OpenCheck prozorro_ukraine adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:22:31Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: prozorro_ukraine
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Public contracts Ukraine publishes on Prozorro, read daily from Prozorro's API by OpenCheck. For a supplier: its latest and largest contracts with buyer, value, procedure and a link to each contract on Prozorro, plus totals over the active and terminated contracts changed since the harvest began, a period the card states. Contracts with natural persons are not read. Matched on the EDRPOU. Contracts signed, not ownership. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `prozorro_ukraine`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains public procurement data from Prozorro, the electronic public procurement system of Ukraine, licensed under CC BY 4.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_prozorro_ukraine`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Prozorro — Ukrainian public procurement
[^adapter]: OpenCheck prozorro_ukraine adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
