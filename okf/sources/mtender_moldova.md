---
type: Data Source
title: MTender — Moldovan public procurement
description: 'Public procurement awards Moldova publishes on MTender (Ministry of Finance), read weekly from MTender''s API, with the Open Contracting Partnership''s Data Registry copy for older procedures. For a supplier: its latest and largest awards with buyer, value, procedure and a link to each procurement on MTender, plus totals over every award in the file, whose period the card states. MTender publishes awards, not contracts. Matched on the IDNO. Awards won, not ownership.'
resource: https://mtender.gov.md/
tags: [cdd, aggregator, MTender-Open-Data, commercial-yes]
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
  resource: https://mtender.gov.md/
  title: MTender — Moldovan public procurement
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/mtender_moldova.py
  title: OpenCheck mtender_moldova adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:22:31Z
- id: licence
  resource: https://mtender.gov.md/
  title: MTender open data (no specific licence; Moldova's national open-data framework)
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: mtender_moldova
license: MTender-Open-Data
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Public procurement awards Moldova publishes on MTender (Ministry of Finance), read weekly from MTender's API, with the Open Contracting Partnership's Data Registry copy for older procedures. For a supplier: its latest and largest awards with buyer, value, procedure and a link to each procurement on MTender, plus totals over every award in the file, whose period the card states. MTender publishes awards, not contracts. Matched on the IDNO. Awards won, not ownership. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `mtender_moldova`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `MTender-Open-Data` — MTender open data (no specific licence; Moldova's national open-data framework)[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Source: MTender, Ministry of Finance of the Republic of Moldova (public procurement data, in OCDS format)
- Open data under no specific licence: the Ministry of Finance confirms re-use by anyone, including commercially, under Moldova's national open-data framework. Attribute as the Ministry agreed; personal-data law still applies.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_mtender_moldova`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: MTender — Moldovan public procurement
[^adapter]: OpenCheck mtender_moldova adapter
[^licence]: MTender open data (no specific licence; Moldova's national open-data framework)
[^licence-matrix]: OpenCheck licensing compatibility matrix
