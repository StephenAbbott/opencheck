---
type: Data Source
title: OpenCorporates
description: The world's largest open legal-entity database, providing a single unified set of company records from government registries.
resource: https://opencorporates.com/
tags: [cdd, aggregator, OC-Terms, commercial-conditional]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:27:11Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://opencorporates.com/
  title: OpenCorporates
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/opencorporates.py
  title: OpenCheck opencorporates adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://opencorporates.com/legal/terms_and_conditions/
  title: OpenCorporates Terms & Conditions
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: opencorporates
license: OC-Terms
commercial_use: conditional
category: cdd
national_register: false
---

# Overview

The world's largest open legal-entity database, providing a single unified set of company records from government registries. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `opencorporates`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** no


# Licensing

- **Licence:** `OC-Terms` — OpenCorporates Terms & Conditions[^licence]
- **Commercial use:** conditional · **Attribution:** required · **Share-alike:** yes
- **Attribution line:** Contains company data from OpenCorporates (https://opencorporates.com/). Licensed per-jurisdiction under the source government registry license.
- Bespoke terms; share-alike and bulk-redistribution restrictions — verify before re-use.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

> **Raw data:** OpenCheck does not redistribute this source's raw records (licence permits derived output only). Only the mapped BODS statements are served; the raw payload is redacted from API responses and exports.

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_opencorporates`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: OpenCorporates
[^adapter]: OpenCheck opencorporates adapter
[^licence]: OpenCorporates Terms & Conditions
[^licence-matrix]: OpenCheck licensing compatibility matrix
