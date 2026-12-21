---
type: Data Source
title: SEC EDGAR — US Securities and Exchange Commission filings (Schedule 13D/13G)
description: Major shareholders (>5 % beneficial owners) of US-listed companies from mandatory SEC Schedule 13D and 13G filings. Coverage is limited to XML filings submitted from December 2024 onward.
resource: https://www.sec.gov/search-filings
tags: [cdd, aggregator, Public Domain, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:27:11Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.sec.gov/search-filings
  title: SEC EDGAR (Schedule 13D/13G)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/sec_edgar.py
  title: OpenCheck sec_edgar adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: sec_edgar
license: Public Domain
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Major shareholders (>5 % beneficial owners) of US-listed companies from mandatory SEC Schedule 13D and 13G filings. Coverage is limited to XML filings submitted from December 2024 onward. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `sec_edgar`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `Public Domain` — Public domain
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no
- **Attribution line:** SEC EDGAR — public domain, courtesy of the U.S. Securities and Exchange Commission.
- No copyright; free for any use including commercial.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_sec_edgar`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: SEC EDGAR (Schedule 13D/13G)
[^adapter]: OpenCheck sec_edgar adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
