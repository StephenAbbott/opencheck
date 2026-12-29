---
type: Data Source
title: Open Ownership — UK Persons with Significant Control as Beneficial Ownership Data Standard (BODS) bulk files
description: UK Persons with Significant Control data processed into BODS v0.4 by Open Ownership. Covers millions of entities and PSC individuals with ownership and control interests.
resource: https://bods-data.openownership.org/source/uk_version_0_4/
tags: [not-queried, Crown-Copyright, commercial-yes]
status: draft
generated:
  by: process:generate_okf
  at: 2026-12-28T15:54:55Z
verified:
- by: human:StephenAbbott
  at: 2026-12-29T00:00:00Z
stale_after: 2027-12-29T00:00:00Z
sources:
- id: register
  resource: https://bods-data.openownership.org/source/uk_version_0_4/
  title: Open Ownership UK PSC (BODS bulk)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/bods_uk_psc.py
  title: OpenCheck bods_uk_psc adapter
  author: team:opencheck
  last_modified: 2026-12-28T15:54:55Z
source_id: bods_uk_psc
license: Crown-Copyright
registered: false
---

# Overview

UK Persons with Significant Control data processed into BODS v0.4 by Open Ownership. Covers millions of entities and PSC individuals with ownership and control interests.[^register]

# Status

**Draft.** Not in the source registry: it reads Open Ownership's bulk BODS files for the UK PSC register from local Parquet files that an operator has to download first (`BODS_UK_PSC_PARQUET_DIR`). No check queries it; the PSC register is read through the [Companies House source](/sources/companies_house.md).[^adapter]

# Licensing

- **Licence:** `Crown-Copyright` — Crown copyright, Companies House
- **Commercial use:** yes · **Attribution:** not required · **Share-alike:** no

[^register]: Open Ownership UK PSC (BODS bulk)
[^adapter]: OpenCheck bods_uk_psc adapter
