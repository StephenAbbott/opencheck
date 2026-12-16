---
type: Data Source
title: Open Ownership — UK Persons with Significant Control as Beneficial Ownership Data Standard (BODS) bulk files
description: UK Persons with Significant Control data processed into BODS v0.4 by Open Ownership. Covers millions of entities and PSC individuals with ownership and control interests.
resource: https://bods-data.openownership.org/source/uk_version_0_4/
tags: [not-queried, OGL-UK-3.0, commercial-yes]
status: draft
generated:
  by: process:generate_okf
  at: 2026-10-09T18:40:36Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://bods-data.openownership.org/source/uk_version_0_4/
  title: Open Ownership UK PSC (BODS bulk)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/bods_uk_psc.py
  title: OpenCheck bods_uk_psc adapter
  author: team:opencheck
  last_modified: 2026-10-09T18:40:36Z
source_id: bods_uk_psc
license: OGL-UK-3.0
registered: false
---

# Overview

UK Persons with Significant Control data processed into BODS v0.4 by Open Ownership. Covers millions of entities and PSC individuals with ownership and control interests.[^register]

# Status

**Draft.** Not in the source registry: it reads Open Ownership's bulk BODS files for the UK PSC register from local Parquet files that an operator has to download first (`BODS_UK_PSC_PARQUET_DIR`). No check queries it; the PSC register is read through the [Companies House source](/sources/companies_house.md).[^adapter]

# Licensing

- **Licence:** `OGL-UK-3.0` — UK Open Government Licence v3.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no

[^register]: Open Ownership UK PSC (BODS bulk)
[^adapter]: OpenCheck bods_uk_psc adapter
