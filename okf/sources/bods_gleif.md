---
type: Data Source
title: Open Ownership — GLEIF data as Beneficial Ownership Data Standard (BODS) bulk files
description: GLEIF LEI data processed into BODS v0.4 by Open Ownership. Covers 4 M+ legal entities with LEI, registered name, jurisdiction, addresses, and direct/ultimate parent links.
resource: https://bods-data.openownership.org/source/gleif_version_0_4/
tags: [not-queried, CC-BY-4.0, commercial-yes]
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
  resource: https://bods-data.openownership.org/source/gleif_version_0_4/
  title: Open Ownership GLEIF (BODS bulk)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/bods_gleif.py
  title: OpenCheck bods_gleif adapter
  author: team:opencheck
  last_modified: 2026-10-09T18:40:36Z
source_id: bods_gleif
license: CC-BY-4.0
registered: false
---

# Overview

GLEIF LEI data processed into BODS v0.4 by Open Ownership. Covers 4 M+ legal entities with LEI, registered name, jurisdiction, addresses, and direct/ultimate parent links.[^register]

# Status

**Draft.** Not in the source registry: it reads Open Ownership's bulk BODS files for GLEIF from local Parquet files that an operator has to download first (`BODS_GLEIF_PARQUET_DIR`). No check queries it; GLEIF is read through the [GLEIF source](/sources/gleif.md).[^adapter]

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no

[^register]: Open Ownership GLEIF (BODS bulk)
[^adapter]: OpenCheck bods_gleif adapter
