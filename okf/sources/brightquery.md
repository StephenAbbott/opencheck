---
type: Data Source
title: BrightQuery (OpenData.org)
description: Open US company and executive data from BrightQuery, published on opendata.org.
resource: https://opendata.org/
tags: [not-queried, ODC-By, commercial-yes]
status: deprecated
generated:
  by: process:generate_okf
  at: 2026-04-30T15:42:08Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://opendata.org/
  title: BrightQuery (OpenData.org)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/brightquery.py
  title: OpenCheck brightquery adapter
  author: team:opencheck
  last_modified: 2026-04-30T15:42:08Z
source_id: brightquery
license: ODC-By
registered: false
---

# Overview

Open US company and executive data from BrightQuery, published on opendata.org.[^register]

# Status

**Deprecated.** Retired: the adapter module is kept for history, but the setting that pointed it at its data no longer exists, so it cannot be enabled. No check queries it.[^adapter]

# Licensing

- **Licence:** `ODC-By` — Open Data Commons Attribution Licence
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no

[^register]: BrightQuery (OpenData.org)
[^adapter]: OpenCheck brightquery adapter
