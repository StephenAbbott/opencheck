---
type: API Endpoint
title: Search & report
description: Free-text company/person search across sources, and a one-shot synthesis report.
tags: [api, search, report]
status: stable
generated:
  by: human:StephenAbbott
  at: 2026-06-14T00:00:00Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: lookup
  resource: /api/lookup.md
  title: Lookup
method: GET
path: /search, /search/registers, /report, /elf-forms
---

# Overview

- `GET /search?q=<query>&kind=<entity|person>` — fan out the query to every
  source adapter and return reconciled `hits`. Also available as an SSE stream
  (`/stream`) that yields hits as each source responds.
- Optional filters on `/search` and `/stream`: `jurisdiction`, `legal_form`,
  `entity_status`, `registration_status`, `category` (entities) and
  `nationality`, `birth_year` (people). Only sources that can apply every
  active filter are searched; the response's `filters` block names them
  (`applied_by`) and the sources left out (`left_out`, with a reason). The
  jurisdiction filter is exact.
- `GET /search/registers?q=<name>&limit=<n>` — the national registers
  alone, for a company with no LEI: the registers OpenCheck holds as a local
  index, then a short allowlist of fast live register APIs (asked at most 30
  times a minute per address). Each row carries the `scheme` and `id`
  [/lookup-register](/api/lookup.md) takes, the register's own status word,
  the match tier, and the LEI GLEIF files for that number when it files one
  (`lei_checked: false` means the number was not checked, never "no LEI").
  `/search/registers/stream` sends one `rows` event per register as it
  answers.
- `GET /elf-forms?jurisdiction=<code>` — the ISO 20275 legal forms of one
  jurisdiction for the legal-form filter, most used first where the Golden
  Copy mirror is present.
- `GET /report?q=<query>&kind=&deepen_top=<n>` — the same search, then deepen
  the top N hits, map them to [BODS](/standards/bods.md), reconcile and assess
  risk in one call. Same response shape as [/lookup](/api/lookup.md) minus the
  LEI echo.

# Notes

Free-text search is best-effort name matching; the
[LEI-anchored lookup](/api/lookup.md) is the precise path when an LEI is known.
Raw payloads from sources that forbid re-publication (e.g. OpenCorporates) are
redacted from `hits`.
