---
type: API Endpoint
title: Person check
description: On-demand screening of one named person across every person-capable source, plus officer appointments (BackgroundCheck).
tags: [api, person, screening, pep, sanctions]
status: stable
generated:
  by: human:StephenAbbott
  at: 2026-12-23T00:00:00Z
verified:
- by: human:StephenAbbott
  at: 2026-12-23T00:00:00Z
stale_after: 2027-12-23T00:00:00Z
sources:
- id: lookup
  resource: /api/lookup.md
  title: Lookup
- id: search-report
  resource: /api/search-report.md
  title: Search & report
- id: bods
  resource: /standards/bods.md
  title: Beneficial Ownership Data Standard (BODS) v0.4
method: GET
path: /person-check, /person-appointments, /person-positions
---

# Overview

- `GET /person-check?name=<name>&birth_year=<yyyy>` — screen one person, on
  demand, across every source adapter that supports person queries (UK
  Companies House officer search, OpenSanctions, EveryPolitician, Wikidata,
  OpenAleph, …). Backs the **BackgroundCheck** view, which lists the people
  connected to an entity (officers, directors and beneficial owners from the
  assembled [BODS](/standards/bods.md) bundle) and runs this endpoint per
  person.
- `GET /person-appointments?officer_id=<id>` — every Companies House
  appointment recorded under one officer identifier, with the BODS
  `personStatement` carrying the `GB-COH-OFFICER` identifier. Unlike the
  name-based screen, this is the register's own same-person assertion.
- `GET /person-appointments?scheme=EE-ARIREGISTER-HASH&id=<uuid>` — every
  company on the Estonian e-Business Register whose current lists name the
  register's pseudonymous person key (`isikukood_hash`, carried on an Estonian
  `personStatement` as an `identifying` annotation): company, list, role,
  since and share, from the daily index. Keyed on the hash only, never a name;
  the register does not guarantee one key per person, and the files hold
  current rows only.
- `GET /person-positions?entity_id=<id>` — the positions-held history behind
  an EveryPolitician / OpenSanctions PEP record: post, country and start/end
  dates, most recent first, keyed to the record's Wikidata Q-ID, with
  Poliloom maintenance attribution and the PEP coverage caveat.

The person-check response contains every hit **scored against the queried
name** (`name_score`, `match_level`, `birth_year_checked`,
`birth_year_compatible`), deterministic risk signals derived from **every
match but the weak ones** (each carrying an `evidence.match` block), a
`weak_match_count`, `cross_source_links` between records of two or more
sources (a shared Wikidata Q-ID or OpenSanctions id, or only a shared name),
per-source outcome records (attribution, licence, hit count, error), and
explicit caveats.

# Notes

Person screening is name-based — there is no LEI-grade identifier for people —
so the endpoint never asserts identity. A match needs name
similarity ≥ 0.88 (the same threshold as the
[related-party cross-check](/api/lookup.md)) and no conflicting birth year. It
is `strong` only when a birth year agrees too; with nothing but the name it is
`same_name` or `similar_name`. `birth_year_compatible` is null when no two
years were compared. A source that errors is reported as unscreened
rather than silently dropped, and an empty result is not presented as a clean
screen.
