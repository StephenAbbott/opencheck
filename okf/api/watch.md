---
type: API Endpoint
title: Watchlist
description: Watch an LEI and be told, through an Atom feed, when GLEIF or OpenSanctions publish a change to it.
tags: [api, watchlist, alerts, atom, gleif, opensanctions]
status: stable
generated:
  by: human:StephenAbbott
  at: 2026-09-28T00:00:00Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
stale_after: 2027-12-16T00:00:00Z
method: GET
path: /watch
---

# Overview

`POST /watch/items` with `{"lei": "<LEI>"}` watches a company and returns
a **capability token**; `GET /watch/{token}` is the list — watched
companies with their baseline, the change log, the caps and what each tier
is doing on this instance — and `GET /watch/{token}.atom` is the feed a
reader subscribes to. `DELETE /watch/{token}/items/{lei}` stops watching;
`POST /watch/{token}/recheck` re-runs one company by hand (heavy tier).
Adding a company is on the lookup tier and its baseline is charged to the
caller's lookup budget; an address may start five new lists a day, and a
list nobody opens — page or feed — for 90 days is deleted (Phase 234).

There are no accounts. The token is shown once and stored only as a hash.

# How a change is found

Nothing polls a company. A watched LEI is re-run only when one of two
published deltas names it:

* **GLEIF** — the Golden Copy delta the mirror already applies hourly
  ([GLEIF](/sources/gleif.md)). Only a change to a *material* field
  (name, statuses, jurisdiction, legal form, parents, reporting exceptions,
  successors, expiry, the register identifier, the legal and headquarters
  address countries, category and conformity flag — Phase 300 — and GLEIF's
  Legal Entity Events such as a liquidation, dissolution or merger opened or
  completed — Phase 301 — and a direct subsidiary joining or leaving the
  group — Phase 302) counts; renewal churn, street-level address
  changes and address-change events do not. When OpenCheck's GLEIF mirror is
  rebuilt, every watched company is re-read once against it.
- A GLEIF-triggered entry also carries GLEIF's own modification log for the
  record since the list's last check (`gleif_log`), and each watched company
  carries what that log showed in the 30 days before it was watched
  (`gleif_history`). Both are `{available, since, items, more}`, with
  `available: false` and a `reason` when GLEIF's API could not serve them.
* **OpenSanctions** — their entity-level delta per version
  ([OpenSanctions](/sources/opensanctions.md)), matched against the
  watched company's own names or LEI. A backlog is read oldest first, a
  dozen versions a tick; versions that can no longer be read are recorded
  and every watched company is re-run instead (a *catch-up* entry, written
  only when the re-run finds a difference) — Phase 260.

The re-run is the ordinary [lookup](/api/lookup.md) with the replay cache
bypassed; the national registers are fetched then, and only then. Each
feed entry says which tier fired, what the re-run found, and how many
sources were actually reached — a signal whose source could not be reached
is reported as *could not re-check*, never as gone.

The list lives in a schema-versioned SQLite file that is backed up daily,
encrypted, to a private repository (`docs/backups.md`).

Design: `docs/watchlist.md`.
