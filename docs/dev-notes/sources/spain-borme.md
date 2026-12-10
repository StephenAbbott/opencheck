# Development notes: spain borme

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Spain is an index of BORME Section A acts since 2020 (the BORME ticket, 30 Nov 2026)

`sources/borme.py`, `scripts/build_borme_index.py`,
`.github/workflows/refresh-borme-index.yml`, `bods/mappers/spain.py`.
Stephen's decisions A–F are on the Notion ticket. Things that will be
re-derived otherwise:

- **A gazette of changes, not a register.** The index holds the acts the BOE
  open-data API publishes (keyless; it answers a datacentre), from 1 January
  2020 (decision C). `company_state` replays a sheet's acts in order: the
  officers it shows are the appointments and re-elections no later act
  removed — **OpenCheck's reading, said in every officer's `details` and a
  note on the company** (decision B); an appointment before 2020 is unknown,
  never "none". No status is "active": extinguished → terminal, dissolved →
  pending, otherwise none.
- **Labelled facts only** (decision D). The builder stores the parsed events,
  never the paragraph; "Otros conceptos", insolvency and object texts are
  dropped, and every DNI/NIE-shaped string is scrubbed — the build **stops**
  if one survives, and `BormeBundle` refuses one. Attorneys (*apoderados*)
  and auditors are never stored (decision E; `ROLES` leaves them out).
- **The join is by name, never by number** (decision F). BORME prints no NIF
  and no number GLEIF files; `RA000533` / `RA000780` / `RA000535` only mark
  the company as dispatchable (`RA000534` never). `resolve_name` keys
  `name_key` (legal form and punctuation removed) over current and former
  names; two sheets whose acts overlap in time are **ambiguous → a note
  card**, while sheets one after the other (a move of province) resolve to the
  latest and the earlier ones are noted. The lookup carries no province, so
  the province is not used. The hit asserts only the sheet (`es_hoja`,
  `ES-RM-HOJA`), never GLEIF's number; the ES RA codes are value-schemed in the
  GLEIF mapper, so no register hop is built.
- **The sole shareholder** of a single-member company is a `shareholding` of
  exactly 100 %, `beneficialOwnershipOrControl` unset; earlier ones are closed
  holdings (Phase 317). Officers carry no jurisdiction (Phase 295).
- **Incremental.** The workflow downloads the published asset and reads from
  `meta.last_day` + 1; it stops at the first day it cannot read whole and
  records the last whole day (`meta.stopped`). The first backfill (~1,700
  days) is spread over hand-run slices (`max_days`). The index is the default
  data-root path, not the persistent disk (Stephen's disk concern, 30 Nov
  2026). Nothing touches the response `Cache` (the Phase 325 rule).
- Licence `BOE-Reuse-2024` (Resolución 27 June 2024): attribution required,
  meaning not altered, only the signed PDF is official; each statement links
  the latest act's PDF.
