# Development notes: meip

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## OECD-UNSD MEIP is a source, as the OECD's own BODS (Phase 208)

From Phase 69 to 207 MEIP was a *signpost*: a card at the bottom of QuickCheck
(later the head of the Subsidiaries band) fed by its own `meip` SSE event, with
no statements and no graph nodes. In September 2026 the OECD published the
Global Register in **BODS v0.4** and Phase 208 reversed the July 2026 decision:
`sources/meip.py` is a registered, LEI-keyed adapter; `map_meip` is a
**passthrough** (`bods_statements` are the OECD's statements, verbatim — do not
"improve" them, the point is to show what the OECD published beside GLEIF); the
`meip` SSE event, `ReportResponse.meip`, `MeipSignpost.tsx` and the `MeipMatch`
types are gone. One code path.

- **The store is `data/meip.sqlite`** (66 MB; 29 MB gzipped), packed by
  `backend/scripts/build_meip.py` from the OECD's JSONL **and** the Global
  Register XLSX (`data/globalregister2024.xlsx`) — the spreadsheet supplies each
  member's immediate parent, which the BODS file omits (every edge runs straight
  to the group head). Published as the `meip-bods-2024` release asset
  (`OPENCHECK_MEIP_DB_URL` default) and downloaded at boot by `warm_meip_db()`,
  the PSC-graph boot rule; on Render it lives at `/var/data/meip.sqlite`
  (`OPENCHECK_MEIP_DB_FILE`). Without the file `covers_lei` is False for every
  LEI and the source is never announced. The Phase 69 JSON tables stay only as
  the Subsidiaries tab's fallback (`context.complete: false`).
- **Say "listed in the X group", never "owned by".** MEIP records group
  membership under a statistical methodology; every relationship is
  `unknownInterest` / `directOrIndirect: unknown`. `finding_meip` and the tab's
  `meipContextLine` both keep that vocabulary and `test_meip` fails on an
  ownership verb. `risk.py` excludes `meip` from the `COMPLEX_OWNERSHIP_LAYERS`
  count (`_LAYER_COUNT_EXCLUDED`) — one hop to the head is not a layer count.
- **Carried through as published, by decision (Stephen, 15 Sept 2026):** ~4% of
  head rows carry the LEI of a different entity in the group (Munich Re's head
  is a UK pension trustee); 113 LEIs sit in two groups and **both** memberships
  are shown; the `lei` on the hit is asserted because the OECD publishes it.
  A head's subsidiaries are the Subsidiaries tab's list, never graph nodes.
- **Build on a Mac, not on the mount:** SQLite cannot write on the connected
  folder ("disk I/O error") — `build_meip.py` writes to `/tmp` and copies.
  Inputs (`meip_bods.jsonl`, the XLSX, the sqlite and its gz) are gitignored.
- A scheduled check of the OECD page for the next edition fires in March 2027.
- **One added key (Phase 267):** `map_meip` copies each statement and adds
  `source.opencheckSourceId: "meip"`, so the licence lookups can name it. The
  OECD's values and ids are untouched and the store's objects are never
  mutated; `test_meip` compares everything else verbatim.

---
