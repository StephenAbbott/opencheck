# Development notes: us florida sunbiz

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Florida is a quarterly index of the Sunbiz bulk files (the Florida wiring, 30 Oct 2026)

`sources/sunbiz_florida.py`, `scripts/build_sunbiz_florida_index.py`,
`.github/workflows/refresh-sunbiz-florida-index.yml` (fallback
`scripts/refresh_sunbiz_florida_index.sh`), `bods/mappers/us_fl.py`.
Stephen's decisions D1–D9 are on the Notion ticket "Florida / Sunbiz corporate
data downloads". Things that will be re-derived otherwise:

- **SFTP, not HTTPS.** `sftp.floridados.gov:22`, user `Public`, the password
  printed on the Division's data-downloads page (`SUNBIZ_SFTP_*` override).
  The HTTPS side (search.sunbiz.org) is behind a Cloudflare challenge, so
  there is **no record link** — statements cite the data-downloads page
  (`record_url`). Paramiko's prefetch must be capped
  (`max_concurrent_requests=48`) or the server refuses it. `cordata.zip` is
  **Deflate64**: the builder needs `zipfile-deflate64`, brought in with
  `uv run --with` (not a backend dependency). Whether a GitHub runner reaches
  port 22 was untested when the workflow was written.
- **The quarterly `cordata.zip` holds every record on file** (12,987,601 in
  Oct 2026, 3.8M active), not active only. The index keeps every active record
  plus every record an LEI names under `RA000603` — by document number, or by
  FEI where the LEI filed an EIN (`normalise_doc` → `FEI:<9 digits>`; only a
  unique FEI matches). An inactive record nobody names is a note card.
- **Records are 1,440-character fixed width, latin-1**; events 662. Offsets
  are in `parse_record` / `parse_event`; the layout is the Division's
  `corporate-data-file` page and `COREVENTREADME.txt`. The three annual-report
  slots usually repeat the latest report — kept once.
- **Officers are a four-character free field**, not the six letters the layout
  documents: `title_label` reads exact codes, separated codes ("P, C") and
  letter runs ("PSTD"), and shows anything else as filed (~5% of rows).
  Every officer is `seniorManagingOfficial` — "authorized member" and
  "managing member" included — never an owner, never `beneficialOwnershipOrControl`
  (D5). Name, city and state only: an officer's or the agent's street and ZIP
  never reach the index (D4; the schema refuses one). The registered agent is
  in the bundle and the finding, not a party. More than six officers is a
  flag in the data, said as "list incomplete".
- **Status is the record's `A`/`I` plus its events.** `I` is dated by the
  latest `TERMINAL_EVENTS` event not undone by a `REVERSAL_EVENTS` one; a
  foreign filing's `I` only ended its authority in Florida (`inactive_foreign`,
  annotated, not terminal), and its jurisdiction is its home state, with no
  `foundingDate` (the Florida file date is not a founding).
- **The name gate has three answers** (`name_check`): `agrees` (current or a
  recorded former name), `renamed` (no match, but the register records a name
  change — a name-change event carries the name *after* the change, so the
  formation name is in no file; passed with an annotation), `differs` (a
  note card: the number is probably wrong).
- **Merger / conversion partners are named, never related** (the ClimateTRACE
  successor rule). General partnerships and LLPs (separate files) and the
  undocumented `AG/corprindata` file are not read (D7, D8); the daily overlay
  is a follow-up (D6).
- **On the persistent disk** (`SUNBIZ_FLORIDA_DB_FILE=/var/data/…`, ~1.2 GB),
  not the ephemeral data root. Nothing touches the response `Cache` (the
  Phase 325 rule). Scheme `US-FL`, in `register_hops._NO_COUNTRY_ALIAS`; not
  in `RA_BY_COUNTRY` (the DC / NY rule).
