# Development notes: japan nta

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Japan is a monthly index of the NTA's corporate numbers (the NTA Japan wiring, 16 Nov 2026)

`sources/nta_japan.py`, `scripts/build_nta_japan_index.py`,
`.github/workflows/refresh-nta-japan-index.yml`, `bods/mappers/japan.py`,
`identifiers.japanese_corporate_number`. Things that will be re-derived
otherwise:

- **Identity and standing, nothing about owners.** The NTA publishes name,
  kind (法人種別), head-office address, the English name (~0.3 %), the close
  date and cause, and a merger's successor (承継先法人). No officers,
  shareholders or beneficial owners — the finding never says "none on file".
- **One signed zip a month, behind a form.** The download page's form POST
  needs the session cookie, the `CNSFWTokenProcessor` token field and the
  file number of the first `doDownload(N)` after `id="csv-unicode"`. The cut
  is the file name's date (`00_zenkoku_all_YYYYMMDD`). `--verify` checks the
  OpenPGP signature against the committed key (fingerprint
  `F4109E821F0DE67C4BA1947C4BCD87A24D615230`, `VALIDSIG` from
  `gpg --status-fd`). The builder refuses repeated numbers, more than ten
  malformed rows or fewer than 5,000,000 rows. 30 Oct 2026 file: 5,850,621
  bodies, 790,701 closed, 118 s, 1.3 GB SQLite, 425 MB gzipped — on the
  persistent disk (`NTA_JAPAN_DB_FILE=/var/data/nta_japan.sqlite`).
- **The number**: 13 digits, the first a check digit
  `9 − (Σ dₙ × (1 if n odd else 2) mod 9)` over the 12 to its right (n from
  the right). GLEIF's RA000412 files those 12 digits; RA001075 the 13.
  Scheme `JP-JCN`, value-schemed; the register hop and `REG-JP` follow.
- **Search is over open records only** (a contentless trigram FTS5 table on
  the name and the English name); a closed body is still read by number.
- **Kinds** (`_jp_entity_type`): 101 national organs and 201 local public
  bodies → `stateBody`; 499 (bodies not registered by incorporation) →
  `legalEntity`, never `unknownEntity` (which `cross_check` skips); the rest
  `registeredEntity`. **No ELF or ISO 5009 code**: the kind does not name a
  form precisely enough. A foreign body (401) gets no jurisdiction — its
  address abroad is free text, its Japanese address a `business` address.
- **Status**: a closed record is terminal, dated by its close date, with the
  cause in the register status's words; a struck-off trade-name registration
  is unknown. `hihyoji` (検索対象除外: the address no longer exists) is a
  note on the address, never a status. `assignmentDate` is never a
  `foundingDate` (5 Oct 2015 for every body existing then).
- **A successor is named, never related** (the ClimateTRACE rule): an entity
  statement with no jurisdiction and notes on both sides.
- **The Web-API is live** (application ID issued 2 Dec 2026, in
  `NTA_JAPAN_APP_ID` on Render and in `backend/.env` only — the terms forbid
  sharing it). A number the index lacks is read from `/4/num` (`type=02`); a
  success is cached a day (`nta_japan/num-v1/<number>`), a definitive none is
  `put_absent`, a failure is a degradation (`source_read` beside an index,
  else `source_fetch`) and never cached. The NTA's notice (`API_NOTICE`, in
  Japanese as the terms require) rides on the attribution when the API
  answered. Nothing on the index path touches the response `Cache` (the
  Phase 325 rule).
- **A Web-API 404 is the application ID refused, never "no record"**
  (`cause == "id_refused"`, `ID_REFUSED_DETAIL`); a 403 is the ID
  rate-limited. A count of 0 in a 200 answer is "no record". Every call is
  counted by service (`num`, `history`) and outcome (`API_SERVICES` /
  `API_OUTCOMES`, `/signalstats` → `nta_japan_api`) and charged to a daily
  soft cap (`NTA_JAPAN_DAILY_BUDGET`, 5,000; in memory, so a deploy restarts
  it) — the terms forbid bulk volume.
- **History tab** (the Japan History ticket, decisions A–E, 2 Dec 2026):
  `history_records(number)` reads `/4/num?history=1` **when the tab opens,
  never in a lookup** (E), cached a day under `nta_japan/history-v1/<number>`;
  a failure is `registers_unavailable["nta_japan"]` (`id_refused`,
  `rate_limited`, `refused_budget`, …). No ID → nothing asked, nothing said.
  `timeline/nta_japan.py` compares each row with the one before: 11 a rename,
  12/13 the head office's full address as filed (A), 21 closed (a merger with
  a successor is `SUCCESSION`, the successor named from the index, never
  related), 22/71/72/81 status rows in English with the register's term, 01
  a Tier 3 "Corporate number assigned" (C, never a founding date), 99
  withdrawn (dated by `updateDate`). A corrected row repeating the row
  before's process and date is no event. A registered company's
  `changeDate` is the day the change was registered: basis `RECORDED`,
  worded "as registered" (B). History begins 5 Oct 2015. The frontend
  shows `NTA_API_NOTICE` (pinned to `API_NOTICE` by
  `test_nta_japan_history.py`) in the register note.
- **The watchlist reads the public daily diff files, not `/4/diff`** (the
  Japan watchlist ticket, Stephen, 2 Dec 2026: keyless, the same rows, no
  application ID). `sources/nta_japan_diff.py` + `nta_japan_tick` in
  `watchlist.py`, a register-tier feed (`register: "nta_japan"`). The diff
  page's form token belongs to one request, so the page is read again before
  every file; the Unicode CSV list is the `id="csv-unicode"` section, dated
  in 令和 (`reiwa_day`). Material = `MATERIAL_PROCESSES` and not `correct`;
  01 is never news; a file dated before the watch is skipped; the watermark
  (`meta.nta_japan_last_day`) moves only past a file read; a watermark older
  than the 40 listed files is a `register_gap` catch-up. Nothing is
  downloaded while no Japanese company is watched. Words are the History
  tab's (`timeline.nta_japan.process_words`, `NAME_WORDS`, `ADDRESS_WORDS`);
  `JP_DATE_WORDS` is copied in `lib/watchlist.ts` and parsed by
  `test_watchlist_nta_japan.py`. Tiers `NTA_PROCESS_TIER`: 21 and 81
  escalate, the rest recheck (99 too: a number assigned twice or published
  without consent). No signature check (no gpg in the image).
- Licence `PDL-1.0` (the Digital Agency's Public Data License, CC BY 4.0
  compatible). After merge, run `refresh-nta-japan-index` once by hand:
  until the asset exists `covers_lei` is False and the source is never
  announced.
