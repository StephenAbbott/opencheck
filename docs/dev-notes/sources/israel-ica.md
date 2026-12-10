# Development notes: israel ica

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Israel's change log on History and the watchlist (the ica-changes ticket, 11 Nov 2026)

`sources/ica_israel_changes.py` (the one reading of a request code),
`timeline/ica_israel.py`, the `change` table in `build_ica_israel_index.py`,
`scripts/diff_ica_israel_index.py`, `ica_israel_tick` in `watchlist.py`.
Stephen's decisions (11 Nov 2026) and the things that will be re-derived
otherwise:

- **`ica-changes` says that, never what.** One row = a request of one type
  registered for one corporation on one day (number, code + Hebrew words,
  day, charge id on charge rows) — no person, share count, old or new name,
  new status. 564,796 rows, 97 codes; `(number, code, day, charge_id)` is
  unique (`_id` is load order). **The day is the request's latest status
  update, not its filing day**: a request whose status moves comes back under
  the new day and the old key goes (12 Nov 2026: 250 rows a night, up to 334
  days old). So every wording says "recorded", never "filed" (Stephen,
  12 Nov 2026): `value_new` on a notable row is "Change of name (…)
  recorded", never a state reached; dates are `DateBasis.RECORDED`. Share
  requests are Tier-1 `SHARES_FILED` (the enum keeps its name) worded
  "recorded; parties not published", one entry each; never on QuickCheck.
- **The file keeps exactly a year; the index keeps more.** `--previous`
  carries rows older than the window forward from the build being replaced
  (`retained=1`, `first_seen` kept; a row withdrawn inside the window is
  counted, not kept). A build without `--previous` starts the history again —
  the workflow fetches the previous asset first. `registers_kept_since` on
  `/history` names the day OpenCheck's copy starts. An index built before the
  change log has no `changes_cut` meta: `change_rows` answers None.
- **Material for the watchlist** (`MATERIAL_GROUPS`): shares, capital,
  directors, name, status, merger, attachment, classification — **charges are
  not** (140k a year). The diff lists new material rows by key against the
  build replaced, plus name / status / sub-status / violating-mark changes;
  the first build with a log diffs no filings. The tick is Estonia's
  (`_register_delta_tick` with an `_RegisterFeed`); a new register joins the
  tier as another feed, its own `<prefix>_*` state fields and its words in
  `routers/watch.py` (`register_sentence`, `_catch_up_sentence`) and
  `lib/watchlist.ts` (`triggerSentence`, `registerTriggerLines`).
- **After merge**, run `refresh-ica-israel-index` once by hand: the first
  run builds the change log and publishes an empty delta day; the watchlist
  reads filings from the second run on.
