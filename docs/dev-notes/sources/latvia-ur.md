# Latvia — Register of Enterprises (`ur_latvia`)

Split by area from `CLAUDE.md`, which has the index.

## Latvia: an optional file never costs the register card (the 30-second-limit ticket, 24 Dec 2026)

The register's tables are read from data.gov.lv (CKAN). Former names come from
a daily file on another host, `dati.ur.gov.lv`, which has been down on and off
since 21 Dec 2026. The names are optional; the card is not.

- **The names file is read beside the other tables**, never before them.
- **One failure pauses it for an hour** (`_NAME_HISTORY_PAUSE_S`), in this
  process only. A pause is not a cached absence: nothing is stored.
- **A whole `fetch` has 25 s** (`_FETCH_DEADLINE_S`), inside the lookup's 30 s.
  A table that has not answered by then is `unread` and a degradation, and the
  card is shown with the rest. Keep it under `lookup_timeout_s`: past that the
  pipeline cancels the fetch and the whole card is lost.
- **The fallback is an older copy and says so.** CKAN's copy of the names was
  last reloaded on 24 March 2025. A bundle that used it carries
  `former_names_as_of` (on the hit's `raw` too), is not cached, puts a line
  under the finding (`frontend/src/lib/sourceNotes.ts`) and makes the History
  tab's Latvian read `partial`.
- **The older copy is asked for beside the file**, unless the file is already
  cached, and the wait for the file ends at 10 s even if the request is slow to
  cancel. In production on 24 Dec 2026, with the copy read after the file, the
  first check still took the whole 25 s; checks during the pause took 3 to 9 s.
  Why that first check was so slow was not found (it is about 12 s in a cloud
  container, on Python 3.13 and through a proxy; production is 3.11). Measure a
  change with `/lookup-source?lei=…&source_id=ur_latvia` on the deployed
  service, once more than an hour after the last failure.
