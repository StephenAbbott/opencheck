# Development notes: netherlands kvk

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## KvK (Netherlands) — paced, not retried (the KvK request-pacing ticket, 27 Oct 2026)

- `opendata.kvk.nl` allows **one request per minute per IP** (plus 200 per five
  minutes across all callers) and answers a spent minute with a bare 429 — no
  `Retry-After`, no `RateLimit-*` headers.
- Pacing lives in `opencheck/host_throttle.py`, installed by `build_client()`
  inside the GLEIF wrapper, so no adapter opts in. A request that cannot get a
  slot within `OPENCHECK_KVK_THROTTLE_MAX_WAIT_S` (20 s; under the lookup's
  30 s source budget) raises `HostRateLimitedError` **without being sent**; a
  429 penalises the process one full window and is re-sent only if the
  caller's deadline allows. The sweep sets the wait to 130 s and the `kvk`
  probe's `timeout_s` to 150 s. `OPENCHECK_KVK_RATE_LIMIT_PER_MINUTE=0`
  disables it (conftest does).
- **The adapter has no retry loop** — a retry after a refusal cannot beat a
  one-a-minute quota, and the old 2 + 4 + 8 s loop only spent the window. It
  holds one lock per KvK number and re-reads the cache inside it, so a lookup
  and its `/deepen` send one request. A refusal is a `rate_limited`
  degradation ("not sent"), never cached, and the card says "Did not answer"
  with Try again (the degraded-empty-answer rule under Coverage).
- **KvK also refuses correctly paced requests** (27 Oct 2026: 429 · 200 · 200 ·
  429 at 61 s spacing from a fresh IP) — its shared 200-per-five-minutes cap.
  Stephen's decision: leave it, honestly worded, with the retry. The bulk
  file (`kvk.nl/download/kvk-open-dataset-basis-bedrijfsgegevens.zip`, 12.9 MB
  zip, 1.93M rows) carries **no KvK number and no name**, so it cannot be an
  index tier; KvK was asked (27 Oct 2026) whether a keyed bulk file exists.
- **KvK's reply (17 Nov 2026) settles both questions.** The 429s on paced
  requests are the shared pool, and KvK raises neither limit for anyone. The
  bulk file will not gain the KvK number: Wet hergebruik van
  overheidsinformatie art. 2(1)(h) keeps personal data in public registers out
  of re-use, so KvK keeps anything that could be personal out of the
  High-Value Dataset (BV/NV only, no names, no linkable bulk rows). The card
  names the limit that refused — this server's minute, or the shared pool
  (a KvK 429, or the throttle's penalty after one: `after_refusal` on
  `HostRateLimitedError`). `kvk` is in `knowability.RECORD_ONLY_SOURCES`; the
  reader's explanation is `docs/sources.md` § KvK. A rolling harvest of the
  111,717 in-scope LEIs (78+ days from one IP) is off the table; KvK is not a
  source a whole-LEI monthly series can read.
- **Answers live on the persistent disk for 30 days** (Stephen, 17 Nov
  2026): `OPENCHECK_KVK_CACHE_DIR=/var/data/kvk` in `render.yaml`,
  `kvk_cache_max_age_days` 30. Unset, the cache is the ephemeral data root
  and every deploy re-asked the shared pool for every Dutch card. A 404 is
  still `put_absent` (7 days). A status change can show up to 30 days late.
  The BODS series docs say KvK is left out (`docs/bods-series.md`).
- **No paid-API fallback** (Stephen, 27 Oct 2026): KvK's authenticated API
  needs a Dutch-registered subscriber and is not openly licensed.
- Another host with a per-IP quota joins with one entry in
  `host_throttle._LIMIT_READERS` and two settings. GLEIF keeps its own
  throttle.

---
