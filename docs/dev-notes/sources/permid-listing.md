# Development notes: permid listing

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## The primary listing comes from PermID, frozen in one event (Phase 236)

`opencheck/listing.py` + `frontend/src/lib/listing.ts`; design in
`docs/listing.md`. Things that will be re-derived otherwise:

- **One `listing` lookup event**, started as a task after `gleif_done` and
  awaited before `subject_profile`; `fold_lookup_events` copies it into
  `LookupResponse.listing` as recorded and puts `publicListing` on a *copy*
  of OpenCheck's own GLEIF entity statement for the subject
  (`listing.apply_to_bods` → `own_gleif_target`: stamped `gleif` and
  published by OpenCheck) — so a saved report exports the listing of its own
  day. **Never Open Ownership's verbatim GLEIF statement and no fallback**
  (20 Oct 2026): without OpenCheck's own statement the BODS carries no
  listing, while the event and the page line are unchanged. It is one entry in
  `LOOKUP_EVENT_HANDLERS`. Not a registered source; not in coverage counts.
- **No key → no task, no event, no line.** Gated on `PERMID_API_KEY` *and*
  `OPENCHECK_ALLOW_LIVE`. The UI never says "not listed": `not_listed`
  renders nothing.
- **A PermID failure is `status: "unavailable"` on the event, never a
  `DegradedSource`** (Stephen, 24 Sept 2026). Every reader of
  `degraded_sources` — the verdict, the MCP CAUTION, the batch chip — treats
  an entry as a screen that did not run. **Failures are cached for one
  hour under `permid/unavailable/<LEI>`** (Phase 285) — their own key, so a
  failure never overwrites a listing.
- **A 2xx is only a success if it is a JSON object** (Phase 285). On 3 Oct
  2026 the record service answered `200 application/ld+json` with the body
  `An error has occurred.` for every entity, and permid.org serves its
  website as `200 text/html` at any path. Either is `reason:
  "bad_response"` with a `detail` naming status, content type and a body
  excerpt. **The line names the failure**: "did not answer" only for
  `timeout`; "returned an error" for `upstream_error`/`bad_response`; "is
  limiting requests" for `rate_limited` (`UNAVAILABLE_LINES` /
  `UNAVAILABLE_TEXTS`, mirrored).
- **Search cannot replace the record service.** A quote search result's
  `isQuoteOf` is an *instrument*, and quote search by organisation PermID
  returns nothing; only the organisation record links LEI → primary quote.
- **Check `tr-org:hasLEI` on the organisation record** before using it: the
  search is a text search.
- **Links only for browser-verified venue patterns** (`VENUES` in
  `listing.py`); Euronext gets its ticker *search* page. Never call a venue
  page "filings"; `companyFilingsURLs` stays empty. PermID is not in BODS's
  closed `securitiesIdentifierSchemes`, so `security` is the ticker alone.
- permid.org is behind Cloudflare: a generic library User-Agent gets 403
  (error 1010); the search endpoint 406s on `Accept: application/ld+json`.
  The token is a query parameter — describe errors with `secret_scrub`.

---
