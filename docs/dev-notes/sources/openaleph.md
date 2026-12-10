# Development notes: openaleph

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## OpenAleph: FtM /match step, percolation + mentions enrichment

- The OpenAleph strategy cascade is: leiCode → OC URL → registration
  numbers → **FtM `POST /api/2/match`** → **percolate name
  (`POST /api/2/beta/percolate`)** → free-text `q=` name fallback.
  The match step converts the subject to an FtM Company via
  `opencheck/ftm.py` — bods-ftm's `entity_statement_to_ftm()` when
  installed (the `ftm` extra; Docker + CI ship the ICU toolchain
  g++/libicu-dev/pkg-config that followthemoney → pyicu needs), else a
  built-in converter with parity-tested identical output. **Requires
  `OPENALEPH_API_KEY`** — the flagship edge 405s anonymous POSTs to
  /match even though the app route allows them; without the key the step
  is skipped silently.
- Match-acceptance gating in `match_entity()`: hits whose own properties
  corroborate a subject identifier (leiCode / registrationNumber /
  opencorporatesUrl) are always kept, flagged
  `raw["identifier_corroborated"]` and ranked first; others survive only
  at ≥ 25% of the top hit's score (relative — FtM/BM25 scores vary with
  name length/rarity, so never use absolute thresholds).
- Text-based percolation (OpenAleph 5.3.1, Phase 96 — the endpoint
  OpenCheck requested in [openaleph/openaleph#105](https://github.com/openaleph/openaleph/issues/105)):
  `percolate_text()` POSTs arbitrary text to `/api/2/beta/percolate`
  (beta-namespaced upstream; path lives in `_PERCOLATE_PATH`) and returns
  the stored entities whose name-percolator queries fire on it, each with
  `percolator_match` / `surface_forms` / `score`. **`None` ≠ `[]`**:
  `None` = screen could not run (no key — the edge 405s anonymous POSTs
  like /match — or 404 pre-5.3.1, or HTTP failure); `[]` = ran, nothing
  matched. `fetch_by_name_percolate()` uses it as the subject-name
  strategy (schema=LegalEntity, `_bears_name`-gated — percolation matches
  partial names, slop 2); the name goes as raw JSON body text, **never**
  through the Lucene query_string parser, so the reserved-syntax bug
  class (quotes / `A/S` / dangling `+`) can't occur on this path. The
  `q=` fallback stays for keyless deployments. Hard-won live findings
  (2026-08-13): always pass a selective filter — unfiltered/LegalEntity
  percolation over famous names drowns in near-duplicate registry
  records, while `filter:schema=Person` is high-precision; latency ~1.8 s
  unfiltered on the 2.1M-entity flagship vs ~10 ms topic-scoped.
- **A name-only record is shown, never mapped** (Stephen, 17 Nov 2026,
  option 3 on the ticket "OpenAleph records of Equinor that join no referent
  group"). `_openaleph_strategies` flags a hit a name step (match,
  percolation, `q=`) found with no identifier beyond its OpenAleph id and no
  identifier corroboration (`raw["name_only_match"]`); the pipeline keeps its
  row but neither deepens nor counts it. Mapped, it joined no referent group
  and became the source's second subject (the BODS quality sweep's
  `declaration_subject_not_subject`, every week from 26 Oct).
- Mentions enrichment (OpenAleph 5.3 `/entities/{id}/mentions`): fetched
  once per distinct normalised *name* (two fetches max, Phase 158) and
  applied to every hit carrying that name — "· mentioned in N documents" +
  `raw.openaleph_mentions` (title/collection/category/url per doc). Mentions
  are name-derived, so same-name records share them; enriching by *hit*
  left a third same-name record without the line and it could not group
  with the two above it. Informational only — never identifier
  corroboration.
- Related-party graph screening (`opencheck/openaleph_check.py`, Phase 97):
  `assess_openaleph_names(bods, degraded=, screening=)` runs in the risk
  stage alongside `assess_cross_source_names` / `assess_icij_names` (same
  `asyncio.gather`). ALL related-party names → **two** percolation calls:
  persons broad (`filter:schema=Person` — measured high-precision), entities
  topic-scoped (`_WATCHLIST_TOPICS` — unfiltered entity percolation drowns
  in registry-record noise). `surface_forms` → `names.normalise_name` →
  `subject_statement_id` attribution; then the cross_check gates (0.88
  similarity vs the hit's own names, single-token person guard, birth-year)
  and the cross_check topic ladder → `RELATED_*` signals with
  `source_id="openaleph"` (graph badges work unchanged). Gated matches with
  no signal-mapping topic (poi, corp.disqual, leak/court collections) go to
  the `screening` out-collector → `openaleph_screening` on the
  `risk_signals` event / LookupResponse / ReportResponse → the "Archive
  matches — OpenAleph" section in `components/cdd/QuickCheckPanel.tsx`. Informational, never identifier
  corroboration. No key / HTTP failure → `DegradedSource` records
  (issue #50) — never a silent clean screen. OS+OA duplicate signals for
  the same node are deliberately kept (dedupe keys include source_id) —
  **except `RELATED_PEP`**, merged per upstream record since Phase 247
  (see "PEP signals" below).
