# Development notes: okf

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Open Knowledge Format (OKF) bundle — `okf/`

OpenCheck ships an **[OKF v0.2](https://github.com/GoogleCloudPlatform/knowledge-catalog/blob/main/okf/SPEC.md)
knowledge bundle** at `okf/` — a directory of markdown files with YAML
frontmatter that lets humans and AI agents understand the project, its data
sources, the BODS/LEI standards, and the API. OKF is "metadata as code": every
concept has a required `type` field, cross-links are plain markdown links, and
`index.md` / `log.md` are reserved filenames (see the spec §3–§9). Since the
OKF v0.2 ticket (16 Dec 2026) every concept also says where it came from, in
the v0.2 fields: see "The v0.2 fields" below.

Structure: `overview.md`, `architecture.md`, `glossary.md` (project);
`standards/` (BODS v0.4, LEI/GLEIF anchoring); `api/` (one concept per
endpoint); `sources/` (one **Data Source** concept per registered adapter);
`licensing/matrix.md`.

**Two halves:**

- **Hand-authored** narrative concepts (project / standards / api). Edit these by
  hand. `glossary.md` is not one of them: it is generated from
  `opencheck/glossary.py` (see `docs/dev-notes/glossary.md`).
- **Auto-generated** from the code: `glossary.md`, `sources/*.md`, `sources/index.md`,
  `licensing/matrix.md`, `licensing/index.md`. **Do not hand-edit these** — they
  are produced by the generator below and pull `SourceInfo` + `licensing.classify`.

**Tooling (in `backend/scripts/`):**

- `generate_okf.py` — the "enrichment agent". Regenerates the auto concepts from
  the registry. `--check` validates OKF conformance **and** that the generated
  concepts are in sync with the registry (the dated lines, `at:` and
  `last_modified:`, are ignored in the drift comparison). Run it (without `--check`) and commit after adding/changing
  a source.
- `generate_okf_viz.py` — renders the whole bundle to a self-contained
  `okf/viz.html` (Cytoscape graph + rendered markdown; CDN-loaded, no backend).
  Regenerate after editing concepts.

**CI:** `.github/workflows/vendored-enum-drift.yml` has an `okf` job that installs
the backend and runs `generate_okf.py --check`, so a stale bundle (e.g. a new
source not regenerated) fails the build — alongside the vendored-enum drift jobs.

### The v0.2 fields (the OKF v0.2 ticket, 16 Dec 2026)

Why now: Databricks' Unity Ontology lists OKF among its import formats (not
live on 16 Dec 2026), and a catalogue that imports a concept reads these fields
to decide how far to trust it. The full plan, with the phases not yet done, is
on the Notion ticket "Update OKF bundles to v0.2".

- **`opencheck/okf.py` is the one reader.** The generator, the viewer and
  `tests/test_okf.py` all parse a concept with `okf.parse_concept` (a real
  YAML parse). The viewer's old line-splitting parser would have read a nested
  `sources:` block as keys called `- id` without failing.
- **Every concept carries** `status`, `generated: {by, at}` and, where it has
  them, `sources`. `timestamp:` and a `# Citations` section are v0.1 and the
  check refuses both. A generated concept is written by `process:generate_okf`;
  a hand-written one by `human:StephenAbbott`, and its `at` is edited by hand
  when its content changes.
- **A generated concept cites every source it lists.** `sources` ids
  (`register`, `adapter`, `licence`, `licence-matrix`) are footnote labels in
  the body, so a reader can tell the register's own page from OpenCheck's
  reading of it. The check refuses a footnote with no `sources` id, one with no
  definition, and a definition never cited; code spans are skipped first, so a
  `[^A-Z]` in a regex is not a citation. A hand-written concept may list a
  source without a footnote.
- **Dates come from git, never from today.** `generated.at` and the adapter's
  `last_modified` are the last commit to the adapter module, so a run rewrites
  only the concepts whose code changed. CI checks out one commit, where every
  file's last commit reads as that commit; the generator detects a shallow
  clone and keeps the committed date, and the drift check ignores the dated
  lines. Regenerate in a full clone.
- **`verified` is written from two committed records and nothing else**
  (`generate_okf.trust_fields`; `tests/test_okf.py` compares every concept
  with them). Stamping every concept would give all of them the top tier for
  free, which tells a consumer nothing.
  - *A person's review* — `opencheck/data/okf_reviews.json`, written only by
    `scripts/okf_review.py --confirm`. Gives `human-reviewed` and a
    `stale_after` one `review_interval_months` (12) later, derived from the
    stored review date. The process is `docs/okf-review.md`. Hand-written
    concepts take the same keys: `generate()` rewrites their frontmatter trust
    keys and nothing else, and the drift check covers them.
  - *The weekly source-health sweep* —
    `opencheck/data/okf_machine_checks.json`, written by
    `scripts/record_okf_checks.py` from the sweep's published report in
    `.github/workflows/okf-machine-checks.yml` (Mondays, commits to `main`).
    Gives `machine-confirmed` on a source whose latest sweep status is not
    `fail`; `degraded` and `skipped` neither confirm nor contradict an earlier
    pass. The sweep was chosen over the five-source live-smoke tier the plan
    named because it already reads every registered source through its
    adapter and asserts shape and provenance.
- **An adapter outside the registry still has a concept**
  (`generate_okf.UNREGISTERED`, held equal to `_DELIBERATELY_UNREGISTERED` in
  `tests/test_sources.py` by a test): `status: draft` for one that needs an
  operator's local files, `deprecated` for one that can no longer be enabled,
  with a `# Status` section saying why and `registered: false`. A new
  deliberately unregistered adapter needs an entry there.
- **Left out on purpose:** `usage_count` (it means how often the source's own
  page was used, not how often OpenCheck called it), `last_modified` on
  external pages (not tracked), and `live_available` in any form (it depends
  on which API keys are set). `stale_after` comes only from a stored review
  date, never from today.
- **`stale_after` never fails the build.** `--check` prints a concept past its
  date and exits 0: a date going by must not break a push that changed nothing.
- **Actors.** The spec (§7) names `<producer>/<version>`, `human:<id>` and
  `process:<id>`; its own sample bundles also use `team:<slug>` for a source's
  `author`, which is what `team:opencheck`, `team:gleif` and
  `team:open-ownership` follow. Trust tiers key off `human:` only.
- **Found from the site:** `/llms.txt` and the home page's Markdown link the
  bundle on GitHub.
- **A concept's title can be longer than the source's name** (Stephen, 16 Dec
  2026). `OKF_TITLES` in `generate_okf.py` gives the bundle its own title where
  `SourceInfo.name` leaves an acronym unexplained ("GLEIF" becomes "GLEIF —
  Global Legal Entity Identifier Foundation"). The site keeps the short name;
  never lengthen `SourceInfo.name` for the bundle's sake. Pattern: "ACRONYM —
  full name (country)". Leave a source out rather than guess an expansion. A
  new source whose name is an unexplained acronym gets an entry.
- **A review ends when what it vouched for changes** (16 Dec 2026).
  `okf_review.py --confirm` stores `generate_okf.review_fingerprint(concept)`
  in the record: for a source, a hash of its description, licence and the
  terms read from it, attribution, home page and key requirement; for the
  glossary, its rendered definitions; for a hand-written page, its body.
  `trust_fields` ignores a review whose fingerprint no longer matches
  (`review_stands`), so the regeneration that follows a code change drops the
  human tier by itself and `--pending` lists the concept as changed. Titles
  and dates are not in the hash. The licensing matrix has no fingerprint (it
  would lapse with every new source). Never copy a fingerprint by hand to keep
  a review alive: the person reads the concept again.

### Keeping the bundle current (what each kind of change needs)

`docs/okf-review.md`, "When OpenCheck changes", is the table, written for
Stephen and for whoever makes the change. In short:

- **New source:** regenerate both files and commit with the adapter; add an
  `OKF_TITLES` entry if the name is an unexplained acronym; add a row to the
  Notion board "OKF concept reviews" (under the ticket "Update OKF bundles to
  v0.2") with Review "To review"; tell Stephen it is waiting. Never record a
  review for him.
- **Changed source facts, an edited hand-written page, a changed glossary
  definition:** regenerate; the review ends by itself; set the board row back
  to To review.
- **New feature that needs its own concept:** a hand-written page under
  `okf/` with `generated.by: human:<id>`, linked from its folder's `index.md`,
  a line in `okf/log.md`, both generators, a board row. A change to an
  existing endpoint belongs in that endpoint's page, not a new one.
- **Removed source:** regenerate, delete its entry from `okf_reviews.json`
  (a test fails a review for a concept that does not exist), archive the row.
- **"Sync the OKF reviews"** (Stephen's phrase): read the board; for each
  Confirmed row whose concept `--pending` still lists, run
  `okf_review.py --confirm <Path…> --on <the day he read it>`; fix each Needs
  change row in the code and set it back to To review; one pull request.
