# OpenCheck — development notes for Claude

## Local commands (macOS)

Use **`python3`**, not `python`, in all documented commands and examples — macOS
ships Python 3 as `python3` and has no bare `python` on the PATH (`python …`
fails with `command not found`). The same applies to any one-off scripts and the
test suite below.

## After every commit: post the local run commands

After making **any** git commit during a session, post (in the chat) the commands
the user needs to bring the stack up locally on the branch just committed to, so
they can test immediately. The workspace is mounted from the user's disk, so the
commits already exist locally — the user **checks out** the branch, they don't
fetch/pull from origin.

Template (fill in `<branch>`):

```
cd ~/code/opencheck
rm -f .git/*.lock 2>/dev/null            # clear any leftover sandbox lock files
git checkout <branch>

# Backend (one terminal):
cd backend && uv sync && uv run uvicorn opencheck.app:app --reload --port 8000

# Frontend (another terminal):
cd frontend && npm install && npm run dev
```

Notes to add when relevant: uvicorn `--reload` picks up backend changes
automatically, but the Vite dev server must be **restarted** to pick up new files
or `vite.config.ts` / `.env.local` changes; `.env.local` already proxies the API
to `http://127.0.0.1:8000`; `uv sync` / `npm install` are only needed when
dependencies changed but are harmless to run otherwise.

---

## Branches, pull requests and the phase number (Phase 347)

Several chats work on this repo at once, one per Notion ticket. The rules that
let them land without colliding:

- **Never choose a phase number.** It is assigned when the pull request merges,
  by `.github/workflows/stamp-phase.yml` running
  `backend/scripts/stamp_phase.py` on `main`. Do not read the highest row of
  `docs/status.md` to pick "the next one", do not name a branch, a commit, a
  test or a docstring after a number that has not been assigned, and do not
  ask whether a number is "taken". Refer to the work by its ticket or slug
  until the stamp lands; afterwards the row on `main` says what number it got.
- **Branch off `origin/main`** (fetch first — the local checkout is routinely a
  stale merged branch), named for the work: `feat/<slug>`, `fix/<slug>`,
  `chore/<slug>`. Never `phase-N-…`.
- **Do not edit `docs/status.md`, `README.md`'s Status section or
  `frontend/src/lib/statusMarkdown.json`.** Instead add **one file** under
  `.phases/pending/` — the title, the README sentence, the test-count deltas
  and the narrative; format in `.phases/pending/README.md`. The stamp writes
  the row (citing the merge commit), bumps the spelled-out count, applies the
  deltas, rewrites the Latest line, regenerates the JSON and deletes the file.
  `python3 backend/scripts/stamp_phase.py --check` validates it;
  `--apply --dry-run` shows the row it will write. The pull-request check
  refuses a branch that both adds a changeset and hand-edits those files.
- **One commit or several — it no longer matters.** The two-commit
  implementation-then-stamp shape, and the never-rebase rule that protected
  the stamp's hash citation, are gone: the row is written after the hash is
  final. Rebase or merge `origin/main` into the branch freely before opening
  the PR.
- **Before opening the PR:** `git fetch origin && git merge origin/main` (or
  rebase), run `uv run pytest -q` **and** `uv run python scripts/mypy_ratchet.py`
  from `backend/`, and the frontend suite where the frontend changed. Then
  `gh pr create`; CI is the gate.
- **The PR body names its Notion ticket** — a line `Notion: <ticket URL>`
  (the `app.notion.com/p/…` link) near the top, when the work has one. The
  release steward (a scheduled Claude task, twice a day) merges green PRs,
  confirms the stamp and the deploy, and then logs the phase number on that
  ticket and moves it to Testing; without the link it has to match on the PR
  title and may not find it. Then **leave the PR alone**: do not watch CI or
  merge it yourself, and never merge another chat's PR. A PR that must not be
  merged yet says so in its title (`WIP`, `DO NOT MERGE`, `hold`) or carries
  the `hold` label.
- Everything else a phase must update stays as it was — `docs/` where the
  phase touched that surface, the OKF bundle, source counts, curated
  narratives.

---

## Architecture overview

- **Backend**: FastAPI, split into `backend/opencheck/routers/` (health, search, lookup, export).
- **Frontend**: React + Tailwind, split into `frontend/src/components/` (icons, risk, export, cdd).
- **Sources**: each adapter lives in `backend/opencheck/sources/<name>.py`, registered in `sources/__init__.py`.
- **BODS mapping**: each adapter has a corresponding `map_<name>()` function in `bods/mappers/<country or source>.py` (Phase 246), re-exported from `bods/mapper.py` and exported from `bods/__init__.py`.

---

## Lookup architecture: ONE pipeline drives both /lookup and /lookup-stream (Phase 47)

`routers/lookup.py` has a single async generator, `_lookup_pipeline()`, that
resolves the GLEIF anchor, builds derived identifiers, dispatches adapters,
converts results to SourceHits, deepens and assesses risk. It yields
`(event, payload)` tuples; `/lookup-stream` serialises them as SSE and
`/lookup` collects them into a `LookupResponse`. The endpoints **cannot
diverge** — the old hand-synchronised sync/SSE copies (and the
Corporations Canada regression `603c086` they caused) are gone.

**Adapters are self-describing.** Each national-register adapter declares its
lookup wiring on its own class (see `sources/base.py`):

```python
class BrregAdapter(SourceAdapter):
    id = "brreg"
    lookup_derivers = (
        LookupDeriver(frozenset({NO_RA_CODE}), "no_orgnr", normalise_orgnr),
    )
    lookup_pass_legal_name = True
```

`routers/lookup.py` builds `_RA_DERIVERS` and `_REGISTRY_SOURCES` from the
REGISTRY at import time; an adapter that declares lookup keys without a
matching `_bh_<name>()` hit builder raises at import. Special cases:
`lookup_dispatch_keys` overrides the dispatch key when it is derived
elsewhere (rpvs_slovakia reuses rpo's `sk_ico`; companies_house uses the GB
jurisdiction special case). BODS mappers are found by convention —
`opencheck.bods.map_<source_id>` — there is no `_MAPPERS` dict.

`tests/test_lookup_pipeline.py` enforces all of this (deriver keys must have
dispatch specs, specs must match adapter declarations, mappers must exist,
missing builders fail fast) and pins sync/stream parity.
`tests/test_sources.py` discovers adapter modules from the filesystem — no
hand-maintained expected-source lists anywhere. Deliberately unregistered
bulk/offline adapters are allowlisted in `_DELIBERATELY_UNREGISTERED`.
LEI-keyed sources (opensanctions, openaleph, climatetrace, bods_gleif) and
SEC EDGAR are handled inside `_dispatch()` / `_lookup_pipeline()` directly.

### Checklist for a new adapter

`backend/scripts/new_source.py <id> --name "<Name>"` writes the adapter,
schema, mapper, hit builder, tests and fixture from
`scripts/source_template/` and makes the registration edits below (registry,
exports, `SOURCE_NAMES`, config, credentials, `.env.example`, probe,
`field_sources.NOT_IN_TABLE` when no country, `FALLBACK_SOURCE_COUNT`).
Reader's guide `docs/adding-a-source.md`; the committed output for a fictional
source is `docs/examples/acme_data/`, pinned to the templates by
`tests/test_new_source_scaffold.py` — change a template, regenerate the
example (`python3 scripts/new_source.py --write-example`). Use it for a
provider's source; a source of OpenCheck's own still needs every item below.

- [ ] `sources/<name>.py` — adapter class with `lookup_derivers` /
      `lookup_pass_legal_name` declared on the class
- [ ] `sources/schemas/<name>.py` — Pydantic bundle schema
- [ ] `sources/__init__.py` — import + REGISTRY entry
- [ ] `bods/mappers/<country>.py` — `map_<name>()` in its own module (a new
      country, or the existing module for that country), re-exported from
      `bods/mapper.py` (+ `bods/__init__.py` export). **Not in `mapper.py`
      itself** — Phase 246 moved every per-source section out and
      `tests/test_mapper_modules.py` fails on a new `map_*` defined there. A
      module imports from `..statements` and its siblings, never from
      `..mapper` (a cycle; the same test checks it). Phase 168 moved the shared
      statement factories to `bods/statements.py`.
      The register's own entity-type wording ("Local Company", "Public")
      goes to `entityType.details` via `make_entity_statement(entity_details=…)`,
      **never** `entityType.subtype` — a closed v0.4 codelist. A registry-wide
      guard in `tests/conftest.py` fails any test whose mapper emits an
      invalid subtype (Phase 214)
      The same guard (Phase 239) fails a test whose mapper emits a
      `jurisdiction.code` / `nationalities[].code` that is not ISO 3166, an
      identifier with an `id` and no `scheme`, or v0.3's
      `incorporatedInJurisdiction` — see "The risk engine's input contract"
- [ ] `routers/hit_builders.py` — `_bh_<name>()` hit builder (only this).
      Moved out of `routers/lookup.py` in Phase 168 and re-exported from it
- [ ] `tests/test_<name>.py` — adapter + mapper tests
- [ ] `accuracy_set/<company>.json` — one company whose right answer you read on
      the register itself; a new risk signal adds one too (`docs/accuracy-test.md`)
- [ ] `.env` — API key if required (never committed)
- [ ] `README.md` + `ATTRIBUTIONS.md` — document the source
- [ ] `docs/sources.md` — add the adapter row (keep it in sync with `REGISTRY`;
      the active table = `REGISTRY` minus env-gated bulk-only adapters), and
      refresh the source counts in `README.md` (intro paragraph + adapter-table
      pointer line) and the social card `docs/social/opencheck-social-b.html`
- [ ] **Frontend homepage source count** — read from `GET /instance`
      (`source_count`, the REGISTRY's length) by `lib/instance.ts` since Step 2
      of the "OpenCheck Out" ticket; the hero subline in `App.tsx` and How it
      works in `HomePanels.tsx` both call `sourceCount()`. Only the fallback
      `FALLBACK_SOURCE_COUNT` in `lib/instance.ts` is hard-coded: keep it equal
      to the registry so the first paint matches. `og_image.py` needs no edit —
      `_source_count()` reads the REGISTRY.
- [ ] **Regenerate the OKF bundle** — run `python3 backend/scripts/generate_okf.py`
      and `python3 backend/scripts/generate_okf_viz.py`, then commit the resulting
      `okf/` changes **in the same commit as the adapter**. The CI `okf` job runs
      `generate_okf.py --check` and fails on drift, so a new/changed source that
      isn't regenerated breaks the build (this is what broke the four commits after
      `malta_mbr`). The dates in a concept (`generated.at`, `last_modified`) are
      the last commit to the adapter, read from git, so a regeneration rewrites
      only the concepts whose code changed: commit whatever it changes. Run it
      in a full clone (in a shallow one it keeps the committed dates). Never
      add `verified` by hand: see `docs/dev-notes/okf.md`. A new source's concept
      is unreviewed: give it a longer title in `OKF_TITLES` if its name is an
      unexplained acronym, add its row to the Notion board "OKF concept
      reviews" and tell Stephen it is waiting (`docs/okf-review.md`, "When
      OpenCheck changes"). Changing a source's description, licence or
      attribution ends its recorded review; that is intended.

---

## Available skills

Two Cowork skills are available and should be used proactively:

- **`/beneficial-ownership-data`** — use for any questions about beneficial ownership data, policy, registers, the BODS standard, FATF, EU AML, GLEIF→BODS mapping, OpenOwnership, or BO data in procurement/extractives.
- **`/gleif-data`** — use for any questions about LEIs, the GLEIF registry, LEI issuers (LOUs), registration authorities, ownership relationships in GLEIF, or LEI statistics. Has live access to the GLEIF API and Statistics MCP servers.

---

## Identifier corroboration rule for `SourceHit.identifiers`

When building a `SourceHit` in `routers/lookup.py`, only include an identifier in `identifiers` if the source **independently publishes or validates** that identifier. The reconciler (`reconcile.py`) uses the presence of an identifier across multiple hits to assert cross-source corroboration — putting a borrowed identifier on a hit that doesn't actually contain it creates a false confirmation in the UI.

Specific rules:

- **`wikidata_qid`** — only on the **Wikidata** hit. Companies House and GLEIF do not publish Wikidata mappings; omitting it from their hits was fixed in commits `3454a36` and `fbc458e`.
- **`lei`** — only on hits from sources that independently publish or validate LEIs (e.g. GLEIF; OpenCorporates only where its own record carries the LEI — `opencorporates.publishes_lei`). Do not propagate `lei` from the derived dict to registry adapters (CH, KvK, etc.) that received it as a lookup key rather than asserting it themselves.
- When in doubt: if the source's own data payload doesn't contain the identifier, don't put it in `identifiers`.

---

## A failure is never cached as "no record" (Phase 262)

`Cache.put_absent(key)` is the only way to remember that an upstream has no
record, and only for a **definitive** answer — HTTP 404, or 402/403 for an
endpoint the account's tier lacks. `Cache.get_payload` stops honouring a
cached absence after `cache.ABSENT_TTL_DAYS` (7), whatever `max_age_days`
says. A 5xx, a 429, a network error or an unreadable body is **never
cached**: record a `degradation` (`reason_for_failure("HTTP 503")` etc.) and
return. Until Phase 262 ARES cached any VR `HTTPStatusError` as `None` and
then cached the bundle built from it, and OpenCorporates' `_get_optional`
cached `None` on any exception — neither expired, so one outage made a
company read "found, nothing filed" until the next deploy. A bundle built
while a part was absent or failed must not be cached either (ARES caches its
bundle, under `ares/bundle-v3/`, only when VR returned data).
`tests/test_cache_hygiene.py` pins both.

## Other conventions

- **CI (Phase 266).** `tests.yml` and the drift checks run on a pull request
  and on a push to `main` — once per change, not twice — and a newer push to a
  PR cancels the run it supersedes. Every job has `timeout-minutes`. Every
  action is pinned to a commit SHA with its tag in a comment (Dependabot,
  `.github/dependabot.yml`, proposes the updates); add a new action the same
  way. Workflows are `contents: read` at the top, and only the job that uploads
  a release asset asks for `contents: write`, with `persist-credentials: false`
  on its checkout (uploads use `GH_TOKEN`). **One workflow pushes:**
  `stamp-phase.yml`'s `stamp` job commits the phase row to `main` (Phase 347)
  with the default token; if `main` ever gains a protection rule that blocks
  `GITHUB_TOKEN`, that job needs a token with bypass permission.
  **A second pushes since the Medium-feed ticket (20 Nov 2026):**
  `import-medium-feed.yml` commits new blog posts to `main` (data/blog only,
  `[skip ci]`), after the blog tests pass on them.
  **A third pushes since Step 7 of the "OpenCheck Out" ticket (12 Dec 2026):**
  `release.yml` (monthly on the 1st, or by hand) commits the version bump and
  the dated `CHANGELOG.md` section to `main` (`[skip ci]`), pushes a
  `vYYYY.MM.N` tag and creates the GitHub release; see
  `docs/dev-notes/instance-and-blog.md`.
  **A fourth pushes since the OKF v0.2 ticket (16 Dec 2026):**
  `okf-machine-checks.yml` (Mondays) commits the week's source-health sweep,
  as machine checks, and the regenerated `okf/` bundle to `main` (`[skip ci]`);
  see `docs/dev-notes/okf.md`.
  `dependency-audit.yml` runs pip-audit over the locked runtime dependencies
  when `pyproject.toml` / `uv.lock` change and weekly. `openaleph-client` was
  removed — nothing imported it, and it held urllib3 at 1.x; the OpenAleph
  User-Agent version it supplied is now the constant `_OA_VERSION`.
- API keys go in `.env` only — never committed to the repo.
- **Never put `str(exc)` or `f"{exc}"` into a response, an SSE event or anything
  stored** — use `opencheck.secret_scrub.describe_exception(exc)` (or
  `safe_message(exc)` without the type prefix). httpx puts the full request URL
  in every `HTTPStatusError`, and CVR (`?apiKey=`) and OpenCorporates
  (`?api_token=`) authenticate in the query string, so a 401 used to carry the
  key into `source_error`, the replay cache and saved reports (Phase 233). A
  status error becomes `HTTPStatusError: HTTP 401 Unauthorized from <host>`;
  anything else is scrubbed of configured secret values, credential-named query
  parameters and URL userinfo. `tests/test_secret_scrub.py` pins every sink.
- **A person's address is the country only, in the raw bundle as well as the
  BODS** (2 Jan 2027). `/deepen`, the export manifest and saved reports
  republish the bundle, so an adapter drops the street before it returns or
  caches it. An entity's address is kept. New Zealand's
  `fetch_with_addresses` is the one exception, for grading name matches only.
- Schema files use `extra="allow"` via `_Base` so unknown API fields don't break validation.
- `validate_raw()` is called at the end of `fetch()` on the fully-assembled bundle, before returning.
- BODS interest type for **directors/managing officials** is `seniorManagingOfficial`, not `appointmentOfBoard`.
- `appointmentOfBoard` is for right-to-appoint-and-remove style ownership interests.

---

## Deployment

- Backend is deployed on **Render** (https://api.opencheck.world). Environment variables (API keys, etc.) must be set in the Render dashboard as well as in `.env` for local development.
- **The frontend is served by the same service** (the Phase 88 single-service cutover): `opencheck.world` and `api.opencheck.world` both point at `opencheck-api`, which serves the built SPA from `/app/frontend_dist` (`OPENCHECK_FRONTEND_DIST`, `app.py`'s `spa_fallback`). The CORS origin is `OPENCHECK_CORS_ORIGIN`.
- **The `server: cloudflare` / `cf-cache-status` headers are Render's edge**, not a Cloudflare zone of ours: DNS is at GoDaddy. Render **Edge Caching** is on at "Common static files" (a dashboard setting, not in `render.yaml`; every deploy purges it). What it may keep is decided by our `Cache-Control` headers — `static_cache.py`: hashed `assets/*` a year, the HTML shell, `version.json`, `robots.txt` and `sitemap.xml` never, other static files an hour; a file download with no header of its own is `no-store`. Never choose "All files": JSON answers without a `Cache-Control` would be held for two hours.
- **A merge is not a deploy** (24 Dec 2026). The service has a disk, so a deploy is a restart with the site down; Render's auto-deploy is off and `.github/workflows/deploy.yml` (`backend/scripts/deploy_production.py`) deploys `main` overnight, after the release steward's two runs, and when someone presses "Run workflow" for an urgent fix. It does nothing when `main` holds nothing new, unless the last deploy is over 20 hours old (the rebuilt data indexes load at boot). **No other workflow calls the deploy hook.** `/health` names the deployed `commit`.
- Commits that need not go live also carry `[skip render]` (the phase stamp, the OKF checks; Render ignores `[skip ci]`), and `buildFilter` in `render.yaml` lists what deploys: both matter again if auto-deploy is turned back on. A new `COPY` in `backend/Dockerfile` goes in the filter and in the script's `PATHS` (`tests/test_render_deploys.py`). A page whose files answer 502 says OpenCheck is restarting and reloads itself (the inline script in `frontend/index.html`).
- **First-load size is measured**: `frontend/scripts/measure-cold-load.mjs` (cold load, unthrottled and slow 4G). The "Speed up first load" ticket has the before/after tables.

---

## INPI (France) — legal publishing prohibition

**Security constraint — must never be relaxed.**

INPI entries where `beneficiaireEffectif == True` MUST be silently skipped and never included in any output, BODS statements, or API responses. This is required by French law (Loi Sapin II / décret 2017-1094), which prohibits republishing beneficial ownership data from the INPI register. Always check this flag before processing any INPI record.

### BO rows are stripped from the raw payload too (Phase 262)

`sources/inpi.py::strip_beneficial_owners` removes every list item with a
truthy `beneficiaireEffectif` (and any `beneficiairesEffectifs` block), walking
the **whole** payload — historical formalities included. It runs before the
payload is cached **and** in `_make_bundle`, so an entry cached before Phase 262
is still never served raw. Dropping the rows only in the mapper was not enough:
`/deepen` returns an INPI bundle's `raw` to the Data drawer (`republish_raw`
defaults to True). Never move the strip into the mapper, and never add a path
that returns the RNE payload without going through `_make_bundle`.

### A 404 is an answer; a SIREN can have spaces (Phase 205)

- **The RNE does not hold associations or foundations** without a commercial
  registration (Transparency International France, `969500AEH12X8M5XEO53`,
  an *association déclarée*). `/api/companies/{siren}` answers 404 for them.
  `fetch` returns `{"company": None, "is_stub": False, "not_found": True,
  "coverage_note": COVERAGE_404}` (not cached; every other status still raises).
  `_bh_inpi` turns it into a **note card**, the KvK pattern (Stephen, 11 Sept):
  row sentence `finding_inpi` ("No record in the Registre National des
  Entreprises, which does not cover associations or foundations without a
  business activity."), the fuller note in the drawer, **no `siren` identifier**
  (INPI published none; the reconciler would read it as corroboration), and the
  MCP `sources` row stays `found: false` with the note attached. The row
  sentence matters: the drawer is not opened for a card with no statements, so
  a coverage note alone — which is all KvK has — stays out of sight.
- **`normalise_siren` removes all whitespace** and raises `ValueError` on
  anything that is not then 1–9 ASCII digits. GLEIF writes `542 051 180` for
  some issuers; stripping only the ends sent `/companies/941%20395%20501`.
- **The health probe asserts `expect_fields=("company",)`.** Without it a 404
  on the probe SIREN — now a quiet miss — would go green.

---

## Test suite

- Run `uv run pytest -q` from `backend/` (what CI runs, with `uv sync --extra ftm`
  first — without the extra ~20 icij/openaleph tests skip or fail). The current
  totals are the closing paragraph of `docs/status.md`; do not copy a count here.
- **The suite is offline by construction (Phase 266).** `conftest.py` sets
  `OPENCHECK_WARM_CACHES_ON_START=0`, so `with TestClient(app)` no longer runs
  the lifespan's boot downloads (GEM CSVs, the GLEIF GEM↔LEI mapping, the bulk
  indexes), and installs `tests/_network_guard.py`: any connection past
  loopback, or DNS for any name but localhost, raises `NetworkBlocked` (an
  `OSError`, so code takes its outage path) **and** fails the test during which
  it happened — the recorded attempt fails it, not the exception, which code
  under test is built to swallow. The guard also removes `HTTP(S)_PROXY` for
  the run, since a proxy on loopback would carry every request past it. Mock
  with respx / pytest-httpx; a test that must reach the network is
  `@pytest.mark.live`. `--run-live` leaves the network alone. A test that is
  *about* the warm-up turns it back on and stubs every step
  (`tests/test_offline_suite.py::stub_every_warm_up`, which fails if the
  warm-up grows a step it does not name). Verified with the network namespace
  removed (`unshare -rn`), not only by the guard.
- **The suite is dataless by construction too** (the "test suite reads whatever
  release assets a developer has on disk" ticket, 28 Oct 2026). A local asset
  must never change a verdict: one commit gave 40, 31 and 25 failures on one
  machine depending on what sat in `data/`. `tests/_data_root.py`, installed
  at conftest import, points `OPENCHECK_DATA_ROOT` at a per-session temp tree
  **seeded from the tracked `data/` files** (real directories, one symlink per
  file — `git ls-files`, else `TRACKED_FALLBACK`), so the curated bundles
  resolve and every write lands in the temp tree; and it removes asset paths
  exported in the shell (every `Settings` alias ending `_FILE` / `_DB` /
  `_DIR`, plus `DIRECT_ENV_ASSET_PATHS`). A developer's own
  `OPENCHECK_DATA_ROOT` is overridden. A test that reads a real asset takes
  `@pytest.mark.local_data("meip.sqlite", …)` (paths relative to the data
  root): it runs against the developer's real root when every named asset is
  there and skips otherwise, so it skips in CI. Read assets through
  `data_root()` / the module's `db_path()`, never `Path(__file__)…/"data"`,
  or no test can isolate it. A new `os.environ.get("X_PATH")` in the package
  fails `test_dataless_suite.py` until it is named in
  `DIRECT_ENV_ASSET_PATHS`; a new process-wide store on a data-root file
  joins `_STORE_RESETS`.
- Async adapter tests use `pytest-asyncio` with `asyncio_mode = "auto"` (set in `pyproject.toml`).
- HTTP mocking: use `respx` for httpx-based adapters; use `unittest.mock.AsyncMock` with `patch("...build_client", ...)` for adapters that call `build_client()` directly.
- GraphQL adapters (CVR): mock by inspecting the request body (`request.content`) to route different query strings to different fixture responses.
- `tests/test_sources.py` discovers adapter modules from the filesystem and `tests/test_app.py` compares `/sources` with `REGISTRY` — neither needs an entry for a new adapter; a deliberately unregistered one goes in `_DELIBERATELY_UNREGISTERED`.
- **mypy is a ratchet (Phase 266).** `[tool.mypy]` is non-strict; `scripts/mypy_ratchet.py` (a CI step in the backend job) fails a module carrying more errors than `mypy-baseline.json` records, a new module carrying any, and a module carrying **fewer** until `uv run python scripts/mypy_ratchet.py --update` locks the gain in — the design-lint pattern. `--update` refuses to raise a count without `--allow-increase`.
- **Three frontend copies are pinned by parsing the TypeScript** (`tests/test_frontend_parity.py`, Phase 266, the `test_ra_codes.py` pattern): `historyMode.ts` `HISTORY_SOURCES` / labels / `recordUrl` cases ↔ the emitter modules in `opencheck/timeline/`; `relationshipStatus.ts` ↔ `bods/lifecycle.py`; `bodsRefs.ts` ↔ `bods/refs.py`. A new timeline emitter must be named after its module and appear in all three frontend tables.
- **Live smoke tier (`tests/test_live_smoke.py`, `@pytest.mark.live`):** opt-in tests that hit the *real* GLEIF + Wikidata APIs to catch API-shape drift without recording payloads (the deliberate alternative to vcrpy/cassettes — no PII, secrets or licence-restricted data committed). **Skipped by default**; run with `pytest --run-live -m live` (or `OPENCHECK_RUN_LIVE=1`). The skip wiring is in `conftest.py` (`pytest_addoption` + `pytest_collection_modifyitems`); the `live` marker is registered in `pyproject.toml`. Only open, key-free sources belong here — never OpenSanctions (CC-BY-NC), OpenCorporates, or key-gated/PII-heavy sources.

---

## Spikes → production: test before you merge (hard-won, recorded 2026-06-26)

A **spike** is exploratory, throwaway-quality code to validate an idea fast (e.g.
the progressive-discovery / "Add next layer" graph expansion — destined for
**FullCheck** mode; see the QuickCheck/FullCheck Notion ticket). Spikes are
useful, but **merging a spike to `main` is moving it into production**, and that
has repeatedly outrun its test coverage here. Be conservative and surface the
gaps before promoting one.

- **Test every layer that changed, and make sure CI runs those tests.** Backend
  changes need pytest; frontend changes need `tsc` + the vitest suite. CI gates
  push/PR via `.github/workflows/tests.yml` (backend `pytest`, frontend
  `npm run build` + `npm test` + `npm run lint:design`, and the e2e smoke) — a
  change that touches React/TS but only has backend tests is **not**
  production-ready. The sandbox can't always run vitest
  (platform-mismatched `node_modules`); that is **not** the same as CI running
  it, so don't treat "tsc clean locally" as sufficient — confirm CI is green.
- **Three frontend tiers, and they answer different questions (Phase 168).**
  `src/lib/*.test.ts` runs in `node` and pins *what the app says* — a sentence,
  a tone, a count. `src/**/*.test.tsx` runs in `jsdom` with testing-library and
  pins *what the markup is* — how many of a thing there are, an element's
  accessible name, what a control does when pressed. `frontend/e2e/*.spec.ts`
  is Playwright over a real backend and a production build (`npm run test:e2e`)
  and pins *what a whole page is* — one `<h1>`, nothing overflowing sideways,
  no console errors. The suite was tier one alone for 163 phases, and the three
  regressions that cost the most (the v1/v2 component mix, the verdict rendered
  twice, the mode tabs overflowing at 390px) were all invisible to it, because
  none of them was a wrong value. Pick the cheapest tier that can see the claim
  you are making: a `.test.tsx` that only checks a string belongs in `lib/`.
- **Unit fixtures are not enough — exercise it against real data before declaring
  it done.** The progressive-discovery spike passed every test yet was wrong on
  live Shell data three times (expansion direction; cross-source duplicate
  subjects; an empty frontier) because those were data-shape failures fixtures
  didn't capture.
- **Don't let `SPIKE` / `TODO` shortcuts cross into `main` unguarded.** If they
  must, open a tracked "de-spike" ticket *before* merging and link it in the
  merge commit.
- **Prefer a `--no-ff` merge that names the spike** so the debt is visible in
  history, and keep general fixes that rode along (e.g. dev-proxy additions, the
  StrictMode hit dedup) as their own commits so they're easy to find and port.
- **If asked to merge a spike to `main`, say what testing is still missing first**
  rather than merging silently.

---

## BODS mapper key conventions

- `_stable_id(*parts)` — deterministic SHA-256-based ID; format `"opencheck-" + 24 hex chars`. Used as both `statementId` and `recordId` for entity/person statements.
- `make_entity_statement()`, `make_person_statement()`, `make_relationship_statement()` — factory functions in `mapper.py`. Always use these; never hand-build BODS statements.
- `_source_block(source_id, url)` — builds the `source` field (`bods/statements.py`). Every source_id must be in `SOURCE_NAMES` (6 were missing, fixed in Phase 43). Since Phase 267 it also writes `opencheckSourceId` — see "A statement names its source by id" below.
- `OFFICIAL_REGISTER_SOURCES` in `bods/statements.py` — source IDs that get `"type": ["officialRegister"]` instead of `["thirdParty"]`. Since Phase 313 `gleif` is in it (the official register of LEIs, matching `bods_gleif`) and `opencorporates` is not (an aggregator). `narrative/packet.py` rates an `officialRegister` claim `high`, so moving a source changes the AI narrative's evidence confidence — run the curated-narrative regen after.
- Relationship statements: `statementId != recordId` (unlike entity/person where they're equal).
- Risk signal `statement_id` in evidence: `_bods_stable_id(source_id, hit_id)` — added to SANCTIONED/PEP evidence in `risk.py` in Phase 45 so frontend can look up which node to overlay.

---

## Key files quick reference

| File | Purpose |
|---|---|
| `backend/opencheck/routers/lookup.py` | Main lookup endpoint + SSE stream, one pipeline for both; the replay cache, gate and fold are in `lookup_replay.py`, the FullCheck expansion in `routers/expand.py` |
| `backend/opencheck/bods/mapper.py` | GLEIF mapper + passthroughs, and the address every per-source mapper in `bods/mappers/` is re-exported from |
| `backend/opencheck/risk.py` | Risk signal rules (PEP, SANCTIONED, structural complexity, FATF/EU, etc.) |
| `backend/opencheck/cross_check.py` | RELATED_PEP / RELATED_SANCTIONED from cross-source name matching |
| `frontend/src/components/BODSGraph.tsx` | Cytoscape.js ownership graph with BOVS icons, flags, edge annotations, risk overlays |
| `frontend/src/components/risk/RiskChip.tsx` | Risk signal colours and labels |
| `frontend/src/lib/bovsIcons.ts` | Base64 data URIs for 9 BOVS entity/person icons |
| `frontend/public/bods-dagre-images/` | BOVS icons (SVG) + 265 country flag SVGs |
| `backend/tests/test_ariregister.py` | HTML-fixture tests for the web scraper adapter |


---

---

## Development notes by area — read the file before you change that area

Most of what was learned building OpenCheck lives in `docs/dev-notes/`, one file per area, so
it is read when it matters rather than loaded into every session. **Before changing code in an
area below, read its file**: each records decisions Stephen took and traps that will otherwise
be re-derived. Each file keeps the section titles it had here, listed under it, so a code
comment that says "see CLAUDE.md, <title>" is found by searching `docs/dev-notes/` for the title.
A new area's notes go in a new or existing file there, plus a line here; only a rule that
applies across the codebase belongs in this file.

### Cross-cutting areas

- `docs/dev-notes/okf.md`: read when changing the `okf/` bundle or its generators, the review record or the machine checks, and **when adding a feature, endpoint or standard that deserves its own concept** (a hand-written page under `okf/`). Sections: "Open Knowledge Format (OKF) bundle — `okf/`"; "The v0.2 fields (the OKF v0.2 ticket, 16 Dec 2026)"; "Keeping the bundle current (what each kind of change needs)". Stephen's side of the process is `docs/okf-review.md`.
- `docs/dev-notes/glossary.md`: read when changing a definition, a reading rule, a signal's label or kind, the `/glossary` page, or wording in the MCP instructions, `/llms.txt` or the results-reading skill. Sections: "Each definition is written once, in `opencheck/glossary.py` (the glossary ticket, 16 Dec 2026)".
- `docs/dev-notes/licensing-and-demo-data.md`: read when changing `data/demo/` licences, or a proposal for a hosted graph database. Sections: "Phase 8 — Licensing & AuraDB deferral (recorded 2026-06-07)".
- `docs/dev-notes/search.md`: read when changing name search, `/search/registers`, the National ID tab, GLEIF reverse lookup. Sections: "Current state (Phase 46)"; "Name search never holds the event loop (the search-speed ticket, 1 Dec 2026)"; "A register name search for companies with no LEI (the no-LEI search ticket, Step 1, 1 Dec 2026)"; "`/search` finds a register row's LEI, and an agent's filter block is short (the Equinor ticket, 22 Dec 2026)"; "A one-word name finds the company, not its namesakes (the Volkswagen ticket, 24 Dec 2026)"; "A register number finds its LEI however it is typed (the UK leading-zeros ticket, 23 Dec 2026)"; "GLEIF reverse-lookup: local ID → LEI".
- `docs/dev-notes/frontend-graph.md`: read when changing `BODSGraph.tsx`, `graphStyle.ts`, `graphScale.ts`, the PDF diagram's parity with the canvas. Sections: "Current state (Phase 45)"; "Frontend: BODSGraph (Cytoscape.js)"; "The graph surface (Phase 124)"; "The graph at scale (Phase 243)"; "Readable at Fit, marks that do not collide (Phase 250)"; "GLEIF consolidation is an edge kind of its own (22 Dec 2026)".
- `docs/dev-notes/pipeline.md`: read when changing the lookup pipeline, replay cache, budget and gate, /signalstats instrumentation, source health, findings regression, the accuracy test, finding sentences, the register-anchored lookup, `routers/lookup.py` / `lookup_replay.py`. Sections: "Risk-signal instrumentation (Phase 110)"; "Source health on the sources page (Phase 161)"; "Findings regression (Phase 277)"; "Accuracy test: checked facts, three numbers (the accuracy ticket, 26 Dec 2026)"; "Cold start & per-source time budgets (Phase 47)"; "Replay cache, shareable URLs, per-source retry (Phase 47)"; "Source findings: the sentence on a hit row (Phase 123)"; "One lookup budget per client, whoever asks (Phase 234)"; "The lookup gate is counted, FIFO, and patient with the stream (Phase 238)"; "Where the regrown files went (Phase 246)"; "A register number can be the subject (Phase 290)"; "Three bugs, one phase: deepen_top=0, the retry's provenance, lazy chunks (Phase 331)"; "Signals are sent as they are found; only `risk_signals` is the answer (the signals-as-found ticket, 23 Dec 2026)".
- `docs/dev-notes/status-md.md`: read when changing hand-editing `docs/status.md` or the README Status section (rare: the stamp writes them). Sections: "`docs/status.md` and the README Status section".
- `docs/dev-notes/instance-and-blog.md`: read when changing `instance.py` / a named instance, source switching, source plugins, proprietary sources and what an export withholds, paid sources (on demand, call budgets, order and poll), releases, the version and `CHANGELOG.md`, the source contract version, the blog. Sections: "A provider's own instance names itself (the "OpenCheck Out" ticket, Step 2)"; "A provider's sources can be their own package (the "OpenCheck Out" ticket, Step 4)"; "A provider's data stays on its instance (the "OpenCheck Out" ticket, Step 5)"; "A provider's paid sources: on request, capped, ordered (the "OpenCheck Out" ticket, Step 6)"; "Releases, the reuser changelog and the source contract version (the "OpenCheck Out" ticket, Step 7)"; "The blog is Markdown files served by the backend (the blog ticket, 20 Nov 2026)".
- `docs/dev-notes/risk-engine.md`: read when changing `risk.py`, `cross_check.py`, `pep_merge.py`, `signal_fold.py`, `register_roles.py`, `sanctions_ownership.py`, signal codes and colours, signal counting. Sections: "Frontend: Risk signal system"; "Ended relationships in the risk engine (Phase 220)"; "OFFSHORE_LEAKS is gated by date and jurisdiction, never by ICIJ's flag (Phase 237)"; "Trade risk is not export control (the trade-risk headline ticket, 23 Dec 2026)"; "Signals are counted by one rule (the signal-count ticket, 7 Dec 2026)"; "The risk engine's input contract (Phase 239)"; "State owners and STATE_CONTROLLED (Phase 240)"; "One record is one signal, however it was reached (the listed-several-times ticket, 26 Dec 2026)"; "PEP signals: one per upstream record, own-role PEPs are context (Phase 247)"; "STATE_CONTROLLED states one accumulated share per state (Phase 338)"; "A minority state stake is a shareholder, not control (the state-shareholder ticket, 24 Dec 2026)"; "The sanctions 50% rule, computed per regime (Phase 342)"; "Identity verification overdue is context, and early filing is a fact inside it (the early-filing ticket, 16 Dec 2026)"; "A company at Companies House's default address is context (the default-address ticket, 30 Dec 2026)"; "How many companies share the registered address (the shared-address ticket, 30 Dec 2026)"; "A register's end date beats an open role elsewhere (the former-directors ticket, 23 Dec 2026)"; "A shared birth year never rescues a different name (the Ahrens / Åhrén ticket, 23 Dec 2026)"; "A company's name alone is never `high` (the company-name ticket, 24 Dec 2026)"; "A name-only match never makes the headline (the name-only ticket, 2 Jan 2027)".
- `docs/dev-notes/frontend-ui.md`: read when changing UI primitives, the design lint, check modes, curated cards, the New features band, brand badges. Sections: "Design system: the primitives (Phase 122)"; "The six check modes (Phase 122/123, 185, 190)"; "Brand: Check-mode badges (QuickCheck / FullCheck / BackgroundCheck)"; "Frontend curated examples (HomePanels.tsx)"; "The homepage "New features" band (Phase 344)"; "Saying it where it can be read (Phase 124)"; "Notes open inside the card (the QuickCheck notes work, 23 Dec 2026)"; "Honest progress and honest failure (Phase 124)"; "Design-system lint (Phase 124)".
- `docs/dev-notes/bods-identity.md`: read when changing statement ids, recordIds, references, `declarationSubject`, source ids, ISO 5009 roles, the subsidiary network's BODS, the data dictionary. Sections: "A relationship names its parties by recordId — resolve, never compare (Phase 210)"; "`declarationSubject` names the network's subject (the declaration-subject phase)"; "A `statementId` names its content; a `recordId` names the record (the content-addressed phase)"; "ISO 5009 role codes go on the interest, never the person (the ISO 5009 roles ticket, 13 Nov 2026)"; "The subsidiary network's BODS, and person identifiers (Phase 255)"; "The output data dictionary is generated, and a new output key must be described (the data-dictionary ticket)"; "A statement names its source by id, and a miss is loud (Phase 267)"; "One name for a party: the caption, then the official register's (the Bank Mellat ticket, 23 Dec 2026)"; "A name in Latin letters beside the filed one (the Latin-letters ticket, 23 Dec 2026)"; "A company named as an officer is an entity (the companies-as-people ticket, 23 Dec 2026)".
- `docs/dev-notes/people-and-backgroundcheck.md`: read when changing BackgroundCheck person merging, NZ associations. Sections: "New Zealand associations live on the BackgroundCheck card (19 Oct 2026)"; "A person check says what each match rests on (the Karen Pierce ticket, 23 Dec 2026)"; "BackgroundCheck merges people on identifiers first (20 Oct 2026)"; "A shared surname never groups two people (the grouped-relatives ticket, 28 Dec 2026)".
- `docs/dev-notes/gleif.md`: read when changing the GLEIF adapter or mapper, RA codes (the verified table), Legal Entity Events, ISINs, LEI registration status, the snapshot fallback. Sections: "GLEIF RA codes for active adapters"; "The LEI's own registration status is not the company's (Phase 242)"; "GLEIF's ISIN file behind /securities, and where the GLEIF budget goes (Phase 258)"; "GLEIF Legal Entity Events in the BODS (Phase 305)"; "A refused GLEIF anchor keeps its cross-references, and says when it cannot".
- `docs/dev-notes/coverage-and-disclosure.md`: read when changing coverage counts, records compared, the discrepancy note, the ownership worksheet, disclosure status, knowability. Sections: "Coverage: one definition, every source named (Phase 241)"; "What is knowable, per jurisdiction — the data is Stephen's Notion table (Phases 223–227)"; "Records compared — the one observation the consistency check makes (Phase 337)"; "The discrepancy note hands a disagreement back to the register (the discrepancy-report ticket, 3 Nov 2026)"; "The ownership discrepancy worksheet (the Article 77 ticket, 2 Jan 2027)"; "What each source says about owners — the disclosure status (the disclosure-status ticket)".
- `docs/dev-notes/watchlist-and-reports.md`: read when changing the watchlist, saved reports, backups, the daily changes list, the monthly BODS series. Sections: "The watchlist re-runs on deltas, never on a clock (Phase 215)"; "A saved report is the server's own copy of a run (Phase 216)", with ""About this check" and the manifest are one reading (the Article 77 ticket, 29 Dec 2026)" under it; "Watchlist robustness, schema versions and backups (Phase 260)"; "The monthly BODS series and its publication ledger (the ledger ticket, 17 Nov 2026)"; "The daily changes list reads the deltas for every LEI and never runs a lookup (the daily-deltas ticket, 13 Nov 2026)".
- `docs/dev-notes/dates-and-provenance.md`: read when changing provenance, how a date is written on screen, `statementDate` / `retrievedAt`, ended or undated relationships, the BODS quality sweep, PSC filing provenance. Sections: "Provenance is checked behaviourally, not by grepping (Phases 229–230)"; "Every dated claim names its own record (Phase 313)"; "Two clocks on `Provenance`, and statements built in scope (Phase 314)"; "Sources date their own claims (Phase 315)"; "The BODS quality sweep (Phase 316)"; "Ended relationships close, by one rule (Phase 317)"; "Which filing declared a PSC (the declarant-and-filing-provenance ticket)"; "Retrievals are moments; the dates guide is linked (Phase 318)"; "Undated relationships, and OpenSanctions' copy of GEM's tracker (the undated-relationships ticket, 11 Nov 2026)"; "What a statement says about its own read, and what wrote it (the PROV-O alignment ticket, 16 Dec 2026)"; "One month style, written by one list (the three-month-styles ticket, 21 Dec 2026)", with "No raw date reaches the screen (the leftover-dates ticket, 23 Dec 2026)" under it.
- `docs/dev-notes/ownership-and-mcp.md`: read when changing integrated ownership, `opencheck_owners`, `opencheck_ownership_map`, the reports' table of entities in the ownership chain, the ownership answer at the top of a report, the path to the top beside FullCheck's graph. Sections: "Integrated ownership along the path — context, never a signal (Phase 339)"; "Question-shaped MCP tools: opencheck_owners and opencheck_ownership_map (Phase 340)"; "The entities in the chain are described once, for the reports and the map (the T-Rank AMLR ticket, 22 Dec 2026)"; "The report opens with who owns it, in fixed sentences (the ownership-answer ticket, 23 Dec 2026)"; "What each source says, side by side (the side-by-side ticket, 23 Dec 2026)"; "Two sources' rows for one owner are one row (the listed-several-times ticket, 26 Dec 2026)"; "The path to the top is one list for FullCheck, the reports and the map (the path-to-the-top ticket, 23 Dec 2026)".

### Sources

- `docs/dev-notes/sources/opensanctions.md`: read when changing OpenSanctions or EveryPolitician: /match batching, the cache, bulk files, debarment terms, sanction designation dates. Sections: "Related persons are screened through one batched OpenSanctions /match (the batched-/match ticket, 10 Nov 2026)"; "OpenSanctions: counted, cached on the disk, read from the bulk files where it can be (the OpenSanctions bulk-files ticket, 29 Nov 2026)"; "A debarment says who, why and until when (the MTender Black List ticket, 13 Nov 2026)"; "A debarment is worded by its list (the Glencore ticket, 23 Dec 2026)"; "A sanctions listing says when it was made and last changed (the "Use OpenSanctions' new Sanction dates" ticket, 17 Dec 2026)".
- `docs/dev-notes/sources/openaleph.md`: read when changing the OpenAleph adapter or `openaleph_check.py`. Sections: "OpenAleph: FtM /match step, percolation + mentions enrichment".
- `docs/dev-notes/sources/meip.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "OECD-UNSD MEIP is a source, as the OECD's own BODS (Phase 208)".
- `docs/dev-notes/sources/nigeria-cac.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Nigeria CAC BOR (cac_nigeria) — the v1 API (Phase 213)".
- `docs/dev-notes/sources/us-new-york-dos.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "New York DOS (ny_dos) — the All Filings family (Phase 263)".
- `docs/dev-notes/sources/lithuania-jar.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Lithuania JAR is a weekly index built off-datacentre (Phase 325)".
- `docs/dev-notes/sources/latvia-ur.md`: read when changing that source's adapter, mapper or timing. Sections: "Latvia: an optional file never costs the register card (the 30-second-limit ticket, 24 Dec 2026)".
- `docs/dev-notes/sources/slovakia-rpo.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Slovakia is an index of the bulk export first, the API second (the Slovak name search ticket, 30 Dec 2026)".
- `docs/dev-notes/sources/belgium-kbo.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Belgium is a monthly index of the KBO Open Data full file (the Belgium wiring, 29 Oct 2026)".
- `docs/dev-notes/sources/czechia-ares.md`: read when changing the ARES adapter or mapper. Sections: "`spolecnici` is not always shareholders (the Czech foundations ticket, 30 Dec 2026)".
- `docs/dev-notes/sources/ukraine-edr.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Ukraine's ЄДР is an index tier with beneficial owners (the EDR wiring, 29 Oct 2026)".
- `docs/dev-notes/sources/taiwan-gcis.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Taiwan is a live read of the MOEA GCIS open data (the Taiwan GCIS ticket, 29 Oct 2026)".
- `docs/dev-notes/sources/canada-corporations.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Canada is an index first, the API second (the Canada index-tier ticket, 9 Nov 2026)".
- `docs/dev-notes/sources/canada-estma.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "ESTMA is a weekly index of Statistics Canada's file (the Canadian extractives ticket, 10 Nov 2026)".
- `docs/dev-notes/sources/colombia-rues.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Colombia is a live read of RUES on datos.gov.co (the Colombia RUES ticket, 10 Nov 2026)".
- `docs/dev-notes/sources/mongolia-burtgel.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Mongolia is a live read of the state register's open data API (the Mongolia ticket, 10 Dec 2026)".
- `docs/dev-notes/sources/us-connecticut.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Connecticut is a live read of data.ct.gov (the Connecticut SOTS ticket, 12 Nov 2026)".
- `docs/dev-notes/sources/peru-rnp.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Peru is a monthly index of the RNP suppliers' declared make-up (the Peru RNP ticket, 12 Nov 2026)".
- `docs/dev-notes/sources/france-joafe.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "French association notices on History — the JOAFE (the JOAFE History ticket, 11 Nov 2026)".
- `docs/dev-notes/sources/israel-ica.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Israel's change log on History and the watchlist (the ica-changes ticket, 11 Nov 2026)".
- `docs/dev-notes/sources/france-bodacc.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "BODACC on History, the watchlist and the Sirene card (the BODACC ticket, 11 Nov 2026)".
- `docs/dev-notes/sources/bulgaria-ppa.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Bulgaria's public contracts are a weekly index of CAIS EOP's open data (the Bulgaria PPA ticket, 14 Dec 2026)".
- `docs/dev-notes/sources/canada-grants.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Federal grants and contributions are a monthly index of open.canada.ca's file, by Business Number (the Grants & Contributions ticket, 21 Dec 2026)".
- `docs/dev-notes/sources/canada-fintrac-msb.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "FINTRAC's money services business registry is a weekly index, matched by jurisdiction and number (the FINTRAC MSB ticket, 21 Dec 2026)".
- `docs/dev-notes/sources/argentina-audiencias.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Argentina's meetings register is a monthly index of the Ministerio del Interior's yearly files (the Argentina lobbying-meetings ticket, 20 Dec 2026)".
- `docs/dev-notes/sources/cyprus-drcor.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Cyprus is a monthly index of data.gov.cy's three CSVs (the Cyprus wiring, 29 Oct 2026)".
- `docs/dev-notes/sources/spain-borme.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Spain is an index of BORME Section A acts since 2020 (the BORME ticket, 30 Nov 2026)".
- `docs/dev-notes/sources/us-florida-sunbiz.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Florida is a quarterly index of the Sunbiz bulk files (the Florida wiring, 30 Oct 2026)".
- `docs/dev-notes/sources/japan-nta.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Japan is a monthly index of the NTA's corporate numbers (the NTA Japan wiring, 16 Nov 2026)".
- `docs/dev-notes/sources/bulgaria-tr.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Bulgaria is an index of the Commercial Register's daily files (the Bulgaria Commercial Register ticket, 18 Nov 2026)".
- `docs/dev-notes/sources/us-pennsylvania.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Pennsylvania is a live read of data.pa.gov (the Pennsylvania ticket, 12 Nov 2026)".
- `docs/dev-notes/sources/estonia.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "RIK is Riigi Digikeskus since 1 January 2027 (the RIK rename ticket, 30 Dec 2026)"; "Estonia is an index first, the page second (Phase 330)"; "The Estonia dataset is built from local data (sweep_estonia.py)"; "Estonian adapter (ariregister) — hard-won constraints".
- `docs/dev-notes/sources/sweden-bolagsverket.md`: read when changing that source's adapter, mapper, index builder or refresh script, or when Swedish cards are missing. Sections: "Bolagsverket refuses cloud addresses with HTTP 200 (the missing Swedish cards ticket, 24 Dec 2026)"; "Sweden is an index of the open bulk file first, the API second (the missing Swedish cards ticket, 24 Dec 2026)".
- `docs/dev-notes/sources/norway-brreg.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Brreg annual accounts on the Norway card (the Brreg accounts ticket, 26 Oct 2026)".
- `docs/dev-notes/sources/opencorporates.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "OpenCorporates is name-gated (the AFPC wrong-company ticket, 17 Nov 2026)"; "Officers' kind and casing (the companies-as-people ticket, 23 Dec 2026)".
- `docs/dev-notes/sources/denmark-cvr.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Datafordeler CVR API (Denmark) — hard-won constraints".
- `docs/dev-notes/sources/netherlands-kvk.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "KvK (Netherlands) — paced, not retried (the KvK request-pacing ticket, 27 Oct 2026)".
- `docs/dev-notes/sources/eiti.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "EITI: three databases, three ID systems".
- `docs/dev-notes/sources/permid-listing.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "The primary listing comes from PermID, frozen in one event (Phase 236)".
- `docs/dev-notes/sources/open-supply-hub.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Production locations from GLEIF's OS ID file — context, never ownership (the Open Supply Hub ticket, 8 Dec 2026)".
- `docs/dev-notes/sources/taxplorer.md`: read when changing the Taxplorer card, its LEI crosswalk or `tax_reports.py`. Sections: "Taxplorer is a link, matched by name, never a source (the Taxplorer ticket, 22 Dec 2026)".
- `docs/dev-notes/sources/quebec-seao.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "Québec public contracts are a monthly index of the SEAO registry file (the Québec public contracts ticket, 14 Dec 2026)".
- `docs/dev-notes/sources/quebec-req.md`: read when changing the Québec REQ adapter, its index builder or the federal bridge (corporation number → NEQ). Sections: "Federal corporations reach Québec through a bridge OpenCheck matches (the federal companies ticket, 15 Dec 2026)".
- `docs/dev-notes/sources/wikidata.md`: read when changing the Wikidata adapter's SPARQL queries, the Query Service endpoint or how its owners are read. Sections: "The Query Service is WDQS v2, QLever (the WDQS v2 ticket, 14 Dec 2026)"; ""Treasury stock" is not an owner (the treasury stock ticket, 26 Dec 2026)"; "A leader with no end date may have left (the departed-leaders ticket, 28 Dec 2026)"; "Votes are not a shareholding, and shares cannot pass 100% (the Bosch votes ticket, 30 Dec 2026)".
- `docs/dev-notes/sources/sec-edgar.md`: read when changing that source's adapter, mapper, index builder or workflow. Sections: "SEC EDGAR asks for the SCHEDULE forms, not SC (Phase 252)"; "Institutional shareholders from Form 13F — never ownership (Phases 333–334)".
