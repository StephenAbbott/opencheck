# Review instructions

OpenCheck tells people who owns and controls a company. A review should
catch what would make that answer wrong, leak something it must not, or
publish data the law or a licence forbids. `CLAUDE.md` holds the project
rules and `docs/dev-notes/` the notes for each area; this file says what to
flag and how loudly.

## What Important means here

Mark a finding Important only when it would:

- **Publish what must not be published.** An INPI row with a truthy
  `beneficiaireEffectif` reaching any output, BODS statement, response or
  cached raw payload; a path that returns the RNE payload without going
  through `sources/inpi.py::_make_bundle`; `strip_beneficial_owners` moved
  into the mapper. CC-BY-NC or other restricted data (OpenSanctions,
  OpenCorporates) added to fixtures, the live smoke tier or a published
  bundle.
- **Leak a secret.** `str(exc)`, `f"{exc}"` or `repr(exc)` reaching a
  response, an SSE event, a log line that is stored, the replay cache or a
  saved report. The only allowed forms are
  `opencheck.secret_scrub.describe_exception(exc)` and `safe_message(exc)`.
  An API key in a committed file or `.env.example` value.
- **Assert something the source did not say.** An identifier put on a
  `SourceHit` that the source does not itself publish (`wikidata_qid` off
  the Wikidata hit, `lei` on a register that only received it as a lookup
  key): the reconciler reads it as corroboration. A risk signal raised from
  a name match alone where the rule asks for an identifier. Figures added
  across sources. A `context` signal counted as a finding, or a count that
  does not come from `signal_tally`.
- **Cache a failure as an answer.** A 5xx, 429, network error or unreadable
  body passed to `Cache.put_absent` or cached as `None`, or a bundle cached
  when one of its parts failed.
- **Break BODS v0.4.** Hand-built statements instead of the factories in
  `bods/statements.py`; a register's wording in `entityType.subtype`; a
  non-ISO 3166 jurisdiction or nationality code; an identifier with an `id`
  and no `scheme`; `appointmentOfBoard` used for directors (they are
  `seniorManagingOfficial`); a relationship whose parties are compared
  rather than resolved by recordId; ISO 5009 role codes on a person rather
  than the interest; a code that only approximately fits (leave it uncoded).
- **Let `/lookup` and `/lookup-stream` diverge**, or add a second lookup path
  beside `_lookup_pipeline()`.
- **Make the test suite reach the network or read local data** without
  `@pytest.mark.live` or `@pytest.mark.local_data`, or read an asset by
  `Path(__file__)…/"data"` instead of `data_root()`.

Everything else (naming, structure, refactoring, wording) is Nit at most.

## Cap the nits

Report at most five Nits per review. Do not report a Nit on prose unless it
is wrong, or breaks the house style below.

## Do not report

- What CI already enforces: pytest, vitest, `tsc`, `npm run lint:design`,
  the mypy ratchet, `generate_okf.py --check`, `stamp_phase.py --check`, the
  data-dictionary and frontend-parity tests.
- Generated or stamped files: `okf/`, `docs/status.md`,
  `frontend/src/lib/statusMarkdown.json`, the README's Status section,
  `docs/examples/acme_data/`, `backend/mypy-baseline.json`,
  `frontend/design-system-baseline.json`, `frontend/bundle-budget.json`,
  `backend/findings_golden/`, `uv.lock`, `package-lock.json`, and the flag
  and icon SVGs under `frontend/public/`.
- Code under `backend/spikes/`, unless the pull request moves it into
  `backend/opencheck/`.
- A missing phase number. Phase numbers are assigned when a pull request
  merges; a branch must not name one.

## Always check

- **Every layer that changed has a test at the right tier.** Backend changes
  need pytest; frontend changes need vitest (`lib/*.test.ts` for what the app
  says, `*.test.tsx` for what the markup is, `e2e/` for a whole page). A
  React or TypeScript change with backend tests only is not covered.
- **A new or changed source** follows the checklist in `CLAUDE.md`: adapter,
  schema, registry entry, mapper in `bods/mappers/` (never `mapper.py`), hit
  builder, tests, `docs/sources.md`, counts, `FALLBACK_SOURCE_COUNT`, and the
  regenerated OKF bundle in the same pull request.
- **A pull request that ships a phase** adds one file under
  `.phases/pending/` and does not hand-edit `docs/status.md`, the README
  Status section or `statusMarkdown.json`.
- **Dates and codes on screen** go through the shared formatters, not an ISO
  string or a raw code shown to a reader.
- **New output keys** are described in the data dictionary.
- **Copy shown to people** writes "beneficial ownership" without a hyphen,
  even as a modifier, and the possessive of BODS as "BODS'".

## Evidence

A claim that code behaves a certain way needs a `file:line` in the source,
not an inference from a name. A claim that data is wrong needs the record or
fixture that shows it.
