# BackgroundCheck — screening the people connected to an entity

> **Status:** shipped as Phase 82 — merged to `main` via
> [PR #69](https://github.com/StephenAbbott/opencheck/pull/69) (Phases A–E;
> Phase F parked). Full initial thoughts, design critique and the phased
> implementation plan live on the Notion ticket *"Feature: Risk checks on
> people linked to an entity (BackgroundCheck)"*.

OpenCheck's headline flow screens the **entity**. The people connected to it —
officers, PSCs, beneficial owners — were only screened indirectly (the
`cross_check` RELATED_PEP / RELATED_SANCTIONED pass) and surfaced quietly.
BackgroundCheck brings them to the fore, returning to the original project
plan's Phase 3 ("person lookups", `docs/plan.md` §3).

## What this spike adds

**Backend** — `GET /person-check?name=&birth_year=`
(`opencheck/routers/person_check.py`): fans a person query out across every
person-capable adapter (`SearchKind.PERSON` in `info.supports`: Companies
House officers, OpenSanctions, EveryPolitician, Wikidata, OpenAleph, …),
scores every hit against the queried name with the cross-check module's
helpers (same 0.88 name threshold) and gives each a `match_level`: `strong`
(a birth year agrees too), `same_name` or `similar_name` (only the name
agrees), or `weak`. Risk signals come via `assess_hits` **from every level but
`weak`**. `birth_year_compatible` is `null` unless both sides gave a year
(`birth_year_checked`). A PEP that OpenSanctions and EveryPolitician both list
under one record id is one signal naming both. Every signal carries a
`evidence.match` block (query name, similarity, birth-year corroboration);
the response lists every checked source with attribution/licence/hit-count/
error so "no hit" renders honestly. Tests: `tests/test_person_check.py`.

**Frontend** — a third check mode alongside QuickCheck / FullCheck:

- `src/lib/backgroundCheck.ts` — extracts connected people from the assembled
  BODS bundle (person statements + their relationship statements), merging
  records that are one person while keeping every statementId for
  traceability. Tested in `backgroundCheck.test.ts` and
  `personIdentityMerge.test.ts`. The merge rule (20 Oct 2026,
  `groupPersonRecords`):
  1. **Identifiers first.** Records sharing an identifier (the Estonian
     register's person key, a Wikidata item, a Companies House officer id, an
     OpenSanctions id…) are one person, whatever the spelling.
  2. **Name + birth year** when both sides carry a year and the years agree.
  3. **Name alone only within one source** (one register naming one person on
     several lists). Across sources a same-name pair with no birth year stays
     two cards and is offered for review as a Medium cluster.
  4. **Never across two values of a one-person-per-value scheme**
     (`ONE_PERSON_PER_VALUE_SCHEMES`: the Estonian person key and Wikidata).
     Such pairs are not offered as clusters either: the source has already
     said they are different people. Companies House officer ids are left out
     on purpose: one person can hold several.
- `src/components/cdd/BackgroundCheckPanel.tsx` — lists connected people with
  their roles/sources; per-person "Run background check" (plus a capped
  "check all") calls `/person-check` on demand and renders risk chips,
  strong, name-only and weak matches with similarity percentages, failed-source warnings and
  a checked-sources attribution footer.

## Deliberate constraints (evidence discipline)

- Person screening is **name-based** — UK PSC/officer records expose no stable
  public person identifier. Everything is framed as a *potential match* with
  its evidence; risk chips never derive from weak matches; birth-year
  mismatch makes a match weak.
- Checks run **on demand**, not during the main lookup — bounded upstream API
  load (OpenSanctions free tier) and no unsolicited claims about people.
- "No signals" is always qualified: which sources were checked, which failed,
  and that absence is not proof of absence (plan.md §4.5 coverage caveat).

## Extending beyond UK (e.g. Estonia)

The extraction is source-agnostic: it walks BODS statements, not adapter
payloads, so Estonian officers/BOs/shareholders (mapped by `map_ariregister`)
appear automatically with their role labels. Any future source that emits
person + relationship statements joins for free.

## Phase B hardening (2026-07-22)

- Vite dev proxy entry for `/person-check` (missing entries serve index.html →
  "Unexpected token '<'"); `origin/main` merged in so name queries go through
  `sanitize_name_query()` (quote-safe, `e458677`).
- First-review UX changes: entity-scoped panels (AI summary, risk signals,
  cross-source identifiers, possibly-same) hidden while BackgroundCheck is
  active; mode-card copy avoids the PSC acronym; per-person Hide/Show for
  completed results; "N of M checked…" progress on Check all; checked-at
  timestamps; weak matches labelled "weaker match", with "birth year
  differs" where that is why.
- Docs: `docs/status.md` Phase 82 row (+ regenerated changelog JSON),
  `okf/api/person-check.md` (+ index, viz) — `generate_okf.py --check` clean.

## Phase C — person identity enrichment (2026-07-22)

- **`GET /person-appointments?officer_id=`** — every CH appointment under one
  officer id (register-asserted same-person, stronger than a name match);
  "View appointments across companies" on CH matches. The BODS output
  carries the `GB-COH-OFFICER` identifier.
- **`GET /person-appointments?scheme=EE-ARIREGISTER-HASH&id=<uuid>`** (the
  Estonian person index) — every Estonian company whose current lists (registry
  card, shareholders, beneficial owners, persons outside the card) name the
  register's pseudonymous person key, with list, role, since and share, from the
  daily index; "Companies on the Estonian register" on a BackgroundCheck card
  and on an Estonian person statement, fetched on demand, never drawn as graph
  nodes, hidden on a saved report. Keyed on the hash only — never a name
  search. MCP: `opencheck_person_positions(scheme, id)`.
- **Q-ID bridging** — `/person-check` reconciles every match but the weak ones
  into `cross_source_links`, keeping links between two or more sources. Two or more records sharing an identifier are listed
  under "Same person across sources"; records that only share a name are listed
  under "Possibly the same person", never as an identity, and not at all when
  their birth years conflict (`lib/personLinks.ts`). Weak matches excluded by
  design.
- **Wikidata human filter** — person searches post-filter to P31→Q5 via one
  batched SPARQL query, failing open on errors (fixes the painting/song noise
  found in the Phase B live smoke; benefits `/search?kind=person` too).
- **Possibly-same-person review** — same-name pairs with a missing birth year
  flagged for human review in the people list, never auto-merged.

## Phase D — EveryPolitician as a first-class PEP source (2026-07-22)

- **`GET /person-positions?entity_id=`** — the positions-held history behind
  an EP/OpenSanctions PEP record (FtM `positionOccupancies` → post, country,
  start/end dates; falls back to plain `position` strings), most recent
  first, open-ended positions marked *current*. "View positions held" on
  strong EP matches, with the Wikidata Q-ID key, Poliloom maintenance note,
  and canonical OpenSanctions record link.
- The plan-§4.5 PEP coverage caveat now rides on **every** person-check
  response (third caveat) and the result footer renders all caveats.

## Phase E — person report as a first-class artefact (2026-07-22)

- **Shareable person report URL** — `?person=<name>&person_birth_year=<yyyy>`
  renders `PersonReportPage` (same evidence-based CheckResult block as
  BackgroundCheck) with copy-link, re-run and back; pushState/popstate beside
  `?lei=`, person param takes render precedence, entity state untouched.
- **Person BODS subgraph download** — person statements + their relationship
  statements + subject entity statements as a valid flat BODS array (source
  blocks kept; full licence bundle remains the entity export's job).
- **MCP tool `opencheck_person_check`** — evidence-shaped agent access
  (signals never from weak matches, raw payloads dropped, caveats included).
- **TENTATIVE homepage "Person name" tab** — isolated in commit `3ff518d`
  for a clean single-commit revert; Stephen's instinct is entity-anchored
  person search only. Panel copy signposts BackgroundCheck for role context.

## Known gaps (for the de-spike ticket)

- CH PSC/director person statements (from the entity bundle) still carry no
  officer identifier — the people *list* is name-keyed; only screen matches
  gain the officer-id-backed appointments view. Wiring the bundle's persons
  to officer ids remains open.
- ~~EveryPolitician first-class promotion~~ — shipped in Phase D
  (positions-held history, Poliloom attribution, coverage caveat on every
  person report).
- ~~Shareable person-report URL and MCP tool~~ — shipped in Phase E.
- Homepage person tab: **kept** (decision 2026-07-22). Watch-item: four tabs
  may squeeze on narrow mobile screens — revisit label lengths / layout if it
  bites; `git revert 3ff518d` remains the clean removal path.
- Live `/person-check` + `/person-appointments` runs against real keys are
  Stephen's local step — the adapters are the same code paths
  `/search?kind=person` exercises in production.
