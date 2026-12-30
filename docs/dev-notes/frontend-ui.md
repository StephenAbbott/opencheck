# Development notes: frontend ui

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Design system: the primitives (Phase 122)

`frontend/src/components/ui/` — `Button`, `Chip`, `SectionLabel` /
`SectionHeading`, `Icon`, exported from `ui/index.tsx` (named exports, no
default, mirroring `icons/index.tsx`). **Use these rather than restyling a
`<button>` or a `<span>` in place.** They exist because the audit found the
same meaning wearing nine button styles, twelve chip families and eight
eyebrow variants — the drift came from every component styling its own.

- **`Button`** — `primary | secondary | ghost | warn | danger`, sizes `md`
  (44px, the default) and `sm` (36px, pointer-dense rows only). `warn` is
  "incomplete, not failed" (the re-run affordance); `danger` is reserved for
  a failure the user must act on, **never** for an empty result. Export
  `buttonClasses()` for an `<a>` that must look like a button — a second
  implementation is how they diverged the first time.
- **`Chip`** — tone chosen by what the chip *asserts*, never by how alarming
  it should look: `risk | context | warn | ok | neutral | accent`. Pass
  `confidence` to get the ●/◐/○ glyph **plus** its screen-reader label; v1
  marked the glyph `aria-hidden` and named the level nowhere else.
- **`Icon`** — one stroke set on a 24 grid, `currentColor`, `aria-hidden`
  unless it is the only content of its control. The four mode glyphs are
  the shipped v1 mode-card paths, copied coordinate-for-coordinate.

**Tokens added:** `oo.soft` / `oo.softBorder` (the `#eef1fb` / `#cfd6f5`
pair, previously hardcoded 24×), semantic `oo.warn.*` / `oo.ok.*` /
`oo.info.*`, the `oo.graph.*` relation palette, `oo.node.teal`, and an
eight-step named type scale (`text-oo-meta` 12 → `text-oo-display` 26).
The 520 existing `text-[NNpx]` arbitrary values migrate component by
component — new code uses the named steps.

---

## The six check modes (Phase 122/123, 185, 190)

`quick | full | background | subsidiaries | history | esg`, owned by
`frontend/src/lib/checkMode.ts` (pure, so it is testable — the frontend suite
is logic-only). The mode is the report's top-level structure: a tablist under
the subject and verdict, which stay put across a switch. `MODE_ACCENT` there
is the token file for the six accents (allowlisted for hex like
`lib/features.ts`); `TOPIC_MODES` names the three that sit after the divider.

- **The mode is in the URL** (`?mode=`), and QuickCheck deliberately writes
  no parameter — a shared QuickCheck link keeps the short form it has always
  had. `documentTitleFor` keeps QuickCheck's title byte-identical to the
  server-rendered `/entity` template (`NAME - OpenCheck`, hyphen not
  em-dash); only a non-default mode appends a segment.
- **`selectMode` is the single entry point.** It writes the URL, fires the
  analytics event once per actual change, and moves focus into
  `#panel-<mode>` — switching unmounts most of the page, and v1 left focus
  on `<body>`.
- **Climate & ESG is a tab, not a section.** It used to render inside
  QuickCheck, reachable by scrolling and by nothing else. It sits after a
  divider because it is a different question, not a fourth depth of check.
- **Subsidiaries (Phase 185) is the second topic tab**, before ESG: what the
  company owns, from every list OpenCheck holds — GLEIF Level 2 (moved from
  the bottom of FullCheck), OECD-UNSD MEIP (moved from the bottom of
  QuickCheck), EITI's declared list (moved out of the ESG card) and GEM's
  directly owned entities (never rendered before). The non-GLEIF lists come
  from `GET /subsidiaries/declared` (`opencheck/subsidiaries_declared.py`),
  which is **UI-only**: the documented API, `/export` and MCP stay on the
  GLEIF network. Lists are kept apart per source and never merged — they
  disagree because they measure different things, and the tab says so. An
  LEI is attached only where a source's own data carries one; a name match to
  another list is offered with a match chip, never asserted
  (`lib/subsidiariesMode.ts`). The phone tab strip is a 2-column grid, so an
  odd tab count spans the last cell.
- **History (Phase 190) is the third topic tab**, between Subsidiaries and
  ESG: how this company's records changed, merged across every register that
  keeps a change log. The merge was not new — `timeline/assemble.py` has
  clustered cross-source identity changes in a 400-day window and ranked their
  dates (effective > recorded > snapshot) since Phase 146, across **five**
  sources, not the two its docstrings claimed. What was new is that it has a
  home. Before this it rendered behind a "Changes over time" button on each of
  the five source cards whose source emits history, and **every one of them
  mounted the same entity-wide, all-source timeline** — up to five identical
  copies per report, each captioned by a source that contributed part of it,
  none addressable. If you are tempted to put a merged artifact behind a
  per-source affordance again, this is the phase that says don't.
  `lib/historyMode.ts` is the values layer (labels incl. the `cvr_denmark` one
  that was missing, `recordUrl` for all five registers, the coverage sentence,
  the 10-row cap); `/history` gained `registry_numbers` so a New Zealand,
  Estonian or Danish row can link back to its record — before it, only GLEIF
  and Companies House could. The tab states the scarcity: five registers keep
  a change log and the rest answer only about now, so a thin timeline is a
  record-keeping fact, not a fact about the company. **Phase 263 made it six**:
  the New York Department of State (`timeline/ny_dos.py`), reconstructed from
  the rows `ny_dos`'s ordinary fetch returns — see "New York DOS" below.
  Connecticut joined it from the Filing History (`timeline/ct_sots.py`) — see
  "Connecticut is a live read of data.ct.gov" below.
- Entity-scoped sections (risk signals, structural context, cross-source
  identifiers, possibly-same) are guarded `mode === "quick"`. They were
  `mode !== "background"`, which silently included the new ESG tab.

---

## Brand: Check-mode badges (QuickCheck / FullCheck / BackgroundCheck)

Reusable circular badges for social-media overlays, one per check mode —
generated 2026-07-23, shipped as transparent PNG (1280×1280, 2x) + SVG in
`outputs/mode-badges/`. Regenerate via the Cowork skill `checkmode-badges`
(delivered as a `.skill` file to Stephen) rather than hand-editing the PNGs
— needed again for a 4th mode or any re-brand.

**Palette — reused from the shipped design system, nothing invented.** The
hex values already existed hardcoded in `frontend/public/logo.svg` and
`OpenCheckIcon` (`components/icons/index.tsx`); this pass formalised them
as named tokens (`oo.mark.*` / `oo.node.*` in `tailwind.config.js`,
mirrored as `--oo-mark-*` / `--oo-node-*` in `index.css`):

| Token | Hex | Source | Badge |
|---|---|---|---|
| `oo.mark.navy` | `#0d1b3e` | logo.svg mark navy | badge background (all 3) |
| `oo.mark.line` | `#93c5fd` | logo.svg network-edge colour | FullCheck glyph edges |
| `oo.mark.checkBlue` | `#2563eb` | logo.svg "Check" wordmark colour | — |
| `oo.node.green` | `#22c55e` | logo.svg / `OpenCheckIcon` network node | **QuickCheck** accent |
| `oo.node.blue` | `#3b82f6` | logo.svg / `OpenCheckIcon` network node | **FullCheck** accent |
| `oo.node.purple` | `#7c3aed` | logo.svg / `OpenCheckIcon` network node | **BackgroundCheck** accent (near-matches the PEP/RELATED_PEP violet `#6d28d9` in the risk-signal system above — fitting for a people-screening mode) |
| `oo.node.teal` | `#0d9488` | **invented, Phase 122** | **Climate & ESG** accent — the fourth mode. The one colour in the badge set not lifted from `logo.svg`: three modes had three logo nodes, a fourth has none. The alternative, reusing `oo.green` `#25cb55`, sits three hex values from QuickCheck's `#22c55e` and was indistinguishable from it in the mode tab strip |
| `oo.graph.same` | `#b45309` | possibly-same edge colour | **History** accent (Phase 190) — the palette's one warm, archival value, and already what the /features card for this feature wore, so the tab arrived in the colour the feature had all along. Tab glyph = the existing `history` in `ui/Icon.tsx` (a clock rewound), the same glyph the removed "Changes over time" button drew inline |
| `oo.graph.control` | `#e65100` | graph control-edge colour | **Subsidiaries** accent (Phase 185) — the fifth mode lists what a company *controls*, as FullCheck wears the ownership-edge blue. Nothing invented; glyph `#fdba74`. Tab glyph = `subsidiaries` in `ui/Icon.tsx` (one parent over three children on a bus) |

**Note this is a brand-mark tier, deliberately distinct from the UI's
`oo.navy` (`#191d23`) / `oo.blue` (`#3d30d4`)** — the logo has always
shipped with its own darker navy and a different blue than the app chrome;
that split already existed in production, this just names it rather than
introducing a new one.

**Badge construction (per mode):** `oo.mark.navy` circle, 640×640 CSS px
(2x device scale factor → 1280×1280 PNG output), double stroke ring in the
mode's `oo.node.*` accent (10px solid + 1.5px/50%-opacity hairline
inside it), drop shadow tinted `rgba(61,48,212,0.38)` — same hue as the
`oo-card` shadow token, just stronger, so the badge still reads as a stamp
over an arbitrary photo background. Centred icon, "Bitter" 700 white
wordmark below it, short accent-coloured underline rule.

Icons: QuickCheck = ⚡ (Noto Color Emoji), BackgroundCheck = 👤 (Noto Color
Emoji), FullCheck = the network image with linked nodes as shown in the
OpenCheck logo — literally the same 3-node triangle from `logo.svg` /
`OpenCheckIcon` (identical node/edge coordinates, not a redrawn shape).
**Gotcha:** the triangle's outer nodes sit at the SVG viewBox edges (x=0,
y=0, y=72 with r=11) — pad the viewBox by the node radius on every side or
the outer nodes render as clipped half-circles.

Fonts: Bitter (headings) + DM Sans (body), matching the app exactly —
self-hosted as base64-embedded `woff2` in the generation script rather
than a live Google Fonts fetch, since headless-Chromium screenshot
generation shouldn't depend on network access being available at render
time.

Files: `outputs/mode-badges/{quickcheck,fullcheck,backgroundcheck}-badge.png`
+ `fullcheck-badge.svg` and `esg-badge.svg` (fully vector, no emoji-font
dependency, safe to recolour/edit by hand). **`outputs/` is gitignored**, so
the badges live on Stephen's disk only and are delivered as files, never
committed. `esg-badge.svg` ships vector-only: its PNG must come from the
`checkmode-badges` skill, which embeds Bitter as base64 woff2 — a headless
render without that font substitutes the wordmark face silently. The ESG
glyph is the same leaf path as the mode tab (`components/ui/Icon.tsx`, name
`esg`), copied rather than redrawn, for the same reason FullCheck's glyph is
the literal logo triangle. Dated per-post share cards (e.g.
`outputs/backgroundcheck-share-2026-07-23.png`) drop the relevant badge
into a 1200×630 layout following the existing `opencheck-social-*.html`
convention — OpenCheck logo top-left, Bitter headline, accent-coloured
top/bottom bars, `opencheck.world` in `oo.blue`.

---

## Frontend curated examples (HomePanels.tsx)

`EXAMPLE_LEIS` in `frontend/src/components/HomePanels.tsx` (moved out of `App.tsx` in Phase 168) contains pre-computed `signals` arrays shown on the picker cards before the user clicks. These must be kept in sync with what the risk engine actually produces for each entity. When the risk engine changes (new signals, retired signals, confidence changes), update `EXAMPLE_LEIS` to match.

Current signal inventory used in picker cards: `TRUST_OR_ARRANGEMENT`, `COMPLEX_OWNERSHIP_LAYERS`, `SANCTIONED`, `RELATED_SANCTIONED`, `NON_EU_JURISDICTION`. Since Phase 319 Rosneft's card also carries `EU_TAX_NON_COOPERATIVE` (medium). Confidence `"high"` renders as `●`, `"medium"` as `◐`.

## The homepage "New features" band (Phase 344)

`NewFeatures` in `HomePanels.tsx` replaced `BatchInvite` ("Screen a list";
batch screening keeps its section on /features). Content is
`frontend/src/lib/newFeatures.ts`, illustrations `frontend/public/new-features/*.svg`.
Swapping a feature = an entry there plus a 320×168 SVG; the component does not
change. Rules: it must stay visibly unlike the curated cards above it (an
illustrated panel in the feature's own token tier — `oo.risk` incl. the
`risk.tintBorder` added for it, `oo.graph.ownershipTint`, `oo.soft` — a
`shadow-oo-card` lift and a secondary-button link, never a `<button>`); the copy
and the pictures state no count and name no real company, so they cannot go
stale like the curated signals (`newFeatures.test.ts` pins both, plus that every
image exists and carries no script); CTAs are plain same-site hrefs (the
/features rule). Design options and the decision are on the Notion ticket
"Showcase new features on OpenCheck homepage".

`/features#…` anchors are scrolled to by the page itself once mounted
(`featureIdFromHash` in `lib/features.ts`, Phase 345): the browser's own
fragment scroll can run before React draws the sections, which left the
homepage's "How the watchlist works" link at the top of the page. Only a known
feature id is honoured. A new homepage card linking into /features needs no
extra wiring.
---

## Saying it where it can be read (Phase 124)

**Do not use `title=` to explain anything.** It is invisible to keyboard,
invisible on touch, unstyleable, truncates at length and is announced
inconsistently. There are now zero non-`BtsCard` `title` attributes in
`frontend/src`, and the Phase 124 sweep found 18 of the 22 were the only place
something substantive was said.

Use, in order of preference: a **visible** label; `ui/Explain` (a focusable
button toggling the text in flow) for an explanation long enough to be a choice;
`ui/Described` + `aria-describedby` for a short one; `sr-only` only where the
layout genuinely cannot hold the sentence. `sr-only` alone is a last resort —
`Explain`'s docstring states the rule: hiding a sentence from sighted users and
showing it to screen readers reproduces the original bug with the audiences
swapped.

**Two confidences, and they are not interchangeable.** `ui/Chip`'s
`CONFIDENCE_GLYPH` / `CONFIDENCE_LABEL` (●◐○) are the **rule's confidence** —
"High / Medium / Low confidence". They are **not** a count of sources: until
30 Nov 2026 they read "Corroborated by two or more sources", which every
single-source high signal (an LEI-matched listing, a GLEIF reporting
exception) contradicted. Never put a source count in those words; say sources
from the sources (`describedText`, the evidence box). Structural context
(`kind: "context"`) draws no glyph — `chipConfidence()` in
`lib/signalKind.ts`. `ui/MatchConfidenceChip` describes **match
strength** — how sure we are that a record is the same party. Do not merge
them: "High confidence" beside a name match would overstate it, in the one
place OpenCheck is most careful (a name match is explicitly not an identity
claim). Match strength never borrows the ●◐○ glyphs. `SubsidiaryNetwork`'s
`RelationBadge` is a third
thing again — a relation kind, not a confidence.

**One word per concept, in `frontend/src/lib/vocab.ts`.** Results, never hits.
`sourceLabel()` / `sourceList()` for any source id shown to a reader — never a
raw slug, never `.join(" and ")` over ids. `topicLabel()` for OpenAleph's
FollowTheMoney topics. `LOOKUP_VERB` / `PERSON_VERB` — there were four verbs for
two actions. `NOT_IN_GRAPH` for data a source publishes that OpenCheck does not
map. These are in `lib/` because the frontend suite is logic-only: a term that
exists only as a literal inside JSX cannot be pinned, which is how the four
verbs happened.

The ●◐○ confidence glyphs are defined once, in `ui/Chip.tsx`
(`CONFIDENCE_GLYPH` / `CONFIDENCE_LABEL`), and `ui/ConfidenceLegend` renders
their meaning visibly beside the chips.

---

## Notes open inside the card (the QuickCheck notes work, 23 Dec 2026)

About 46% of the words on five live QuickCheck reports were explanation.
Stephen chose "Note opens inside the card" from three designs: explanatory
text waits behind one button with words on it ("About this source", "How to
read these") and opens as one box, styled like an opened risk signal.

- **What stays in view:** a limit without which the finding would read stronger
  than it is, in a few words. They are in `lib/sourceNotes.ts` (`rowLimits`):
  "Awards before Feb 2025 are under-counted.", "Award values, not money paid.",
  a period a source did not answer for, a different name filed under the
  number. "What can be known" stays in the report top.
- **What goes in the note:** a `NoteRow` with a heading, written where the data
  is. Inside a source card it renders into the card's one box; elsewhere it is
  a plain paragraph, so a list component can be tested on its own. Use the
  headings already there: What it is, The record, Matched on, What is listed,
  What it leaves out, Values, How to read it, Date, Reuse.
- **A new source needs nothing.** Its description, licence, attribution and date
  come from `/sources` and the run. `RowList` has no `footnote`, and
  `SourceBucketCardNotes.test.tsx` fails on a long loose paragraph in a source
  card.
- A section's note is `NotedSection`'s `note` prop. Import the notes from `ui/Note`
  and `ui/NotedSection`, never through `ui/index`: the homepage loads that file, and
  the first-load budget (`npm run check:bundle`) failed when they were in it. `NotesProvider` keeps one
  open at a time and holds "Show all notes". Closing gives focus back to the
  button.
- A one-row card leaves out the company's name when it is the report's own,
  and the link to the record is the "Open at …" chip in the action row. A
  procurement card has no such chip: its rows link their own notices.
- The PDF, Markdown and other reports are built by the backend and keep their
  notes in full.

## Honest progress and honest failure (Phase 124)

**`SearchLoadingGrid` renders SSE events and nothing else.** The logic is in
`lib/lookupProgress.ts`: a source is shown only in a state the stream has said
it is in, `total` is `null` rather than `0` while unknown (0 renders as a
complete bar), failures are counted separately from successes, and the label
only reaches the past tense when everything has settled. Before
`sources_applicable` there are no chips, because there is nothing true to draw.
**Any source that can appear in `sources_applicable` must eventually emit a
terminal event** — `source_completed` or `source_error`. `sec_edgar` did not
when a name resolved to no CIK, and the counter could never reach its own total.
**The tiles add up to the count above them.** GLEIF is counted but is never in
`sources_applicable`, so `lookupProgress` puts it first, already answered; a
register-anchored run never asks GLEIF and gets no such tile.

**A panel that fetches outside `_lookup_pipeline` must report its failures.**
`/securities` and `/subsidiaries` get no `source_error`, are not in
`sources_applicable` and are not replay-cached, so nothing else knows they
failed. They report through `lib/panelErrors.ts` to `PanelErrorsNotice` —
**deliberately not into `degraded_sources`**, which arrives on the same event as
the signals and the backend-built verdict sentence so the three are provably
consistent; `onRiskSignals` also overwrites it wholesale. Report recovery as
well as failure, or a stale warning outlives the thing it warned about.

---

## Design-system lint (Phase 124)

`frontend/scripts/lint-design-system.mjs`, run by the frontend CI job and
`npm run lint:design`. Two rules: no raw hex outside the token files, no
`text-[NNpx]` outside the named scale.

A third rule bans **exact user-facing labels** listed in `BANNED_SYNONYMS`
(`lib/vocab.ts`, read by the lint so the two cannot disagree). **Phrases, not
words** — the first version banned single words and every one had legitimate
uses: "not a clean screen", "a fast screen of the subject", the SSE event named
`"hit"`, `Liveness = "stub"`, `min-h-screen`. It reported 90 false violations in
`App.tsx` alone. The matcher uses **TypeScript's own parser** (already a
devDependency), walking string literals and JSX text minus anything inside a
`className`. Do not rewrite it with a regex: word boundaries over whole files
flag `bucket.hits.length`, and restricting to quoted strings is worse, because
an apostrophe in JSX text ("doesn't") pairs with the next one and swallows the
code between.

**It is a ratchet.** `design-system-baseline.json` records what each file
carries; a file may never carry more, and a new file may carry none. It also
fails on a *stale* baseline, so a commit that improves a count must run
`npm run lint:design -- --update` and lock the gain in. `--update` refuses to
raise a count without `--allow-increase`. Allowlisted for hex:
`lib/graphStyle.ts` (Cytoscape takes colour strings, not class names — this is
the graph's token file) and `lib/bovsIcons.ts` (base64 data URIs).

**Two more metrics since Phase 241**, on the same per-file ratchet:
**raw Tailwind palette classes** (`bg-emerald-50`, `hover:text-rose-700` —
*every* Tailwind hue, so moving a colour from emerald to teal cannot read as
progress) and **raw `<button>` JSX elements outside `components/ui/`**
(counted by the TypeScript parser; test files exempt). Use the `oo-*` tokens
for what a colour *means* — `oo-risk-*` (a finding against the subject, the
only red-family tier; `Chip tone="risk"` reads it), `oo-warn-*`, `oo-ok-*`,
`oo-info-*`, `oo-esg-*` (the Climate & ESG tab, built on `oo.node.teal`) — and
`ui/Button` (a `person` variant, BackgroundCheck's purple, joined the five in
Phase 241). The 12/13/14/15/26px arbitrary sizes were codemodded onto
`oo-meta`/`oo-small`/`oo-body`/`oo-lead`/`oo-display`; 11px and 10px stay
arbitrary **on purpose** (Stephen, 24 Sept 2026: no `oo-micro` step), so the
ratchet keeps pushing them up to the 12px floor rather than legitimising them.
A licence condition is `warn`, never `risk`: the export panel's red
"share-alike" boxes read like sanctions findings.

---

## Company age and sector sit under Risk signals (the AMLA design check, 19 Dec 2026)

An "EU public contracts" row (`eu_contract_note`, 29 Dec 2026) says what Article
67 of the EU AML Regulation will ask of a company from outside the EU and EEA
that has won contracts on TED. Past wins are no duty and no breach: keep it
context.

QuickCheck shows a "Company age and sector" section, open, straight after Risk
signals: the company's age when it is under a year old (AMLA draft risk factor
guidelines, para 23(t)) and the Public contracts and Extractives rows (para
23(b)), from `ageAndSectorRows()` in `lib/subjectProfile.ts`. They were first
put in the identity band ("Is this the right company?"), which is closed on
arrival and answers which company this is, so a reader weighing risk never
found them (Stephen chose the move on 19 Dec 2026). The identity band keeps the
bare incorporation date. The rows are facts, never signals: they add nothing
to `signal_tally` or the verdict.
