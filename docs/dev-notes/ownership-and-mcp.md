# Development notes: ownership and mcp

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Integrated ownership along the path — context, never a signal (Phase 339)

`opencheck/integrated_ownership.py` (statements in, a JSON payload out) on top
of `ownership_math.py`, mirrored by `frontend/src/lib/integratedOwnership.ts` +
`ownershipMath.ts`. Item B of the T-Rank research ticket; Stephen's five
decisions on the Phase 339 ticket. Things that will be re-derived otherwise:

- **Shareholding interests only** (decision 1). `votingRights`-only paths list
  the party as `voting_rights_only` with no figure; roles and
  `otherInfluenceOrControl` are not read. Phase 338's STATE_CONTROLLED still
  falls back to a voting share — deliberately left as it is.
- **Per source, never across sources.** The source key is
  `source.opencheckSourceId`, else the description. Two sources reaching one
  party give two figures, side by side. `EXCLUDED_SOURCES` (gleif,
  bods_gleif, meip) and their legacy descriptions never contribute.
- **Rows are canonical nodes.** Backend: `lookup_canon` (entity
  `referent_groups`, people not merged). FullCheck: the `reconcileBods` remap,
  passed up through `onNetworkChange`'s new fourth argument, so people merge
  there on name + DOB. The subject is every statement carrying the LEI (or the
  frozen `subject_ids` for a register-anchored run), collapsed to one node.
- **Ended** = `bods.lifecycle.interest_ended` at `as_of`. An ended-only party
  is `formerly`, no figure. `as_of` is frozen in the `integrated_ownership`
  event; a saved report shows the frozen payload and reads no clock. Live
  FullCheck recomputes with `todayIso()` as the network expands.
- **Single-owner give-back** (added to `_solve`): a holding returning *into*
  a lone owner from a company it holds is that owner's own share coming back,
  so the target is divided by (1 − returned) — T-Rank 3.4 from C is 52.08%,
  consistent with X's 16.67%. Groups (Phase 338) are unchanged.
- **Where it shows:** the FullCheck "Integrated ownership" band and the
  "Read as text" tree rows; one `commenting` annotation on OpenCheck's own
  GLEIF entity statement — `annotation_target`: stamped `gleif` and published
  by OpenCheck, else OpenCheck's first subject statement, never Open
  Ownership's (folded in `fold_lookup_events`, after the listing; cites
  T-Rank, `url` = `METHOD_URL`, target `/recordDetails` — never `/`, which
  libcove rejects); the PDF/HTML/Markdown "Integrated ownership"
  table (`report_rows`, 40 holders max); the MCP `integrated_ownership` block
  on `opencheck_lookup` and `opencheck_export_bods` (25 holders max).
- **Parity:** `frontend/src/lib/integratedOwnershipCases.json` is hand-written
  and run by both `test_integrated_ownership_phase339.py` and
  `integratedOwnership.test.ts`; `test_frontend_parity.py` compares the
  excluded lists, the method/credit/status words and the reason words. The
  TS port rounds half-to-even (`pyRound`) to match Python's `round`. On the
  ASDA and Equinor production bundles the two give deep-equal payloads.
- **Isolation:** `risk.py`, `verdict.py`, `signalstats.py` and `narrative/`
  must not import the module (AST guard test). No threshold, no highlighting.
- **One holding filed twice counts once (the double-count ticket, 23 Dec
  2026).** Two rules, used here, in the sanctions 50% rule, in the AMLR
  control test and (the second) in `STATE_CONTROLLED`'s figure:
  - `same_holder_canon`: a person one source files for one company as a
    beneficial owner (`beneficialOwnershipOrControl: true`) *and* as a founder
    or shareholder is one holder. Same name, nothing that disagrees (birth
    date, an identifier under one scheme), one record in one role to at most
    one in the other, the closest share first. **Never two records in one
    role**: they may be a father and a son. In Ukraine's ЄДР this is the
    normal filing: of 193,966 active companies sampled, 151,092 owner records
    had a founder of the same name, and 98% of the comparable pairs state the
    same share. The dropped ids are in the holder's `other_records`.
  - `ownership_math.resolve_indirect`: an interest marked `indirect` beside a
    chain the source also states is reduced by what the chain gives, so the
    total is the larger reading. It is **not** simply skipped: a stated 60%
    beside a chain that explains 10% stays 60%, or a real majority would read
    as "not met". `unknown` is not `indirect` (every PSC is `unknown`).
- **A direct and an indirect share in one filing are a range (the direct and
  indirect ticket, 24 Dec 2026).** "30% directly, 40% indirectly" reads
  40–70%: the register does not say whether the two overlap. The rule is
  `ownership_math.filed_edges` / `filed_share` / `_together` (mirror
  `ownershipMath.ts`), and every reader of a relationship's size goes through
  it (integrated ownership, the ownership answer, the path, the chain table,
  `STATE_CONTROLLED`, the sanctions rule's own `_together`): never take the
  largest interest yourself. **One filing only**: in two filings they may be
  one holding reported twice, and the larger stands. When the chain is stated
  too, it takes its part off the indirect share first, so a chain that
  explains all of it gives the plain sum. Measured on the 1 Dec 2026 ЄДР
  index: 2,856 current owners of 2,425 active companies carry both; 633 of
  them the same figure twice, which is left as a range (50–100%), since the
  register does not say that it is a repeat. An upper end is not cut by what
  other holders have: one of them may be the company the indirect share runs
  through.
- **A summary relationship is not a holding (the UK chains ticket, 23 Dec
  2026).** One that lists `componentRecords` repeats the filings it is built
  from. `bods/components.py::without_summaries` (mirror
  `lib/bodsComponents.ts`) leaves it out here, in
  the AMLR control test and in `STATE_CONTROLLED`'s figure, when every record
  it lists is present. `resolve_indirect` cannot do this alone: a UK summary
  carries the *first* filing's interest type, so a chain topped by votes or
  board rights (John Lewis) read as shares of unknown size held "directly".
  An interest on it that states its own share is kept. The sanctions 50%
  rule leaves it out too, and reads votes and board rights as control for the
  EU and the UK (`risk-engine.md`). Leave the summary in
  the BODS: `declared_owners` and the report top read it.

## Question-shaped MCP tools: opencheck_owners and opencheck_ownership_map (Phase 340)

`opencheck/owners.py` (pure, apart from the injected hop) + two tools in
`mcp/server.py`. Item D of the T-Rank research ticket; Stephen's seven
decisions on the Phase 340 ticket. Things that will be re-derived otherwise:

- **Three lists, never "the beneficial owner".** `calculated_owners` reads the
  Phase 339 `integrated_ownership` payload (per source, never added);
  `declared_beneficial_owners` reads `beneficialOwnershipOrControl: true` on a
  relationship *with the subject* only; `in_both` matches on the canonical node
  from `party_canon` — `io.lookup_canon` for entities plus people who share a
  register identifier (scheme + id). Never a name. (A calculated row can itself
  join two sources' records by name, see "Two sources' rows for one owner"
  below; the declared party must still be one of those records.)
- **Positions.** `above` when the figure's low end passes the rule;
  `may_be_above` when the band straddles it, the high end is unknown, or no size
  is stated (min is None). A band wholly below is left out. Voting-only and
  formerly holders go to `listed_without_a_figure`.
- **The rule** (`resolve_rule`): the subject jurisdiction's `bo_register`
  regime in `bo_regimes.py` (exact subdivision first, then the country), its
  operator kept even when the caller sets `threshold`; else the country's
  statute from `bods/national_thresholds.py` (23 EU states, Norway and
  Switzerland; all "more than 25%" except Hungary and Switzerland, "at least
  25%"); else ">= 25" with the
  text saying no national rule is recorded. `rule="amlr"` forces ">=";
  `rule="national"` with neither is a 400, not a silent fallback. From
  **10 July 2027** `amlr_in_force` makes the AMLR the rule in every EU member
  state, `bo_regimes` countries included, so its control test (below) comes on
  there by default. Until then a national rule means it is off: `rule="amlr"`
  asks for it.
- **A row in `national_thresholds.py` needs an official page** (statute,
  gazette, regulator, register), its own words and the day it was read; a page
  that is not the current consolidated law says so in `caveat`. Changing one:
  regenerate `docs/national-thresholds.md`. Denmark's number is guidance, not
  statute, and Sweden's law counts votes only.
- **Under the AMLR, multiplying is not the whole test (the T-Rank AMLR
  ticket, 22 Dec 2026).** Article 52 multiplies "unless Article 54 applies":
  60% of a company that holds 30%, or 30% of one that holds 60%, is a
  beneficial owner at 18%. `amlr_control.py` finds these people and
  `owners_answer` gives them in their own block, `owners_through_control`,
  never in `calculated_owners` (an 18% figure cannot be "above").
  Only when `amlr_control.applies(rule)`: basis `amlr` at 25%, so a national
  rule and a caller's threshold are unchanged (each national definition has
  its own control test, and Stephen has not asked for those). It reuses
  `sanctions_ownership`'s graph and propagation, so a change there reaches
  both. Bands need the exclusive bound ("more than 50%" is control, 50% is
  not), which is why it does not read `share_bounds`. Someone already `above`
  is not repeated; someone `may_be_above` is, when control is certain (UK
  bands: 75–100% of a 25–50% holder). A person's board power over a company
  a state controls is dropped: Estonia's register names the minister for
  Eesti Energia. `grow` and `chain_stops` also follow the
  entities on these routes.
- **Votes and other rights count under the AMLR, each on its own (the AMLR
  Chapter IV ticket, 29 Dec 2026).** Article 52(1) counts 25% or more of the
  "shares or voting rights or other ownership interest". `amlr_rights.py`
  measures `votingRights` and the two economic rights with the share
  arithmetic, one right at a time, and `owners_through_rights` lists whoever
  that adds: not someone already above on shares, nor certain through control.
  Never added to shares, and never multiplied by them: a holder of shares in a
  company that holds votes is not computed, because no source says those shares
  carry votes in proportion. Same gate as the control test.
- **A foundation, trust, association or fund is not a company (same
  ticket).** `amlr_entity_rules.py` recognises them and `entity_rule` names
  the article; the summary then never says "No party is calculated" under the
  AMLR. In an EU state under its national rule the coming rule is said
  instead. Codes are reviewed one by one, and a form
  that does not clearly fit stays a company (US statutory trusts,
  cooperatives). The member states' lists, due 10 October 2027, should replace
  them. A name is read for a **chain holder only**, when no source gives its
  form, and the reason says "named as a foundation". A trust or foundation in
  a chain is always a `chain_stops` row under the AMLR, even when the sources
  name its trustees.
- **A foundation's or trust's people are listed by role (same ticket, item
  4).** `amlr_people.role_holders` reads them for the entity itself
  (`entity_rule.people`) and, under Article 55, for one in the chain
  (`owners_through_arrangements`), with `roles_not_given` always said. A board
  seat counts only from an official register and by the register's own words
  (`seat`): add a new register's words to `test_amlr_people.py` before
  trusting it. A founder stays one after the link ends; nobody else does. One with
  an end date carries it (`ended`), is listed last, and is counted apart ("Three
  more founders have been removed from the register"; 1 Jan 2027). A closed
  record with no end date is not called removed: Estonia closes the founder's
  shareholding, and the register still names the founder. A
  procurator, liquidator, secretary, auditor or deputy member holds no seat.
- **Senior managers are offered only when no person is found (item 5).**
  `senior_managers` is null as soon as anyone is named, even as possible.
  Companies House has one word for every director, so its rows carry
  `executive: null`, never a guess. OpenCorporates' officers are not used: it
  gives no role words and seldom an end date (Robert Bosch GmbH has 215).
- **The summary's words follow the rule's operator (26 Dec 2026).** Under a
  "more than 25%" rule it says "above the threshold" and "Largest holders not
  above it"; under "25% or more", "at or above" and "below it". A holder at
  exactly 25% is why.
- **Depth** (`grow`): 1 = the lookup's reach; 2–3 run
  `routers.expand._expand_one_layer` on each corporate owner at or above the
  threshold **that has an LEI** (register-number hops are not followed — the
  chain stop says "no LEI to follow"), anchored on the lookup canon id, at most
  `MAX_HOPS` (10) per call, then recompute the integrated payload. A failed hop
  is a `chain_stops` reason, never an exception. A `state` / `stateBody` entity
  is the top of its chain, not a stop.
- **The map** draws current ownership/control edges only (roles left out,
  ended edges in the table only), one column per BFS distance from the subject
  (`diagram._render(layer=…, view_w=…)` — the two keyword arguments are
  Phase 340's; the default call is unchanged), at most `MAP_MAX_EDGES` (16),
  each edge's last label line its source. MCP returns `[TextContent(json),
  Image(svg, "svg+xml")]`; PNG would need a new rasteriser (decision 4: later).
- Both tools are on the lookup tier in `mcp/guard.py`; extra hops are charged
  to the shared lookup budget by `_lookup_impl` itself.
- **Phase 341 — test through the protocol.** `opencheck_ownership_map` is
  `@mcp.tool(structured_output=False)`: with a `list[...]` return type FastMCP
  serialises structured content and cannot encode an `Image`, so every
  production call failed while the direct-function tests passed. A tool that
  returns content blocks must be tested with `mcp.call_tool(...)`, and must
  declare no output schema (`test_the_map_tool_declares_no_output_schema`).
- **Isolation:** risk, verdict, signalstats and narrative must not import
  `owners` (AST guard in `test_owners_phase340.py`).
- **Road test on UNILEVER PLC (15 Oct 2026, Notion "OpenCheck MCP ownership
  map fixes").** The map drew three "Controls" edges into a widely held
  company, none an owner. (1) **A GLEIF reporting exception is a filing, not
  a party.** `bods/mapper.py::gleif_reporting_exception` reads back the
  bridges `_gleif_exception_statements` writes (GLEIF source + the details
  sentence — never another publisher's unknown party); the map lists them
  under `reporting_exceptions`, direct and ultimate folded into one entry,
  and says so in `summary`. `NON_PUBLIC` and its deprecated family (a parent
  that exists and is withheld) are still drawn (Stephen) — once per company
  and reason, the direct and ultimate bridges folded into one node, listed
  under `undisclosed_parents` and said in `summary` (288 WHITESANDS UK
  LIMITED drew two "Undisclosed parent" nodes until this was fixed). The BODS output is
  unchanged — the bridges stay, as Phase 114 wants. (2) **An officer
  appointment is a role wherever it is read.** A secretary/agent/
  representative has no v0.4 role code, so the mappers type it
  `otherInfluenceOrControl` (Phase 197) — which every edge classifier read as
  control. Such an interest now carries the extension field
  `opencheckOfficerPosition` (`bods/officer_roles.py`, the
  `opencheckSourceId` precedent); `diagram.categorise` / `interest_label`
  and `bodsGraph.ts`'s `categorise` (via `asCategorised`) / `interestLabel`
  read it: category role, label the position ("Secretary"). A shareholding
  the same party holds still decides the edge. Written by the OpenCorporates
  officer path and the Companies House officer-appointments path; other
  registers that type an officer `otherInfluenceOrControl` (Norway
  INNH/REPR, Latvia and Austria liquidators, Czechia) are not yet marked.
  France's auditors, lawyers and tax representatives are since 28 Dec 2026
  (the BPCE auditor ticket): unmarked, a deputy auditor led BPCE's ownership
  answer as "controls it". The FtM and Senzing exports read the marker too
  (`Directorship`, `OFFICER_OF`), where they said `Ownership` and `CONTROLS`. `_oc_match_position`'s regex
  fallbacks now agree with the exact table (director →
  `seniorManagingOfficial`, never `appointmentOfBoard`; secretary →
  `otherInfluenceOrControl`). (3) Node names wrap onto two lines of 26
  characters (`diagram.node_label_lines`), the full name kept as `<title>`.
- **What the answer says when it names no one (the Rio Tinto tickets, 22 Dec
  2026).** (1) A holding whose holder the source leaves unnamed
  (`informationUnknownToPublisher`: GEM's "small shareholders", Ukraine's
  "фізичні особи") is in `unnamed_holdings` with its share, never in a list of
  holders, and `disclosure.py` says it in words without counting it.
  (2) `largest_below_threshold` names up to `BELOW_MAX` holders under the
  rule; the summary names them only when nobody is or may be above it.
  (3) A caller's `threshold` has `basis: "caller"`, and the text gives the
  law's own number beside it. (4) `degraded_sources` is carried over from the
  lookup, plus each extra lookup's screening gaps (marked `lei`), and
  `sanctions_ownership_test.holders_screened` says whether the screen read
  every named holder. A `DegradedSource` may only count parties, so
  `cross_check.screened_statement_ids` repeats the screen's own selection over
  the lookup's statements to say which. A holder found at `depth` > 1 was not
  in that screen and is listed as not screened: the extra lookup's signals are
  not read by the test.
- **Layers and GLEIF wording (JAGUAR LAND ROVER LIMITED, 22 Dec 2026, the two
  ownership-map tickets).** (1) A party's column is its **longest** current
  path down to the company (`owners._map_layers`), not its distance: GLEIF's
  direct parent is often also the register's second layer, and on the shortest
  path the two owners shared a row and the edge between them was called a
  cross-holding. A cross-holding is now an edge whose owned company already
  sits above its holder, edges taken nearest the company first, so a mutual
  pair is one, not two; an ended path makes none. GLEIF's ultimate parent is
  placed above its direct one (layout only, no edge drawn, dropped where a
  filing says otherwise). An edge that skips a column gets a row of its own in
  the columns it crosses (`_render`'s `routes`, map only). (2) A GLEIF Level 2
  edge reads "Consolidates (accounting) · direct parent" and is counted apart
  in `summary`, in its own line style. The FullCheck canvas and the PDF
  figure say and draw the same (Stephen, 22 Dec 2026): see "GLEIF
  consolidation is an edge kind of its own" in `frontend-graph.md`.

## The entities in the chain are described once, for the reports and the map (the T-Rank AMLR ticket, 22 Dec 2026)

`opencheck/chain_entities.py`: one record per named entity above the subject,
printed in the PDF / HTML / Markdown reports ("Entities in the ownership
chain", before "Integrated ownership") and returned by
`opencheck_ownership_map` as `chain_entities`. Things that will be re-derived
otherwise:

- **No new event.** The reports compute it from the run's frozen BODS, with
  `subject_ids` and `as_of` read from the `integrated_ownership` payload, so a
  saved report prints it without a schema change and without reading a clock.
  A run from before Phase 339 has no payload and so no table.
- **Legal form comes from `subject_profile._legal_form`**, never from
  `entityType.details` direct: that field also holds procurement counts,
  "Governed by …" and category words. National register first, then GLEIF;
  what a corporate PSC filed of itself ("Legal form: Corporate") ranks last.
- **A PSC's date is the record's.** Companies House's `notified_on` is the
  relationship's `statementDate`, not an interest `startDate`, so the cell says
  "record dated …", not "since …".
- **Left out:** states and state bodies (owners, not intermediates), people,
  unnamed or withheld holders, officers and board seats, ended links.
- **An empty field is said** ("Not published by this source"; null in JSON).
  It is not a claim that there is none, and the table is not described as
  meeting Article 11(2): nominees, governing law, share class and an
  intermediate's listing are not in it.
- **A source's field names are not words for a reader.** `interest_words`
  (`reporting/diagram.py`) says a Wikidata property number, the OECD's
  hierarchy grading and an "FtM …" fallback plainly, for this table and the
  ownership tables in the reports. The statements keep the original `details`:
  changing a mapper's text would change what the BODS export publishes and
  leave saved reports as they were.
- **One name per register and country.** GB-COH prints as "UK Companies House"
  whichever `schemeName` a source gave, and a two-letter country code prints as
  its ISO name. `_source_words` prefers a source's name to its abbreviation;
  the drawn map keeps `owners.short_source`, where a label has to be short.
- **Isolation:** `risk.py`, `verdict.py`, `signalstats.py` and `narrative/`
  must not import it (the Phase 340 guard names it).

## The report opens with who owns it, in fixed sentences (the ownership-answer ticket, 23 Dec 2026)

`opencheck/ownership_answer.py` answers "Who owns and controls it?" and sends
it as the `ownership_answer` event. `OwnershipAnswerTop.tsx` draws it at the
top of every report, `OwnershipDiagram.tsx` lower on QuickCheck, and
`report_section()` gives the PDF / HTML and Markdown reports the same words.
Decisions Stephen took, and traps:

- **Fixed templates, never AI.** Each sentence is a template filled from the
  lookup's own BODS statements; `TEMPLATE` is its version. Change the wording
  there and nowhere else: no screen or report builds an ownership sentence of
  its own.
- **One source writes the sentence.** The official register first, then GEM,
  OpenSanctions and Wikidata, with the source named in it. A source that
  disagrees gets a note under the answer, never a merged figure.
- **"Names an owner" means 25% or more (the U.S. Steel ticket, 1 Jan 2027).**
  An official source with only smaller holders gives way to any source that
  names one of 25% or more; the sentence then ends with what the official one
  has and its newest date (`_register_beside`), because the other source may
  be the one out of date. U.S. Steel's last SEC filings are from before Nippon
  Steel bought it. Small holders who together have more than half keep the
  sentence (five partners with 20%), **except in SEC EDGAR**
  (`_STAKE_FILINGS`): its filings are single stakes, never a list of who holds
  the company. In the table, a row with 25% or more from any source is `large`
  and stays above the fold.
- **Never infer.** "Companies registered in Iran", not "Iranian banks";
  "nominee" only when a source states it. "No source read names an owner" is
  about the sources, not the company.
- **"Ownership diagram"**, not "picture" or "chart": it is the anti-money
  laundering term. It is drawn only when an owner of 25% or more is named, and
  not at all when a link would skip a layer. It is a short version of
  FullCheck's network, not a second engine.
- **The risk box counts, it does not rank.** It names the first two signals in
  the order of the Risk signals section, with the count from `signalTally`.
- **A signal opens into one box** (`SignalEvidence.tsx`). A "Related …" signal
  lists every party, with each source that said it (`evidenceByParty`); long
  method text sits behind two expanders. Listing dates become rows only when
  the backend's own sentence is recognised (`sanctionListing.ts`); otherwise
  its text is shown whole.
- **On a phone** the answer and the check-mode tabs should fit on one
  390 by 844 screen for a typical company, so the order is identity, answer,
  tabs, then notices. New lines above the tabs cost that.
- **A report saved before this has no answer.** Its page keeps `VerdictStrip`
  as its top, and its PDF and Markdown print no section. Do not delete
  `VerdictStrip`.
- **Isolation:** `risk.py`, `verdict.py` and `signalstats.py` must not import
  it (a test pins this). A withheld source's holder is removed by recomputing
  the answer (`proprietary.py`), never by editing the sentence.

**The EU AML Regulation section** (item 7 of the AMLR Chapter IV ticket,
29 Dec 2026) is `ownership_answer.amlr`, from `amlr_answer.py`: for a company in
an EU member state only, `owners_answer` under the AMLR rule, regrouped under
one heading per article. `AmlrSection.tsx` draws it on QuickCheck and
`report_section` gives the reports the same words. It never looks anything up,
so a chain stops where the run did. Stephen asked for it to see how it looks:
expect the wording and place to change. Each group shows three people and folds
the rest behind "Show more" (Stephen, 30 Dec 2026), so the register results stay
near the top. The reports cannot fold, so they print eight and count the rest.

**Nigeria's register is quoted, not repeated as fact** (the MTN Nigeria ticket,
28 Dec 2026): "Nigeria's register lists A as holding 73.39% of it", and each
holder carries `listed_by`. `register_claims.claiming_register` decides, for this
module, the side-by-side cells and the path to the top. Why, and the note that
names the parent: `sources/nigeria-cac.md`. In the accuracy test a listed person
is not counted as called an owner, and a parent named in the note counts as
named.

## What each source says, side by side (the side-by-side ticket, 23 Dec 2026)

`opencheck/owner_comparison.py` sets the sources beside each other: one row per
owner, one column per source that names one. It is `ownership_answer.comparison`
in the API and `by_source` in `opencheck_owners`; `OwnerComparisonTable.tsx`
draws it in place of the holder list when two sources name owners. Stephen
chose this layout ("Column per source") from four. Decisions and traps:

- **Nothing is chosen, averaged or merged.** Two figures that differ by more
  than `ROUNDING` are marked, and a press opens both records. The words come
  from the backend; `lib/ownerComparison.ts` only lines the rows up with the bar.
- **Two records are one owner** on a shared identifier first, then as bodies of
  one state, then on the same name. A name match may lack a legal form on one
  side only, and never holds across two countries or birth years; the panel
  says "Matched by name". A region is not its country: the State of
  Niedersachsen and the Government of Germany stay two rows.
- **A source that republishes another is a line, not a column**, unless it
  names an owner of its own. So is a source that names nobody: "exempt",
  "owners not public", "did not answer". Agreement by a copy is not
  corroboration.
- **"Not named" is about the source, never the owner.** "Named higher up the
  chain" is said when the source has the party, but not as a direct holder.
- **A difference is often shares against votes.** Volkswagen's Qatar Holding is
  10.4% in GEM and 17% in Wikidata; the 2025 annual report gives 17.0% of
  votes. Never word a difference as an error.
- **A source's name goes to its card** (`#source-<id>`, `showSource` in
  `App.tsx`). GEM's card is on the Climate & ESG tab, so the tab changes and
  its tile opens. No card, no link.
- **On a phone** the table waits behind one line, with the sources that name
  nobody, because each line above the tabs pushes them off the first screen.
- **The reports print the same table** (`owner_comparison.report_section`; the
  Article 77 ticket, 29 Dec 2026), after "Who owns and controls it?", and only
  when two sources or more name owners. The heading is "The owners each source
  names, side by side", because "What each source says about owners" is already
  the disclosure section. A differing figure carries `†`: `*` is a bullet in
  Markdown. A report saved before the comparison existed has none.

## Two sources' rows for one owner are one row (the listed-several-times ticket, 26 Dec 2026)

`opencheck/same_owner.py`. Volkswagen's list had Porsche Automobil Holding SE
twice at 31.9%, from Wikidata and from Global Energy Monitor, which share no
identifier. Traps:

- **Display only.** `io.compute` still gives one row per party, and
  `amlr_control` needs it that way. `io.listed` adds the grouping, and is what
  the lookup, the owners answer and the withheld-source rebuild call. The BODS
  statements, the graph and the ownership map keep two entities.
- **`same_name` is the side-by-side table's rule too**, so the two never group
  differently on a name. The list is stricter: two identifiers of one scheme keep
  rows apart, and a name that fits two rows of one source groups none of them.
- **A grouped row has several records.** Read `io.party_ids(row)`, and a figure's
  own `party`, never `row["party"]` alone: the chain stop, the LEI to follow and
  the screening check each looked at one record and could miss the other.
- **A figure below the threshold stays on a grouped row** (`position: "below"`):
  no other list would have it.
- FullCheck recomputes its list in the browser (`groupSameOwner`). It has no
  list of legal forms, so "Qatar Holding" and "Qatar Holding LLC" are joined from
  the lookup's own payload. Shared cases: `sameOwnerCases.json`.

## The path to the top is one list for FullCheck, the reports and the map (the path-to-the-top ticket, 23 Dec 2026)

`opencheck/ownership_paths.py` lists one route from the company up to each last
known owner: that owner first, the company last, and between them what each step
holds in the next, who says so and since when. It is in the lookup's
`ownership_answer.paths`; `POST /ownership-paths` works it out again for the
network FullCheck has grown; the PDF, HTML and Markdown reports print it; and
`opencheck_ownership_map` returns it as `paths_to_the_top`. Stephen chose the
layout with the path beside the graph (23 Dec 2026).

- **Every word is written in the backend.** The page adds only "Run FullCheck to
  look further up", which a saved report cannot offer.
- **The official register's path comes first**, so FullCheck opens on the owner
  the report's top names. The ticket said largest share first; TAQA Bratani is
  the company where the two differ.
- **Owners who share a route are drawn together** when one sentence can say how
  they hold it. Otherwise the path follows the strongest and says that the
  network shows other routes.
- **A link filed at one remove is not a step** when the companies in between are
  known: a flagged person, an indirect holding, an ultimate parent. It becomes a
  note under the path.
- **The path takes the fewest steps**, so cross-holdings cannot run on. A loop
  with nobody above it ends with "hold each other".
- **An end is a reason about the sources or the register**, never a judgement of
  the company. "Not looked up yet" is said only of a company FullCheck could
  look up (an LEI, or a number `register_hops` answers for).
- **`ids` joins a step to its circle.** The graph's node ids are the browser's
  (`reconcile.ts`), so `ownershipPaths.ts` puts each id through the remap.
- **On a phone the path comes first** and the graph is mounted when "Show the
  whole network" is pressed: Cytoscape measures its box when it mounts, so a
  hidden graph would be laid out at no width.
- **A search or a chosen source takes over the fading** while it is on.
- **A report saved before this has no path** and shows the graph alone.
- **Isolation:** the risk engine, the verdict, the signal counts and the
  narrative must not import it (a test pins this).
