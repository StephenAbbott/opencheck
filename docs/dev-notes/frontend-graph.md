# Development notes: frontend graph

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Current state (Phase 45)

**Test suite**: see "Test suite" below — the current totals are in the closing paragraph of `docs/status.md`, not here (a count in this file went stale for two hundred phases).

**Frontend graph renderer**: Cytoscape.js (replaced `@openownership/bods-dagre` in Phase 44). Component: `frontend/src/components/BODSGraph.tsx`. Uses a React HTML overlay layer for BOVS icons and flags — never use Cytoscape's `background-image` for icons (canvas taint from Adobe Illustrator `xmlns:xlink` SVGs). BOVS icons are base64 data URIs in `frontend/src/lib/bovsIcons.ts`. Flags are served from `frontend/public/bods-dagre-images/flags/`. The overlay recomputes on pan/zoom **and node drags** — `syncOverlayWithGraph` in `frontend/src/lib/overlaySync.ts` (a drag fires `position`, never `viewport`). Flag badges are at 45° NE circumference; risk signal badges at 315° NW.

**Risk signal overlays**: BOVS Option C implemented. `buildSignalMap()` in BODSGraph.tsx reads `evidence.statement_id` (SANCTIONED/PEP), `evidence.subject_statement_id` (RELATED_*), `evidence.matches[].statement_id` (TRUST/AMLA), `evidence.jurisdictions[].statement_id` (FATF/NON_EU), `evidence.longest_path[]` (COMPLEX_OWNERSHIP_LAYERS). Single signal → labelled pill at 315° NW; multiple → "N ⚠" stack badge.

**Estonian adapter**: since Phase 330 `ariregister.py` reads a daily SQLite index of RIK's open-data files first and the public print page (`GET ariregister.rik.ee/eng/company/{reg}/company_print_json`) only for a code the index lacks — see "Estonia is an index first, the page second (Phase 330)" below. The previous SOAP/X-Road approach (Phase 37) used `ariregxmlv6.rik.ee` with `ARIREGISTER_USERNAME`/`ARIREGISTER_PASSWORD` credentials from a paid RIK contract that turned out not to grant data access. Do NOT route the lookup through SOAP. Estonia's legitimate-interest access restriction was postponed on its 2026-07-10 start date, so BO data remains available (degradation for the eventual switch is pinned by `_HTML_BO_WITHDRAWN` tests).

**GLEIF RA code for Estonia**: `RA000181` (confirmed from live GLEIF data — the CLAUDE.md table below has a typo: RA000198 is wrong, RA000181 is correct).

---

## Frontend: BODSGraph (Cytoscape.js)

**Do not use `@openownership/bods-dagre`** — it was removed in Phase 44. The graph is now pure Cytoscape.js + `cytoscape-dagre`.

**Icon rendering**: BOVS entity/person icons are in `frontend/src/lib/bovsIcons.ts` as base64 data URIs (9 icons). They are rendered in a React HTML overlay (`position: absolute, pointerEvents: none`) above the Cytoscape canvas. The canvas background-image approach does NOT work for these SVGs because Adobe Illustrator export includes `xmlns:xlink` which causes browsers to silently refuse drawing on a tainted canvas.

**Flag rendering**: Country flags served from `/bods-dagre-images/flags/{code}.svg`. Applied in the same HTML overlay as icons. Flag badge position: 45° NE circumference — `(cx + r·cos45°, cy − r·sin45°)`. Badge size: proportional to node radius (0.75r × 0.50r).

**Signal badge rendering**: BOVS Option C risk overlays at 315° NW circumference — `(cx − r·cos45°, cy − r·sin45°)`. Single signal: labelled pill. Multiple signals: stack badge "N ⚠" in worst-severity colour. Signal→statementId mapping via `buildSignalMap()` which reads evidence fields.

**Overlay update**: `syncOverlayWithGraph(cy, updateOverlays)` (`lib/overlaySync.ts`) — synchronously on `viewport` (pan/zoom) and, coalesced to one per animation frame, on node `position` (a drag, a re-layout). Listening to `viewport` alone left a dragged node's icon and flag behind until the next pan. Never subscribe the overlay to `viewport` only. All coordinates computed in screen-space pixels.

**Edge styling**: All styled clones (`.own`/`.control`) from bods-dagre were removed. Arrowheads injected via custom SVG marker `#oc-bovs-arrow` in SVG `<defs>`.

**BOVS arrowhead marker**: injected after draw() — `<marker id="oc-bovs-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerUnits="strokeWidth" markerWidth="8" markerHeight="6" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" fill="#333"/></marker>`. Applied to all `g.edgePath path` elements.

**Edge categories** (Phase 122 palette): `ownership` (**#3b82f6** = `oo.node.blue`, the FullCheck accent), `control` (orange #e65100, dotted), `role` (**#7c3aed** = `oo.node.purple`, the BackgroundCheck accent, dashed), `unknown` (grey #888). Ownership and role deliberately share the mode-badge node colours: the network mode's accent *is* the ownership edge, and roles are held by people, which is what the people mode screens. Control keeps its orange — the node tier has none, and control must stay distinguishable from both. Edge **label** text is darkened for WCAG 4.5:1 (#1d4ed8 ownership, #9a3412 control, #6d28d9 role, #595959 unknown); the line colours themselves do not reach it at text sizes. These values live in **`frontend/src/lib/graphStyle.ts`** (Phase 124), not in
`BODSGraph.tsx`: the Cytoscape stylesheet and the generated legend both read
`EDGE_STYLE` from there, so a colour change moves the diagram and its key
together. `backend/opencheck/reporting/diagram.py` draws the exported PDF/HTML
diagram with **copies** of `EDGE_STYLE` (all four relationship kinds: colour,
label colour, dash, legend name, `endedColor`), `ENDED_EDGE.arrowFill` /
`minContrast`, and `bodsGraph.ts`'s
`INTEREST_LABELS`, `categorise()` type sets and `buildEdgeLabel`'s two-line cap.
Since Phase 221 **`backend/tests/test_reporting_diagram_parity.py` parses the
TypeScript and fails when either side moves alone** — change both in one
commit. Before that nothing pinned them and the PDF drew every non-ownership
edge purple and solid while the canvas drew control orange and dotted.
PDF edge labels use the canvas's words ("Owns 75–100%", "Controls"), never the
register's raw `details` (that stays in the table under each figure), and are
placed by `_place_label`: centred on the edge nearer its fanned end, wrapped
to the horizontal room there, slid along the edge until clear of nodes and
other labels.

---

## The graph surface (Phase 124)

**One canvas, one text equivalent.** `BodsGraphExplorer` renders `BODSGraph`
with `BodsTree` in a "Read as text" disclosure underneath. Do not add a second
view: v1 had a Split/Graph/Tree switch *plus* a "View as table" toggle inside
BODSGraph *plus* SubsidiaryNetwork's children list, so one report could show two
different tables of the same statements side by side and a third list below.
`BodsRelationshipTable` was deleted; if you need something it did, it is in
BodsTree — signal labels per row (`signalsByNode`, the same `buildSignalMap` the
canvas badges read) and `TreeRow.isolated` for a party no relationship statement
names.

**The legend is generated, never hand-written.** `lib/graphStyle.ts` holds
`SIGNAL_STYLE`, `EDGE_STYLE` and `NODE_MARK`; `buildGraphLegend()` turns them
into the entries for *this* graph — edge kinds present, signal codes actually
badged, worst severity first. It lives in `lib/` so the legend can read it
without importing Cytoscape and so the logic-only frontend suite can pin it
(`graphStyle.test.ts` fails the build if a badge has no readable name, or an
edge kind has no non-colour cue). `BODSGraph` re-exports `SIGNAL_STYLE` for
existing callers, and `backend/tests/test_signal_label_coverage.py` reads the
new path.

**`possiblySame` edges are synthesised from the `sameAs` prop**, not from
`model.edges` — anything deriving "what does this graph draw" has to add them
explicitly.

**An ended relationship is drawn faint, never dropped (Phase 219).** The rule
lives in `lib/relationshipStatus.ts` and, for the PDF/HTML/Markdown diagram,
`backend/opencheck/bods/lifecycle.py` — parallel tests, no shared file, move
them together. Ended = the record is `recordStatus: "closed"` **or** every
interest has an `endDate` on or before today; read both, because Open
Ownership's PSC extract has closed records with no `endDate` and CH officer
resignations have `endDate` on records never closed. A closed record with no
date says "ended", never an invented date. `GraphEdge.ended` / `endedOn` drive
`edge[?ended]` in the stylesheet: the kind's `EDGE_STYLE.endedColor` (a lighter
tint held at **≥3:1 on white**, WCAG 1.4.11 — Phase 219's `line-opacity: 0.5`
measured 1.75–2.26:1 and was replaced in Phase 243), a **hollow arrowhead**
(`ENDED_EDGE.arrowFill`, the non-colour cue) and **no label background**,
because a two- or three-line autorotated label on a short edge otherwise hides
the faded line entirely. The label's "ended <date>" line is the non-colour cue;
the legend gets an "Ended relationship" modifier (not a sixth edge kind — an
ended shareholding is still ownership); the tree row says it in words. When B
pools a current and an ended record for one pair, the edge is current and
labelled from its current interests; the ended ones move into `details`. C
hides a *current* ultimate-consolidation edge only behind *current* direct
edges. Why a fade: BOVS has no historical-relationship rule, but completeness
forbids omitting a party and relevance allows "tinting or transparency"; every
dash pattern was already taken. `graphStyle.test.ts` and
`test_reporting_diagram_parity.py` both measure every `endedColor`. The risk engine reads the same rule since
Phase 220 — see "Ended relationships in the risk engine" below.

---

## The graph at scale (Phase 243)

`lib/graphScale.ts` (pure, tested in `graphScale.test.ts`) + `BODSGraph.tsx`.
Found by the Opus 5.5 check (D-H3, A-M1, A-M2): Shell's FullCheck is 16
owners/officers, SHELL PLC and 132 single-parent leaf subsidiaries, which
dagre drew as two rows thousands of pixels wide — 3px labels at Fit.

- **Sibling clusters.** On a rank wider than `RANK_CLUSTER_THRESHOLD` (40),
  the leaf siblings one hub shares are grouped by the joining edge's first
  source + kind + ended ("GLEIF: 94 subsidiaries"), groups of ≥
  `MIN_CLUSTER_SIZE` (5) only. Leaf *parents* above a hub group the same way
  ("… officers"). **A node carrying a signal badge is never grouped**
  (Stephen, 24 Sept 2026). Clusters are canvas-only: `BodsTree` still lists
  every row, and a search match or a selection from the tree opens the group
  that hides it. Cluster ids are stable across FullCheck expansion. Labels
  never say "owns" (GLEIF L2 is consolidation) — the test pins it.
- **Wrapped ranks.** After dagre, `wrapWideRanks` folds any rank that is all
  leaves (down) or all roots (up) and wider than `WRAP_MAX_COLS` into rows
  matching the canvas aspect, spaced for the widest node, and moves the ranks
  beyond it. A rank that mixes parents and leaves is left alone.
- **Fit to content.** The canvas height follows the drawn bounding box
  (`canvasHeightFor`, 360–640px) and "Fit" fits displayed elements only.
- **Overlay targets.** Every overlay control is a transparent box ≥ 24px
  square (`hitBox`, WCAG 2.5.8) around the drawn pill; badge type ≥ 11px. The
  overlay is **one tab stop** (`role="toolbar"`, roving tabindex, arrows /
  Home / End in reading order), a focused off-canvas mark pans into view, and
  a "Skip to text version" link comes first. A collapse toggle is drawn only
  where collapsing hides something (`collapsibleNodes`) — in a DAG most
  officers' "−" did nothing. The single and stacked signal badges are one
  `<button>`.
- **Legend and phones.** The signal legend starts open; "Read as text" starts
  open under 640px (`prefersTextFirst`), with the canvas still above it.

---

## Readable at Fit, marks that do not collide (Phase 250)

Follow-ups to Phase 243 found on Shell PLC's FullCheck. `lib/graphScale.ts`
(pure, pinned in `graphScale.test.ts`), `BODSGraph.tsx`,
`BodsGraphExplorer.tsx`, `lib/signalKind.ts`, `lib/reconcile.ts`.

- **Readable at Fit = labels render ≥ `READABLE_LABEL_PX` (9).** Three
  levers, in order, inside the layout effect: (1) when a fit is unreadable,
  `dense` turns on and sibling groups form on any rank wider than
  `WRAP_MAX_COLS`, not only past 40 — a second layout pass; sticky while the
  network grows, cleared when it shrinks; a badged node is still never
  grouped. (2) `wrapWideRanks({ viewport })` folds a rank into whichever
  column count lets Fit zoom furthest in (only when the unfolded fit is below
  `FOLD_ZOOM`), which can fold a rank narrower than `WRAP_MAX_COLS`. (3)
  `labelFontFor(zoom)` grows node labels in graph units up to
  `LABEL_FONT_MAX_PX` (14); every layout starts from the stylesheet size
  (`removeStyle`). Past the cap, a very wide graph can still render smaller —
  a phone, or a rank that mixes parents and leaves (never folded).
- **Marks are placed after the fit, in screen space.** Badges and toggles
  keep a pixel floor while nodes shrink, so `resolveMarkCollisions` lifts a
  signal badge / drops a toggle until its ≥24px hit box clears every other
  mark and every other node (and flag); a lifted badge draws a thread to its
  node. `signalPillSize` / `togglePillSize` are shared by the check and the
  render — change the size in one place.
- **The text version has its own fold state.** Canvas collapse no longer
  removes rows from "Read as text" (Stephen, 26 Sept 2026); choosing a row
  there calls `revealIn` to open whatever hides it on the canvas.
- **Network risk chips are grouped by code** (`groupNetworkSignals`: risk,
  then context on a "Structural context" row), so the chip count is the
  sentence's count by construction; `RiskChip group=` draws "×N" and opens
  every instance's evidence.
- **People fold a shorter name into a fuller one** (`foldPersonGroups`) —
  same birth month, token subset, exactly one candidate, ≥2 tokens. Wikidata
  roleholders carry P569 at Wikidata's precision for this (year-only stays
  `YYYY`, never `YYYY-01-01`).

---

## GLEIF consolidation is an edge kind of its own (22 Dec 2026)

BODS has no interest type for accounting consolidation, so a GLEIF Level 2
interest is coded `otherInfluenceOrControl` with
`beneficialOwnershipOrControl: false` and says what it is in `details`. The
coding stays (Stephen, 22 Dec 2026); the label does not follow it. The canvas,
the PDF figure and the MCP ownership map read "Consolidates (accounting)" over
"direct parent", "ultimate parent" or "direct and ultimate parent", in the
`consolidation` edge kind (teal, long-dashed).

- **Recognised in two files that must match:** `bods/consolidation.py` and
  `consolidationLevels` in `bodsGraph.ts` (patterns, withheld reasons and label
  pinned by `test_reporting_diagram_parity.py`). It is the one thing an edge
  reads from `details`. A withheld (`NON_PUBLIC` family) parent counts; other
  reporting exceptions and a branch's head office do not.
- **It is still a step in the corporate chain.** Anything that walks owners or
  subsidiaries (`expand.ts`, `knowabilityChain.ts`) asks
  `isOwnershipChainEdge` (`ownershipChain.ts`, apart from `bodsGraph.ts` so the
  homepage bundle stays free of the icon data), never
  `category === "control"`: FullCheck expands through GLEIF parents.
- **The Neo4j export's `category` stays `control`**, its BODS reading, with
  `notOwnership` marking it, so saved queries keep working.
- `consolidationKind` is a different, narrower question (which edges the
  clean-up may hide: child records only) and was left as it was.
- **The label is longer than an edge at the usual rank gap**, so the canvas
  wraps it (`CONSOLIDATION_LABEL_WIDTH`) and a graph with a consolidation edge
  is laid out with `CONSOLIDATION_RANK_SEP`. At the default 100 it ran under
  both circles and over the parent's name. Other graphs keep their layout.
