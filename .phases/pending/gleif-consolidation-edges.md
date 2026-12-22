---
title: The FullCheck graph and the PDF figure say "Consolidates (accounting)" on GLEIF's edges, not "Controls".
readme: GLEIF Level 2 edges read "Consolidates (accounting)" with the parent level in the FullCheck graph and the exported figure as well as the MCP ownership map, in an edge style of their own.
tests: backend +3, vitest +5
---
Follows the ownership-map tickets of 22 December 2026. GLEIF Level 2 interests are coded `otherInfluenceOrControl` in BODS, which has no type for accounting consolidation, so the canvas and the PDF figure labelled them "Controls" from the type alone. Stephen kept the coding and changed the label: both now read "Consolidates (accounting)" over "direct parent", "ultimate parent" or "direct and ultimate parent", as a teal long-dashed edge kind with its own legend entry. The rule is in `bods/consolidation.py` and `consolidationLevels` in `bodsGraph.ts`, pinned to each other by the parity test; the MCP ownership map now uses it too. A withheld (`NON_PUBLIC`) parent counts as consolidating, other reporting exceptions do not. An edge that carries both a register's shareholding and GLEIF's consolidation now shows both, where a direct and ultimate parent used to hide the shareholding from the label.

Nothing else changes: FullCheck still expands through GLEIF parents, the BODS output is the same, and the Neo4j export's `category` stays `control` with `notOwnership` marking the edge. Check in production: FullCheck and the PDF for JAGUAR LAND ROVER LIMITED (213800WSGIIZCXF1P572).
