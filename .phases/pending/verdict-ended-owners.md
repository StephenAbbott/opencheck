---
title: The verdict says when its ownership layers include an ended owner.
readme: The verdict sentence now says "including ended relationships" when an ended holding is part of what it counts, as the signal behind it already did.
tests: backend +8
---
The MCP agent-user test of 22 Dec 2026 found JAGUAR LAND ROVER LIMITED (213800WSGIIZCXF1P572) reading "Its ownership chain has 3 intermediate corporate layers." while the signal behind it said "including ended relationships": the third layer is Tata Sons Limited, whose Companies House holding in JAGUAR LAND ROVER AUTOMOTIVE PLC ended on 22 Oct 2025. The verdict now reads `evidence.includes_ended_relationships` and repeats the qualifier on the layer sentence.

The other clauses built from signals with that flag had the same gap, so state ownership, watch-list and EU tax-list jurisdictions, and opacity gain "(including ended relationships)" when every signal behind the clause carries it. A chain equally deep on current records, or one unflagged signal behind a clause, leaves the sentence as it was. No signal, count or confidence changed. `VERDICT_TEMPLATE` is 11, so the watchlist does not report the rewording as a change. Check in production: the JAGUAR LAND ROVER LIMITED verdict ends "3 intermediate corporate layers, including ended relationships."
