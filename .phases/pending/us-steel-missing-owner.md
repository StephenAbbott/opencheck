---
title: U.S. Steel's report names its owner instead of saying no one holds 25% or more.
readme: The ownership answer no longer says "No one is recorded as holding 25% or more" when another source names a holder that large.
tests: backend +5, vitest +1
---
The top of the United States Steel report said "No one is recorded as holding 25% or more of it. The largest named holder is BlackRock, Inc. (8.8%)", while Global Energy Monitor and Wikidata both name a Nippon Steel company with 100%. `ownership_answer._choose` put any official source first, and SEC EDGAR counts as official, although its last filings (7 May 2025) are from before the sale of 18 June 2025.

An official source whose holders are all under 25% now gives way to a source that names a larger one, and the sentence says both: "Nippon Steel North America Inc owns 100% of it, according to Global Energy Monitor. SEC EDGAR names no holder of 25% or more; its latest record is dated 7 May 2025." A register's small holders who together have more than half keep the sentence; SEC filings do not, since they are single stakes and not a list of shareholders. In the side-by-side table a holder of 25% or more is never behind "N more owners", whichever source names it (`large` on a comparison row). "No source read names a beneficial owner" gains "with 25% or more" when a filer with a small stake is declared one in the SEC's sense. U.S. Steel joins the accuracy set.

Recomputed from production answers for 22 other US and listed companies: no other sentence changed. Check in production: JNLUVFYJT1OZSIQ24U47.
