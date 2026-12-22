---
title: Reports and the ownership map describe each company in the ownership chain, not only the links between them.
readme: The PDF and Markdown reports and the MCP ownership map now list each company between the subject and its owners, with its register number, legal form, jurisdiction, shares, votes, source and date.
tests: backend +13
---
From the T-Rank AMLR ticket (22 Dec 2026), item 3. AMLA's draft CDD RTS (Article 11(2)) expects a firm to obtain information on each entity between its customer and the beneficial owners. OpenCheck held most of it in the BODS, but the reports and `opencheck_ownership_map` printed names only. `chain_entities.py` lists every named entity above the subject by a current link, nearest first. The PDF, HTML and Markdown reports print it as "Entities in the ownership chain", and the map tool returns it as `chain_entities`.

A field the sources leave empty reads "Not published by this source" (null in the tool's answer), never blank. Shares and votes are one source's, never merged across sources. GLEIF's accounting parents are worded as consolidation. States, people, unnamed holders, officers and ended links are left out. It is computed from the run's frozen statements, so saved reports made since Phase 339 show it too. No signal reads it, and it does not claim to meet Article 11(2): nominees, a trust's governing law, share classes and an intermediate's listing are not in it. Check in production: ASDA's PDF, and `opencheck_ownership_map` for ASDA and Enefit Power.
