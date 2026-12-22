---
title: The API page describes what the ownership and search tools now answer.
readme: The API page now covers owners found through control, the companies in an ownership chain, LEIs found from a register's number, and Canada in the sanctions 50% test.
---
Four MCP changes merged on 22 Dec 2026 reached `docs/mcp-server.md` and the data dictionary but not the `/api` page. `frontend/src/lib/mcpTools.ts` now says that `opencheck_owners` lists people the EU AML Regulation's 25% rule reaches through control (`owners_through_control`) and takes `rule`, that `opencheck_ownership_map` describes each company in the chain (`chain_entities`) and labels GLEIF links as accounting consolidation, and that `opencheck_search` gives the LEI GLEIF files for a register's number (`lei_source`). `/search` on the same page names `register_leis`.

The page also said the sanctions 50% test covered OFAC, the EU and the UK, ownership only. It covers Canada too, whose test also reads voting rights and board power. Wording only: no endpoint, tool or answer changed. Check in production: `/api#mcp`, step 3.
