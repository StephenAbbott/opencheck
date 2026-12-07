---
title: The no-LEI register search orders its rows by one rule, pinned on both sides.
readme: The order of no-LEI register search rows is now checked to match between the server and the web page.
tests: backend +8, vitest +5
---
`frontend/src/lib/registerSearch.ts` `mergeRegisterRows` re-sorts the streamed `/search/registers` rows by match tier, register status, LEI and arrival, a copy of the backend's sort that nothing compared (the codebase audit of 7 Dec 2026, finding 3). The backend's sort is now `register_search.order_rows`, with its fields named in `ROW_ORDER_FIELDS`; a shared case table, `frontend/src/lib/registerRowOrderCases.json`, is run by `order_rows` in `tests/test_register_row_order.py` and by `mergeRegisterRows` one source answer at a time in `registerSearch.test.ts`. The backend test also reads the TypeScript comparator's fields and checks they are `ROW_ORDER_FIELDS` in order, checks every field decides at least one case, and checks the frontend test still runs the table. No change to what either side returns.
