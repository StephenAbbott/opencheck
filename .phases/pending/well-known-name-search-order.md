---
title: Searching "Volkswagen" finds Volkswagen AG first, not an Australian trader and tender rows.
readme: A search for a well-known company name now puts the company with an LEI first, ahead of traders, brands and tender parties that share its name.
tests: backend +46
---
Searching "Volkswagen" over the API and MCP put an Australian trading name, two OpenAleph tender parties and a Wikidata brand above Volkswagen AG, because each is filed as exactly "Volkswagen". When a query names no legal form, `search_rank` now counts `exact` and `same_name` as one band. Within it, a row that is not a company record (a tender party, or a Wikidata item whose description does not call it a company) goes last; then come register status, a current LEI, a lapsed LEI, a register number, neither; then size, read from the GLEIF mirror by the new `search_evidence` (subsidiaries, then a listing). "Corporation" is now a legal form in the ranking.

For names that are nobody's legal name ("Samsung", "Amazon", "Santander"), one row is raised: the largest group with five or more GLEIF subsidiaries whose name contains the query, under the same-name rows with an LEI and above those without. An exact name with no LEI loses one place at most. The `match` labels are unchanged, and the website's own picker does not read this order.

`tests/fixtures/search_rank_well_known.json` holds what production returned for 30 well-known names on 24 Dec 2026; the right company must be first or second, and Volkswagen AG must be first. Ranking cannot add a company no source returned: "HSBC", "Sony", "Volvo" and "Ericsson" still lack their parent, and "Toyota" gives Toyota Tsusho. After the deploy, check `opencheck_search("Volkswagen")`: the first candidate's LEI is 529900NNUPAGGOMPXZ31.
