---
title: The Climate & ESG tab links to a group's public country-by-country tax reports on Taxplorer.
readme: The Climate & ESG tab now links large multinationals to their public country-by-country tax reports on Taxplorer, matched by the parent company's legal name and country.
tests: backend +25, vitest +5, vitest_files +2
---
Taxplorer collects the public country-by-country tax reports of 2,397 multinational groups. Its data was checked for an identifier that leads to an LEI and has none: only the parent company's name and country. Stephen chose a link-only card on a reviewed name match (22 Dec 2026). `tax_reports.py` reads the committed `data/taxplorer_lei_crosswalk.csv` (1,610 accepted groups, 3 held for review) into one frozen event, `tax_reports`, shown as a card on the Climate & ESG tab and as a block in the MCP lookup answer. The match needs the legal name, the legal form and the country to agree and to name exactly one active LEI, and the card says the match is OpenCheck's.

No figure and no reporting year is copied: the data is CC BY-NC-ND 4.0 and Taxplorer's terms ask for permission before a substantial part is republished. It is deliberately not a `REGISTRY` source, because that licence would label a company's whole export non-commercial. No BODS, no identifier, no signal, no source count. Dev note: `docs/dev-notes/sources/taxplorer.md`.

To check in production: Iberdrola (`5QK37QC7NWOJ8D7WVQ45`) shows the card with one link; London Stock Exchange plc (`213800D1EI4B9WTWWD28`) shows none.
