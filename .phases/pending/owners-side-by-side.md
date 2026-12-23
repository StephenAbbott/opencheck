---
title: The top of a report shows what each source says about the owners, side by side.
readme: The top of a report now has a column for each source that names owners, marks figures that differ, and links each source's name to its card.
tests: backend +17, vitest +14, vitest_files +2
---
The Notion ticket "Show side by side what each source says about a company's
owners"; Stephen chose the column-per-source layout from four on 23 Dec 2026.
`opencheck/owner_comparison.py` gives one row per owner and one column per
source that names one. When two or more do, `OwnerComparisonTable.tsx` replaces
the holder list; figures that differ are marked, neither is chosen, and a press
opens both records with their dates, the documents they cite and the BODS
statement. A source that names nobody, or only republishes another, is a line
under the table. A source's name goes to its own card, with a link back; Global
Energy Monitor's is on the Climate & ESG tab, so the tab changes and the card
opens. On a phone the table waits behind one line. The same rows are
`ownership_answer.comparison` in the API and `by_source` in the MCP
`opencheck_owners` answer. The PDF and Markdown reports are unchanged.

To check in production: Volkswagen (529900NNUPAGGOMPXZ31) shows Global Energy
Monitor and Wikidata side by side, with 10.4% and 17% marked for Qatar Holding.
