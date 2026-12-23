---
title: What can be known about owners now has its own pages on opencheck.world, one per country.
readme: A searchable list and one page per country say who can see each register of beneficial owners, what OpenCheck reads there and when that was last checked.
tests: backend +21, vitest +14, vitest_files +2
---
Reports make a stronger claim since they open with who owns and controls a company, and the limits behind that claim lived in a generated file on GitHub. `/knowability` lists every country in Stephen's table with a search and filters by who can see beneficial owners, and `/knowability/{country}` gives one country: its register, who can see it, whether others can apply with a legitimate interest, its trust register, which OpenCheck source supplies which field, how to read a report that names no owner, and the date a person last checked. The report top, the `/entity/` pages, FullCheck's registers list, Sources and the footer link to it, and no page on the site sends a reader to the GitHub file any more; the file stays as the maintainers' full table and points to the site.

It is another view of the same table, not new data to maintain (`opencheck/knowability_pages.py`, `GET /jurisdictions`, JSON or CSV). The rows hold working notes, so published fields are chosen by name and a test fails if a note reaches the JSON, CSV, Markdown or HTML, or if a new column is put on neither side. Decided with Stephen: a searchable list, "What can be known" on screen, unchecked rows shown and marked Draft, only changes with a date shown. A country with no access status recorded has a page that says only that, kept out of search engines.

"Know more? Submit details to help us keep OpenCheck up to date" on every page opens a short GitHub form with the country filled in and an official source required; its answers match the table's columns.

Also corrected in reports, the API and MCP: the coverage sentence said "officers and registered holdings" of Cyprus, Colombia, France, Norway, Romania (officers only) and Chile (holders only), and named the Washington, DC register as if it covered the United States.

To check in production: `/knowability/cy` redirects to `/knowability/cyprus`; `/knowability?jurisdictions=CY` still answers JSON; the form opens from a country page with the country filled in.
