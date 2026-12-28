---
title: The Companies House owners file becomes a BODS series that opens and closes each owner on the register's own dates.
readme: A script turns the Companies House file of people with significant control into BODS statements that show each owner starting and ending, for a chosen set of companies.
tests: backend +10
---
`backend/scripts/psc_snapshot_to_bods.py` reads the bulk file of people with
significant control (15.3 million owners on 28 December 2026, 2.76 million of
them ended) and writes, for the companies named in `--companies`, a BODS v0.4
series in valid time: an ended owner is a `new` statement dated `notified_on`
and a `closed` statement dated `ceased_on` under one `recordId`; a current
owner is one `new` statement; parties are written once and dated to the file.
It uses `map_companies_house`, so the statements match a live lookup's, and a
UK company named as an owner shares the record of that company's own entry,
which is what joins chains. `--basic-data` reads names from Companies House's
Basic Company Data file. It was written for the "Share stories about BODS
change over time" ticket, where Stephen chose on 28 December 2026 to lead the
January 2027 demonstrations with UK owners in valid time and keep the GLEIF
monthly series as the knowledge-time example. Checked on five story sets
(water companies, a hospital property group and the 60 largest changes of
corporate controller among them, up to 3,470 companies and 23,741
statements): lib-cove-bods reports no schema error and no additional check.
Not done: a conversion of the whole file. `docs/bods-series.md` has the
section "A register's own history".
