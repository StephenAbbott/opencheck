---
title: Reports say which sources were asked, when each was read and how long to keep the file, and the ZIP manifest lists what was asked.
readme: The PDF, HTML and Markdown reports now end with "About this check", which gives the time of the check and one row per source asked, with its result, the time it was read, a link and its licence.
tests: backend +15, vitest +2
---
From the Article 77 ticket on the EU Anti-Money Laundering Regulation: a firm that keeps an OpenCheck report has to be able to say what was asked, when, and where to look it up again. The run knew all of it and the downloads printed none of it. Stephen chose the first three of ten recommendations (29 Dec 2026). (1) "About this check" in the PDF, HTML and Markdown reports: when the check finished, the identifier searched, the OpenCheck version, and one row per source asked. The time is the one OpenCheck recorded for that source, and "Not recorded" where it holds none. A link is called "Record" only when its address names the record; otherwise it is "Source website". The cover of a live report also gives the time the check finished.

(2) The export ZIP's manifest: `sources_consulted` listed the whole registry (90 sources for ASDA, where 11 were asked) and now holds the same rows as the report, for live and saved exports alike, so on a saved export it is a list of objects where it was a list of ids. `deepen_top` was added up from the number of results and is now the depth of the run. `run_completed_at` is new, and `files` gives a SHA-256 and size for every other file, in the FullCheck network ZIP too.

(3) How to keep a report: a saved report prints the date it is deleted unless extended, and the export menu and the report say to download the file and keep it. The expiry is the one value in a saved render that can change, and only when the report is extended; the ZIP leaves it out and stays byte-identical. Check in production: a PDF for ASDA (549300IVCS91O4IUFA35) and the manifest in its ZIP.
