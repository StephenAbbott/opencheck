---
title: Slovak companies are found by name, from a daily index of the register's own bulk export.
readme: A Slovak company can now be found by name. OpenCheck reads a daily index of the Register of Legal Persons instead of asking its API, which often did not answer.
reuser: Set `RPO_SLOVAKIA_DB_FILE` to a path on a persistent disk if you use one; without it the 164 MB index is downloaded to the data folder at start.
tests: backend +3
---
The ticket said live name searches of `rpo_slovakia` often got no answer: 8 of 19 ran out of time on 30 Dec 2026, one was refused with HTTP 429, a lookup by number failed the same evening with HTTP 503, and `/signalstats` recorded 20 timeouts and 22 errors in 450. The register's API limits how often a server may ask, ignores `limit` (177 records for "holdings") and takes 1 second or 6 for the same request.

**A worse fault was behind it: a Slovak name search returned nothing even when the register answered.** The adapter took an IČO only from an identifier typed "IČO", and the register gives no type, so every hit was dropped; the test fixtures had been invented in the shape the code expected. The registered address was always empty for the same reason. And an IČO can name several records: 31320155 is VÚB and two dissolved branches, the API lists a branch first, so a lookup read the bank as dissolved.

`scripts/build_rpo_slovakia_index.py` packs the register's bulk export into a 164 MB index with a name table; `refresh-rpo-slovakia-index.yml` applies each day's changes and reads the full set when a new one is out or a day is missing. The first run follows this merge. Name searches and lookups read the index; the API answers for a number it lacks, and for everything when there is no index. Former names are searched too. Sole traders (1.66M of 2.36M records) are left out, so they are no longer reachable by name, only by number. All 3,988 issued LEIs filed under RA000526 are in the index. `SK-OR` is now written only for a Business Register number.

Check in production, after the index is published and the next deploy: "Slovnaft", "Tatra banka" and "holdings" return Slovak rows in well under 1.5 seconds, and VÚB (IČO 31320155) reads as active.
