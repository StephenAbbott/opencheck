---
title: One locked day no longer stops the Bulgarian contracts refresh.
readme: The weekly index of Bulgarian public contracts now builds without a day the procurement agency has locked, and records which day it left out.
tests: backend +6
---
The weekly refresh failed on 24 December 2026 because the Bulgarian Public Procurement Agency's folder for 17 December answered 403 AccessDenied, listing and files, while every other day of the month opened. The builder skipped a day that did not exist but stopped on one that was refused. It now leaves out up to two refused days (`MAX_REFUSED_DAYS`), prints a warning on the workflow run and records the days in the index's `refused_days`; the index's data date is never a refused day. More than two refused days, a refused month or year, or a day that fails any other way still stops the build, so a block cannot publish a thin index. Every build is a full rebuild, so the missing day is read once its folder or the month's opens. To check after merging: run `refresh-bg-ppa-index.yml` by hand and look for the warning naming 17 December and a new `bg-ppa-index` asset.
