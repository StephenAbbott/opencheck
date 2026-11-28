---
title: The daily changes page says "record changes".
readme: The daily changes page now says "record changes" instead of "record changed", in the counts strip and the section heading.
---
The counts strip under the day's heading on /changes read "430 record changed" beside "59 ceased" and "1,338 new LEIs" (Steve, 28 Nov 2026). It now reads "430 record changes", and the band's section heading reads "Record changes" (`BAND_LABELS` in `lib/dailyChanges.ts`, `BAND_WORDS` in `opencheck/daily_changes.py`, which a test keeps equal, and the band table in `docs/daily-changes.md`).
