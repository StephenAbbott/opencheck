---
title: No date on screen is written as a number, and the watchlist's feed paragraph is one line.
readme: Dates on the watchlist, in its feed and in the contract lists now read "22 Dec 2026", a guard stops new ones, and the watchlist says in one line whether its change feeds are up to date.
tests: backend +3, vitest +9, vitest_files +1
---
The 22 Dec 2026 project check found "Watching since 2026-12-22" on the watchlist and "awarded 2026-05-29" in Québec's contract list, after four tickets had fixed the same class string by string. **The guard came first this time.** `frontend/src/lib/rawDatesOnScreen.test.ts` parses every source file and fails on a date field printed without a formatter, in JSX, a template string or a joined line; it follows variables and same-file helpers. On the old code it found about forty places: the watchlist page and its log, the Québec, Moldovan, Brazilian, Ukrainian and Bulgarian contract lists, TED, ChileCompra, the Greek list's gaps, the "Founded", "Born" and statement dates in the Data drawer, and the integrated-ownership line on a saved report. All now use `readableDate`.

The Atom feed, the review record and the saved-report expiry message had the same dates and are fixed too, with a backend twin of the guard in `test_one_date_style.py`. Where the hour matters both sides write "22 Dec 2026, 16:00 UTC" (`readableMoment`, `ui_moment`), and a stamp with no zone is read as UTC rather than the reader's own zone. BODS exports keep the register's ISO day, as decided on 30 Nov 2026.

The watchlist's 300-word paragraph on its feeds is one line, "All 6 change feeds are up to date.", with the detail behind "Show more". A feed that is behind, disconnected or not read since the server started is named with the reason and is never counted as up to date. To check in production: open a watchlist and read that line, then CAE's Québec contracts.
