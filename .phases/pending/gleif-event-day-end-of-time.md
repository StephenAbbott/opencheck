---
title: A GLEIF date on the end-of-time placeholder with a UTC afternoon no longer stops the BODS series build.
readme: GLEIF relationship dates on the 9999-12-31 placeholder are read as no date instead of crashing the monthly BODS series build.
tests: backend +3, vitest +3
---
The December 2026 edition of the monthly BODS series stopped in the mapping stage with `OverflowError: date value out of range`: eleven RR records in the 1 December Golden Copy carry `9999-12-31T23:59:59+00:00` as a relationship period date, and `gleif_events.event_day` reads a UTC time at or after 12:00 as the next day (the Phase 305 local-midnight rule), which Python cannot represent. A day past 9999-12-31 is now unreadable — `None` in `event_day`, `""` in the frontend's `eventDay` — so the relationship carries no date from it rather than an invented one. The shared case table gains the three edge cases on both sides. After merge: run `publish-bods-series` again with no inputs (the mirror of 1 December is already in place).
