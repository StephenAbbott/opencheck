---
title: Ireland's beneficial ownership entry says how far its registers can verify what is filed.
readme: The beneficial ownership access table now says that Ireland's registers have limited ability to verify filings until July 2027, and notes a planned authorities-only register for non-EEA partners of limited partnerships.
---
Two proposals Stephen accepted on 30 December 2026, applied to the Notion table "Beneficial ownership access status" and synced to `jurisdictions.json` and `docs/knowability.md`. Only the Ireland row changes, and its access status does not: it stays `legitimate_interest`.

The verification note comes from the National Risk Assessment 2026 (pages 248 and 249): the bodies running the registers have limited ability to verify what they are given, and are to get verification powers, including on-site inspections, when AMLD6 Article 10 is transposed in July 2027. The pending change is the General Scheme of the Registration of Limited Partnerships and Business Names Bill 2024 (Heads 34 and 35), which would create a register of the beneficial owners of non-EEA partners. It is a draft scheme, the information would not be public, and no such bill was found among those introduced since January 2025.

The row was spliced into the file, not regenerated from the whole table, to keep fields the query tool strips. Check in production: `/knowability?jurisdictions=IE`.
