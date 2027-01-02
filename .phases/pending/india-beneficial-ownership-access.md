---
title: India's beneficial ownership entry has an access status, and its threshold is corrected.
readme: The beneficial ownership access table now says who can look up India's significant beneficial owner filings (anyone with a login, for a fee), and its threshold reads 10% or more.
---
Twelve proposals Stephen approved, applied to the Notion table "Beneficial ownership access status" on 2 January 2027, then synced to `jurisdictions.json` and `docs/knowability.md`. One row changes, IN.

The access status was blank and is now `public_with_registration_or_justification`. Section 399(1)(a) of the Companies Act 2013 lets any person inspect documents filed with the Registrar of Companies for a fee, section 90(4) makes companies file their significant beneficial owners there, and the ministry's site asks for a login and payment. Nobody has opened a filed Form BEN-2 for this row, so the fields published stay empty.

The threshold is a correction: "not less than 10%" (Companies (Significant Beneficial Owners) Rules 2018, rule 2(1)(h), as amended in 2019), not the "more than 10%" in the FATF report the row had followed. "More than 10%" is the separate anti-money laundering test for companies.

The work began with SEBI's circular of 1 January 2027, which ended extra ownership disclosures by some foreign portfolio investors. Those were never part of the company register, so the circular and the 2026 direct investment rules are recorded in the notes only. The legal basis, status evidence, listed company disclosure and bulk access values stay in Notion, because the sync does not carry those columns. The row was spliced into the file through the sync script's own transform, not regenerated from the whole table. Check in production: `/knowability?jurisdictions=IN`.
