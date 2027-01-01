---
title: The Democratic Republic of the Congo is setting up a beneficial ownership register.
readme: The beneficial ownership access table now covers the Democratic Republic of the Congo, whose July 2026 order creates a register that is not yet open.
---
Sixteen proposals Stephen accepted on 1 January 2027, applied to the Notion table "Beneficial ownership access status" and synced to `jurisdictions.json` and `docs/knowability.md`. One row changes, CD, which had no access status before.

Ministerial Order 278 of 8 July 2026 creates the Registre des Bénéficiaires Effectifs, kept by the one-stop shop for company creation (GUCE), with a threshold of more than 25% of capital or voting rights. The status is `in_progress`, the second such row after Honduras: the order gives the public free access to basic information, but no working access was found on 1 January 2027, and the joint Justice and Finance order on fees and access terms was not found either. Existing entities have 180 working days to file, about 17 March 2027.

Four of the sixteen values (who holds the register, the legal basis, its link and the status evidence) stay in Notion only, because the sync does not carry those columns. `Last verified` was not touched, because no proposal asked for it, so the row still reads as unverified. The row was spliced into the file, not regenerated from the whole table, to keep fields the query tool strips. Check in production: `/knowability?jurisdictions=CD`.
