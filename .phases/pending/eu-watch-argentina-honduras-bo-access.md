---
title: Germany's legitimate-interest rules are in force, and Honduras is setting up a register.
readme: The beneficial ownership access table now has Germany's legitimate-interest rules in force since 30 December 2026, Poland's published act, Honduras's new register and fuller Argentine detail.
---
Thirty proposals Stephen accepted on 30 December 2026, applied to the Notion table "Beneficial ownership access status" and synced to `jurisdictions.json` and `docs/knowability.md`. Six rows change.

Germany: the Zollfinanzgerechtigkeitsgesetz was published on 29 December (BGBl. 2026 I Nr. 432), so §§ 23/23a GwG are in force from 30 December. `6AMLD LIA` is Yes, the announced change date of 1 January 2027 is cleared, and only the GwBG draft stays pending. Access was already `legitimate_interest`. Poland: the act is Dz.U. 2026 poz. 1801; the CRBR stays public until 1 October 2027 (Art. 14 pkt 2). Estonia: the finance ministry is consulting on limiting public shareholder and parent company data as well, known from ERR news only. Greece: a working group is preparing the register's move to AADE.

Honduras goes from `no_register` to `in_progress`: Decreto 127-2026 creates the RCBF, held by CNBS, with a 25% threshold; filing starts when the Acuerdo of 8 December is published in La Gaceta. It is the only `in_progress` row. Argentina gets the register's official name, the 10% threshold from RG 5529/2024, and quarterly reports by public bodies from 2027; access does not change.

`Last verified` dates were not touched, because no proposal asked for it. The rows were spliced into the file, not regenerated from the whole table, to keep fields the query tool strips. Check in production: `/knowability?jurisdictions=DE,HN,AR`.
