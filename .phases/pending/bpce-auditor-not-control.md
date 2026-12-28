---
title: An auditor on the French register is no longer named as the company's controller.
readme: French auditors, lawyers and tax representatives read as appointments, not control, in reports and exports, so BPCE's report no longer says its deputy auditor controls the bank.
tests: backend +89
---
From the ticket "BPCE's report says its deputy auditor controls the bank". BODS v0.4 has no role code for an auditor, so `map_inpi` types the RNE's external service providers (statutory auditors, sustainability auditors, lawyers, tax representatives) `otherInfluenceOrControl`. Other mappers mark such an interest with `opencheckOfficerPosition`, which every reader of ownership treats as a role; the INPI mapper never did, so the "Who owns and controls it?" panel, the graph, the ownership map and the table of entities in the chain took the auditor for a controller. The mapper now sets the marker with the register's French label. The interest type is unchanged.

The FollowTheMoney and Senzing exports ignored the marker for every source: a company secretary or auditor was exported as an `Ownership` and as `CONTROLS`. They are now a `Directorship` and `OFFICER_OF`.

Checked on BPCE's production statements of 28 December 2026: with the marker, the panel names Groupe Banque Populaire and Groupe Caisse d'épargne at 50% each, according to Wikidata, and the auditor is not in it. To check in production: BPCE (9695005MSX1OYEMGDF46), and its owner fact in the weekly accuracy test. Not changed: liquidators and representatives in the Latvian, Austrian and Norwegian mappers have the same unmarked type.
