---
title: Trade risk is no longer called an export-control finding.
readme: The verdict gives OpenSanctions' trade-risk tag its own wording, naming the list it comes from and who publishes it, instead of calling it an export-control finding.
tests: backend +10
---
From the 22 Dec 2026 project check. Volkswagen, Glencore and SEB opened "The records show export-control findings on the company itself", and Shell the same of its connected parties, on the strength of OpenSanctions' `export.risk` topic. No record carried an `export.control` topic: the tag comes from the Iran UANI Business Registry, a campaign group's register of companies reported to have done business with Iran, and no surface named it.

`EXPORT_RISK` and `RELATED_EXPORT_RISK` now have clauses of their own: "a trade-risk listing on the company itself (Iran UANI Business Registry, published by United Against Nuclear Iran)". The clauses are read after the sanctions, export-control, crime, debarment and PEP clauses, so trade risk never crowds a firmer finding out of the two the sentence holds. The new `opencheck/trade_risk.py` names the list from the record's datasets, for the seven OpenSanctions datasets that set the topic (checked against their published files on 23 Dec 2026); the summary, `evidence.trade_risk_lists` and the verdict carry it, and a record on none of them says the list is not shown. The name-only lead sentence, the glossary, the AI summary's labels and the results-reading skill follow. `VERDICT_TEMPLATE` is 13. The signals stay `risk`: whether a campaign group's list should be context is Stephen's decision, still open. The glossary's two trade-risk definitions changed after his review of 16 Dec.

Check in production: Volkswagen `529900NNUPAGGOMPXZ31`, Glencore `2138002658CPO9NBH955`, SEB and Shell `21380068P1DRHMJ8KU70` name the registry and never say "export-control".
