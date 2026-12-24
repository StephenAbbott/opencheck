---
title: A campaign or research group's trade-risk list is context, not a finding.
readme: A trade-risk tag that comes only from a campaign or research group's list, such as the Iran UANI Business Registry, is now shown as context instead of a risk finding, and the verdict no longer mentions it.
tests: backend +7
---
OpenSanctions' trade-risk tag comes from seven lists. Three are published by the US government; the other four come from United Against Nuclear Iran, C4ADS (two reports) and Sheffield Hallam University. Stephen decided on 24 Dec 2026 that campaign lists are context.

Those four now give two new context signals, `TRADE_RISK_REPORTED` and `RELATED_TRADE_RISK_REPORTED`, which name the list and its publisher and say it is not a government or export-control listing. They are in neither the verdict nor the risk count. `EXPORT_RISK` and `RELATED_EXPORT_RISK` stay risk, for a government's list and for a tag whose list the record does not show. A record on lists of both kinds gives one signal for each. The OpenAleph screen reads the list from the collection's title. `VERDICT_TEMPLATE` is 16 and `SIGNAL_RULES` 12, so the watchlist does not report the change as news. Rosneft's homepage card loses both trade-risk chips, and the Regulatory DataCorp regression anchor expects context. The glossary's trade-risk definition changed and two were added, so its recorded review of 24 Dec no longer covers the page.

Check in production: Volkswagen `529900NNUPAGGOMPXZ31` shows "Reported trade risk" under context, and its verdict does not mention trade risk.
