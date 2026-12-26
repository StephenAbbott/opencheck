---
title: The OpenSanctions card stops calling every dataset a published listing.
readme: The OpenSanctions card now counts the datasets a record was built from as datasets, and names the list behind a trade-risk or exclusion topic where OpenCheck knows it.
tests: backend +3
---
Volkswagen's OpenSanctions card said "Appears on 3 published listings, recorded under the topic "trade risk"". Only one of the three datasets is a list, the Iran UANI Business Registry; the others are Global Energy Monitor's ownership data and the Russian company register. Glencore's said nine, of which two are lists. `finding_opensanctions` counted every dataset a record was merged from and called each a listing.

The sentence now leads with the topics and ends with the number of datasets. A list is named beside the topic it sets, where `trade_risk.py` or `debarment.py` already knows it: "Recorded under the topic "trade risk" (Iran UANI Business Registry), in a record built from 3 datasets." A list is never named for a topic the record does not carry, a company Norges Bank only watches is not said to be on its exclusion list, and names that do not fit the row's 140 characters are left out. No signal, confidence or count changes.

To check in production: Volkswagen (529900NNUPAGGOMPXZ31), Glencore (2138002658CPO9NBH955) and Rosneft (253400JT3MQWNDKMJE44).
