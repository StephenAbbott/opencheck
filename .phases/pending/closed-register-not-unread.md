---
title: A closed register that fails is no longer described as a source that may name an owner.
readme: When a register that never publishes owners fails to answer, the report no longer suggests that trying again could name one.
tests: backend +1
---
ICA Gruppen Aktiebolag (`549300ZEFN8VKPK9I111`) opened with "No owner found, but a source that may name one did not answer". The source was Bolagsverket, which OpenCheck reads for the register record only. `disclosure.py` gave any failed register in a country with closed owner data an "unread" entry for beneficial owners. It now says "restricted", which is true whether or not the register answered, and keeps "unread" for what a source does publish. The report top reads "No source read names an owner. Beneficial owners in Sweden are not public." In production, check ICA Gruppen while Bolagsverket still fails.
