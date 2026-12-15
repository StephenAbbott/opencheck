---
title: The Bulgarian public contracts sentence keeps its buyers and values for large suppliers.
readme: The row sentence for Bulgarian public contracts now fits its length cap for large suppliers, so the number of public bodies and the published values are no longer dropped.
tests: backend +1
---
On the first production build, Sopharma Trading's `bg_ppa` row read only "Bulgarian public contracts 2020–2026: 3,323 contracts." Its two nine-digit sums and the framework-agreement note made the sentence longer than the 140-character cap, so `clauses_to_sentence` dropped every clause but the lead. The sentence now puts the number of public bodies in the lead and the per-currency values after it, without the framework note, which the card already gives. A test pins Sopharma Trading's real figures.
