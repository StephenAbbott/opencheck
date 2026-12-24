---
title: The owners answer applies each EU state's own ownership threshold.
readme: opencheck_owners now applies the national ownership threshold of every EU member state, Norway and Switzerland, with the law cited.
tests: backend +66
---
`opencheck_owners` says it applies the company's national rule, but it held one for only four EU states (Bulgaria, Estonia, Latvia, Slovakia). Everywhere else it fell back to the EU AML Regulation's "25% or more", so a holder at exactly 25% of a German company was listed as above a threshold that German law sets at more than 25%.

`bods/national_thresholds.py` adds the other 23 states, Norway and Switzerland: the operator, the number, the provision, the text's own words, the official page and the day it was read. All are "more than 25%" except Hungary and Switzerland, whose laws say "at least 25%". Where the page read is not the current consolidated law (Belgium, Croatia, Cyprus, France, Greece, Hungary, Lithuania, Romania, Slovenia) the row says so. Denmark's Act sets no number, so its row cites the register authority's guidance; Sweden's law counts votes, not shares. The table is printed in `docs/national-thresholds.md`.

From 10 July 2027 the AML Regulation applies directly in every member state, and the answer switches to its rule on that day, for the four states already recorded as well. Two effects to know about: until then the Regulation's control test (`owners_through_control`) no longer runs by default for these countries and has to be asked for with `rule="amlr"`; and `rule="national"` now works for them instead of returning an error.

Stephen accepted the 23 threshold wordings in the access database on 24 Dec 2026. `jurisdictions.json` and `docs/knowability.md` carry them, so the sentence on what each country's register records now gives the threshold, the provision and the 10 July 2027 change.

Check in production: `opencheck_owners` on a German, a Hungarian and a Norwegian company, reading `rule.text`. The knowability page for Germany gives the threshold too.
