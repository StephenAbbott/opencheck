---
title: The EU rule in `opencheck_owners` now finds owners by control, not only by multiplied shares.
readme: Under the EU AML Regulation's rule, `opencheck_owners` now also names people who control an owner, or part-own a controller, whatever their multiplied share.
tests: backend +19
---
Checking T-Rank's post on the ownership chain against the text of the AMLR (Regulation (EU) 2024/1624) showed that `rule="amlr"` only multiplied. Article 52 multiplies "unless Article 54 applies", and Article 54 covers a chain that mixes ownership and control: 60% of a company that holds 30%, or 30% of a company that holds 60%, makes a beneficial owner although both come to 18%.

`amlr_control.py` finds these people, per source, and the answer gives them in a new block, `owners_through_control`, with the article (53, 54(a) or 54(b)), the route in words, the multiplied share, and `result` "meets" or "may_meet". They are not put in `calculated_owners`, where an 18% figure could not be "above". Control is more than 50% of the shares or voting rights, summed over the person and the companies already controlled; a power to appoint the board is only ever "may_meet". `depth` and `chain_stops` now follow the companies on these routes too. The propagation is the sanctions 50% rule's, reused.

It runs only under the Regulation's own 25% rule: national rules and a caller's threshold are unchanged, and `applied: false` says so. Not computed, and said in the answer: agreements, family ties, nominees, veto and profit rights, people acting together, and chains that mix ownership and control more than once.

On a saved lookup of ASDA STORES LIMITED with `rule="amlr"`, it names three people who each hold 25–50% of the votes of TDR Capital LLP, which controls the company; none was in the answer before. `bo_regimes.py` and `docs/bo-regimes.md` state Article 54 as well. Check in production: `opencheck_owners` on ASDA (`549300IVCS91O4IUFA35`) with `rule="amlr"`.
