---
title: One person or owner is listed once, with every name and source it was found under.
readme: A related party matched to one record under two names, or through a copy of that record, is now one signal, and an owner two sources name is one row with a figure from each.
tests: backend +35, vitest +12
---
From the Notion ticket "One person or owner is listed several times", found by checking 40 companies on 26 Dec 2026. Shell's report listed one director twice as a PEP ("CHARLES FERGUSSON ROXBURGH" and "ROXBURGH, Charles Fergusson, Sir"), Volkswagen's owners list had Porsche Automobil Holding SE twice at 31.9%, and Rosneft had 114 signals.

**Signals.** `opencheck/signal_fold.py` keeps one signal for each code and upstream record, the best evidenced one. The summary gives the other names and sources, and `evidence.reached_through` lists every match behind it. Two different records of one name, a record that matches two people, and a confirmed match beside a mere lookalike stay apart. The sanctions 50% rule still weighs every match separately. Leads are counted by the record as well as the statement (`verdict.lead_party_keys`, mirrored in `signalTally.ts`), and a title filed after a comma ("Sir") is no longer read as part of the name.

**Owners.** `opencheck/same_owner.py` puts two sources' rows for one owner on one row when the names agree and no country, birth year or identifier disagrees. Each source keeps its own figure, nothing is added, and the row says `matched_by: "name"`. This is display only: the BODS statements, the graph and the ownership map are unchanged. It covers the owners answer, the integrated ownership list on FullCheck and in the reports, and the BODS annotation.

Measured on production answers of 26 Dec 2026: Shell 9 signals to 7, Rosneft 114 to 93, Volkswagen's list 8 rows to 6 (Porsche SE once, with two figures; Qatar Holding once, with 17% and 10.4%). Check after the deploy: Shell (`21380068P1DRHMJ8KU70`) reports Roxburgh once, and Volkswagen (`529900NNUPAGGOMPXZ31`) lists Porsche SE once.
