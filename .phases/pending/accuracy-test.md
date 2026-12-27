---
title: A weekly accuracy test asks whether what OpenCheck says about 40 companies is true.
readme: a weekly accuracy test compares what production says about 40 companies in 26 countries with facts read on their registers, and gives three numbers for owners, directors and headline claims.
tests: backend +33
---
On 22 Dec 2026 every test passed while the first sentence of the Volkswagen, Glencore, Shell and NatWest reports was wrong. The unit tests ask whether the code does what it was written to do, and the findings regression whether an answer changed. Nothing asked whether an answer was true.

`backend/accuracy_set/` holds one file per company: 40 companies in 26 countries, 215 facts, each with a link to the register or company page it was read on. `opencheck/accuracy.py` judges them against what a reader sees (the ownership answer, the people listed with a current role, the headline and the signals), and `accuracy-test.yml` runs it against production every Wednesday. A fact that was right in the last published report and is wrong now is a drop, and opens a GitHub issue labelled `accuracy-test`. An outage makes a fact "not tested", never wrong. The files hold facts and links only, with no OpenSanctions or OpenCorporates record.

First run, 26 Dec 2026: owners 83.3% (45 of 54), directors 92.5% (99 of 107), headline claims 90.7% (49 of 54). The three answers the ticket names are right. Six of the 22 wrong facts are false statements (BPCE, MTN Nigeria, Ecopetrol, Telstra, SBB, Maersk) and the rest are gaps; `docs/accuracy-test.md` lists them. Nothing is fixed here, and the numbers stay off the sources page until they are good enough. After the merge, press Run workflow once so that the first weekly run has a report to compare with. A new source or signal now adds one company to the set.
