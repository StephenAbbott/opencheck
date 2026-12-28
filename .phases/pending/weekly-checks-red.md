---
title: The weekly checks stop failing on a reworded verdict and on one failed read.
readme: The weekly findings check follows the new state-control wording, and one failed register call no longer fails the source-health sweep as lost data.
tests: backend +5
---
Four scheduled checks went red on 28 Dec 2026. Two of the causes were in this repository. The findings regression still expected the words "state ownership" for Equinor and Eesti Energia, which the state-shareholder change of 24 Dec had reworded to "control of the company by a state or state body"; both golden files now match, and an offline test checks every golden pattern against the sentences `build_verdict` can write, so a rewording fails in its own pull request.

The source-health sweep read one HTTP 502 on Corporations Canada's directors call as "statement counts collapsed". A drop on a row already marked degraded is now listed as not confirmed for one sweep, with the earlier counts kept as the baseline, and fails the run if it is still there at the next comparison. The sweep also passes `CORPORATION_CANADA_V1_API_KEY`, so the Federal Corporation API's fallback list of directors is exercised there as it is in production; the repository secret has to exist for that.

The rest was upstream and stays reported: the Slovak register of financial statements did not accept connections, the Slovak RPO (503) and the Croatian register (timeout) recovered the same evening, APR Serbia is still down, and the Malta Business Registry's firewall refuses every request, from production too.
