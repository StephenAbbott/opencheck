---
title: Canadian directors fall back to the Federal Corporation API when the older ISED API does not answer.
readme: The Canada card keeps reading directors from the older ISED API and, when that call fails, shows the Federal Corporation API's list instead of none.
tests: backend +7
---
A comparison of both APIs on 26 federal corporations (on the Notion ticket) found the same directors in 25, but the Federal Corporation API serves no middle names (15 of 66 directors had one), no director id and no appointment dates (neither API does). Stephen chose to keep the older v2 directors call first. The ISC call now asks `include=isc,directors` at no extra request; its list, in the v2 shape, stands in only when the v2 call failed or there is no older key, is marked `directors_via: "federal"` with a note that middle names are missing, and is not a degradation. A v2 404 is never overridden, and a federal body without a board is no fallback, so a failure is still reported as a degraded source and never as "no directors". Check in production with FCA Canada (358185) and Dakos Holdings (9923179): directors should read from the gateway, with middle names.
