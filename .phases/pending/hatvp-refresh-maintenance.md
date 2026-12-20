---
title: The HATVP lobbying refresh keeps yesterday's index when hatvp.fr is in maintenance.
readme: The daily HATVP lobbying index refresh now waits out a maintenance page and keeps the published index for up to three days instead of failing at once.
tests: backend +3
---
The run of 20 Dec 2026 failed on four HTTP 503 answers: the whole of hatvp.fr was in maintenance ("Le service est actuellement en maintenance", `Retry-After: 300` from its load balancer), still so at 20:30 UTC, after 18 green days. The builder now honours `Retry-After` (capped at five minutes) between its four attempts, raises a 4xx at once (the address changed), and exits 75 when a 5xx or network failure outlasts the retries, writing nothing. The workflow reads 75 as "keep the published asset": green with a warning while `hatvp_lobbying.sqlite.gz` is under three days old (`MAX_AGE_DAYS`), red after that, so an outage that lasts is still seen. Nothing changes in the backend: it keeps serving the last asset it downloaded.
