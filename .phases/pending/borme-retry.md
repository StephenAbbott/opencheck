---
title: The BORME index builder retries a TLS error or a cut connection instead of stopping the backfill.
readme: The Spanish BORME index now rides out a dropped connection to the BOE's API rather than stopping its backfill.
tests: backend +4
---
The second hand-run backfill of `refresh-borme-index` (1 Dec 2026, `max_days` 2,100) stopped after 142 days at 7 December 2021 on `ssl.SSLError: record layer failure`, raised while the body was read. `http_get` in `scripts/build_borme_index.py` retried only `URLError`, timeouts and `ConnectionError`; an `SSLError` or an `http.client.IncompleteRead` is neither, so one hiccup ended the run. It now retries any `OSError` or `http.client.HTTPException` (a 404 is still "no issue that day"), six tries with backoff from 2 s. The builder still stops at the first day it cannot read whole and keeps the days before it.
