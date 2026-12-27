---
title: The Companies House drift check retries a passing outage instead of failing the build.
readme: The check that compares the vendored Companies House lists with their source now retries when GitHub's file host is briefly unavailable.
tests: backend +6
---
The `enums` job of the Drift checks workflow reads two YAML files from raw.githubusercontent.com on every pull request and push. On 26 Dec 2026 one HTTP 503 ("Backend.max_conn reached") failed it on `main` although nothing had drifted. `backend/scripts/upstream_text.py` now does the read for `revendor_psc_enums.py` and `revendor_ch_constants.py`: a 429, 500, 502, 503, 504 or network error is tried up to four more times over 52 seconds. A 404 or other definite answer still fails at once, and an outage that outlasts the retries still fails, because a check that could not read its source must not pass. Nothing changes in production.
