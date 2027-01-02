---
title: The live API smoke check skips Malta, with a warning, while the registry refuses requests.
readme: The weekly live API check now skips the Malta test with a visible warning when the registry refuses or does not answer, and still fails when an answer cannot be read.
tests: backend +20
---
The Malta Business Registry's firewall has answered HTTP 403 on every request since late December 2026, so the weekly live API smoke workflow was red for a reason OpenCheck cannot fix, and a real change in another source's API would have been hidden behind it. Stephen chose to skip rather than fail. `tests/_live_refusal.py` decides: the Malta test skips only when every read was refused (401, 403, 429), got a 5xx or never connected. An unreadable body, a changed shape, a 404 or a mix of refusals and answers still fails. A skip is an annotation on the workflow run, and the workflow prints every skip's reason (`-rs`). The trade-off is that a long block no longer turns this workflow red; the weekly source-health sweep still reports Malta as degraded. The adapter is unchanged and stays on. Nothing to check in production.
