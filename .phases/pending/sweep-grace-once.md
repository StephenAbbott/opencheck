---
title: The source-health sweep excuses a drop beside a failed read once, even while another source keeps it red.
readme: The weekly source-health sweep can no longer excuse the same loss of data every week while another source is failing.
tests: backend +5
---
Since the weekly-checks fix of 28 Dec 2026, a drop in a source's statement counts on a row already marked degraded is listed as not confirmed for one sweep, and fails the run if it is still there at the next. The mark that the excuse had been used was written on that week's report, but the workflow only fetched the last green run. While any other source kept the sweep red, the mark was never read, and the same drop was excused every week. Four runs in a row were red when this was found, by the weekly source-health check of 29 Dec 2026.

The workflow now also fetches the last published report, green or red, from the `source-health-latest` release (`--latest`). Counts are still compared with the green run; the published report only says whether the excuse was used. The mark stays through a week in which the source gave no counts at all, and clears once the source is counted in full again. A published report older than the green run is ignored.
