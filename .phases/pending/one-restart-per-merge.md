---
title: A merge restarts production once, and a page caught in the restart says so.
readme: A merge now restarts the site once instead of twice, and a page opened during a restart says OpenCheck is restarting and loads again by itself.
reuser: On Render, deploys now follow the `buildFilter` paths in `render.yaml`; add any path your own Dockerfile copies.
tests: backend +7
---
Render does not honour `[skip ci]`, so every merge was deployed twice: once for itself and once for the phase stamp behind it. Render's deployments on GitHub show 52 of the 200 deploys between 9 and 23 Dec 2026 were stamp commits, and the service has a persistent disk, so each deploy is a restart with the site down.

The stamp and the weekly OKF commit now carry `[skip render]`; a status row reaches /changelog with the next deploy. The Medium import and the monthly release still deploy, because the deploy is what publishes the post and names the new version. `render.yaml` has a `buildFilter` holding exactly what `backend/Dockerfile` copies, checked by a test. `/health` names the deployed commit, which is how a deploy of a backend-only change can be confirmed now that no stamp follows it.

A page whose HTML arrived but whose script or stylesheet answered 502 used to stay blank. An inline script in `index.html` now says OpenCheck is restarting, waits for the server and loads the page again, at most three times in five minutes. A page asked for while the server is fully away still gets Render's own 502; that needs the page served from somewhere else.

In production: after the next merge, Render's Events page should show one deploy and one skipped commit, and `/health` should name the merge commit.
