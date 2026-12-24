---
title: The site deploys at set times instead of on every merge, and a page caught in the restart says so.
readme: The site now restarts at set times instead of on every merge, and a page opened during a restart says OpenCheck is restarting and loads again by itself.
reuser: The Render Blueprint turns auto-deploy off (`autoDeployTrigger`) and has a `buildFilter`; set the trigger to `commit` to deploy on every commit, and add any path your own Dockerfile copies.
tests: backend +21
---
Every deploy is a restart with the site down, because the service has a persistent disk. Render does not honour `[skip ci]`, so each merge was deployed twice: once for itself and once for the phase stamp behind it. Render's deployments on GitHub show 22 deploys on 23 Dec 2026 alone, and 52 of the 200 between 9 and 23 Dec were stamp commits.

Render's auto-deploy is now off, and `deploy.yml` deploys `main` overnight, after the release steward's morning and midday runs, and at once when someone presses "Run workflow" for an urgent fix. It deploys only when something the site is built from has changed, or when the last deploy is more than 20 hours old, so rebuilt data indexes are still loaded. It waits for Render and for `/health`, which now names the deployed commit, and fails if either disagrees. The ten index refreshes that each restarted the site when they finished no longer do.

The stamp and the weekly OKF commit carry `[skip render]`, and `render.yaml` has a `buildFilter` holding exactly what `backend/Dockerfile` copies, for an instance that keeps auto-deploy on.

A page whose HTML arrived but whose script or stylesheet answered 502 used to stay blank. An inline script in `index.html` now says OpenCheck is restarting, waits for the server and loads the page again, at most three times in five minutes. A page asked for while the server is fully away still gets Render's own 502; that needs the page served from somewhere else.

In production: Auto-Deploy must read "Off" in Render's settings. Render's Events page should then show no deploy after a merge, and one after each run of the Deploy workflow that found something new.
