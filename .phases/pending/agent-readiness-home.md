---
title: The home page carries its text and schema.org data like every other page of the site.
readme: The home page now carries its text and schema.org data in the served HTML, like every other page.
tests: backend +1
---
Post-deploy check of the agent-readiness work (4 Dec 2026): `/about`, `/about.md`, `/llms-full.txt`, `/mcp/server-card` and the 404 for an unknown path all answered as intended, but `/` still went out as `index.html` as built, with an empty mount point and no JSON-LD. The SPA fallback answered an empty path with the dist's `index.html` file before it reached `_shell`; it now sends the home page through `_shell("/")`. `test_single_service_mode_serves_pages_markdown_and_404s` runs the fallback as production does (`OPENCHECK_FRONTEND_DIST` set at import, in a subprocess) and fails without the fix. After deploy: `curl -s https://opencheck.world/ | grep -c oc-static` answers 1.
