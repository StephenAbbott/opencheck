# OpenCheck as an Agent Plugin

This folder is OpenCheck packaged in the open
[Agent Plugins 1.0.0](https://agent-plugins.org/specification) format:

- `plugin.json` — the manifest.
- `mcp.json` — OpenCheck's MCP server, `https://api.opencheck.world/mcp`
  (streamable HTTP, no key).
- `skills/` — the three skills the server also serves over MCP:
  `opencheck-due-diligence`, `reading-opencheck-results` and
  `opencheck-ownership-questions`.

Point any client that reads Agent Plugins at this folder (the
[compatible clients](https://agent-plugins.org/compatible-clients) list says
how each one installs a plugin). Nothing here needs a credential.

The skills are copies of `backend/opencheck/mcp/skills/*/SKILL.md`, and the
server address is `server.json`'s. `backend/tests/test_agent_plugin.py` fails
if either drifts, so edit the originals and copy them here in the same commit.

Using Gemini Enterprise rather than a plugin client? See
[Add OpenCheck to Gemini Enterprise](https://opencheck.world/api#gemini-enterprise).
