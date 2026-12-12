---
title: The release workflow commits server.json, so a release no longer leaves main's version check failing.
readme: The monthly release now commits every file it changes, including the MCP registry entry.
tests: backend +1
---
Follow-up to Phase 734. The v2026.12.1 release wrote the new version into `server.json` (the MCP registry entry, added to `scripts/release.py` in Phase 734) but `.github/workflows/release.yml` adds its files by name and did not list it, so the release commit left `server.json` at 2026.12.0 against a server at 2026.12.1, and `tests/test_site_markdown.py::test_server_json_version_is_the_servers` failed on main (the release commit is `[skip ci]`). The workflow now adds `server.json`; `server.json` is set to 2026.12.1; and `test_the_workflow_commits_every_file_the_release_writes` fails if the workflow's `git add` misses any file in `release.VERSION_FILES` or `CHANGELOG.md`. The v2026.12.1 tag itself carries the stale `server.json`; the next release is consistent.
