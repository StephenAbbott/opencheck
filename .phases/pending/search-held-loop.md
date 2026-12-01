---
title: The search counters name any source that still holds the server.
readme: Search statistics now name any source whose search runs on the event loop long enough to hold up other requests.
tests: backend +2
---
A follow-up to the search-speed fix. After it deployed (1 Dec 2026) the first source answered in 0.4–0.7 s, down from ~18 s, and `/search` took ~10 s instead of 24–31 s, but `/signalstats` → `search` still read a loop lag of 0.5–1 s per run, and loop lag cannot say who caused it: another request's work, a background thread or a source. Each source's search is now driven step by step (`searchstats.HeldLoopTimer`), and the longest step it ran on the event loop without yielding is counted per source (`held_loop_p90_ms`, `held_loop_max_ms`); a source past 50 ms is named under `sources_holding_the_loop`. An index search run in a thread reads near zero, so the list says which source to fix next, or that the lag comes from elsewhere.
