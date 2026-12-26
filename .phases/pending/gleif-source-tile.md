---
title: The loading panel shows GLEIF as the first source tile.
readme: The panel that shows sources answering during a check now includes GLEIF, so its tiles add up to the count above them.
tests: vitest +4
---
A check on News Corporation read "7 of 7 sources answered" above six tiles. The count includes GLEIF, which answers first and tells OpenCheck which other sources to ask, but the tiles came only from the `sources_applicable` event, which never lists it. GLEIF is now the first tile, already ticked, and it appears together with the others. Stephen chose this over taking GLEIF out of the count, which would have made the panel disagree with the coverage figures further down the report. A check on a register number with no LEI never asks GLEIF, so it has no GLEIF tile and its count is unchanged. To check in production: run a fresh check on any LEI and count the tiles.
