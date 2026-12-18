---
title: AMLA — QuickCheck points to FullCheck's beneficial ownership registers along the path when owners sit in other countries.
readme: QuickCheck's "What can be known" band now says when the ownership path runs through other countries, with a button to FullCheck's registers panel.
tests: vitest +4
---
AMLA's draft Guidelines on risk factors (consultation of 18 Dec 2026) treat the transparency of beneficial ownership frameworks as a geographic variable (para 7) and ask what is "known or available" (para 16). OpenCheck already answers that for every country on the ownership path (Phase 226), but only on the FullCheck tab: QuickCheck's band speaks for the subject's own country. When the run's frozen `knowability_chain` names other countries, the band now adds one line, "The ownership path also runs through 2 other countries, each with its own beneficial ownership register.", with a "See each register in FullCheck" button (`lib/knowabilityChain.ts chainPointer`). It is shown only where the strip can open FullCheck, so never on FullCheck itself, and a domestic chain says nothing (Stephen, 18 Dec 2026). Notion: https://app.notion.com/p/43a7f3dc2928810d9a01c486ff83ac09
