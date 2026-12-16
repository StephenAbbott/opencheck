---
title: The identity verification overdue signal names the people it is about, and holds the "never for an ended role" rule a second time.
readme: The identity verification overdue context signal now names each current officer or person with significant control it concerns, and can never read a closed relationship.
tests: backend +3
---
On company 11702747 the signal read "1 officer" beside a graph that also shows a PSC who ceased in October 2025, so it was read as being about him. It was about the current director, who is verified as PSC but has no statement on his directorship. The data was right and the wording was not enough. The summary now says "1 current officer (LUCAS, Mark Alexander)", naming up to three people per role and counting the rest. The rule Stephen asked for on 16 Dec 2026, that the signal never fires for a person whose relationship with the company has closed or ceased, was already held by the mapper (no annotation for a resigned officer or a ceased PSC); it is now also held in `identity_overdue.overdue_roles`, which skips a relationship that is closed or whose every interest has an end date. A test reproduces the shape of 11702747.
