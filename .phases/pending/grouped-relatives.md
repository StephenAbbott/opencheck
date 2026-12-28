---
title: BackgroundCheck no longer groups relatives as possibly one person.
readme: BackgroundCheck compares names word by word and checks birth dates, so relatives who share a surname and a company are no longer offered as possibly one person.
tests: vitest +15
---
MACPAC LIMITED's BackgroundCheck put Sarah Jane, Graham and Joan Mary Kershaw in one "Possibly one person" box (the weekly explorer, 28 Dec 2026). The clusterer scored the letters of the whole name, so a surname counted for most of it, added points for a shared company and nationality, and let a birth-year conflict through.

`clusterPeople.ts` now compares names word by word. A pair whose names differ is offered only on a shared identifier; a near spelling, or a middle name used alone, only when the birth dates agree. Birth years more than one apart rule a pair out even for one name (a father and son); one year apart, or different months of one year, is still offered and stated, never as a strong match. A shared company or nationality is shown but not scored, and no group holds two records whose names or birth dates rule each other out.

Checked on captured production lookups: MACPAC goes from one group of four to one group of two (the two Sarah Jane records), and the groups on Unilever, HSBC and Tallink are unchanged. In production, open MACPAC (`25490025PRLHDN8AE702`) in BackgroundCheck: Graham and Joan Mary have their own cards.
