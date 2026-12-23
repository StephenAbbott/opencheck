---
title: QuickCheck's explanatory notes open inside the card, on a click, instead of standing under every source and section.
readme: On QuickCheck, the notes about each source and section now open inside the card when you click them, so what each source said comes first.
tests: backend +1, vitest +10, vitest_files +2
---
About 46% of the words on five live QuickCheck reports were explanation.
Stephen chose "Note opens inside the card" from three designs on 23 Dec 2026.
One button with words on it ("About this source", "How to read these") opens
one box, styled like an opened risk signal: `ui/Note`, with one note open at a
time and a "Show all notes" switch at the top of the tab. A limit without
which a finding would read stronger stays in view in a few words
(`lib/sourceNotes.ts`): under-counted awards, values that are not money paid,
a period a source did not answer for, a different name filed under a number.

Source cards: the identifier line, "As the source puts it", list footnotes,
the beneficial ownership register note and the licence are in the note, with
the source's description from `/sources`, so a new source needs nothing. The
company's name is left out where it repeats the report's own, and the record at
source is an "Open at" chip beside "Diagram" and "Records and data". "Answered
with no record" is one line. Risk signals, Company age and sector, Ownership
diagram, Securities, Institutional shareholders and Download data each have a
note; the per-source licences are behind "Licence for each source", with the
headline still in view. `RowList` lost its `footnote` prop and
`SourceBucketCardNotes.test.tsx` fails on a long loose paragraph in a source
card. The PDF and other reports are unchanged. The notes load with the report,
not the homepage (`ui/NotedSection`, and no re-export from `ui/index`), so the
first load stays inside its budget.

Also fixed: a raw date in TED's summary line, "1 document mention this name"
on OpenAleph, a double full stop in the diagram's screen-reader text, and a
"first 107 of 107 subsidiaries" line on GLEIF. In production, check a report
with contracts, one with several OpenAleph rows, and the phone layout.
