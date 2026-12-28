---
title: AI summaries are written by Claude Sonnet 5.6, and state every gap, data licence limits included.
readme: The AI summary is now written by Claude Sonnet 5.6, and always says when a source it relies on is for non-commercial use only.
reuser: The default summary model is now `claude-sonnet-5-6`; set `OPENCHECK_NARRATIVE_MODEL` to keep another one.
tests: backend +1
---
Stephen asked for Sonnet 5.6 to be compared with 5.5 on the seven synthetic golden packets, five runs each. Both grounded every claim; 5.6 passed the full rubric on 30 runs of 35 against 26, and gave counts of related parties by kind, but on every run of the large sanctioned packet it left the OpenSanctions non-commercial licence out of the paragraph and the cited claims. Prompt v13 (rule 7) asks for every gap in the paragraph and in a claim, names licence limits, and says to shorten the risks rather than the gaps when space is short.

Retested on 28 December: 35 of 35 calls answered, every gap cited on every run, the licence stated on all runs of packets 02 and 07. A large group's summary takes about 16 seconds, about twice as long as Sonnet 5.5 took. The tables and the small wording slips that remain are in `docs/narrative-summaries.md`. To check in production: if `OPENCHECK_NARRATIVE_MODEL` is set in the Render dashboard it overrides the new default.
