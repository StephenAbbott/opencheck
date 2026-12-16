---
title: The glossary is written in one place, and opencheck.world has a glossary page.
readme: OpenCheck's glossary is now written once in the code and published as a page at /glossary, in the knowledge bundle, and in the instructions agents are given.
tests: backend +15, vitest +9, vitest_files +2
---
The terms a reader or an agent most often misreads are OpenCheck's own (context signal, degraded source, possible name match, integrated ownership), and their definitions were typed in six places that could drift: the MCP server instructions, three skills, the data dictionary, the OKF glossary, /llms.txt and frontend copy. The OKF glossary had 15 general terms and was last edited in June 2026.

`backend/opencheck/glossary.py` is now the one place a definition is written: 38 terms in four groups (reading a result, dates and records, beneficial ownership terms, identifiers and standards) and a table of all 42 signal codes with the results page's label, the kind and a one-line meaning. A definition the code already holds is read from it, not retyped (integrated ownership, the disclosure values). `generate_okf.py` writes `okf/glossary.md`, each definition cited to its authority, and the data file behind the new `/glossary` page, and its check fails on drift. The page is in the footer, the sitemap and /llms.txt, each term has its own anchor (`/glossary#integrated-ownership`), and it is served as Markdown and with schema.org DefinedTerm data. The MCP instructions and /llms.txt take their reading rules from the glossary word for word, and the data dictionary reads the two signal kinds from it.

What cannot be generated is pinned by `tests/test_glossary.py`: the signal table names every code the backend can emit, each kind is the one the engine constructs the signal with, each label is the results page's own, and each reading rule appears word for word in the results-reading skill.

Found while doing it: the results-reading skill listed ownership layers, a trust in the chain and state control as context, while the engine emits all three as risk. The skill is corrected to match the engine. The old glossary also said a nominee arrangement is modelled as a BODS arrangement entity, which OpenCheck does not do; the entry now says what it does.

Decided by Stephen: one glossary concept, not one per term, and a page on the site. He reviewed the definitions on 16 December 2026; that review is recorded in `okf_reviews.json`, so the glossary is the first OKF concept to read as human-reviewed. To check in production: /glossary renders, /glossary#degraded-source scrolls to the term, and /glossary.md and /llms.txt carry the same sentences.
