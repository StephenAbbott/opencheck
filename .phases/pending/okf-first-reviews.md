---
title: Every OKF concept has a recorded human review, and its title spells out its acronym.
readme: All 105 concepts in the OKF bundle carry a recorded review by a person, so an importer reads them as human-reviewed.
tests: backend +2
---
Stephen reviewed all 105 concepts on the Notion board "OKF concept reviews" on 16 December 2026: each source's description, licence and terms, attribution line and key requirement, every hand-written page, and the licensing matrix. `backend/opencheck/data/okf_reviews.json` records the 105 reviews, and the regenerated bundle writes `verified: by human:StephenAbbott` and a `stale_after` of 16 December 2027 on each concept; source concepts keep the weekly sweep's machine check beside it. No code changed. A concept whose source, licence or wording changes is reviewed again, and `okf_review.py --pending` lists the concepts whose review has lapsed. Concept titles that left an acronym unexplained now spell it out, through `OKF_TITLES` in `generate_okf.py`, 37 sources and one hand-written page: "GLEIF" is "GLEIF — Global Legal Entity Identifier Foundation" in the bundle and still "GLEIF" on the site, because `SourceInfo.name` is untouched.
