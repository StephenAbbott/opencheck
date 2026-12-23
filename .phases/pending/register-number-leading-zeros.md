---
title: A register number finds its LEI without its leading zeros or its punctuation.
readme: Looking up a company by register number now works without leading zeros (102498 is BP) and whichever way the number is punctuated.
tests: backend +52, vitest +41, vitest_files +1
---
`opencheck_resolve_national_id("102498", "GB")` answered with no matches and no warning, because GLEIF matches the stored string and the number was sent as typed. The number is now read with the owning register's own normaliser (`opencheck/national_numbers.py`), searched, and searched again as typed if that finds nothing. The answer says which number was asked (`number_searched`), and an empty one carries a `note` that the company may still exist without an LEI.

Sampling 400 GLEIF records an authority on 23 Dec 2026 showed the same silence for whole countries: Norway files `923 609 016`, Sweden `556016-0680`, Brazil the punctuated CNPJ and Canada `1020522-2`, so the plain digits found almost nothing, the National ID tab's own Norwegian example (Equinor) included. `sources.gleif.local_id_query` now holds every spelling, with Ireland, Malta and Austria. The website asks GLEIF from the browser rather than through the endpoint, so `raCodes.ts` had the same fault and holds a mirror; `nationalNumberCases.json` is read by both test suites. The tab also gains Czechia, and Croatia now asks for the 9-digit MBS that GLEIF files instead of the OIB, which never matched.

A GLEIF failure used to read as an empty answer on both routes. The endpoint now answers 503 and the website shows an error. A normaliser may not change a number's letters here: Ireland's `LP4147` is not company 4147. In production, check that `102498`, `00102498` and `sc 45551` each resolve for GB.
