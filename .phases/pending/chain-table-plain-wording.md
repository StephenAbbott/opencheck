---
title: The "Entities in the ownership chain" table says things in words, not in a source's field names.
readme: The table of entities in the ownership chain now names sources, registers and countries one way, and no longer prints codes such as "P749" or "UR".
tests: backend +15
---
The post-deploy tester found internal wording in the table (23 Dec 2026). "Controlling owner declared on Wikidata (P749)" now reads "Parent organisation on Wikidata", and "Owner on Wikidata" for the ownership property. The OECD's "Hierarchy classification: Known" reads "Head of its multinational group", which is what that link says. "UR" reads "Latvian Register of Enterprises", and every other source that is listed as an abbreviation or a local name with an explanation after it is named the same way. A GB-COH number is always from "UK Companies House", and a country with a known code has one name, so "England" and "United Kingdom (England & Wales)" both read "United Kingdom".

The wording is changed where it is printed, not in the statements. The BODS export keeps each source's text, and saved reports read plainly too. The relationship tables beside the diagrams in the same reports use the same words for a link. The register name and country also change in `chain_entities` in `opencheck_ownership_map`. The drawn map keeps its short source labels.

After deploy, check the PDF for SIA "RIMI LATVIA" (5493000KDG6VT6TTLW80) and ASDA STORES LIMITED (549300IVCS91O4IUFA35).
