---
title: The Wikidata row sentence chooses its "described as" class by a fixed rule, not by SPARQL row order.
readme: The Wikidata row on a report now describes a company the same way on every run, naming its legal form first ("a public company").
tests: backend +8
---
`_wikidata_type_clause` took the first `instance_of` label that read as a description, and SPARQL sets no row order, so Shell's row read "described as a public company" at 13:24 UTC on 14 Dec 2026 and "described as an oil company" at 17:35, with no change on Wikidata. Found in the production test of the lead-holder fix (Phase 743), the same kind of problem. The rule now: a readable class that names a legal form ("public company", "private limited company", "state-owned enterprise", from `_WIKIDATA_LEGAL_FORM_PREFIXES`) comes first, then any other readable class, each alphabetically; with no readable class the first label alphabetically is quoted, as before ("Classed on Wikidata as …"). Only the row sentence changes. To check in production: Shell (21380068P1DRHMJ8KU70) reads "described as a public company" on repeated `refresh=true` runs.
