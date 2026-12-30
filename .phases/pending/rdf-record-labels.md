---
title: The RDF export labels every company and person with its name.
readme: Companies and people in the RDF export now carry their name as rdfs:label, so general RDF viewers can show it.
tests: backend +6
---
BODS RDF keeps names in blank nodes (`bods:name` to `bods:fullName`), which general RDF viewers do not follow, so a company opened in one drew as a bare identifier. Found when testing Sirdar Studio with OpenCheck's TriG export (the "Inspect Sirdar Studio" ticket, 29 Dec 2026). `bods/rdf.py` now adds one `rdfs:label` to each entity and person record, in the statement's own named graph: the entity's name, or the person's first legal name, else their first name of any type. Alternate names are never labels, and a record with no name gets none. `bods:name` is unchanged and stays the statement of the name. Relationship records are not labelled. The cost is one triple per named record: Biffa's TriG file grew by about 3%. Dataset releases already published are not rewritten; the next ones carry the labels. To check in production: `GET /export?lei=...&format=rdf` has an `rdfs:label` on each `bods:Entity`.
