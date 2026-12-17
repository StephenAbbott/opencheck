---
title: A statement now says how OpenCheck read its source, when the source cut the data and which OpenCheck release wrote it, and the RDF export keeps who asserted a repeated claim.
readme: Every statement OpenCheck publishes now carries how its source was read, the source's own cut date and the OpenCheck release that wrote it, and the RDF export keeps the attribution of a claim repeated from another publisher.
reuser: Statements gain four optional extension keys (`source.opencheckReadAs`, `source.opencheckSourceAsOf`, `publicationDetails.opencheckVersion` and `publicationDetails.opencheckCommit`); a reader that ignores unknown keys needs no change.
tests: backend +9
---
From the ticket "Align with PROV-O Ontology for provenance information". Mapping OpenCheck's provenance to W3C PROV-O turned up three facts OpenCheck held that an export did not carry, and Stephen asked for them to be fixed before any PROV work. All three were confirmed against a production export of Shell plc (612 statements) on 16 Dec 2026.

First, the read kind (live, cached, snapshot, curated) and a bulk source's own cut date were only in the lookup response's `source_liveness`, so an exported statement could not say it came from a file the register cut on one day and OpenCheck downloaded on another. `_source_block` now writes `source.opencheckReadAs` and `source.opencheckSourceAsOf` from the mapping provenance, on the rule `retrievedAt` already follows: only where something was observed. The key is not called liveness because `bods/liveness.py` uses that word for whether the register still treats an entity as existing.

Second, only a saved report named the OpenCheck version. `publicationDetails` now carries `opencheckVersion`, and `opencheckCommit` where the host names the deployed commit (`instance.software()`). The saved report's hashed `generator` is unchanged. Source and publication details are outside the content digest, so no `statementId` moves.

Third, `source.assertedBy` was in the BODS JSON on 27 of those statements (Global Energy Monitor claims repeated from OpenSanctions) and on none in the RDF export, although `bods:assertedBy` is a published vocabulary term. `bods/rdf.py` writes it now, with `oc:readAs`, `oc:sourceAsOf`, `oc:softwareVersion` and `oc:softwareCommit` for the values that have no vocabulary term.

The four keys are in the data dictionary. Statements from Open Ownership and the OECD pass through as published and gain nothing. To check in production: `GET /export?lei=213800LH1BZH3DI6G760&format=rdf` should contain `bods:assertedBy`, and a snapshot source's statements in `format=json` should carry `opencheckSourceAsOf`.
