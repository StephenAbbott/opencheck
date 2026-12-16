---
okf_version: "0.2"
---

# OpenCheck

* [Project overview](/overview.md) - What OpenCheck is: an open beneficial ownership and corporate-data aggregator that queries national registers and other open sources and synthesises Beneficial Ownership Data Standard (BODS) v0.4 output.
* [Architecture](/architecture.md) - The lookup pipeline, source adapters, BODS mapper, reconciler, risk engine, and React frontend.
* [Glossary](/glossary.md) - What OpenCheck's words mean: risk and context signals, degraded sources, possible name matches, integrated ownership, every signal code, and the general terms of beneficial ownership.

# Subdirectories

* [standards](/standards/) - The data standards OpenCheck emits and anchors on — BODS v0.4 and GLEIF / LEI.
* [sources](/sources/) - The company and beneficial ownership data sources OpenCheck queries, each with its licence terms.
* [api](/api/) - OpenCheck's HTTP API: search, lookup, deepen, export, licensing.
* [licensing](/licensing/) - The per-source licensing compatibility matrix used at export time.
