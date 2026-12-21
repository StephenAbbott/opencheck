---
type: Data Source
title: EITI countries — national beneficial ownership registers (Extractive Industries Transparency Initiative)
description: Beneficial ownership of extractive companies pooled from the national BO registers of EITI implementing countries — DRC (ITIE-RDC register, bulk export), Armenia (State Register BODS v0.2 declarations) and Nigeria (CAC PSC register, NEITI solid-minerals subset). Curated offline harvest of 111 companies, of which 3 resolve to an LEI (the launch index is LEI-only). Indonesia slot reserved.
resource: https://eiti.org/beneficial-ownership
tags: [cdd, aggregator, Public registers; DRC and Armenia state no licence — included with attribution (see the artifact manifest for per-register terms), commercial-conditional]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:27:11Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://eiti.org/beneficial-ownership
  title: EITI countries — national beneficial ownership registers
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/eiti_bo.py
  title: OpenCheck eiti_bo adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: eiti_bo
license: Public registers; DRC and Armenia state no licence — included with attribution (see the artifact manifest for per-register terms)
commercial_use: conditional
category: cdd
national_register: false
---

# Overview

Beneficial ownership of extractive companies pooled from the national BO registers of EITI implementing countries — DRC (ITIE-RDC register, bulk export), Armenia (State Register BODS v0.2 declarations) and Nigeria (CAC PSC register, NEITI solid-minerals subset). Curated offline harvest of 111 companies, of which 3 resolve to an LEI (the launch index is LEI-only). Indonesia slot reserved. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `eiti_bo`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `Public registers; DRC and Armenia state no licence — included with attribution (see the artifact manifest for per-register terms)` — Public registers; DRC and Armenia state no licence — included with attribution (see the artifact manifest for per-register terms)
- **Commercial use:** conditional · **Attribution:** required · **Share-alike:** no
- **Attribution line:** ITIE-RDC (itierdc.net); Ministry of Justice of Armenia (old.e-register.am); Corporate Affairs Commission, Nigeria (bor.cac.gov.ng); seed lists: EITI Armenia (eiti.am), NEITI
- Bespoke or unrecognised licence — verify terms before re-use.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_eiti_bo`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: EITI countries — national beneficial ownership registers
[^adapter]: OpenCheck eiti_bo adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
