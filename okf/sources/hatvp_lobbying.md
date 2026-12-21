---
type: Data Source
title: HATVP — Haute Autorité pour la transparence de la vie publique, register of interest representatives (France)
description: 'France''s register of interest representatives (lobbyists), kept by the Haute Autorité pour la transparence de la vie publique and read from a daily index of its open data file: whether a company is registered, since when, how many people lobby for it, its latest year''s spend band and number of activities, and how many registered lobbyists name it as a client. Context only. Registration is required only past the Sapin II thresholds, so most companies are on no list.'
resource: https://www.hatvp.fr/le-repertoire/
tags: [cdd, aggregator, Licence Ouverte / Open Licence 2.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T14:56:02Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-21T17:10:43Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.hatvp.fr/le-repertoire/
  title: HATVP — Register of interest representatives (France)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/hatvp_lobbying.py
  title: OpenCheck hatvp_lobbying adapter
  author: team:opencheck
  last_modified: 2026-12-01T14:56:02Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: hatvp_lobbying
license: Licence Ouverte / Open Licence 2.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

France's register of interest representatives (lobbyists), kept by the Haute Autorité pour la transparence de la vie publique and read from a daily index of its open data file: whether a company is registered, since when, how many people lobby for it, its latest year's spend band and number of activities, and how many registered lobbyists name it as a client. Context only. Registration is required only past the Sapin II thresholds, so most companies are on no list. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `hatvp_lobbying`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no
- **Lookup keys (LEI-anchored dispatch):** `siren`

# Licensing

- **Licence:** `Licence Ouverte / Open Licence 2.0` — Licence Ouverte / Open Licence 2.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Répertoire des représentants d'intérêts, Haute Autorité pour la transparence de la vie publique (HATVP), Licence Ouverte / Open Licence 2.0 (https://www.etalab.gouv.fr/licence-ouverte-open-licence/); the date of the file read is on each statement.
- Open licence; commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_hatvp_lobbying`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: HATVP — Register of interest representatives (France)
[^adapter]: OpenCheck hatvp_lobbying adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
