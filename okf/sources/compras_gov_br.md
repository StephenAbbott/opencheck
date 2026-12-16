---
type: Data Source
title: Compras.gov.br — Brazilian public procurement
description: 'Awards published by Compras.gov.br, the procurement system federal, state and municipal bodies in Brazil use, from the Open Contracting Partnership''s Data Registry copy, rebuilt weekly. For a company (all its establishments, by CNPJ root): its latest and largest awards with buyer, sphere of government, value, procedure and legal basis, plus totals since 2021. Awards won, not ownership.'
resource: https://www.gov.br/compras/pt-br
tags: [cdd, aggregator, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-15T08:22:31Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://www.gov.br/compras/pt-br
  title: Compras.gov.br — Brazilian public procurement
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/compras_gov_br.py
  title: OpenCheck compras_gov_br adapter
  author: team:opencheck
  last_modified: 2026-12-15T08:22:31Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: compras_gov_br
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: false
---

# Overview

Awards published by Compras.gov.br, the procurement system federal, state and municipal bodies in Brazil use, from the Open Contracting Partnership's Data Registry copy, rebuilt weekly. For a company (all its establishments, by CNPJ root): its latest and largest awards with buyer, sphere of government, value, procedure and legal basis, plus totals since 2021. Awards won, not ownership. Aggregator, cross-border database or ESG source.[^register]

- **Source id:** `compras_gov_br`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** no


# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains Compras.gov.br public procurement data published by the Secretaria de Gestão e Inovação (Ministério da Gestão e da Inovação em Serviços Públicos), licensed under CC BY 4.0, via the Open Contracting Partnership's Data Registry.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_compras_gov_br`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Compras.gov.br — Brazilian public procurement
[^adapter]: OpenCheck compras_gov_br adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
