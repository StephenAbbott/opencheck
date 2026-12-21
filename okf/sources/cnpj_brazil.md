---
type: Data Source
title: Receita Federal — Cadastro Nacional da Pessoa Jurídica (CNPJ), Brazil
description: Brazilian company data from the Receita Federal CNPJ register (open data), including the QSA — partners and administrators. Served key-lessly via OpenCNPJ with a BrasilAPI fallback.
resource: https://www.gov.br/receitafederal/
tags: [cdd, national-register, BR-Open-Data, commercial-conditional]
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
  resource: https://www.gov.br/receitafederal/
  title: Receita Federal — CNPJ register (Brazil)
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/cnpj_brazil.py
  title: OpenCheck cnpj_brazil adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: cnpj_brazil
license: BR-Open-Data
commercial_use: conditional
category: cdd
national_register: true
---

# Overview

Brazilian company data from the Receita Federal CNPJ register (open data), including the QSA — partners and administrators. Served key-lessly via OpenCNPJ with a BrasilAPI fallback. Official national company / beneficial ownership register.[^register]

- **Source id:** `cnpj_brazil`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `br_cnpj`

# Licensing

- **Licence:** `BR-Open-Data` — BR-Open-Data
- **Commercial use:** conditional · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Receita Federal do Brasil CNPJ open data, served via OpenCNPJ (opencnpj.org) and BrasilAPI (brasilapi.com.br).
- Bespoke or unrecognised licence — verify terms before re-use.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_cnpj_brazil`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Receita Federal — CNPJ register (Brazil)
[^adapter]: OpenCheck cnpj_brazil adapter
[^licence-matrix]: OpenCheck licensing compatibility matrix
