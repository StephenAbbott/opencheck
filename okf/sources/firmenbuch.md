---
type: Data Source
title: Firmenbuch — Austrian Commercial Register
description: Austrian company name, address, status, and officers (managing directors, authorised signatories, supervisory board) from the Firmenbuch (commercial register), via the BMJ High Value Dataset API. Shareholder data requires a paid subscription.
resource: https://justizonline.gv.at/jop/web/firmenbuchabfrage
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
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
  resource: https://justizonline.gv.at/jop/web/firmenbuchabfrage
  title: Firmenbuch — Austrian Commercial Register
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/firmenbuch.py
  title: OpenCheck firmenbuch adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: firmenbuch
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Austrian company name, address, status, and officers (managing directors, authorised signatories, supervisory board) from the Firmenbuch (commercial register), via the BMJ High Value Dataset API. Shareholder data requires a paid subscription. Official national company / beneficial ownership register.[^register]

- **Source id:** `firmenbuch`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** yes
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `at_fn`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Austrian Firmenbuch via the BMJ HVD API (CC BY 4.0), © Bundesministerium für Justiz.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_firmenbuch`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: Firmenbuch — Austrian Commercial Register
[^adapter]: OpenCheck firmenbuch adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
