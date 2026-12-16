---
type: Data Source
title: RPVS — Register of Public Sector Partners (Slovakia)
description: Slovak Public Sector Partners Register (Register partnerov verejného sektora), published by the Ministry of Justice of the Slovak Republic.  Lists entities supplying goods or services to public bodies above statutory thresholds, with verified ultimate beneficial owner (KUV) disclosures.
resource: https://rpvs.gov.sk/rpvs
tags: [cdd, national-register, CC-BY-4.0, commercial-yes]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-01T10:27:11Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
- by: process:source-health-sweep
  at: 2026-12-15T04:03:52Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: register
  resource: https://rpvs.gov.sk/rpvs
  title: RPVS Slovakia
- id: adapter
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/sources/rpvs_slovakia.py
  title: OpenCheck rpvs_slovakia adapter
  author: team:opencheck
  last_modified: 2026-12-01T10:27:11Z
- id: licence
  resource: https://creativecommons.org/licenses/by/4.0/
  title: Creative Commons Attribution 4.0
- id: licence-matrix
  resource: /licensing/matrix.md
  title: OpenCheck licensing compatibility matrix
source_id: rpvs_slovakia
license: CC-BY-4.0
commercial_use: 'yes'
category: cdd
national_register: true
---

# Overview

Slovak Public Sector Partners Register (Register partnerov verejného sektora), published by the Ministry of Justice of the Slovak Republic.  Lists entities supplying goods or services to public bodies above statutory thresholds, with verified ultimate beneficial owner (KUV) disclosures. Official national company / beneficial ownership register.[^register]

- **Source id:** `rpvs_slovakia`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `sk_ico`

# Licensing

- **Licence:** `CC-BY-4.0` — Creative Commons Attribution 4.0[^licence]
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains data from the Slovak Public Sector Partners Register (RPVS), published by the Ministry of Justice of the Slovak Republic, CC BY 4.0.
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.[^licence-matrix]

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_rpvs_slovakia`).[^adapter] Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

[^register]: RPVS Slovakia
[^adapter]: OpenCheck rpvs_slovakia adapter
[^licence]: Creative Commons Attribution 4.0
[^licence-matrix]: OpenCheck licensing compatibility matrix
