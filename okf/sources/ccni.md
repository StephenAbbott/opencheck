---
type: "Data Source"
title: "Charity Commission for Northern Ireland \u2014 Register of Charities"
description: "The register of charities in Northern Ireland, read from a daily index of the Commission's register export (name, registration, removal, the annual return's state, the financial year end, the governing document and the town) and, for the charity looked up, the trustee names on its register page. Charities have no owners; trustees are listed as board members."
resource: "https://www.charitycommissionni.org.uk/charity-search/"
tags: ["cdd", "national-register", "OGL-3.0", "commercial-yes"]
timestamp: "2026-12-04"
source_id: "ccni"
license: "OGL-3.0"
commercial_use: "yes"
category: "cdd"
national_register: true
---

# Overview

The register of charities in Northern Ireland, read from a daily index of the Commission's register export (name, registration, removal, the annual return's state, the financial year end, the governing document and the town) and, for the charity looked up, the trustee names on its register page. Charities have no owners; trustees are listed as board members. Official national company / beneficial ownership register.

- **Source id:** `ccni`
- **Category:** cdd (customer due diligence / compliance)
- **Search kinds:** entity
- **Requires API key:** no
- **National register:** yes
- **Lookup keys (LEI-anchored dispatch):** `gb_nic`

# Licensing

- **Licence:** `OGL-3.0` — UK Open Government Licence v3.0
- **Commercial use:** yes · **Attribution:** required · **Share-alike:** no
- **Attribution line:** Contains public sector information from the Register of Charities, Charity Commission for Northern Ireland, licensed under the Open Government Licence v3.0 (https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/).
- Commercial use permitted with attribution.

See the [licensing compatibility matrix](/licensing/matrix.md) for how this licence combines with others at export time.

# BODS mapping

Records from this source are mapped to [Beneficial Ownership Data Standard (BODS) v0.4](/standards/bods.md)
statements by OpenCheck's mapper (`opencheck.bods.map_ccni`). Cross-source
identifiers (LEI, national company numbers, Wikidata QIDs) are used to reconcile
this source with others.

# Citations

- https://www.charitycommissionni.org.uk/charity-search/
