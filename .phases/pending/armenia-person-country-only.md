---
title: The Armenian records in the EITI source keep only the country of a person's address.
readme: The EITI source's Armenian records now keep only the country of a person's address, in the bundled data as well as in the BODS.
tests: backend +3
---
The BODS mapper for `eiti_bo` already carried a person's country and no more. The same rule now applies to the data the source holds and returns: `person_countries_only` in `sources/eiti_bo.py` runs when the harvest is written and again when a bundle is built, so an index built elsewhere follows it too. Companies' registered addresses are unchanged, and the mapped BODS for every record in the index is identical before and after. Tests pin both committed files and the bundle. Check in production: `/deepen?source=eiti_bo&hit_id=5299002F95S2G0AA4Q25` returns people whose `addresses` hold `type` and `country` only.
