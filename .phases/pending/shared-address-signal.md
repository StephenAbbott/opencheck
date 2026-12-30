---
title: The register card says how many live companies share a registered address, and 100 or more is context.
readme: A register card now says when ten or more live companies have the same registered address, and 100 or more is a context signal.
tests: backend +46
reuser: The shared-address counts are a new release asset, address-counts-index, downloaded at boot (ADDRESS_COUNTS_DB_URL; ADDRESS_COUNTS_DB_FILE to place it); run refresh-address-counts.yml once to publish it.
---
A new context code, `SHARED_ADDRESS`, for nine registers: Ireland, the UK, Belgium, Sweden, Canada, Cyprus, Israel, Lithuania and Slovenia. Stephen set the limits on 30 Dec 2026: the card's sentence from 10 companies, the signal from 100. The counts come from the registers' bulk files alone, once a month (`scripts/build_address_counts.py`, `refresh-address-counts.yml`): seven indexes OpenCheck already publishes, plus the Irish and UK files. No check is run per company to collect addresses. The asset is under 1 MB and holds a hash and a number per address, never an address, a name or a company number. A check looks its subject's own address up in it, with no extra call.

A count is a minimum and is said as one ("At least 132 live companies"), and no count is never said as "not shared". It is context, never a finding: measured on the December 2026 files, 40% of Irish and 35% of UK companies with an LEI are at an address with 100 or more. Shell Centre's 132 is the same number Companies House's own search gives.

The UK default addresses are left out. A company added by FullCheck carries neither this code nor `REGISTERED_OFFICE_DEFAULT_ADDRESS`: both are about the company checked. `SIGNAL_RULES` is 17.

After merge: run `refresh-address-counts.yml` once by hand, then deploy. Until the asset exists nothing is said. In production, check Shell plc (21380068P1DRHMJ8KU70).
