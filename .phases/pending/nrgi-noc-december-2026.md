---
title: NRGI's December 2026 edition, and one rule for which source a national oil company's figure comes from.
readme: The national oil company card reads NRGI's December 2026 edition and takes each figure from the company's own reports before EITI or PIAC.
tests: backend +4, vitest +1
---
The committed extract `nrgi_noc.json.gz` is rebuilt from NRGI's December 2026 edition: the same 71 companies, 865 company-years (802 before), 35 companies with 2025 data (1 before). The crosswalk is unchanged.

The rebuild found a fault in `build_nrgi_noc.py`. For ENH, GNPC, NNPC, Petroci and SNH NRGI files some figures twice for one year, from the company's reports and from the country's EITI report (or Ghana's PIAC), and the builder kept whichever row came last. The order changes between editions, so 176 disagreeing pairs were settled by chance. Now the company's own reports win, then EITI, then PIAC; transfers to government (total, breakdown, share of revenue) come from one source per year, so a breakdown is never set under another source's total; and a figure whose source is not the year's is labelled on the card (`figure_sources`).

Whether a report was audited, under IFRS or qualified is read only from the company's own reports: an EITI row answers it for the EITI report, and the card used to present that as the company's. So EITI-only years (SNPC, SHT, Sonahydroc and others) no longer say "not audited".

Check in production: the NNPC (9845007375EBB04C6F49), Petroci (2549006F5RHOZ4KX4P32) and SNH (549300EIBJIWEBG8ZK62) cards on Climate & ESG.
