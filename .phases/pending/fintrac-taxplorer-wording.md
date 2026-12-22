---
title: FINTRAC notes say "expired" only of an expired registration, and the Taxplorer card names the group its report is about.
readme: The notes on a FINTRAC registration no longer say it expired on a date still to come, and the Taxplorer card names the group whose tax report it links to.
tests: backend +7
---
Two wording defects the post-deploy tester found on 22 Dec 2026. FINTRAC keeps the expiry date a registration was given even when it ended sooner, and the BODS note wrote that date as "expired" for every status except Registered, so XTM Inc. read "expired 28 Nov 2027, ceased 17 Nov 2026". It now says "expired" for the status Expired only and "due to expire" for Ceased and Revoked. The Taxplorer sentence said "this group's" report even where Taxplorer's group is one part of the company's own (Volkswagen AG's only page is Traton's); it now names the group, and the MCP answer reads the same sentence. A company name ending in a full stop no longer gets a second one in the FINTRAC notes, or in the federal grants note, which had the same fault.

Reports saved before this keep the words they were saved with. To check in production: XTM Inc. (`5493001XFSNPU74AZ410`) says "due to expire 28 Nov 2027"; VCG PAY Ltd (`5299003YC6M3TS5CW869`) has no double full stop; Volkswagen (`529900NNUPAGGOMPXZ31`) names TRATON on the Climate & ESG tab.
