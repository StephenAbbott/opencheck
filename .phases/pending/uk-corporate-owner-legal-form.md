---
title: A corporate owner on the UK's PSC register keeps the legal form Companies House holds for it.
readme: Corporate owners on the UK's PSC register now carry the legal form Companies House holds for them.
tests: backend +6
---
Found while checking T-Rank's post on the ownership chain: the AMLR work expects a firm to know the legal form of each entity in the chain. Companies House files one for a corporate person with significant control (`identification.legal_form`), and `_map_corporate_psc` dropped it, although a corporate officer has kept its own since Phase 293. It is now in `entityType.details` as "Legal form: …", in the filer's own words, never in `subtype`.

Where the owner's own Companies House profile was fetched too, the register's company type ("Private limited company") replaces the filer's words. Until now it was lost for an owner first met on the PSC list, because the first statement of a record is the one kept. The filed `legal_authority` is still left out: it names a law, and "Trusts Act" would make the trust rule read the company as a trust. A legal form that is a trust or foundation is now read by that rule, as intended. Check in production: ASDA STORES LIMITED (`549300IVCS91O4IUFA35`), where three UK entities in the chain had no legal form.
