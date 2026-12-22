---
title: A country filed with its part, such as "United Kingdom (England & Wales)", is read as that country.
readme: A UK owner that Companies House lists under "United Kingdom (England & Wales)" now joins the LEI record of the same company instead of appearing twice.
tests: backend +15
---
Santander UK PLC's ownership chain showed Santander UK Group Holdings twice. Companies House holds that owner's country as "United Kingdom (England & Wales)", which `countries.country_code` could not read, so its number 08700698 went out as a bare `REG` identifier with no country code and shared no key with GLEIF's record of the same company. The walk up the chain was not affected (`ch_identification_is_uk` matches on a hint), only the identifier, the jurisdiction code and the merge.

The shared country reader gains a fourth step. When a string names no country as a whole, it is split at brackets, commas, semicolons and slashes and read only if every part names the same country. "England, United Kingdom" is now GB; "Delaware, USA", "Georgia, United States" and "Jersey, United Kingdom" still have no code, because a part is no country or the parts disagree. The filed words stay as the jurisdiction's name. Checked against Santander UK's live filing: one owner, described by GLEIF and Companies House, with the 75 to 100% holding and the accounting consolidation as separate lines.

After deploy, open Santander UK PLC (PTCQB104N23FMNK2RZ28) and check that Santander UK Group Holdings appears once in the ownership chain.
