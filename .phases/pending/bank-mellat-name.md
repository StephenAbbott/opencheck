---
title: A company or person from OpenSanctions is shown under its main name, and a merged owner under the official register's.
readme: owners read from OpenSanctions are shown under the name OpenSanctions displays, not the first spelling in its list, so Persia International Bank's largest owner reads "Bank Mellat" instead of its Hebrew name, and an owner several sources describe takes an official register's name.
reuser: The statementId of an OpenSanctions, EveryPolitician or OpenAleph statement changes once where its name changes; its recordId does not.
tests: backend +9, vitest +1
---
Persia International Bank (`213800HTIY6D1KMBG757`) named its 50–75% owner "בנק מלת" in the owners answer, the ownership map, integrated ownership and the sanctions 50% test, on a row credited to UK Companies House, which filed "Bank Mellat". Two causes. The FtM mapper took the first entry of `name`, an unordered list of spellings, before `caption`, the name the publisher shows; it now reads the caption first (`ftm_display_name`), and every other name stays in `alternateNames` or a person's typed `names`. The OpenAleph hit title follows the same rule.

And a party several sources describe took the name of whichever statement came first. It now takes an official register's name, else the first met (`integrated_ownership.canonical_names`), on every surface that names a merged party, and in FullCheck's reconcile for companies. **Known limit:** a register that publishes only in its own script still names the party in that script.

A `statementId` hashes the content, so it changes once for each affected statement; `recordId`s are unchanged. **Check in production:** Persia International Bank lists "Bank Mellat" on the page, in `opencheck_owners`, in `opencheck_ownership_map` and in the exports.
