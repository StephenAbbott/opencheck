---
title: A Bulgarian company can be found by name again.
readme: A name search of the national registers now finds Bulgarian and Israeli companies in time, and names any register that did not answer.
tests: backend +5, vitest +2
---
The search for companies with no LEI gives each local index 1.5 seconds. Bulgaria's took 7 to 10 seconds in production because `LIKE '%…%'` read the whole 0.9 GB file, so it timed out every time; Israel's did too. Both builders now add a full-text table of the names (`entity_fts`, read through the new `sources/name_fts.py`); on the published Bulgarian index with that table added, a search took under 0.1 seconds. A name is matched by whole words, then by the start of its last word, no longer by the middle of a word. A legal form typed after a Bulgarian name ("Тракия ООД") no longer hides the company, and the name in Latin letters that the Bulgarian and Israeli registers file now counts as a match, so "windbg" finds УИНДБГ.

The results page counted a register that timed out as one that had answered. It now names the registers that did not answer and says a company there may be missing.

An index built before this still answers by the slow scan. Israel's is rebuilt daily; Bulgaria's is rebuilt by hand with a Bulgarian VPN, so the fix shows for Bulgaria only once `bg-tr-index` holds an index with the table and production has restarted. To check then: `/search/registers?q=windbg` returns EIK 207189251.
