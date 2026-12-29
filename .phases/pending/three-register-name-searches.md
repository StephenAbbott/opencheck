---
title: Name searches of the Cyprus, Lithuania and Charity Commission registers no longer read the whole register.
readme: A name search of the Cypriot, Lithuanian and England and Wales charity registers now reads a small name index instead of the whole register, so it is less likely to run out of time.
tests: backend +6
---
The search for companies with no LEI gives each local index 1.5 seconds, and these three sometimes needed longer because `LIKE '%…%'` read every row. Their builders now add the full-text table of names (`entity_fts`) that Bulgaria and Israel have, read through `sources/name_fts.py`. Each register keeps its order: companies first in Cyprus, registered charities first in England and Wales; Lithuania, which had none, now lists registered entities first. A second column in the table marks those rows, so that many short business names cannot push the companies out.

A name is matched by whole words, then by the start of its last word, no longer by the middle of a word: "national trust" finds the National Trust rather than ten "International Trusts". Accents and quotation marks no longer matter, so "siauliu" finds Šiaulių and "UAB Nihilus" finds UAB "Nihilus".

An index built before this still answers by the scan. The Charity Commission's is rebuilt daily and Cyprus's monthly by workflow; Lithuania's by hand with `refresh_jar_lithuania_index.sh`, from an up-to-date `main`.
