---
title: Wikidata people and companies whose only label is "mul" are named, not shown and screened as their Q-id.
readme: Wikidata people and companies labelled only in Wikidata's all-languages "mul" label now carry their name.
tests: backend +2
---
Wikidata now keeps one "mul" (default for all languages) label where a name is the same in every language, and drops the identical en/de/fr labels. OpenCheck asked the label service for English only, so such an item read as its Q-id: Marschall Runge (Q105798427), an Eli Lilly director, appeared as "Q105798427" in the graph and was screened by OpenSanctions, OpenAleph and ICIJ under that string. The three label-service queries (entity facts, roleholders, owners) now ask for "en,mul"; the facts query keeps "mul" among its captured labels and the display name prefers English, then "mul". The fetch, roleholder and ownership cache keys move a version so a cached Q-id name is not served. Checked live: Eli Lilly's roleholder query now names all twelve people. After deploy, Eli Lilly's lookup should show Marschall Stevens Runge and no Q-id person.
