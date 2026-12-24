---
title: A name filed in another script is shown with its Latin form beside it.
readme: Owners and companies filed in Cyrillic, Greek, Chinese and other scripts now show a name in Latin letters beside the filed one, on the page, in the graph, in reports and in agent answers.
tests: backend +28, vitest +14, vitest_files +2
---
Many readers could not read an owner's name in the answer they came for. A name filed in another script is now followed by its Latin form: "Поночевна Олена Вікторівна (Ponochevna Olena Viktorivna)". The filed name always comes first and is never replaced, and a name already in Latin letters gets nothing.

The Latin form is the source's own, else GLEIF's, else a transliteration (`opencheck/latin_names.py`). It is carried on each entity and person statement as a `latinName` annotation, so `recordDetails`, statement ids, matching and screening do not change. It shows under the company's name, in the ownership answer, the side-by-side table, the path to the top, the graph and its text version, integrated ownership, BackgroundCheck, source cards, batch results and the downloadable reports. Agent answers keep `name` as filed and add `name_latin` and `name_latin_basis`, and the lookup response and its opening event add `legal_name_latin` and `legal_name_latin_basis`. A transliteration is always said to be one, on the page by `ownership_answer.latin_note`.

It adds to the rule for which name a merged party shows (the Bank Mellat ticket) and does not change it. Not covered: Arabic, Hebrew and Thai names no source gives in Latin letters stay as filed, because a transliteration would guess the vowels; names inside risk-signal evidence are not changed; reports saved earlier keep what they recorded. In production, check 984500BI72A756A3C668 (Ukraine), 984500C544840BE0EA10 (Greece) and 984500654668B495BD74 (Taiwan).
