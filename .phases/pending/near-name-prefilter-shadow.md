---
title: The OpenSanctions name prefilter counts a fifth rule that compares names the way the screens do, still skipping nothing.
readme: The trial name prefilter now also counts a near-name rule that compares names the way the OpenSanctions screens do, and it still skips nothing.
reuser: An instance with OPENCHECK_OPENSANCTIONS_PREFILTER_MODE=shadow now downloads OpenSanctions' 2.6 GB entities file once a day and keeps a further 340 MB (twice that during a rebuild) under OPENCHECK_OPENSANCTIONS_CACHE_DIR.
tests: backend +15
---
Step towards screening every owner and director at large companies instead of the top 25. The four rules counted since 30 November compare exact words, while the screens accept a name 0.88 similar, so the "missed signals" they counted were near spellings, most of them different people. The new `near_name` rule runs the screens' own comparison against a local index (`names.sqlite`) of the names of every OpenSanctions record that can raise a signal. Measured offline on 24 December against 4,900 register names and the owners and directors of 20 large companies: BP would send 20 of 243 names, Volkswagen 22 of 203 and Shell 15 of 189; of 336 signals in the register sample 15 were lost, all of them different people by eye.

Three counting changes come with it. A name is counted once a day for each purpose, so a much looked-up company no longer repeats its misses; `missed_same_name` separates a miss that bears the same name from one whose signal says the names differ; and the look-ups run in a worker thread after the answer has been returned. Counts from before this change are not comparable with counts after it.

Nothing is skipped and no answer changes. Switching a rule on, and lifting the limit of 25, are Stephen's decisions. In production, check `/signalstats` → `opensanctions` → `prefilter`: `near_index_version` should be set about ten minutes after the first deploy, then read `by_rule.near_name.missed_same_name` after a week or two. The index is built by a low-priority subprocess once a day.
