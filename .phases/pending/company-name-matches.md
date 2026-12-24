---
title: A company matched on its name alone says so, and is never "high".
readme: A company matched to a sanctions, trade-risk or offshore-leaks record on its name alone now reads as a possible name match at medium confidence, unless an identifier or a country agrees.
tests: backend +19
---
From the Opus 5.6 project check. Shell's trade-risk signal rested on a 1.2% holder called "Clearstream" at high confidence, with empty corroboration and `name_match_only` false. Companies kept a score-only ladder while people were capped. Now a company needs an identifier or a country in common (its jurisdiction or an address country against the record's). Without one the confidence is at most medium, `evidence.name_match_only` is true and the sentence opens "Possible name match only … with no identifier or country in common to confirm they are the same organisation". The rule covers the OpenSanctions, OpenAleph and ICIJ screens, and the looked-up company's own name on a lookup by register number, whose verdict clause can now say "possible". `VERDICT_TEMPLATE` is 15.

Replayed on live records of 24 December 2026: Shell's Clearstream stays high, because both records say Luxembourg, and the sentence now says the country agrees. Rosneft's Wikidata "Rosneftegaz" node, which carries no country, becomes medium. The sanctions 50% test still does not count a company matched on name and country: counting it would have moved Rosneft from "may meet" to "meets" for Canada, which is left for a decision. Check in production: Shell's related trade-risk sentence says "country also agrees".
