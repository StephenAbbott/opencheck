---
title: The BODS series release notes say where closed parties sit in an edition.
readme: The monthly BODS series README now says that parties closed in an edition come after its relationships.
tests: backend +1
---
The December 2026 edition's README said every entity and person statement came before the relationships, but 6,971 closed party statements (3,835 entities, 3,136 people) came after them (post-deploy test, 3 Dec 2026). The order is deliberate: `close_missing` closes relationships before the parties they named, and a party's closing date is read from the relationship closed with it. So the words changed, not the order: `ORDER_SENTENCE` in `build_bods_series.py` (new and updated parties, then relationships, then closed parties) is used by the README, `docs/bods-series.md` says the same, and a test builds two editions and checks the parts against the sentence. The published December README asset is unchanged until it is replaced by hand.
