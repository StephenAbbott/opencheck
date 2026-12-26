---
title: The owners answer says "above" where the rule is "more than", and treasury stock is no longer a company.
readme: The owners answer now words the threshold as the national rule does, and Wikidata's "treasury stock" is read as a company's own shares rather than an owner.
tests: backend +13
---
Two defects the post-deploy tester filed on 25 December 2026. The summary of `opencheck_owners` said "calculated at or above the threshold" under every rule, so a "more than 25%" country contradicted its own rule; it now says "above the threshold" and "Largest holders not above it" there, and keeps "at or above" and "below it" for a "25% or more" rule. The lists were already right.

Nestlé's owners listed "treasury stock" as a company holding 3.3%, because Wikidata's "owned by" can point at a kind of holder instead of a holder. Eight such items (treasury stock, public float, natural person, shareholder, investor, institutional investor, employee, employee stock ownership) are now matched by exact QID and written as an unspecified interested party that keeps its share, as GEM's small shareholders already are. "Natural person" alone stood on 195 companies and was one shared owner of all of them. A company's own shares are worded as that, never as held by parties the source does not name. Check in production: `opencheck_owners` for Nestlé (KY37LUS27QQX7BB93L28).
