---
title: A match on the name alone never makes the headline.
readme: A sanctions, PEP, debarment or offshore-leaks match where nothing but the name agrees is now a lead to review, never a finding in the headline.
tests: backend +13, vitest +2
---
Stephen's decision of 2 January 2027 (option 1 on the ticket): any match where nothing but the name agrees is a lead, whatever its score. Until now only a low-confidence match on a related person was one, and an exact name is medium, so Jaguar Land Rover's headline was "possible health programme exclusion findings" over a director who shares a name with someone excluded from California's Medicaid programme in 2011, and NatWest's and MAPFRE's named a possible politically exposed person the same way.

`verdict.is_name_only_lead` now reads what the match rests on and not its confidence, for people, for companies and for the looked-up company's own name. The match is still listed, counted under "to review" and exported. An identifier, birth year, nationality or country in common keeps a match in the headline, so MACPAC LIMITED's offshore-leaks match on a name and a country stays, as "possible". The page, reports, share card, batch list and MCP read the same function; the glossary and the MCP hint say the rule.

Read against production's signals for 21 companies on 2 January 2027, five headlines change: Jaguar Land Rover, NatWest, MAPFRE, Eesti Energia and Ørsted. The last two now name state control; the board members who match PEP records by name only are leads, which is the cost of the rule. Their homepage cards list state control alone. `VERDICT_TEMPLATE` is 20 and `SIGNAL_RULES` 18, so the watchlist does not report the change. To check in production: Jaguar Land Rover's headline, and the weekly findings regression for Ørsted.
