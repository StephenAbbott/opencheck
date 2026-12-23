---
title: Directors who have resigned are no longer shown as current.
readme: A Wikidata or OpenCorporates role is now read against Companies House, so a director the register says has resigned is shown as former and a PEP match on them stays out of the headline.
tests: backend +19, vitest +6
---
Wikidata often gives no end date for a board seat, and OpenCheck read such a role as current. NatWest's check therefore showed Howard Davies and Alison Rose as current directors, and Shell's showed Gerrit Zalm and Nigel Sheinwald, while the Companies House answer in the same check dated each resignation. The new `register_roles.py` reads Wikidata and OpenCorporates roles about the looked-up company against the Companies House officer list. Where the register has ended every appointment, the role closes on the latest resignation date and an annotation names the register that gave it. Where the whole list does not name a Wikidata board member, the role stays and is marked "not confirmed as current by the register". Anything ambiguous is left as the source gave it.

A politically exposed person match on someone who has left becomes `RELATED_PEP_NOT_CURRENT`, which is context, so it no longer writes the headline. Sanctions, export-control and debarment matches on former directors stay findings, and their summaries now say when the person resigned. BackgroundCheck lists both groups under former connections, and the graph labels an unconfirmed role. `/deepen` takes an optional `gb_coh` so a source's own drawer agrees with the page. `SIGNAL_RULES` is 9.

Tested on production data of 23 Dec 2026: NatWest shows 13 current connections (was 15), and none of the four people is current. Shell's headline still names a politically exposed person because two serving directors match. In production, check both companies. Only Companies House is read this way so far; other registers that publish leaving dates or a full officer list are a follow-up.
