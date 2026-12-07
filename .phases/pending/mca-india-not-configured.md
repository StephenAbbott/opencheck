---
title: India's MCA source says it is not configured when no data.gov.in key is set.
readme: An Indian lookup now says the Ministry of Corporate Affairs register was not read because no API key is configured, instead of reading as a clean answer.
tests: backend +2
---
With `DATA_GOV_IN_API_KEY` unset, `McaIndiaAdapter.fetch` returned a stub and recorded nothing, so a lookup of an Indian company listed MCA as a source that answered with no record. It now records a `not_configured` degradation with a fixed sentence (the sirene and dart_korea pattern), so the report notice, the verdict and the MCP CAUTION say the register was not read. A key that is set while live reads are off (tests, local runs) records nothing, and `unanswered_fetch` still leaves `not_configured` out, so the card never offers a retry that cannot succeed. The wikidata health probe's label is corrected from "Unilever (Q152057)" to "BP (Q152057)". Found by the 7 Dec 2026 codebase audit, findings 4 and 5. The key itself is tracked on the India / MCA ticket.
