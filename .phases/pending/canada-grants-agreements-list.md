---
title: Canada's federal grants and contributions are listed on the page, agreement by agreement, as SEAO, Find a Tender and TED list contracts.
readme: The federal grants and contributions card (Canada) now lists the agreements themselves, each with its department, value, program, dates and a link to the record.
tests: backend +17, vitest +5, vitest_files +1
---
Stephen (21 Dec 2026): the first build of `grants_canada` read like an ownership source, a sentence and one BODS statement, where the procurement sources list what was awarded. The adapter now has the SEAO shape. The bundle is `recipient` (totals), `departments` and `agreements`, the latest eight and largest four the index already kept, newest first; the new `GrantsCanadaAgreementsList` shows five and then the rest, each linked to its record on open.canada.ca, with department, published value, program, dates, amendments and whether it is a grant or a contribution. A title that is blank or only a file number gives way to the program's name. The footnote gives the totals as OpenCheck's sum, says they are not money paid, that about half of the file's rows carry no Business Number, and the names departments entered when none agrees with the company's.

The wiring is the procurement one too: the RA001121 deriver and the `ca_corp_id` dispatch key are gone, `_dispatch` asks `applies_to` and calls `fetch_by_identifiers`, a register-anchored lookup asks by the corporation number (`CA-CC`), a company with no agreement answers with no card, and the hit no longer asserts the Business Number. The BODS entity statement stays, as SEAO's does, with the Business Number and the totals as notes. The index is unchanged, so the workflow need not run again.

To check in production: Ducks Unlimited Canada (`549300BPZYXJ0IQG6K48`, 109 agreements, twelve listed) and Nissan Canada (`2549009CAAU9H0OI9I95`, the names footnote).
