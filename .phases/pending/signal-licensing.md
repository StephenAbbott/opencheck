---
title: The licence line counts the sources the risk signals quote, not only the ones that hold a record of the company.
readme: An answer whose only OpenSanctions content is a related-party match is now labelled non-commercial everywhere, instead of "Safe for commercial use".
tests: backend +5, vitest +2
---
The MCP agent-user test of 22 Dec 2026 read "Safe for commercial use" on Synergy Realty Network OÜ (98450003AE384B7AAD23) beside three signals quoting OpenSanctions (CC BY-NC) records about related parties, with `license_notices` empty. Every surface took its sources from the non-stub hits, and OpenSanctions held nothing on the company itself. One rule now supplies the ids, `licensing.answer_source_ids`: the sources that returned a record, plus those a risk or context signal quotes (`source_id`, `evidence.reported_by`, `evidence.also_reported_by`; OpenCheck's own computed signals are not a source). It feeds the MCP lookup and batch row, every `/export` format that carries licence notes, the batch download, the PDF and Markdown reports and new saved reports; the web Download panel applies the same rule in `lib/signalEvidence.ts`. `license_notices` gains one notice for each CC BY-NC source only the signals quote, on `/lookup`, `/lookup-stream`, the register lookup and `/report`. The non-commercial warning now says to remove the risk signals as well as the statements.

A CSV or Excel download holds only BODS statements, and it carries the same verdict as the check it came from: one check, one licence line. A saved report keeps the verdict it was saved with, so one saved before this still says what it said then.

Check in production: `opencheck_lookup` on 98450003AE384B7AAD23 and on 213800WSGIIZCXF1P572 (JAGUAR LAND ROVER LIMITED) says "NOT for commercial use" with an OpenSanctions notice.
