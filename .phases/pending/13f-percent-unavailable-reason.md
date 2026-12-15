---
title: An institutional shareholders row with no percentage now says why.
readme: The Institutional shareholders section says why a security has no percentage of shares outstanding (an ADR, more than one class of shares, no SEC CIK, no shares-outstanding figure, or one out of date) instead of leaving a bare dash.
tests: backend +4, vitest +2
---
Until now only an ADR explained its missing percentage; every other security
showed "—" in the reports, and no % column on the page, with nothing to say
why. `form13f.build_payload` now puts `percent_unavailable_reason` on each
security without a percentage: the first gate that failed, one of `adr`,
`multiple_classes`, `no_cik`, `no_shares_outstanding` (no undimensioned
fact, as for a multi-class issuer, or a zero) and
`shares_outstanding_out_of_date` (more than `PERCENT_WINDOW_DAYS` from the
13F period). `PERCENT_UNAVAILABLE` gives each code one sentence, held to the
banned vocabulary, and `lib/form13f.ts` mirrors it word for word (the backend
test parses it). The sentence sits under each security's table where the
basis sentence sits when there is a percentage: on the page collapsed and
open, in the PDF and Markdown footers, and in MCP as
`percent_unavailable_reason` / `percent_unavailable_note`. Every reason gets a
sentence and it sits per security, the two open questions on the ticket
answered the way that leaves no bare dash; both are easy to narrow. A run
saved before the change carries no code and reads as it did. Check in
production: Berkshire Hathaway's two classes and Alphabet say "more than one
listed class of shares", Shell's ADSs keep the ADR sentence once, Moody's
still shows 14.24% with its basis and no reason.
