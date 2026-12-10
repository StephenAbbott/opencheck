# Development notes: norway brreg

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Brreg annual accounts on the Norway card (the Brreg accounts ticket, 26 Oct 2026)

`sources/brreg_accounts.py`, read by `BrregAdapter.fetch` into the bundle's
`accounts`; `finding_brreg` in `findings.py`; `lib/brregAccounts.ts` +
`BrregAccountsFacts` in `SourceBucketCard.tsx`. Brreg opened the
Regnskapsregisteret API to everyone on 1 Oct 2026 (three filed years, company
and group accounts, no key). Stephen's decisions and the traps:

- **Facts about the latest period only, never a figure**: period, `journalnr`,
  group accounts filed, audit opt-out / unaudited, liquidation accounts,
  currency, accounting rules, small-company rules, parent company — and a link
  to the register's PDF copy (`/aarsregnskap/kopi/{orgnr}/{year}`, linked only
  when `/aar` lists the year; never fetched). `summarise` reads no amount and a
  test fails if one reaches the summary. **Nothing in BODS** — `map_brreg`
  ignores `accounts`; no signal, no verdict clause.
- **Four answers**: 200 `filed` (cached a day); 404 `none` — "no annual accounts
  in the last three filed years", never "overdue" (cached as an absence); a 500
  whose message names an unsupported `oppstillingsplan` — `BANK`, `LIV`,
  `SKADE` — is `unsupported`, an answer, cached, no degradation; anything else
  `unavailable`, a `source_read` degradation, never cached.
- **The API spells it `regnkapsprinsipper`** (sic); the reader takes either.
  Equinor's company accounts are `forenkletAnvendelseIFRS`, its group's IFRS.
- `RULES_WORDS` lives in both `brreg_accounts.py` and `lib/brregAccounts.ts`;
  `test_brreg_accounts.py` parses the TypeScript.
