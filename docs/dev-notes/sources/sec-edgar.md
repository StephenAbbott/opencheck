# Development notes: sec edgar

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## SEC EDGAR asks for the SCHEDULE forms, not SC (Phase 252)

`sources/sec_edgar.py`. Until Phase 252 the adapter found **nothing** for
any US issuer, and production said "answered, no record" every time.

- **The December 2024 XML mandate renamed the forms**: structured filings are
  `SCHEDULE 13D` / `SCHEDULE 13G` (`/A`), legacy ones `SC 13D` / `SC 13G`.
  browse-edgar's `type=` is a **prefix** match, so `type=SC+13G` never returns
  a structured filing. `_STRUCTURED_FORM_TYPES` holds the right pair;
  `_LEGACY_FORM_TYPES` is read only when nothing structured survives, to count
  for the coverage note (`legacy_filing_count` is `None` otherwise).
- **Why it hid**: the tests mocked `SC+13G` URLs returning `SCHEDULE 13G`
  entries — a pairing EDGAR never serves — and the health probe accepted an
  empty answer with a coverage note, which is exactly what the bug produced.
  The probe is now Moody's (CIK 1059556) with `filings` required; the fixtures
  in `tests/fixtures/sec_edgar/` are Moody's real feed and filings.
- **Real filings, first read in Phase 252**: CUSIP is nested
  (`issuerCusips/issuerCusipNumber`), address fields are in the
  `http://www.sec.gov/edgar/common` namespace (13G's block is
  `issuerPrincipalExecutiveOfficeAddress`), and the event date is `dateOfEvent`
  (13D) or `eventDateRequiresFilingThisStatement` (13G), MM/DD/YYYY.
- **13G names reporting persons without a CIK.** One record per reporter is
  keyed on the reporter's CIK, else filer CIK + name (`_reporter_key`) — keyed
  on the filer alone, a joint filing (TCI Fund Management + Christopher Hohn)
  kept one reporter.
- **An exit filing is an ended relationship** (`reports_exit`: 0 shares held):
  `endDate` = the filing's event date, no `share`, or `recordStatus: closed`
  with no date when there is none. A filing below 5% but above zero is carried
  as filed — the holding continues, it has only stopped being reportable.
- **Phase 254: the CIK step failed first for many issuers.** A lookup
  reaches `fetch` only once a CIK is known — from OpenCorporates, else by
  matching the GLEIF legal name against `company_tickers.json`. Two misses:
  EDGAR's conformed names end in a state / country / series tag
  (`MOODYS CORP /DE/`, `ICU MEDICAL INC/DE`, `… /NEW`, `…/ADR` — 552 of 8,004
  titles), and an apostrophe became a space (`MOODY S`). `_edgar_title_key`
  strips the tag from **EDGAR's names only** (never GLEIF's — `A/S` must
  survive) and `_normalise_company_name` drops apostrophes. **A key two CIKs
  share resolves to neither** — the index used to give it to the first title
  in the file (`FIRST BANCORP /NC/` vs `/PR/`, `INDEPENDENT BANK CORP` MA vs
  MI), and the company-search fallback now needs exactly one match too.
  Measured on 420 titles against live GLEIF names: 100 GLEIF records newly
  resolve to the right CIK, none lost, one wrong first-wins match dropped.
  The reporter key's name now goes through the same normaliser too: JPMorgan
  filed a McDonald's 13G as "JPMORGAN CHASE & CO" and its amendment as
  "JPMORGAN CHASE & CO.", and both were kept.
- **Phase 259 (the "SEC EDGAR data quality issues" ticket):**
  - **EDGAR's country codes come from the SEC's table**, in
    `sources/edgar_codes.py` (`EDGAR_CODES`, `edgar_country`). The old map knew
    X1, the states and **X2, which it read as Canada — X2 is Burkina Faso**
    (Canada is Z4, provinces A0–B0). X0 = United Kingdom, so TCI and Hohn are
    GB now. Guam / Puerto Rico / US Virgin Islands keep their own ISO codes;
    Netherlands Antilles (P8) and Unknown (XX) carry a name alone, never a
    stand-in code. A filer that writes the SEC's name ("Delaware") is looked
    up in the same table. `tests/fixtures/sec_edgar/edgar_state_country_codes.json`
    is the published table verbatim; the test fails if a code or name drifts.
  - **Joint filings stay as filed** (Stephen, 28 Sept 2026): one relationship
    per reporting person, no control chain read out of the free-text items,
    and the interest's `details` say "Reported in one joint filing with …;
    holdings in a joint filing can be the same shares reported for each
    person, so they are not added together". `joint_with` rides on each
    filing record.
  - **`NON_EU_JURISDICTION` is one note per lookup.** It is in
    `_STRUCTURAL_SIGNAL_CODES` with `risk.merge_non_eu_jurisdiction` as its
    resolver, which POOLS every source's `evidence.jurisdictions` (so every
    badge stays) and names the sources in `evidence.reported_by`. The MCP
    rows, the PDF/Markdown signal line and the frontend's corroboration count
    (`signalEvidence.signalSourceIds`) read `reported_by`; anything counting
    `source_id` alone would under-count. "Including ended relationships" is
    now per COUNTRY: a jurisdiction entry reached only through ended links
    carries `via_ended_only: true`, and the qualifier survives only for a
    country that no current link, in any source, reaches — Apple's SEC
    EDGAR bundle reached the US through Vanguard Capital Management's
    current holding and still said "(including ended relationships)"
    because The Vanguard Group's exit filing was also US. `/signalstats`
    credits the merged note to its first source only.
  - Form 13F institutional holders are a separate, later phase.

---

## Institutional shareholders from Form 13F — never ownership (Phases 333–334)

`scripts/build_form13f_index.py` + `.github/workflows/refresh-form13f-index.yml`
(the index, weekly-if-new, release `form13f-index`) and `opencheck/form13f.py`
(the read); design and measurements in `docs/form13f.md`. Stephen's rule
(14 Oct 2026): **a 13F filer is an investment manager with discretion, not a
beneficial owner.** Things that will be re-derived otherwise:

- **Not a source.** Not in `REGISTRY`, no hit, no BODS, no graph node, not in
  coverage, never a `DegradedSource`. One lookup event, `form13f`, after the
  sources settle and before `subject_profile`, folded as recorded into
  `LookupResponse.form13f`. `tests/test_form13f.py` fails if a risk, verdict,
  screen, BODS, narrative, source or timeline module imports `form13f`, and a
  pipeline test checks a payload naming a sanctioned bank changes no signal,
  verdict, degradation or statement.
- **Never totalled** — positions overlap (a combination report includes
  managers that also filed). **Never repaired** — a value in thousands shows
  shares only; transposed or wrong-CUSIP rows are left out and counted.
- **Wording**: every sentence passes `BANNED_VOCABULARY` (owner, owns, owned,
  beneficial, stake, control) except `DISCLAIMER`. The heading is
  "Institutional shareholders" (Stephen).
- **The percentage has three gates** (not an ADR, one listed class, a
  `dei:EntityCommonStockSharesOutstanding` fact within 100 days, from the CIK
  the SEC EDGAR source resolved) and always travels with its basis sentence.
  When it is not computed, `percent_unavailable_reason` names the first gate
  that failed and `PERCENT_UNAVAILABLE` (mirrored in `lib/form13f.ts`, parsed
  by the test) gives the sentence shown in its place; a payload saved before
  the code existed has none. A new gate needs a new code in both tables.
- **The SEC data sets are cut by filing date**, not period: read the latest
  two, take the newest set's commonest period. The newest zip moved directory
  in Sept 2026 — links are read off the listing page, never built. The
  workflow needs the `OPENCHECK_EDGAR_CONTACT_EMAIL` secret (the SEC refuses
  datacentre requests without a contact address).
- **Debt and stray CUSIPs**: only equity CUSIPs (issue number = two digits)
  reported by ≥ 10 managers are listed; the rest are counted.
- **The page (Phase 336)** reads only the frozen event, so it renders on a
  saved report too (Securities, which fetches, does not):
  `InstitutionalShareholdersSection` under Securities on QuickCheck, the words
  in `lib/form13f.ts`. Collapsed = the largest manager per security; opened =
  twenty. The disclaimer, caveat and attribution are always visible. The
  frontend `BANNED_VOCABULARY` is parsed by `tests/test_form13f.py` — change
  both together.
