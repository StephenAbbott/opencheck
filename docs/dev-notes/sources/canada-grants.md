# Federal grants and contributions are a monthly index of open.canada.ca's file, by Business Number (the Grants & Contributions ticket, 21 Dec 2026)

`grants_canada` reads the Government of Canada's proactive disclosure of grants
and contributions (dataset `432527ab-7aac-45b5-81d6-7597107a7013`, Open
Government Licence - Canada). Notion ticket: "Canada: federal Grants &
Contributions (open.canada.ca proactive disclosure)"; the measurements and
Stephen's decision ("Build, BN link only", 21 Dec 2026) are written there.

- **One CSV, 2.5 GB, regenerated daily.** Every agreement and every amendment
  is a row; an amendment restates the agreement's whole value. The index keeps
  one row per agreement (`owner_org` + `ref_number`): the highest amendment
  number, then the latest amendment day. The CKAN API cannot search the file
  (it is too big for the datastore), so this is an index, not a live read.
- **The Business Number is the only link.** Departments enter it on about half
  of rows, with placeholders (`999999999`, `000000000`, `123456789` …) and junk
  (`0`, `N/A`, 13 digits). `parse_bn` keeps nine digits with an optional
  program account and refuses the rest. No name matching (decision): a
  provincial company's LEI files a provincial number and never a BN, so it
  gets no card.
- **Who is indexed.** A recipient whose number names one federal corporation
  in the `corporations_canada` index (the only corporation with it, else the
  only active one: `resolve_bn`'s rule, applied in the builder), or a
  not-for-profit or charity (recipient type `N`, or the `RR` program
  account). A for-profit that is not a federal corporation is left out, and a
  row of type `P` (an individual or sole proprietorship) is never kept,
  whatever number it carries.
- **The page lists the agreements** (Stephen, 21 Dec 2026, after the first
  build showed only a sentence and one BODS statement): the SEAO shape. The
  bundle is `recipient` (totals), `departments` (the three met most often) and
  `agreements` (the latest eight and largest four the index keeps, newest
  first); `GrantsCanadaAgreementsList` in `SourceBucketCard.tsx` shows five and
  then the rest. A blank title, or one that is only a file number (`506527`,
  a sixth of agreements), gives way to the program's name (`agreement_title`).
  A report saved on 21 Dec 2026 before this holds a count in `agreements`, so
  the component checks for a list.
- **Dispatch** is the procurement one, not a register's: no `lookup_derivers`;
  `_dispatch` asks `applies_to` and calls `fetch_by_identifiers`, and a
  register-anchored lookup reaches it through `_register_procurement`
  (`CA-CC`). RA000072's corporation number is read through the index's own
  `federal` table, so a lookup does not need the Corporations Canada index on
  the host; `BN<9 digits>` (a BN filed under RA000072) and RA001121's nine
  digits are Business Numbers. A company with no agreement answers with no
  card, and the hit asserts no identifier (an agreement is activity, not a
  register confirming the number).
- **Not in `sector_exposure`.** That line counts public contracts; a grant is
  not one.
- **Names are the departments'.** The card's footnote and the BODS say when no entered
  name agrees with GLEIF's (`register_names_agree`): 36 of 504 federal LEIs on
  21 Dec 2026. Most are former or other-language names; some are wrong
  numbers (Nissan Canada's BN entered for dealers' iZEV rebates). The link
  stays the Business Number; nothing is dropped.
- **The value is a sum OpenCheck makes** of each agreement's latest published
  value, printed in full and said as such, never as money paid (the SEAO
  rule).
- **Context only.** One entity statement (`CA-BN`, no jurisdiction: the file
  does not say where a recipient was constituted) with notes; no signal, no
  relationship, no name search.
- **Workflow.** `refresh-grants-canada-index.yml` downloads the
  `corporations-canada-index` asset first; the builder refuses without it.
  Measured 21 Dec 2026: 1,383,317 rows → 259,141 agreements, 59,323
  recipients, 20,429 federal corporations; 40 MB (10 MB gzipped), built in a
  minute. 504 of 3,074 ISSUED RA000072 LEIs and 8 of 23 RA001121 LEIs reach a
  card.
