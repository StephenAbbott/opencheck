# Development notes: Taxplorer

## Taxplorer is a link, matched by name, never a source (the Taxplorer ticket, 22 Dec 2026)

`opencheck/tax_reports.py`, `data/taxplorer_lei_crosswalk.csv`,
`lib/taxReports.ts` + `components/cdd/TaxReportsCard.tsx`; findings on the
Notion ticket "Link Taxplorer country-by-country tax reports to LEIs". Things
that will be re-derived otherwise:

- **The data has no identifier.** 59,296 rows on 2,397 groups hold a parent
  company's name and country, no LEI, ISIN or register number, and the
  Australian Tax Office file behind some rows has no ABN. Stephen first asked
  for an identifier link only, then chose a link-only card on a name match
  (22 Dec 2026).
- **Links, never figures.** The licence is CC BY-NC-ND 4.0 and
  <https://www.taxplorer.eu/licence/> asks for permission before a
  substantial part is republished, free or not. No figure and no reporting
  year is in the crosswalk, the event, the MCP answer or the card;
  `test_tax_reports.py` pins the columns. Showing figures needs Taxplorer's
  written permission.
- **Not in `REGISTRY`.** `licensing.assess` would label the whole export of
  about 1,600 large companies non-commercial, though no Taxplorer data is in
  it. So no source count, no coverage count, no OKF concept, no BODS, no
  identifier and no signal. The event is `tax_reports`, after
  `production_locations`, LEI pipeline only.
- **How the crosswalk was made.** The parent's legal name in each group's
  latest year, compared after folding case, accents, punctuation and spelled
  out legal forms (Ltd / Limited), equals GLEIF's legal name or its other
  language or script version, in the same country (legal address,
  headquarters or jurisdiction), and names exactly one active LEI. The legal
  form must agree. Previous and trading names were not used. 1,613 groups
  passed; the list was then read by eye and three were held back
  (`decision=review`, reason in `note`). 757 groups matched nothing and 27
  matched several LEIs; they are not in the file.
- **The parent is Taxplorer's.** The LEI is the company Taxplorer names as
  the group's parent, which can be above the group's own name (Traton leads
  to Volkswagen AG) or below GLEIF's ultimate parent (a family holding). The
  card names it and says it is not a statement of ownership. The sentence
  names Taxplorer's group too, never "this group": Volkswagen AG's one page
  is Traton's.
- **A register identifier may come later.** Regulation (EU) 2024/2952,
  Annex III lets a filer identify itself by EUID, LEI or tax number in the
  report's iXBRL, for financial years from 1 January 2025. If Taxplorer
  starts to carry one, use it in place of the name match.
