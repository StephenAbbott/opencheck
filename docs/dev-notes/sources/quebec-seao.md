# Québec SEAO public contracts (`seao_quebec`)

## Québec public contracts are a monthly index of the SEAO registry file (the Québec public contracts ticket, 14 Dec 2026)

Stephen's decisions on the Notion ticket (14 Dec 2026):

- **A. Build input:** the OCP Data Registry's compiled `full.jsonl.gz` for
  publication 79, rebuilt monthly on the 6th (the registry retrieves around
  the 3rd; the REQ index rebuilds on the 3rd and 18th).
- **B. Sole proprietorships are dropped.** SEAO names them by the
  proprietor's own name, which `req_quebec` never stores. The build reads the
  `req_quebec` index (form `IND`) and refuses to run without it. About 3,700
  supplier NEQs and 10,000 awards.
- **C. Personal data:** no supplier name, address or contact is stored; losing
  bids (tenderers) are not read; suppliers with no NEQ are dropped.
- **D. Federal (CBCA) companies are out of scope.** GLEIF files their LEIs
  under RA000072, so neither `req_quebec` nor this source is reached. A
  separate Notion ticket ("Reach Québec registrations of federal (CBCA)
  companies from their Corporations Canada LEIs") holds the measurement: 219
  RA000072 LEIs match a CBCA supplier NEQ by exact name. **Since the federal
  companies ticket (15 Dec 2026) they are reached** through the `req_quebec`
  index's federal bridge: see `docs/dev-notes/sources/quebec-req.md`.
- **E. Values:** published award values, OpenCheck's sum, not money paid.
  Cancelled awards are left out. Amendments are counted, never valued: the
  compiled file gives their date and reason, no amount.
- **F. Links:** per-award SEAO notice links. The file writes `www.seao.ca`
  for 2004–2021 notices; that host is gone, and the same `ItemId` opens on
  `seao.gouv.qc.ca/avis-resultat-recherche/consulter` (checked in a browser,
  14 Dec 2026), so the index keeps the `ItemId` and rebuilds the link. The
  Données Québec dataset page is the attribution link.

Traps found in the data:

- The NEQ is in `details.NEQ` or `details.neq` (never both on one party; the
  spelling changes by period). About 100 values are not ten digits.
- Party ids are bid ids (`FO-…`): the NEQ is the only cross-contract id.
- One public body has many `OP-…` buyer ids and several spellings, so buyers
  are keyed on the case-folded name without a trailing full stop.
- `awards[].value` has both `totalAmount` and `totalamount`; only `amount`
  is read.

Measured on the 3 Dec 2026 retrieval: 423,343 releases, 572,214 awards,
40,147 supplier NEQs indexed (38 MB, 14 MB gzipped, ~30 s to build); 700 of
3,537 ISSUED RA000081 LEIs reach a card.
