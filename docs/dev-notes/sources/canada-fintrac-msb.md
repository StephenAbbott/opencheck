# FINTRAC's money services business registry is a weekly index, matched by jurisdiction and number (the FINTRAC MSB ticket, 21 Dec 2026)

`fintrac_msb` reads FINTRAC's registry of money services businesses
(open.canada.ca package `8beacccf-3b54-4d12-9cf7-24e2ada90a83`, Open
Government Licence - Canada), one keyless XLSX at
`https://fintrac-canafe.canada.ca/msb-esm/reg-eng.xlsx` (1.2 MB). Notion
ticket: "Canada: FINTRAC Money Services Business Registry"; the measurements
and decisions are written there.

- **One XLSX, rebuilt weekly.** `scripts/build_fintrac_msb_index.py` turns it
  into `fintrac_msb.sqlite` (one row per registration);
  `refresh-fintrac-msb-index.yml` ships it as the `fintrac-msb-index` release
  asset on Mondays. The cut is the XLSX's `Last-Modified` day. Measured
  21 Dec 2026: 9,471 rows, 8,105 kept, 8,101 registrations (four registration
  numbers appear twice; the later row wins), 1.8 MB.
- **Matched by jurisdiction and incorporation number, never by name.** Two
  provinces can issue the same number, so the index is keyed on
  `(GLEIF RA, number)`. The number is compared as letters and digits only,
  upper case, BC's `BC` prefix and leading zeros removed (`number_key`); the
  federal key equals `corporations_canada.normalise_corp_id`.
- **Three dispatch keys.** `ca_corp_id` (RA000072, Corporations Canada's
  deriver), `ca_qc_neq` (RA000081, the REQ's), and `ca_prov_reg` for
  RA000073–RA000085 except Québec: `CA-BC:811357`, the ISO 3166-2 code, a
  colon and the number key. `ca_prov_reg` is built in
  `routers/lookup._build_derived` with `fintrac_msb.provincial_key`, **not**
  by a `LookupDeriver`: a deriver makes its RA a FullCheck register-hop
  scheme (`register_hops.hop_schemes`) and requires an org-id scheme for it
  (`test_mapper_contract`), and FINTRAC is not those provinces' company
  register. The provinces keep the GLEIF mapper's RA-code scheme
  (`RA000074`), and the FINTRAC mapper writes the same. `parse_key` reads all three
  back, plus the REQ bridge's `CA-CORP:<n>` (federal; the hit never asserts
  it) and `BN<9 digits>` (a stub: FINTRAC files no BN). A ten-digit bare key
  is a NEQ; a federal number never has ten digits.
- **What is not indexed.** A jurisdiction outside Canada, blank, or naming two
  provinces; a row with no incorporation number. That keeps every sole
  proprietorship out (they carry neither). Business addresses are not
  carried at all.
- **Reach, 21 Dec 2026:** 323 ISSUED Canadian LEIs (federal 78, BC 122,
  Ontario 94, Alberta 23, Québec 2, Nova Scotia 2, New Brunswick 1,
  Saskatchewan 1); 8 have a revoked registration, 3 of them registered again
  since. 23 of the 323 have a FINTRAC legal name that differs from GLEIF's,
  nearly all renamed numbered companies; the card says so and keeps the link.
  The ticket's earlier count (336) used a looser number comparison.
- **The signal.** A registration with status `Revoked` raises
  `REGULATORY_ACTION`, kind `context` (`risk._fintrac_revocation_signals`),
  one signal per company listing every revoked registration. The registry
  dates a revocation and never says why, so it is not graded. Expired and
  ceased raise nothing. 22 rows carry a revocation date under another
  status; only the status is read.
- **Context only otherwise.** One entity statement: the incorporation number
  under the scheme the GLEIF mapper writes for that register (`CA-CC`,
  `CA-QC`, else the RA code itself), each MSB registration number
  (`CA-FINTRAC-MSB`), the jurisdiction, the incorporation date, a note per
  registration. No person, no relationship, no name search. A
  registration keeps the expiry date it was given when it ceases or is
  revoked early (183 such dates were still ahead on 22 Dec 2026), so the note
  says "expired" for the status `Expired` only and "due to expire" for those
  two.
