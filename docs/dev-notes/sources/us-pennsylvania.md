# Development notes: us pennsylvania

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Pennsylvania is a live read of data.pa.gov (the Pennsylvania ticket, 12 Nov 2026)

`sources/pa_dos.py`, `bods/mappers/us_pa.py`, `finding_pa_dos`, `_bh_pa_dos`.
Things that will be re-derived otherwise:

- **One Socrata dataset, `xvd7-5r2c`** — a business × one listed party per
  row (4.2M rows, monthly; the cut is the answer's `Last-Modified`). No status
  column, no registered agent, no party address. Fast enough on a filing
  number that there is no index tier. Name search is live too, so `pa_dos`
  is in `test_sources._IDENTIFIER_KEYED`.
- **The number is padded on one side only**: GLEIF files `676862`, the
  dataset `0000676862`. `normalise_filing_number` strips, `padded` pads for
  the query; the GLEIF mapper strips RA000632's zeros so both statements read
  `US-PA` + the bare number. `US-PA` is in `_NO_COUNTRY_ALIAS`; not in
  `RA_BY_COUNTRY`.
- **No status, by decision**: the dataset is the list of *active*
  registrations, which the Department says overstates active businesses. A
  `commenting` note (`LIST_NOTE`) says so; never a register status, never a
  `dissolutionDate`. A number off the list is a note card (`not_on_list`).
- **`party_type` is free text and a title, never ownership** — "Owner",
  "Member", "100% Owner" are `seniorManagingOfficial` with the title in
  `details` (the Florida D5 rule). Organizer / Incorporator are officer-marked
  `otherInfluenceOrControl`. A company party is split across first and last
  name; `party_is_organisation` reads the legal form (rigour, plus
  `_PA_ORG_TOKENS` because the base install has no rigour).
- **Name gate** (`names_agree`): a different name is a note card
  (`name_mismatch`). Foreign registrations get no jurisdiction and no
  `foundingDate` (their creation date is the Pennsylvania registration);
  a domestic one is `US-PA` ("Pennsylvania, United States"), the
  subdivision GLEIF files RA000632 companies under (12 Nov 2026). The
  register-anchored lookup infers no country for a foreign registration
  on any US state register (`_registers_foreign_entities`).
- **A name gate holds only if every re-fetch passes the name** (12 Nov
  2026, Everett Cash's lookup carried a refused filing's fifteen officers
  into the screens). The deepen and count passes re-fetch each dispatched
  hit by id; `_safe_deepen` / `_count_only` take `legal_name` and hand it
  on through `_legal_name_kwargs` to every `lookup_pass_legal_name`
  register, as the dispatch does. Applies to every name-gated register
  (`ny_dos`, `ct_sots`, `dlcp_dc`, `sunbiz_florida`, `rues_colombia`…);
  `tests/test_name_gated_refetch.py` pins it per adapter.
