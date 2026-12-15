# Development notes: Québec REQ (`req_quebec`)

## Federal corporations reach Québec through a bridge OpenCheck matches (the federal companies ticket, 15 Dec 2026)

`sources/req_quebec_bridge.py`, `scripts/build_req_quebec_index.py`
(`--corporations-canada`, `--add-bridge`), `refresh-req-quebec-index.yml`.
Stephen accepted decisions D1–D4 on the Notion ticket "Reach Québec
registrations of federal (CBCA) companies from their Corporations Canada
LEIs". Things that will be re-derived otherwise:

- **No open source states the link.** The REQ open data carries no federal
  number or BN, and neither do Corporations Canada's CSVs and API. So the link
  is OpenCheck's own match. It is never asserted as the registers': the
  `req_quebec` and `seao_quebec` summaries, findings and a `commenting` note
  (`bridge_sentence`) say so, and the GLEIF hit drops the `ca_qc_neq` key.
- **The second field is the date.** Corporations Canada's "anniversary date"
  is the incorporation, continuance or amalgamation date, and it equals the
  REQ's `DAT_CONSTI`. When it doesn't, it usually equals a REQ continuation or
  transformation date, or the date of an amalgamation the NEQ resulted from
  (`related` rows filed under the NEQ itself). Name plus one of those dates is
  tier `date`. Name plus the head-office postcode, with one candidate and no
  date agreeing, is tier `postcode` (D1). A name alone is never enough, and
  is no card at all (D2): Nutrien's name led to Agrium's NEQ.
- **Candidates are REQ enterprises under a federal act** (`FEDERAL_REGIMES`,
  now or at constitution). A Québec-act company with the same name is never a
  candidate. Names compare after accents and punctuation are removed; legal
  forms are ignored only when nothing matched. A bilingual name written as
  one ("… inc. / … inc.") is also tried half by half.
- **A NEQ claimed by two corporations** goes to the better tier, then to the
  one corporation still active, else to nobody. This is how an amalgamated
  predecessor loses to its successor: Wolseley's LEI names the amalgamated
  corporation, so it gets no Québec card, which is correct.
- **Built at index time (D4)**, against the `corporations-canada-index`
  asset, as `federal_bridge(corp_id, neq, tier, federal_date, date_kind)`.
  That's 296,441 corporations on 15 Dec 2026, and the workflow refuses fewer
  than 250,000. An index built without `--corporations-canada` has no table,
  and `federal_bridge()` answers None.
- **The dispatch key is `CA-CORP:<n>`** (`FEDERAL_KEY_PREFIX`), never a NEQ,
  for `req_quebec` and `seao_quebec` alike (D3), so a re-fetch resolves the
  bridge again and keeps the caveat. `ctx.derived["ca_qc_neq"]` carries it,
  as `ca_corp_id` carries `BN…`.
- **Measured on 15 Dec 2026** against the 3,070 ISSUED RA000072 LEIs: 1,588
  Québec register cards, 265 SEAO cards (12,469 awards), and 3 bridged
  enterprises whose name disagrees with GLEIF's (no card). No NEQ is claimed
  by two LEIs.
