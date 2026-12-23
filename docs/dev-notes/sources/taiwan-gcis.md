# Development notes: taiwan gcis

<!-- Moved from CLAUDE.md on 10 Dec 2026, unchanged. Where a section says "below" or "above", the section it means may now be in another file under docs/dev-notes/: CLAUDE.md lists every section title by file. -->

## Taiwan is a live read of the MOEA GCIS open data (the Taiwan GCIS ticket, 29 Oct 2026)

`sources/gcis_taiwan.py`, `bods/mappers/taiwan.py`, `finding_gcis_taiwan`,
`_bh_gcis_taiwan`. Measured against all 504 ISSUED `RA000551` LEIs on
29 Oct 2026; Stephen's decisions A–H are on the Notion ticket. Things that
will be re-derived otherwise:

- **Two reads per lookup, a third on a miss.** 公司登記基本資料-應用一
  (`5F64D864-…`) and 公司登記董監事資料集 (`4E5F7653-…`) in parallel; only
  when the company read is empty does 統編查是否為公司、分公司及商業
  (`673F0FC0-…`) say what the number is (a branch, a sole-trader business, a
  limited partnership on a separate register) for the note card. **No record
  is HTTP 200 with an empty body** — not `[]` — and a malformed number gets
  the same answer, so `normalise_ubn` checks the check digit before anything
  is sent. No bulk directors file exists (the 566-item catalogue has none), so
  there is no index tier.
- **The platform refuses in Chinese on a 200**: 非授權介接之IP (the caller's
  IP is not on its whitelist), 超出… / 介接服務達上限 (per-user or platform
  caps). Each is a degradation, never cached, and the detail never quotes the
  body (it can carry the IP). The developer guide asks API users to file a
  使用告知書 to opendata.gcis@gmail.com and whitelists the IP; not enforced on
  29 Oct 2026. Pacing: `host_throttle` `GCIS_TAIWAN_HOST`, 60/min.
- **TLS on Python 3.13**: the TWCA chain has an intermediate with no Subject
  Key Identifier, which `VERIFY_X509_STRICT` (3.13's default) refuses.
  `gcis_ssl_context()` is httpx's default context with that one flag cleared,
  passed as `build_client(verify=…)` — the only caller that passes it
  (`test_the_relaxed_context_is_used_for_gcis_and_nowhere_else`). Production
  is 3.11, which accepts the chain anyway.
- **The holding is ownership data in two units** (Company Act art. 393 makes
  it public): a share count for a 股份有限公司 (denominator `Equity_Amt`,
  the issued shares — returned but absent from the Swagger schema) and a
  capital contribution in NT$ for a 有限公司 (denominator
  `Capital_Stock_Amount`). It is a `shareholding` with a percentage OpenCheck
  computes and annotates (decision A); none when there is no denominator (a
  foreign company's Taiwan registration) or the filed holdings exceed it.
  Always "directors' and supervisors' holdings", never "the shareholders" or
  ownership; `beneficialOwnershipOrControl` is never set.
- **`Juristic_Person_Name` set = the legal person holds the seat** (62% of
  rows). Decision B: an entity statement (`legalEntity`, jurisdiction only from
  a nationality prefix such as 丹麥商) with one interest per seat and **one**
  shareholding — the register repeats its holding on every representative's
  row, so `tw_holders` takes the largest reading, never a sum. Each
  representative is a person with one officer-marked interest naming the
  legal person. Supervisors (監察人), a foreign company's representative in
  Taiwan and its litigation agent are officer-marked `otherInfluenceOrControl`,
  never `boardMember` (decision C). State holders stay `legalEntity`
  (decision E, the Phase 240 rule).
- **Names**: the register publishes Chinese only, and GLEIF's English and
  pinyin names stay on GLEIF's own statement (the two merge on `TW-CR`). Name
  search converts simplified to traditional, but OpenCC writes 台 as 臺 under
  every profile while the register uses both (台灣積體電路製造, 臺北市政府):
  `search_spellings` keeps the query's 台 and tries 臺 second. **No name gate**
  on the UBN join (decision H).
- **Dates are ROC calendar** `YYYMMDD` (+1911). `Change_Of_Approval_Data` is
  the statements' `statementDate` (a record-level last change, Phase 315).
- Status: the 33 wordings of `/od/cmpStatusCodeData` plus 核准登記 (foreign
  companies' registrations, missing from the table); a dissolution,
  revocation or bankruptcy is pending (the liquidation follows), a completed
  liquidation, merger or division is terminal. A test pins the 33.
- **A vacant seat (缺額) is no one** (the vacant-seat ticket, 11 Nov 2026).
  `tw_vacant_seat` decides it (缺額 in any brackets, plus 出缺 / 懸缺 / 從缺 /
  空缺): no party, no relationship, no holding; a `commenting` note on the
  company lists the vacant seats and the finding says "N seats vacant". A
  legal person's row with a vacant representative keeps the legal person's
  seat and draws no representative.
- **Not in v1**: key managers (經理人, in no open API), branch records, limited
  partnerships and History.
- **A legal-person holder's UBN (the Taiwan GCIS v2 ticket, 4 Nov 2026).**
  `_resolve_holders` in the adapter, `tw_resolved_holder` /
  `tw_holder_ubn_note` in the mapper. The keyword dataset (`6BBA2268-…`) has
  **no exact operator** — `like` and `eq` on `Company_Name` are both a token
  search (`eq 台灣積體電路` returns TSMC) — answers nothing without a
  `Company_Status` filter (`ne` is ignored), folds width and case but not
  台/臺, breaks on a space in the value, and cuts answers at `$top`. So the
  match is ours: `fold_name` (NFKC, casefold, whitespace, 臺→台) equal on
  the rows returned. Stephen's decisions: only a name ending 公司, with no
  whitespace and no foreign prefix, is sent (`holder_is_resolvable` — state
  bodies, funds and foundations never end 公司, so the Phase 240 rule holds
  by construction; decision D keeps out even a foreign registration written
  in Chinese); live companies (status 01) only (C); several matches are
  refused silently (A); a search that did not answer, a `$top` answer, the
  15-holder cap (`HOLDER_RESOLVE_CAP`) or the 12 s phase budget
  (`HOLDER_PHASE_BUDGET_S`, so a slow search never costs the company card)
  is `not_read` and **one** `source_read` degradation for the lot (B, via
  `_query(record=False)`); the finding is unchanged (E). Cached per folded
  name for 7 days (`gcis_taiwan/holder-ubn-v1/…`); a definitive none is
  `put_absent`; `not_read` is never cached. The holder gets `TW-CR`, TW
  jurisdiction and a `transformation` note on `/recordDetails/identifiers/0`;
  its `recordId` does not move, and the company's own number is refused.
  Measured over the 503 ISSUED RA000551 LEIs: 563 holders, 365 resolve, 0
  several, 42 none, 156 foreign. `TW_FOREIGN_PREFIXES` gained 荷商,
  英屬安吉拉商 and 英屬蓋曼群島商 / 蓋曼群島商, spellings the register files.
- **A company can sit in its own name (the companies-as-people ticket,
  23 Dec 2026).** `Person_Name` is then the company and
  `Juristic_Person_Name` is empty (three directors of `984500654668B495BD74`).
  `tw_legal_person` decides it from the name's legal form: an entity with the
  seat and the holding, no representative, counted as a legal person in the
  finding and sent to the UBN search like any other. The rule is in
  `docs/dev-notes/bods-identity.md`, "A company named as an officer is an
  entity".
