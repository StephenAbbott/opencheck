# Development notes: Bulgaria CAIS EOP public contracts

## Bulgaria's public contracts are a weekly index of CAIS EOP's open data (the Bulgaria PPA ticket, 14 Dec 2026)

`sources/bg_ppa.py`, `scripts/build_bg_ppa_index.py`,
`.github/workflows/refresh-bg-ppa-index.yml`, `map_bg_ppa` in
`bods/mappers/bulgaria.py`, `BgPpaContractsList` in
`components/cdd/SourceBucketCard.tsx`. Contracts won, never ownership: the
Compras.gov.br shape. Decisions A–D are on the Notion ticket ("Bulgaria Public
Procurement Agency (PPA) – OCDS contracts via the OCP Data Registry"). Things
that will be re-derived otherwise:

- **Read the agency's own store, not the OCP registry.** The registry copy
  (publication 162) is OCDS only, from 2026, retrieved monthly. The agency
  publishes to `https://storage.eop.bg/open-data-<period>/`, one bucket per
  day (`YYYY-MM-DD`), month (`YYYY-MM`) and year (`YYYY`), with a public
  listing. Each holds JSON files for contracts (`договори`), procurements
  (`поръчки`) and annexes (`анекси`), and from 2026 an OCDS release package.
  The builder finds a file by that word in the listing, never by its full
  name. It answers from cloud hosts with no Bulgarian address (unlike
  data.egov.bg for `bg_tr`).
- **Two formats, split by publication day.** JSON contracts published before
  `OCDS_FROM` (2026-01-01), OCDS from it. The JSON `contractNumber` is the OCDS
  `contracts[].id` (137 of 137 on 10 Dec 2026), so a later OCDS amendment
  replaces the JSON row. The 2026 JSON files exist too but name fewer
  suppliers than the OCDS (5,583 against 6,256 ЕИКs), so they are not read.
- **CC0, from the agency itself.** The JSON publishing rules (v1.1, 1 Dec 2026,
  § 6, a scanned PDF) and the OCDS rules (v1.2, § 7) both say CC0-1.0, and
  every OCDS package's `license` is cc-zero. The JSON files cover everything
  since 1 January 2020 and were regenerated on 29 Nov 2026.
- **Only a valid ЕИК joins.** The OCDS labels every supplier identifier
  `BG-EIK`: foreign numbers, placeholders and consortia included. A supplier
  is read on nine digits with the ЕИК check digit (`bg_tr.eik_check_digit`) or
  a 13-digit BULSTAT branch code reduced to its root, and an OCDS supplier with
  an address outside Bulgaria is not read.
- **People are never stored (decision A).** A person's OCDS identifier is
  "не се публикува" but their name, street address and email are published;
  the JSON files hold ten-digit numbers, some of which pass the ЕГН checksum.
  No supplier name, address or contact point is stored, ten-digit numbers are
  never read and are removed from titles. ЕТ sole traders with an ЕИК are read.
- **Values per currency.** BGN until 2025, EUR from 2026. Totals are per
  currency and never added; the fixed rate (1.95583) ranks the largest
  contracts and nothing else. A shared contract counts its whole value for
  each supplier and the card says so.
- **Framework agreements are counted, never summed or ranked.** A JSON row
  with `isFrameworkAgreement` "Да" carries the agreement's ceiling, not money
  committed: one BGN 2.56bn agreement shared by 16 suppliers made each of them
  a top supplier. They count as contracts and are labelled on the card, but
  stay out of the value totals and the largest list. The OCDS has no
  framework flag, so 2026 rows are taken as they come.
- **A signing day after its publication day is not believed.** One real row
  says 2029-05-14; `parse_day` reads it, and the builder falls back to the
  publication day so `data_to` and "latest" stay honest.
- **Link:** `https://app.eop.bg/today/<tenderId>` is the procurement's public
  page (checked on 280588); the JSON `tenderId` and OCDS `tender.id` are the
  same number.
- Measured on 14 Dec 2026: 310 of 3,727 ISSUED Bulgarian LEIs are suppliers
  (193 from the 2026 OCDS alone). The weekly build fetches about 1.5 GB at
  roughly 1 MB/s (27 minutes). The full build gave 15,219 suppliers and
  202,310 contracts (164,204 JSON, 38,106 OCDS) in a 24 MB SQLite file, and
  325 ISSUED Bulgarian LEIs reach the card.
- **A refused day is left out, a refused month is not** (24 Dec 2026). The
  agency's bucket for 17 December 2026 answered 403 AccessDenied, listing and
  files, while every other day opened, and the weekly build stopped on it. The
  builder now leaves out up to two refused days (`MAX_REFUSED_DAYS`), with a
  warning on the run and the days in the index's `meta.refused_days`. More
  than two, or any refused month or year, still stops it: that looks like a
  block on us, and the published index is better left alone. Each build is a
  full rebuild, so the day is read once its bucket or its month's opens.
