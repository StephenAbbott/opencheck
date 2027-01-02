# Attributions

OpenCheck retrieves data from the open data sources listed below. Each source has its own license. When OpenCheck presents data in the UI it attributes it to the originating source; when it exports data it writes a `LICENSE_NOTICE.md` listing every source that contributed to the export.

OpenCheck's own source code is MIT-licensed (see [`LICENSE`](LICENSE)).

## GLEIF — Global Legal Entity Identifier Foundation

- **Data:** LEI-CDF (Level 1) entity records; RR-CDF (Level 2) relationship records and reporting exceptions
- **API:** <https://api.gleif.org/>
- **License:** [CC0 1.0 Universal](https://creativecommons.org/publicdomain/zero/1.0/)
- **Attribution:** "Contains LEI data from GLEIF, available under CC0 1.0."

## UK Companies House

- **Data:** company profiles, officers, Persons with Significant Control (PSC)
- **API:** <https://developer-specs.company-information.service.gov.uk/companies-house-public-data-api/reference>
- **License:** [Crown copyright](https://www.gov.uk/government/publications/companies-house-accreditation-to-information-fair-traders-scheme/public-task-copyright-and-crown-copyright). The register is not under the Open Government Licence, which covers only the material Companies House produces itself (section 2.1 of that page). Register information is made available by approvals under section 47 of the Copyright, Designs and Patents Act 1988 and Schedule 1 of SI 1997/3032 (section 2.2). Users take their own advice on third-party copyright and cannot reproduce the Crown insignia (section 3).
- **Attribution:** "Crown copyright, Companies House. Companies House imposes no rules or requirements on how the information on the public register is used."
- **Entry point:** `gb_coh` derived from GLEIF `registeredAs` field
- **Bulk:** the daily [PSC snapshot](https://download.companieshouse.gov.uk/en_pscdata.html) seeds OpenCheck's local PSC graph (`psc_graph.sqlite`, Phase 186), republished as the `psc-graph-latest` release asset under the same terms.

## Brønnøysundregistrene — Norwegian Register Centre (Brreg)

- **Data:** company profiles and role-holders (board members, daily managers, contact persons, and other officers) from the Enhetsregisteret (Central Coordinating Register for Legal Entities)
- **API:** <https://data.brreg.no/enhetsregisteret/api/docs>
- **License:** [NLOD 2.0 — Norwegian Licence for Open Government Data](https://data.norge.no/nlod/en/2.0)
- **Attribution:** "Contains data from Brønnøysundregistrene via the Enhetsregisteret, licensed under NLOD 2.0."
- **Entry point:** `no_orgnr` (9-digit organisation number) derived from GLEIF RA code `RA000472`
- **Note:** Beneficial ownership data (reelle rettighetshavere) is restricted to users in Norway with legitimate interest and is not available via the public API.
- **Annual accounts:** facts about the latest filed annual accounts (period, journal number, group accounts, audit opt-out, currency, accounting rules) and a link to the register's PDF copy, from the Regnskapsregisteret (Register of Company Accounts) open API, <https://data.brreg.no/regnskapsregisteret/regnskap/v3/api-docs>, opened to everyone on 1 October 2026. Brreg publishes its open datasets under NLOD. OpenCheck does not republish the figures.

## Companies Registration Office Ireland (CRO)

- **Data:** company profiles (name, status, type, registration date, address, NACE code) from the CRO Open Data Portal
- **Portal:** <https://opendata.cro.ie/>
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains data from the Companies Registration Office of Ireland, available under CC BY 4.0 via the CRO Open Data Portal (opendata.cro.ie)."
- **Entry point:** `ie_crn` (company registration number) derived from GLEIF RA code `RA000402`
- **Note:** Officer and director data is not available from the Open Data Portal tier. The CRO Open Services API (`services.cro.ie/cws`) provides richer data including officers, but requires an API key issued by the CRO.

## Australian Business Register — ABN Lookup (Australia)

- **Data:** ABN, ACN, entity name and type, ABN/GST status, registered state and postcode, and business (trading) names, via the ABN Lookup JSON web services (updated hourly from the ABR).
- **Portal / API:** <https://abr.business.gov.au/> · dataset: <https://data.gov.au/data/dataset/abn-lookup-web-services>
- **License:** [CC BY 3.0 AU](https://creativecommons.org/licenses/by/3.0/au/)
- **Attribution:** "Contains data sourced from the Australian Business Register (ABR), used under CC BY 3.0 AU. The Australian Taxation Office does not endorse OpenCheck or this use."
- **Entry point:** `au_acn` (9-digit ACN) from GLEIF RA code `RA000014` (ASIC), or `au_abn` (11-digit ABN) from `RA000013` (ABR/ATO)
- **Note:** Entity-level firmographic data only — no officers or beneficial owners. Requires a free GUID (`ABN_GUID`) from the ABR web-service registration.

## ASIC company register (Australia)

- **Data:** every company ASIC has registered (current, and deregistered within the last year): name, ACN (an ARBN for a foreign company or registrable body), type, class and sub-class, status, registration and deregistration dates, the state it was first registered in before 1991, its ABN and its former names; plus ASIC's register of banned and disqualified organisations. No officers, shareholders or beneficial owners.
- **Portal:** <https://data.gov.au/data/dataset/asic-companies> · <https://data.gov.au/data/dataset/asic-banned-disqualified-org>
- **Access:** the weekly open extract (a zipped tab-separated file) and the banned-organisations file, built into a SQLite index by `scripts/build_asic_companies_index.py` weekly on GitHub Actions (`refresh-asic-companies-index.yml`), shipped as the `asic-companies-index` release asset and downloaded by the backend at boot.
- **License:** [CC BY 3.0 AU](https://creativecommons.org/licenses/by/3.0/au/)
- **Attribution:** "Contains data from the Australian Securities and Investments Commission (ASIC) Company and Banned and Disqualified Organisations datasets, data.gov.au, used under CC BY 3.0 AU. ASIC does not endorse OpenCheck or this use."
- **Entry point:** `au_acn` (9-digit ACN) from GLEIF RA code `RA000014` (ASIC).
- **Note:** Business names, banned persons, auditors and financial advisers are deliberately not read. A trust GLEIF files under its trustee company's ACN is a note card, not the trustee's record.

## ЄДР — Unified State Register of Legal Entities, Individual Entrepreneurs and Public Organisations (Ukraine)

- **Data:** legal entities with their founders (and each founder's hryvnia holding), heads and signatories, governing-body members, the executive authority above a state enterprise, and — unusually for a commercial register — **beneficial owners**: 533,958 entities carry a named ultimate beneficial owner, and a further 117,266 record the register's own stated reason for the absence of one.
- **Portal:** <https://data.gov.ua/dataset/a1799820-195b-4982-8141-6e84f58103e7>. Public search UI: <https://usr.minjust.gov.ua/content/free-search>
- **Access:** Bulk download only — there is no government API for the ЄДР. The weekly `UO.zip` (328 MB compressed, 3.16 GB of windows-1251 XML, 2,017,706 entities) is built into a local SQLite index by `scripts/refresh_edr_ukraine_index.sh` on a home connection (data.gov.ua refuses the download from datacentre addresses) and shipped as the `edr-ukraine-index` release asset, which production downloads at boot.
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains information from the Unified State Register of Legal Entities, Individual Entrepreneurs and Public Organisations, published by the Ministry of Justice of Ukraine on data.gov.ua under a Creative Commons Attribution 4.0 licence."
- **Entry point:** `ua_edrpou` (8-digit EDRPOU code) derived from GLEIF RA codes `RA000567` (ЄДР), `RA001026` (National Securities and Stock Market Commission) and `RA001027` (National Bank of Ukraine) — all three carry the EDRPOU in `registeredAs`.
- **Note:** Open data from the ЄДР was suspended after the full-scale invasion in February 2022 and restored on 19 January 2026 under Law 4576-IX, which also withholds precise locations, addresses and KVED activity codes for the duration of martial law and one year afterwards. Those fields are withheld by the publisher, and OpenCheck does not reconstruct them from older copies of this register or from any other source.

## AJPES — Slovenian Business Register (Poslovni register Slovenije)

- **Data:** every unit on the register: ten-digit registration number (matična številka), full name, legal form, registering authority and registered address. A natural person's street and house number (a sole trader's home, usually) are not kept, nor the house identifier (`HSEID`). No status, dates, officers, members or beneficial owners are published.
- **Portal:** <https://podatki.gov.si/dataset/poslovni-register-slovenije> (updated fortnightly). Public search UI: <https://www.ajpes.si/prs/>
- **Access:** one CSV (`opsiprs.csv`, UTF-16). podatki.gov.si answers HTTP 407 to every client that is not a browser, so the file is saved from a browser and built into a SQLite index by `scripts/refresh_si_prs_index.sh`, shipped as the `si-prs-index` release asset and downloaded by the backend at boot.
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- **Attribution:** "Contains information from the Slovenian Business Register (Poslovni register Slovenije), AJPES, published on podatki.gov.si under CC BY 4.0."
- **Entry point:** `si_maticna` (ten-digit registration number) derived from GLEIF RA code `RA000529`.

## National Tax Agency — Corporate Number Publication Site (国税庁法人番号公表サイト, Japan)

- **Data:** every body with a corporate number (法人番号): name, kind of body (法人種別), head-office address and postcode, the English name a body registered, the date and cause when its registration record closed, and a merger's successor. Closed records are kept. No officers, shareholders or beneficial owners are published.
- **Portal:** <https://www.houjin-bangou.nta.go.jp/> (nationwide file updated monthly; Web-API v4 by application).
- **Access:** the monthly nationwide file (`00_zenkoku_all_YYYYMMDD`, Unicode CSV), whose OpenPGP signature is checked against the NTA's key (`backend/scripts/nta_japan_signing_key.asc`), built into a SQLite index by `.github/workflows/refresh-nta-japan-index.yml`, shipped as the `nta-japan-index` release asset and downloaded by the backend at boot. With `NTA_JAPAN_APP_ID` set, the Web-API reads a number the index lacks, and the History tab reads the number's change history (`history=1`) when it is opened; the notice below is shown there too.
- **License:** [Public Data License 1.0](https://www.digital.go.jp/resources/open_data/public_data_license_v1.0) (compatible with CC BY 4.0).
- **Attribution:** "Source: National Tax Agency Corporate Number Publication Site (国税庁法人番号公表サイト)." When the Web-API is used, the NTA's required notice is added in its own words: 「このサービスは、国税庁法人番号システムWeb-API機能を利用して取得した情報をもとに作成しているが、サービスの内容は国税庁によって保証されたものではない。」 (this service uses information obtained through the NTA's Corporate Number System Web-API; its content is not guaranteed by the NTA).
- **Entry point:** `jp_jcn` (13-digit corporate number) derived from GLEIF RA codes `RA000412` (the 12-digit registration number, converted) and `RA001075`.

## Israel Corporations Authority (רשות התאגידים) — registers of companies and partnerships

- **Data:** every company and partnership on the Registrar of Companies and the Registrar of Partnerships: number, Hebrew and English names, type, status and sub-status, incorporation date and registered address; for a company also the government-company flag, the limitation, the violating-company mark and the last annual report filed. No directors, shareholders or partners are published. The care-of field (`אצל`), the company's purpose and its description are not read.
- **Portal:** <https://data.gov.il/dataset/ica_companies> and <https://data.gov.il/dataset/ica_partnerships> (updated daily). Public search UI: <https://ica.justice.gov.il/GenericCorporarionInfo/SearchCorporation?unit=8>
- **Access:** the CKAN datastore API (`datastore_search`), paged 32,000 rows at a time — the CSV download answers 403 to datacentre addresses. Built into a SQLite index by `scripts/build_ica_israel_index.py`, daily on GitHub Actions (`refresh-ica-israel-index.yml`), shipped as the `ica-israel-index` release asset and downloaded by the backend at boot.
- **License:** companies — data.gov.il "Other (Open)": free use, including commercial, citing data.gov.il, the dataset and its update date; partnerships — [CC BY](https://creativecommons.org/licenses/by/4.0/).
- **Attribution:** "Contains information from the Israel Corporations Authority (רשות התאגידים) — the companies and partnerships databases (מאגר חברות, מאגר שותפויות), published on data.gov.il."
- **Entry point:** `il_roc` (9-digit corporate number) derived from GLEIF RA code `RA000406`; companies and partnerships are both filed under it.
- **Change log:** the `ica-changes` dataset (<https://data.gov.il/dataset/ica-changes>, [CC BY](https://creativecommons.org/licenses/by/4.0/)) — one year of the requests the Authority registered for each corporation: the request type and the day, never the parties or the new values. Read into the same index for the History tab and the watchlist, with older rows kept from build to build. Attribution: "Contains information from the Israel Corporations Authority's change log (שינויים בתאגידים), published on data.gov.il."

## Argentina — Registro Nacional de Sociedades and Inspección General de Justicia

- **Data:** the Registro Nacional de Sociedades (every legal person with a CUIT that registered with ARCA: name, legal form, founding-contract date, legal and fiscal addresses, activities) and the Inspección General de Justicia's entity file for the City of Buenos Aires (entry number, form, removal from the register and its reason, addresses, balance sheets and assemblies filed). The IGJ file also names the people in each entity's filings; OpenCheck reads that file only to count rows, and never stores a name, document number or gender. Natural-person entries (sole traders, brokers) are left out. The RNS's separate list of non-profit associations is not read.
- **Portal:** <https://datos.jus.gob.ar/dataset/registro-nacional-de-sociedades> and <https://datos.jus.gob.ar/dataset/entidades-constituidas-en-la-inspeccion-general-de-justicia-igj> (Ministerio de Justicia de la Nación).
- **Access:** the two ZIPs, found through the portal's CKAN API, built into a SQLite index by `scripts/build_ar_sociedades_index.py` on GitHub Actions (`refresh-ar-sociedades-index.yml`, weekly, skipped when neither file changed), shipped as the `ar-sociedades-index` release asset and downloaded by the backend at boot.
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains information from the Registro Nacional de Sociedades and the Inspección General de Justicia, published by the Ministerio de Justicia de la Nación on datos.jus.gob.ar under a Creative Commons Attribution 4.0 licence."
- **Entry point:** `ar_cuit` (11-digit CUIT with its check digit) derived from GLEIF RA codes `RA000009` (ARCA), `RA000010` (RNS) and `RA000800` (CNV); an IGJ entry number filed under `RA000010` is read too, and used only when the IGJ's name agrees with GLEIF's.

## BORME — Boletín Oficial del Registro Mercantil (Spain)

- **Data:** Section A acts (*actos inscritos*) published since 1 January 2020: the register sheet, company name and renames, formation, registered office, appointments and removals of administrators, board members and liquidators, the sole shareholder of a single-member company, dissolution and extinction. Attorneys (*apoderados*), auditors, "Otros conceptos" and other free text are not read, and every DNI/NIE-shaped number is removed before anything is stored.
- **Portal:** <https://www.boe.es/diario_borme/> · open-data API <https://www.boe.es/datosabiertos/api/api.php> (no key)
- **Access:** `scripts/build_borme_index.py` reads each day's summary and province files from the BOE API into a SQLite index, extended on weekdays on GitHub Actions (`refresh-borme-index.yml`), shipped as the `borme-index` release asset and downloaded by the backend at boot.
- **License:** the BOE's reuse conditions — Resolución de 27 de junio de 2024 (BOE-A-2024-13134), <https://www.boe.es/buscar/doc.php?id=BOE-A-2024-13134>: reuse for any purpose, commercial included, citing the source and not altering the meaning; only the signed PDF in BORME is official.
- **Attribution:** "Basado en datos de la Agencia Estatal Boletín Oficial del Estado." OpenCheck's reading of the acts; the BOE does not sponsor this reuse.
- **Entry point:** GLEIF's registration under `RA000533`, `RA000780` or `RA000535` (never `RA000534`); the company is found by GLEIF's legal name, because BORME prints no number GLEIF files. A name two register sheets carry at the same time is refused.

## DRCOR — Department of Registrar of Companies and Intellectual Property (Cyprus)

- **Data:** organisations, registered office addresses, and officials (directors/secretaries) from the *Register of Registered Companies, Commercial Names and Cooperatives in Cyprus*. No shareholder/ownership data is published.
- **Portal:** <https://data.gov.cy/> (High-Value Dataset, three monthly CSVs). Public search UI: <https://efiling.drcor.mcit.gov.cy/DrcorPublic/SearchForm.aspx>
- **Access:** Bulk CSV download only — data.gov.cy exposes no working datastore query API for these resources (`/api/1/datastore/query` returns HTTP 404). The three CSVs are built into a SQLite index by `scripts/build_cyprus_drcor_index.py`, monthly on GitHub Actions (`refresh-cyprus-drcor-index.yml`), shipped as the `cyprus-drcor-index` release asset and downloaded by the backend at boot.
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains information from the Department of Registrar of Companies and Intellectual Property (Republic of Cyprus), published on data.gov.cy under CC BY 4.0."
- **Entry point:** `cy_he` (HE registration number) derived from GLEIF RA code `RA000161`
- **Note:** The dataset refreshes monthly. The OpenSanctions-aggregated copy carries a CC BY-NC licence; this adapter draws from the original data.gov.cy distributions, which are CC BY 4.0 (commercial reuse permitted with attribution).

## Charity Commission for England and Wales — Register of Charities

- **Data:** the register of charities in England and Wales: name, number, type, status, registration and removal dates, company number, other names, asset transfers, published regulatory reports and current trustees (name, chair flag, appointment date). Contact details and financial figures are not carried.
- **Portal:** <https://register-of-charities.charitycommission.gov.uk/en/register/full-register-download>
- **Access:** the Commission's daily public extract (tab-separated text files on Azure blob storage), built into a SQLite index by `scripts/build_ccew_index.py` daily on GitHub Actions (`refresh-ccew-index.yml`), shipped as the `ccew-index` release asset and downloaded by the backend at boot.
- **License:** [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)
- **Attribution:** "Contains public sector information from the Register of Charities, Charity Commission for England and Wales, licensed under the Open Government Licence v3.0."
- **Entry point:** `gb_chc` (charity number) derived from GLEIF RA code `RA000589`, or a Companies House number crosswalked to its charity.

## Charity Commission for Northern Ireland — Register of Charities

- **Data:** the register of charities in Northern Ireland: name, number, other name, registration date, status, the annual return's state, the financial year end, the governing document's type and the town; and, from each looked-up charity's own register page, the trustees' names where the page publishes them and a removed charity's removal date. Addresses beyond the town, contact details, activity descriptions and financial figures are not carried.
- **Portal:** <https://www.charitycommissionni.org.uk/charity-search/>
- **Access:** the register search's whole-register CSV export, built into a SQLite index by `scripts/build_ccni_index.py` daily on GitHub Actions (`refresh-ccni-index.yml`), shipped as the `ccni-index` release asset and downloaded by the backend at boot; the charity's page is read live at lookup time and cached for a day.
- **License:** [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/), as stated on the OpenDataNI listing of the register.
- **Attribution:** "Contains public sector information from the Register of Charities, Charity Commission for Northern Ireland, licensed under the Open Government Licence v3.0."
- **Entry point:** `gb_nic` (charity number) derived from GLEIF RA code `RA000701`.

## HATVP — Répertoire des représentants d'intérêts (France)

- **Data:** France's register of interest representatives (lobbyists): for a company on it, its name, SIREN, category, the day it first appeared on the register and the day and reason it left, how many people it declares lobby for it, and its latest year's activity report (filed, filed as no activity, or recorded as not filed; the spend band and the number of activities); and, for any company, how many registrants still on the register name it as a current client. People's names, contact details, addresses, the activity sheets and earlier years are not carried. Context only: no risk signal is drawn from it.
- **Portal:** <https://www.hatvp.fr/le-repertoire/>
- **Access:** the HATVP's daily open data file (`agora_repertoire_opendata.json`), built into a SQLite index by `scripts/build_hatvp_lobbying_index.py` daily on GitHub Actions (`refresh-hatvp-lobbying-index.yml`), shipped as the `hatvp-lobbying-index` release asset and downloaded by the backend at boot.
- **License:** [Licence Ouverte / Open Licence 2.0](https://www.etalab.gouv.fr/licence-ouverte-open-licence/). The arrêté of 8 July 2014, art. 2, asks a reuser to state the source and the date of its last update: the attribution names the source and each statement carries the date of the file read.
- **Attribution:** "Répertoire des représentants d'intérêts, Haute Autorité pour la transparence de la vie publique (HATVP), Licence Ouverte / Open Licence 2.0."
- **Entry point:** `siren` derived from GLEIF RA codes `RA000189`, `RA000192`, `RA001129` (the key INPI's deriver builds).

## Money services business registry — FINTRAC (Canada)

- **Data:** FINTRAC's registry of money services businesses: for a registration that names a Canadian jurisdiction and an incorporation number, the business's legal and operating names, website, services, MSB registration number, status (registered, expired, ceased or revoked) and the dates of first approval, expiry, cessation and revocation, and the incorporation date. Business addresses are not carried, and registrations with no Canadian incorporation number (foreign MSBs, sole proprietorships, partnerships) are not indexed. A revocation is stated as context (the `REGULATORY_ACTION` context signal), never as a risk finding.
- **Portal:** <https://open.canada.ca/data/en/dataset/8beacccf-3b54-4d12-9cf7-24e2ada90a83>
- **Access:** FINTRAC's `reg-eng.xlsx`, built into a SQLite index by `scripts/build_fintrac_msb_index.py` weekly on GitHub Actions (`refresh-fintrac-msb-index.yml`), shipped as the `fintrac-msb-index` release asset and downloaded by the backend at boot.
- **License:** [Open Government Licence – Canada](https://open.canada.ca/en/open-government-licence-canada).
- **Attribution:** "Contains information licensed under the Open Government Licence – Canada: Money services business registry, Financial Transactions and Reports Analysis Centre of Canada (FINTRAC)."
- **Entry point:** `ca_corp_id` from GLEIF RA code `RA000072`, `ca_qc_neq` from `RA000081`, or `ca_prov_reg` from the other provinces' and territories' registration authorities (`RA000073`–`RA000085`).

## Grants and Contributions — Government of Canada proactive disclosure

- **Data:** the grants and contributions federal departments and agencies disclose: for a recipient that is a federal corporation or a charity, by the Business Number the department entered, each agreement's department, program, title, type, published value, start and end dates, and the names the recipient was entered under. Rows about individuals and sole proprietorships (recipient type P) are not carried. Context only: no risk signal is drawn from it.
- **Portal:** <https://open.canada.ca/data/en/dataset/432527ab-7aac-45b5-81d6-7597107a7013>
- **Access:** the dataset's `grants.csv` (regenerated daily), built with the `corporations_canada` index into a SQLite index by `scripts/build_grants_canada_index.py` monthly on GitHub Actions (`refresh-grants-canada-index.yml`), shipped as the `grants-canada-index` release asset and downloaded by the backend at boot.
- **License:** [Open Government Licence – Canada](https://open.canada.ca/en/open-government-licence-canada).
- **Attribution:** "Contains information licensed under the Open Government Licence – Canada: Proactive Disclosure - Grants and Contributions (open.canada.ca)."
- **Entry point:** the corporation number GLEIF files under RA code `RA000072` (the index holds each federal corporation's Business Number), or the Business Number filed under `RA001121` (the CRA's List of Charities), via `fetch_by_identifiers` (the SEAO shape).

## Registro Único de Audiencias de Gestión de Intereses (Argentina)

- **Data:** Argentina's register of meetings held at someone's request to influence a decision of a senior official of the national executive (Decreto 1172/2003): for a company represented at a meeting, its CUIT and the name it was entered under, and per meeting the day, the official's post and body and the stated reason. No person's name or document number is carried. Context only: no risk signal is drawn from it.
- **Portal:** <https://datos.mininterior.gob.ar/dataset/registro-unico-de-audiencias-de-gestion-de-intereses>
- **Access:** the Ministerio del Interior's yearly CSVs (2004 onward), built into a SQLite index by `scripts/build_audiencias_argentina_index.py` monthly on GitHub Actions (`refresh-audiencias-argentina-index.yml`), shipped as the `audiencias-argentina-index` release asset and downloaded by the backend at boot.
- **License:** [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/).
- **Attribution:** "Registro Único de Audiencias de Gestión de Intereses, Ministerio del Interior (datos.mininterior.gob.ar), CC BY 4.0."
- **Entry point:** `ar_cuit` derived from GLEIF RA codes `RA000009`, `RA000010`, `RA000800` (the key the Argentina register's deriver builds).

## PRH — Patentti- ja rekisterihallitus (Finnish Patent and Registration Office)

- **Data:** entity records for all organisations registered in Finland, via the YTJ (Yritys- ja yhteisötietojärjestelmä / Business Information System) Open Data API
- **API:** <https://avoindata.prh.fi/en/ytj/swagger-ui>
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains data from Patentti- ja rekisterihallitus (PRH) / Finnish Patent and Registration Office, via the YTJ Open Data API (avoindata.prh.fi), licensed under CC BY 4.0."
- **Entry point:** `fi_ytunnus` (Y-tunnus / Finnish Business ID, format `XXXXXXX-X`) derived from GLEIF RA code `RA000188`
- **Note:** Beneficial ownership and officer data are not publicly available from PRH. The paid Virre Information Service provides role-holder records; OpenCheck currently maps entity data only.

## UR — Latvian Register of Enterprises (Uzņēmumu reģistrs)

- **Data:** entity profiles, beneficial owner declarations, officers (executive/supervisory board members, liquidators, and other representatives), SIA shareholders (LLC share-register entries), and historical names — sourced from five open datasets published on Latvia's national open data portal (data.gov.lv) by the Register of Enterprises (UR)
- **Portal:** <https://data.gov.lv/dati/lv/organization/ur>
- **API:** CKAN Datastore API on data.gov.lv (`https://data.gov.lv/dati/api/3/action/`) — all five datasets are live-queryable row-by-row without downloading the bulk CSV files
- **Resource IDs:**
  - Business register: `25e80bf3-f107-4ab4-89ef-251b5b9374e9`
  - Beneficial owners: `20a9b26d-d056-4dbb-ae18-9ff23c87bdee`
  - Historical names: `ad772b8b-76e4-4334-83d9-3beadf513aa6`
  - Officers: `e665114a-73c2-4375-9470-55874b4cfa6b`
  - Members (SIA shareholders): `837b451a-4833-4fd1-bfdd-b45b35a994fd`
- **License:** Open Government Data (PSI Directive / Latvian Public Information Law)
- **Attribution:** "Contains data from the Latvian Register of Enterprises (UR), open data published on data.gov.lv."
- **Entry point:** `lv_regcode` (11-digit Latvian registration number) derived from GLEIF RA code `RA000423`
- **Note:** Latvia was the first country to publish its national beneficial ownership data in BODS format (BODS v0.2, 2021); that historical dataset is available at <https://data.gov.lv/dati/lv/dataset/plg-bods>. The current live datasets do not carry percentage thresholds for beneficial owners — they record the declared UBO without specifying the interest mechanism. Individual identity numbers are partially masked (`DDMMYY-*****`).

## Bulgaria — Commercial Register and Register of Non-Profit Legal Entities (Registry Agency)

- **Data:** for every company or non-profit with an entry made since 1 January 2021: name and transliteration, legal form, seat, capital, managers and representatives, boards, partners and their contributions, sole owners, procurators, liquidators, a branch's foreign trader, deletion, liquidation and insolvency entries, and beneficial owners (name, nationality, country of residence and the nature and extent of the control).
- **Source:** the daily XML files of the dataset "Търговски регистър - списък набори данни" on data.egov.bg (<https://data.egov.bg/data/view/2df0c2af-e769-4397-be33-fcbe269806f3>). The entries for 2008–2020 are listed there but hold no file, so a field not changed since 2021 is not in the open data.
- **How OpenCheck reads it:** every daily file is replayed in order into a SQLite index by `backend/scripts/build_bg_tr_index.py` and published as the `bg-tr-index` release asset (`scripts/refresh_bg_tr_index.sh`; data.egov.bg answers Bulgarian addresses only, so the refresh is run by hand). Each statement is dated by the latest entry the files hold.
- **Personal data:** a person's address, the register's hash of a personal number, a raw birth date and passport fields are dropped when the index is built and are never republished; a beneficial owner keeps a country of residence only.
- **License:** [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/)
- **Attribution (given though not required):** "Contains data from the Commercial Register and Register of Non-Profit Legal Entities, published by the Registry Agency of Bulgaria (Агенция по вписванията) on data.egov.bg under CC0."
- **Entry point:** `bg_eik` (9-digit ЕИК) derived from GLEIF RA codes `RA000065` (Commercial Register), `RA000730` (BULSTAT) and `RA000731` (register of public-benefit legal entities). `RA000066` (Financial Supervision Commission) files funds' codes and is not dispatched.

## JAR — Juridinių Asmenų Registras (Lithuanian Register of Legal Entities)

- **Data:** entity name, code, registered address, legal form, registration date, legal status and deregistration date for every entity registered or deregistered in Lithuania — from the open data published by Registrų centras (Centre of Registers). The register withholds the names of sole proprietorships and partnerships; for those OpenCheck shows the name GLEIF holds and says so.
- **Source:** the daily CC BY 4.0 files `JAR_IREGISTRUOTI.csv` and `JAR_ISREGISTRUOTI.csv` listed at <https://www.registrucentras.lt/atviri-duomenys-ir-statistika/jar-pirminiai-duomenys-raw-data> (fields `ja_kodas`, `ja_pavadinimas`, `adresas`, `ja_reg_data`, `form_kodas`, `form_pavadinimas`, `stat_kodas`, `stat_pavadinimas`, `stat_data_nuo` / `isreg_data`, `formavimo_data`)
- **How OpenCheck reads it (Phase 325):** re-keyed, unchanged, into a SQLite index by `backend/scripts/build_jar_lithuania_index.py`, rebuilt weekly off-datacentre (the files are behind a Cloudflare challenge datacentres receive) and published as the `jar-lithuania-index` release asset. Each statement is dated by the register's cut.
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains data from the Lithuanian Register of Legal Entities (JAR), published by Registrų centras, available under CC BY 4.0. Source: registrucentras.lt."
- **Entry point:** `lt_code` (9-digit Lithuanian entity code) derived from GLEIF RA code `RA000430` (Registrų centras)
- **Note on beneficial ownership:** Participant and shareholder data was formerly available via the JADIS open data system but is being migrated to JANGIS, a restricted sub-system accessible only to those with legitimate interest and not available as open data. This adapter covers entity data only; BO data is intentionally excluded.

## ARES — Administrativní registr ekonomických subjektů (Czechia)

- **Data:** entity name, IČO, address, legal form, registration status, shareholders (akcionáři / společníci), directors (statutární orgány), and share capital — sourced from the ARES REST API operated by the Czech Ministry of Finance. Aggregate data comes from the `/ekonomicke-subjekty/{ico}` endpoint; commercial-register (VR) data from `/ekonomicke-subjekty-vr/{ico}`.
- **API:** <https://ares.gov.cz/ekonomicke-subjekty-v-be/rest> — no authentication required
- **Open-data catalogue:** <https://data.mf.gov.cz/>
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains data from ARES (Administrativní registr ekonomických subjektů), published by the Ministry of Finance of Czechia (Ministerstvo financí ČR) under CC BY 4.0. Source: ares.gov.cz."
- **Entry point:** `cz_ico` (8-digit IČO, zero-padded) derived from GLEIF RA code `RA000163` (Obchodní rejstřík / Commercial Register, Ministry of Justice)
- **Note:** ARES aggregates data from multiple sub-registers: ROS (base register), VR (commercial register, Ministry of Justice), RES (statistical register), and RZP (trade licence register). Shareholder and director data is only available for entities registered in the VR; ARES returns 404 on the VR endpoint for entities not in the commercial register — handled gracefully. Beneficial ownership declarations are not available via the public API.

## Ariregister — Estonian e-Business Register

- **Data:** company profiles (name, registry code, legal form, VAT number, status, first entry date, address), the persons on the registry card (board members, procurists, liquidators, partners…), the register of shareholders with ownership percentages, and declared beneficial owners with their manner of control — from the e-Business Register (e-Äriregister) open-data files
- **Source:** the daily CC BY 4.0 files `ettevotja_rekvisiidid__lihtandmed.csv.zip`, `ettevotja_rekvisiidid__kaardile_kantud_isikud.json.zip`, `ettevotja_rekvisiidid__osanikud.json.zip`, `ettevotja_rekvisiidid__kasusaajad.json.zip` and `ettevotja_rekvisiidid__kandevalised_isikud.json.zip` listed at <https://avaandmed.ariregister.rik.ee/en/downloading-open-data> (terms: <https://avaandmed.ariregister.rik.ee/en/terms-service>)
- **How OpenCheck reads it (Phase 330):** re-keyed, unchanged, into a SQLite index by `backend/scripts/build_ariregister_index.py`, rebuilt daily by `.github/workflows/refresh-ariregister-index.yml` and published as the `ariregister-index` release asset, which the backend downloads at boot. Each statement is dated by the files' cut. The index carries no personal identification codes (the files stopped publishing them in November 2024) and none of the people's street or e-mail addresses the files hold; a natural person is identified only by the files' pseudonymous `isikukood_hash`, which OpenCheck publishes as an annotation, never as an identifier. For a company the files do not hold (one newer than the cut, or deleted — the files hold no deleted company) the public page `ariregister.rik.ee/eng/company/{code}` is read instead, with its personal identification codes stripped.
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Data from the Estonian e-Business Register (e-Äriregister), published by Riigi Digikeskus (Govtech Estonia), formerly the Centre of Registers and Information Systems (RIK), CC BY 4.0."
- **Entry point:** `ee_registry_code` (8-digit Estonian registry code) derived from GLEIF RA code `RA000181`; also the `EE-ARIREGISTER` register hop and `opencheck_register_lookup`
- **Note:** Estonia's switch to legitimate-interest access to beneficial-owner data was postponed on its 10 July 2026 start date; the `kasusaajad` file was still published daily on 13 October 2026. When it stops, the beneficial-owner list stops with it.

## INPI — Registre National des Entreprises (France)

- **Data:** company profiles and officers from the French national business registry (Registre National des Entreprises / RNE)
- **API:** <https://api.inpi.fr/> (Infogreffe / INPI RNE API)
- **License:** Open (PSI Directive / Licence Ouverte Etalab)
- **Attribution:** "Contains data from the Registre National des Entreprises (INPI / Infogreffe), open data."
- **Entry point:** `siren` (9-digit SIREN number) derived from GLEIF RA codes `RA000189` (Sirene), `RA000192` (Infogreffe / RCS) and `RA001129` (Registre national des entreprises, INPI — added in GLEIF RA list v1.9)

## Sirene and the Répertoire national des associations (France)

- **Data:** the legal unit (name, legal category, creation date, state, head-office address) from INSEE's Sirene register; for an association, its RNA record (declaration, publication and dissolution dates, public-utility recognition, purpose) from the Ministry of the Interior's monthly waldec file
- **API / files:** <https://api.insee.fr/api-sirene/3.11> (API Sirene, key required); RNA: <https://www.data.gouv.fr/fr/datasets/repertoire-national-des-associations/>; the RNA index also reads INSEE's StockUniteLegale file on data.gouv.fr to keep only associations a Sirene unit names
- **License:** Licence Ouverte / Open Licence 2.0 (Etalab), both
- **Attribution:** "Contains data from INSEE's Sirene register and the Répertoire national des associations (Ministère de l'Intérieur), Licence Ouverte 2.0."
- **Entry point:** `siren` derived from GLEIF RA codes `RA000189`, `RA000192` and `RA001129`; the `FR-INSEE` register hop when INPI holds no record
- **Note:** the RNA's management address (`adrg_*`, for most small associations the declarant's home) and director's title are never kept. Units INSEE does not publish (`statutDiffusionUniteLegale` `P`) are not shown.

## BODACC — Bulletin officiel des annonces civiles et commerciales (France)

- **Data:** the notices French registers and courts publish about a company — collective proceedings, conciliation, removals from the register, changes, sales of a business, accounts filed — read per SIREN for the History tab, the watchlist and the Sirene card's collective-procedure clause. No person is carried: sole traders, directors and liquidators named in a notice are dropped, and personal-bankruptcy and management-ban judgments are left out
- **API:** <https://bodacc-datadila.opendatasoft.com/explore/dataset/annonces-commerciales/> (opendatasoft Explore v2.1, keyless); notices link to <https://www.bodacc.fr/>
- **License:** Licence Ouverte / Open Licence 2.0 (Etalab)
- **Attribution:** "Contains notices from the BODACC (bodacc.fr), Direction de l'information légale et administrative (DILA), Licence Ouverte 2.0."
- **Entry point:** `siren` derived from GLEIF RA codes `RA000189`, `RA000192` and `RA001129`

## KvK — Kamer van Koophandel (Netherlands)

- **Data:** company details and authorised representatives from the Dutch Chamber of Commerce Handelsregister
- **API:** <https://developers.kvk.nl/>
- **License:** Open (PSI Directive / Dutch open data policy)
- **Attribution:** "Contains data from the Kamer van Koophandel (KvK) Handelsregister, open data."
- **Entry point:** `kvk_number` derived from GLEIF RA code `RA000463`

## Receita Federal — CNPJ register (Brazil)

- **Data:** company details plus the QSA (Quadro de Sócios e Administradores — partners and administrators) from the Receita Federal CNPJ open data. Mapped to a BODS entity statement plus person/entity + ownership-or-control statements for each partner. Partner names are public open data; CPF is masked at source and age is given only as a band.
- **APIs (key-less):** OpenCNPJ <https://opencnpj.org/> (primary), BrasilAPI <https://brasilapi.com.br/> (fallback)
- **License:** Brazilian public open data (Receita Federal do Brasil — Dados Públicos CNPJ)
- **Attribution:** "Contains data from the Receita Federal do Brasil CNPJ open data, served via OpenCNPJ (opencnpj.org) and BrasilAPI (brasilapi.com.br)."
- **Entry point:** `br_cnpj` (14-digit CNPJ) derived from GLEIF RA code `RA000681`
- **Note:** Owner-type qualifications (sócio / acionista / quotista / titular) map to `shareholding`; administrators/directors map to `seniorManagingOfficial`. Legal-entity (PJ) partners carry their own CNPJ as a cross-source identifier.

## Malta Business Registry (MBR)

- **Data:** core company details (name, status, legal form, registered office, area of activity, registration number and date) from the Malta Business Registry Open Data API. Entity data only — no officers, shareholders or beneficial owners.
- **API:** <https://openapi.baros.mbr.mt/swaggerui>
- **License:** CC BY 4.0 — <https://creativecommons.org/licenses/by/4.0/>
- **Attribution:** "Contains data from the Malta Business Registry, available under CC BY 4.0 via the MBR Open Data API (openapi.baros.mbr.mt)."
- **Entry point:** `mt_crn` (Maltese registration number, e.g. `C 113927`) derived from GLEIF RA code `RA000443`
- **Note:** No API key or registration required (EU High-Value Dataset under the Open Data Directive). The list endpoint is cursor-paginated with no name filter, so the source is entered via the LEI lookup flow rather than free-text search.

## Singapore ACRA — Accounting and Corporate Regulatory Authority

- **Data:** entity name and former names, entity and company type, status, incorporation date and registered address, from the *Entities Registered with ACRA* / *Entities Registered with Other UEN Issuance Agencies* (collection 1) and *ACRA Information on Corporate Entities* (collection 2) datasets. Entity data only — no officers, shareholders or beneficial owners.
- **API:** `datastore_search` on <https://data.gov.sg/collections/2/view> and <https://data.gov.sg/collections/1/view> — <https://guide.data.gov.sg/developer-guide/dataset-apis/search-and-filter-within-dataset>
- **License:** Singapore Open Data Licence version 1.0 — <https://data.gov.sg/open-data-licence> (commercial and non-commercial use; the licence grants no rights over personal data and none to downstream sub-licensees — anyone republishing an OpenCheck export needs their own grant from data.gov.sg)
- **Attribution:** "Contains information from ACRA Information on Corporate Entities and Entities Registered with ACRA accessed from data.gov.sg, which is made available under the terms of the Singapore Open Data Licence version 1.0 https://data.gov.sg/open-data-licence" — the date of access is each statement's `source.retrievedAt`.
- **Entry point:** `sg_uen` (Unique Entity Number) derived from GLEIF RA code `RA000523`; no name search
- **Note:** Works without an API key at 4 requests per 10 seconds; a free data.gov.sg developer key (`DATA_GOV_SG_API_KEY`, sent as `x-api-key`) raises that to 8. A wrong key is not rejected — it silently gets the keyless limit.

## Romania — ANAF (Agenția Națională de Administrare Fiscală)

- **Data:** taxpayer record for a Romanian fiscal code (CUI) — registered name, registered office and fiscal domicile, trade-register number, legal form and form of organisation, CAEN activity code, registration date, VAT registration and its periods, the inactive-taxpayer register (inactivation, reactivation and striking-off dates), split-VAT and RO e-Factura status. Entity data only — ANAF publishes no officers, shareholders or beneficial owners.
- **API:** `POST https://webservicesp.anaf.ro/api/PlatitorTvaRest/v9/tva` — keyless. Specification: <https://static.anaf.ro/static/10/Anaf/Informatii_R/Servicii_web/doc_WS_V9.txt>
- **License:** **none stated.** ANAF publishes no licence for this service. Its API terms of use (<https://static.anaf.ro/static/10/Anaf/termeni_conditii_API.pdf>) are addressed to software vendors integrating with ANAF and are silent on reuse, redistribution, caching and commercial use; they do not state whether they cover the keyless public services at all. They do expressly prohibit marketing software as "accredited by MF or ANAF" and using the Ministry of Finance's or ANAF's logos.
- **OpenCheck's position (recorded 14 September 2026):** this is treated as **public-register fact**, not as licensed data. OpenCheck cites ANAF as the source on every statement derived from it, caches only what a lookup needs, does **not** redistribute it in bulk, and does not describe itself as accredited by ANAF or by the Ministry of Finance. If ANAF publishes terms that say otherwise, this position changes.
- **Attribution:** "Contains information from the taxpayer registers published by the Agenția Națională de Administrare Fiscală (ANAF) through its public web service at webservicesp.anaf.ro." — the date of access is each statement's `source.retrievedAt`.
- **Entry point:** `ro_fiscal_or_reg_id` derived from GLEIF RA codes `RA000497` (ONRC Trade Register) and `RA000719` (Tax Payer Register, Ministry of Finance); no name search
- **Limits:** ANAF's own specification states a maximum of **100 fiscal codes per request** and **1 request per second**, and warns that attempts to overload the server will be acted on under the regulations in force. Both limits are enforced in the adapter.

## Romania — ONRC (Oficiul Național al Registrului Comerțului)

- **Data:** companies on the Romanian Trade Register — name, registration number in both of the register's formats, EUID, legal form, registered office, registration date and status — and their **legal representatives**, with the register's own role wording, place of birth and date of birth. No shareholders (*asociați*) and no beneficial owners: both are available only in ONRC's paid *certificat constatator*.
- **Source:** monthly bulk dump on <https://data.gov.ro/dataset?organization=onrc> (six `^`-delimited CSVs, about 1.6 GB). Resource identifiers change every month, so they are resolved through the CKAN `package_show` API rather than hardcoded.
- **License:** Creative Commons Attribution 4.0 — <https://creativecommons.org/licenses/by/4.0/>
- **Attribution:** "Contains information from the National Trade Register Office (Oficiul Național al Registrului Comerțului), published on data.gov.ro under a Creative Commons Attribution 4.0 licence."
- **Entry point:** `ro_fiscal_or_reg_id` derived from GLEIF RA codes `RA000497` (ONRC Trade Register) and `RA000719` (Tax Payer Register), shared with the ANAF adapter; a fiscal code or a registration number in either format
- **Personal data:** the representatives file publishes a **full date of birth** for about 87% of the 3.7M rows, and a place of birth for a similar share. ONRC publishes these openly under CC BY 4.0 and OpenCheck republishes the date at the precision filed, which is also what gives Romanian person matching a corroborating attribute. Sole-trader forms (PFA, II, PF, AF, IF) are excluded from the index entirely: they are natural persons trading under a business name, not entities.
- **Scope:** the shipped index is restricted to the companies in the **GLEIF Romanian LEI population** — 8,491 of the register's 2,855,557, because every OpenCheck lookup is anchored on an LEI and no other row can be reached. That is 4.3 MB rather than 1.2 GB. A company issued an LEI after the index was built falls back to a coverage note until the next monthly rebuild.
- **Note:** the register has no live API, so the source answers from a pre-built index and is announced only where one is configured. That same index is what lets the ANAF adapter reach most Romanian LEI holders, whose GLEIF records carry a trade-register number rather than a fiscal code.

## Serbia — APR (Agencija za privredne registre), Register of Business Entities

- **Data:** companies on the register of business entities (*Регистар привредних друштава*) that are active, in liquidation, in bankruptcy or in forced liquidation — business name, registration number (*matični broj*), municipality, status, founding date, legal form and activity code. Entity data only: no addresses finer than the municipality, no directors, members, shareholders or beneficial owners.
- **Source:** APR open-data API, <https://openapi.apr.gov.rs/api/opendata/companies> (monthly; catalogued on data.gov.rs and data.europa.eu as *АПИ за Регистар привредних друштава*, <https://data.europa.eu/data/datasets/68000c424d29e8a004f93e04>).
- **License:** Data License — Serbian Open Data Portal, **SODL 1.0** (<https://data.gov.rs/sr/terms>): reuse by any legal or natural person for commercial and non-commercial purposes, including copying, distribution, making available to third parties, adaptation and merging with other data, free of charge.
- **Attribution:** "Contains data from the Register of Business Entities published by the Agencija za privredne registre (Serbian Business Registers Agency) at https://openapi.apr.gov.rs/api/opendata/companies, under the Serbian Open Data Portal licence (SODL 1.0)." SODL asks for the download date as well: each record carries the register's cut date, and the index records when it was built.
- **Changes made:** OpenCheck adds a Serbian Latin transliteration of names filed in Cyrillic, and maps the register's status to a liveness class (active → live; liquidation, bankruptcy, forced liquidation → pending).
- **Entry point:** `rs_mb` derived from GLEIF RA code `RA000517` (Business Registers Agency); name search over the local index

## Washington, DC — DLCP (Department of Licensing and Consumer Protection), Corporations Division

- **Data:** companies registered with the DC Corporations Division — file number, entity status, locale, model type, business name and address, registered agent, effective date — with their **trade names** and the **owners and controllers** filed on the biennial report. The owner rows are a name and an address each; DLCP publishes no role, no percentage, no date and no identifier for them. These are **residence and business addresses of named individuals**, published by the District in full; OpenCheck repeats only the **country** of a person's address.
- **Source:** DLCP via opendata.dc.gov, one ArcGIS FeatureServer — <https://maps2.dcgis.dc.gov/dcgis/rest/services/DCGIS_DATA/Business_Licensing_and_Grants_WebMercator/FeatureServer> — Table 0 *Corporate Registration*, Table 1 *Trade Name*, Table 2 *Beneficial Owners* (reloaded daily; catalogued on data.gov as <https://catalog.data.gov/dataset/beneficial-owners> and <https://catalog.data.gov/dataset/corporate-registration>).
- **License:** **Creative Commons Attribution 4.0** (<https://creativecommons.org/licenses/by/4.0/>), as stated by data.gov for both datasets; publisher, City of Washington, DC. Commercial and non-commercial use with attribution.
- **Attribution:** "Corporate Registration, Trade Name and Beneficial Owners data © District of Columbia (Department of Licensing and Consumer Protection / Office of the Chief Technology Officer), via opendata.dc.gov, licensed under Creative Commons Attribution 4.0 https://creativecommons.org/licenses/by/4.0/" — the date of access is each statement's `source.retrievedAt`.
- **Changes made:** OpenCheck joins the three tables on the file number; classifies each owner row as a person or a legal entity from the legal form in its name, because DLCP publishes no owner type; cuts a person's address to its country, in the BODS and in the source rows it serves; splits the postcode and country out of a legal entity's address into the BODS fields the schema reserves for them; and maps the filing to a BODS interest of `unknownInterest` with `directOrIndirect: unknown` and no share, because the statute (D.C. Code § 29-102.11(a)(6)) covers direct and indirect holdings of a governance **or** distributional interest and the register publishes neither the role nor the percentage. **Nothing else in the register's own text is rewritten**, and no percentage or role is inferred.
- **Entry point:** `us_dc_file_number` derived from GLEIF RA code `RA000601` (DC Corporations Division); no name search

## New York — Department of State, Division of Corporations

- **Data:** every filing the Division of Corporations, State Records and Uniform Commercial Code holds for an entity — document type, filing and effective dates, entity type, the law filed under, jurisdiction of incorporation — with the entity's status after each filing, every name it has held, and the **chief executive officer** a corporation names on its biennial statement. New York has no beneficial ownership register; no shareholder or owner is published.
- **Source:** four weekly datasets on data.ny.gov (Socrata SODA 2.1), queried by DOS ID — *Corporations and Other Entities: All Filings* (<https://data.ny.gov/d/63wc-4exh>), *– Entity Status History* (<https://data.ny.gov/d/3gg2-jgnp>), *– Name Status History* (<https://data.ny.gov/d/ekwr-p59j>) and *– Address* (<https://data.ny.gov/d/2tms-hftb>, address types 3 and 4 only).
- **License:** **OPEN-NY Terms of Use** (last modified 8 March 2013, <https://data.ny.gov/download/77gx-ii52/application/pdf>): "So long as you are not doing anything malicious with NYS data, you may use it as you wish, subject to no other requirements." No attribution, share-alike or pre-approval is required; the licence is non-exclusive and revocable, and the State disclaims warranties and liability. DOS adds that the data "is not to be construed as an official record of the Department of State, nor is the presence of the entity in this data to be construed as the current legal status of the entity."
- **Attribution (given, not required):** "Corporations and Other Entities: All Filings, Entity Status History, Name Status History and Address datasets — New York State Department of State, Division of Corporations, State Records and Uniform Commercial Code, via data.ny.gov, used under the OPEN-NY Terms of Use."
- **Changes made:** OpenCheck reads the four datasets for one DOS ID and derives the current name, status, formation date and chief executive(s) from them. **Assumed-name filings are dropped** — they sit under a separate numbering that collides with DOS IDs. A title the filer appended to the CEO's name after a comma ("…, PRESIDENT") is removed. The CEO is carried by **name and role only**: the address DOS publishes beside it is not. Service-of-process and registered-agent addresses are not read.
- **Entry point:** `us_ny_dos_id` derived from GLEIF RA code `RA000628` (Corporation and Business Entity Database), whatever the entity's jurisdiction; no name search. Optional `SOCRATA_APP_TOKEN` lifts Socrata's shared per-IP throttle.

## Connecticut — Secretary of the State, Business Registry

- **Data:** the Business Master record of every business registered with the Connecticut Secretary of the State — business ID, name, type, status and sub-status, citizenship, place of formation, registration, began-transacting and dissolution dates, NAICS code and business address — with its **principals** (name and designation: director, officer, or none for an LLC's members and managers and a partnership's partners) and its recorded name changes. Connecticut has no beneficial ownership register; no shareholder or owner is published.
- **Source:** three datasets on data.ct.gov (Socrata SODA 2.1) — *Business Master* (<https://data.ct.gov/d/n7gp-d28j>), *Principals* (<https://data.ct.gov/d/ka36-64k6>) and *Name Change History* (<https://data.ct.gov/d/enwv-52we>), published by the Office of the Secretary of the State; and, for the History tab only, *Filing History* (<https://data.ct.gov/d/ah3s-bes7>).
- **License:** **Public Domain** on data.ct.gov for all three datasets. Business Master always was; the Office of the Secretary of the State set Principals and Name Change History to Public Domain on 20 Nov 2026, in answer to OpenCheck's request to confirm their reuse terms. Filing History carries no licence field; OpenCheck treats it as Public Domain like the other three (decided 20 Nov 2026). OpenCheck's licence row is `CT-Open-Data`.
- **Attribution (given, not required):** "Business Master, Principals, Name Change History and Filing History datasets — Connecticut Office of the Secretary of the State, via data.ct.gov."
- **Changes made:** OpenCheck selects named columns only — never a principal's residence or street address, e-mail or phone, the business e-mail or the mailing address, nor a filing's organizer or incorporator — and does not read the Agents dataset. On the History tab, annual reports are counted on one row and an amendment filed on the day of a recorded name change is folded into it. Repeated principal rows (the same person at two addresses) are merged and their designations combined; repeated name-change rows are kept once. A principal named with a legal-form token and no first or last name is mapped as a company. Dates are reformatted to ISO 8601.
- **Entry point:** `us_ct_business_id` derived from GLEIF RA code `RA000600` (Connecticut Secretary of the State), whatever the entity's jurisdiction; no name search. Optional `SOCRATA_APP_TOKEN` lifts Socrata's shared per-IP throttle.

## Colombia — RUES (Registro Único Empresarial y Social), Confecámaras

- **Data:** the basic record of every company, sole trader and non-profit registered with Colombia's 58 chambers of commerce — chamber and matrícula, name (razón social) and acronym (sigla), NIT and check digit, CIIU activity codes, registration, renewal and cancellation dates, legal organisation, status, and the legal representative's name and identity number. OpenCheck reads **legal persons only** and never the identity number. No shareholders or beneficial owners are published.
- **Source:** *Personas Naturales, Personas Jurídicas y Entidades Sin Ánimo de Lucro* on datos.gov.co (Socrata SODA 2.1, <https://www.datos.gov.co/d/c82u-588k>), published by Confecámaras, refreshed monthly.
- **License:** **Creative Commons Attribution-ShareAlike 4.0 International** (<https://creativecommons.org/licenses/by-sa/4.0/>). Commercial use is permitted with attribution; **material adapted from it must be shared under the same licence**, which OpenCheck's licence matrix and exports flag.
- **Attribution:** "Personas Naturales, Personas Jurídicas y Entidades Sin Ánimo de Lucro — Confecámaras, Registro Único Empresarial y Social (RUES), via datos.gov.co, licensed under CC BY-SA 4.0."
- **Changes made:** OpenCheck selects named columns only (never `num_identificacion_representante_legal` or a natural person's name columns), keeps legal-person rows, picks the current row among a company's matrículas, cuts the razón social where it starts listing alternative names (the full text is kept in an annotation), and maps the legal representative by name and role. Dates are reformatted to ISO 8601.
- **Entry point:** `co_rues` derived from GLEIF RA codes `RA000093`–`RA000150` and `RA000848` (a NIT with a valid DIAN check digit, or a matrícula that is then name-gated). Optional `SOCRATA_APP_TOKEN` lifts Socrata's shared per-IP throttle.

## Mongolia — General Authority for State Registration (Улсын бүртгэлийн ерөнхий газар)

- **Data:** Mongolia's legal-entity register — name, register number and state registration number, legal form, founding date, registered address and status — with each company's ultimate owners (эцсийн өмчлөгч), founders, shareholders and officers, active and ended. People are named and identified by the register's pseudonymous id; the national register number is replaced by a hash and no birth date or ID number is published.
- **Source:** the open data portal of the General Authority for State Registration, <https://opendata.burtgel.gov.mn/>, read through its keyless API (`/api/v1/entity`, `/api/v1/person`, `/api/v1/entities`); refreshed daily by the authority.
- **License:** **Creative Commons Attribution 4.0 International** (<https://creativecommons.org/licenses/by/4.0/>), stated on the portal's downloads page and in its API's own `/api/v1/stats` answer.
- **Attribution:** "Contains data from the General Authority for State Registration of Mongolia (Улсын бүртгэлийн ерөнхий газар), opendata.burtgel.gov.mn, CC BY 4.0."
- **Changes made:** OpenCheck maps the portal's JSON to BODS v0.4 statements, keeping its interest types, direct or indirect, dates and beneficial ownership flags as published. Parties the register's data migration left empty are dropped; officers who have left are not carried; founders and shareholders are cut to the first 50 (active first); status words are given in English beside the Mongolian; nationalities are coded to ISO 3166 only where the register's name clearly names one country.
- **Entry point:** `mn_reg` derived from GLEIF RA codes `RA000454` and `RA000952` (a 7-digit register number, or a 10-digit state registration number resolved through the register's search). `MN-REG` / `MN-SRN` for a company with no LEI.

## Florida — Department of State, Division of Corporations (Sunbiz)

- **Data:** corporations, limited liability companies, limited partnerships and foreign qualifications filed in Florida — name, status, filing type, file date, FEI number, principal and mailing address, registered agent, annual reports, up to six officers (name, title, city and state), and the events that dissolved, revoked, renamed or merged them. No shareholders or beneficial owners are published.
- **Portal:** <https://dos.fl.gov/sunbiz/other-services/data-downloads/>. Public search UI: <https://search.sunbiz.org/>
- **Access:** The Division's quarterly bulk files (`cordata.zip`, `corevent.zip`) on its public SFTP server (`sftp.floridados.gov`, credentials published on the data-downloads page), built into a SQLite index by `scripts/build_sunbiz_florida_index.py` quarterly on GitHub Actions (`refresh-sunbiz-florida-index.yml`; `scripts/refresh_sunbiz_florida_index.sh` by hand as the fallback), shipped as the `sunbiz-florida-index` release asset and downloaded by the backend at boot. Officers' and the registered agent's street addresses and ZIP codes are not carried.
- **License:** Florida public records (Chapter 119, Florida Statutes) — the Division publishes the files for anyone to download, with no licence terms attached.
- **Attribution:** "Contains information from the Florida Department of State, Division of Corporations (sunbiz.org) bulk data downloads — Florida public records."
- **Entry point:** `us_fl_doc` (the Division's document number) derived from GLEIF RA code `RA000603`

## Pennsylvania — Department of State, Bureau of Corporations and Charitable Organizations

- **Data:** businesses on the Department's list of active registrations — name, registration type, creation date, registered address, county, and each listed party by name and title as filed (no party address). No status, shareholders or beneficial owners are published.
- **Portal:** <https://data.pa.gov/d/xvd7-5r2c>
- **Access:** Live Socrata (SODA) queries by filing number on data.pa.gov; keyless, optional `SOCRATA_APP_TOKEN`.
- **License:** "Public Domain U.S. Government" in the dataset's metadata; the Commonwealth's open data policy offers the data "free and without restriction" (<https://data.pa.gov/data-policy>). Attribution is requested, not required.
- **Attribution (given, not required):** "Business Entity Filings (Active Registrations) — Pennsylvania Department of State, via data.pa.gov."
- **Entry point:** `us_pa_filing_number` (the Department's filing number) derived from GLEIF RA code `RA000632`

## Moldova — ASP (Agenția Servicii Publice), State Register of Legal Entities

- **Data:** companies on the State Register of Legal Entities (*Registrul de stat al unităților de drept*) — name, IDNO, legal form, registration date, registered address and activity codes — with their **directors** and the register's word for each role, and their **founders** with each founder's percentage of the share capital. Names only: no dates of birth, nationalities or identifiers for people or for corporate founders. No beneficial owners.
- **Source:** weekly full XLSX snapshot, *Date din Registrul de stat al unităților de drept privind întreprinderile înregistrate în Republica Moldova*, <https://dataset.gov.md/dataset/11736-date-din-registrul-de-stat-al-unitatilor-de-drept-privind-intreprinderile-inregistrate-in-repu>. Resource identifiers change every week, so the newest is resolved through the CKAN `package_show` API rather than hardcoded.
- **License:** the dataset states none (`License Not Specified`). OpenCheck relies on the portal's reuse conditions (<https://dataset.gov.md/ro/about>, *Despre condițiile de reutilizare*): any natural or legal person may reuse documents made available by a public authority — to reproduce, copy, publish and transmit them, to disseminate and redistribute them, to adapt, modify, transform and extract data from them to create derived documents, and to exploit them commercially.
- **Attribution:** "Contains information from the State Register of Legal Entities published by the Agenția Servicii Publice (Public Services Agency) of the Republic of Moldova on dataset.gov.md, reused under the portal's conditions for the reuse of public-sector information."
- **Entry point:** `md_idno` derived from GLEIF RA codes `RA000451` (State Register of Legal Entities), `RA000950` (National Commission for Financial Markets) and `RA000951` (National Bank of Moldova); name search over the local index
- **Scope and personal data:** the index leaves out liquidated companies and the two natural-person forms (*întreprindere individuală* and the peasant farm), about 170,000 of the export's 302,749 rows. The portal's own description says open data contain no personal information, yet this export names directors and founders; OpenCheck republishes the names as filed and adds nothing to them. A corporate founder is linked to a company only when the register's text gives its IDNO or its name matches exactly one company in the same export, and a name match is annotated as OpenCheck's inference.

## Hong Kong Companies Registry (公司註冊處)

- **Data:** core details of live local companies — English and Chinese names, Business Registration Number (the Unique Business Identifier), company type, registered office address, incorporation and re-domiciliation dates — from the *Registered Office Address of Live Local Companies* dataset. Entity data only — no officers, secretaries, shareholders or beneficial owners.
- **API:** <https://data.gov.hk/en-data/dataset/hk-cr-crdata-list-addr> — data dictionary at <https://www.cr.gov.hk/datagovhk/dict/data_dictionary_RO_PPB_en.docx>
- **License:** DATA.GOV.HK Terms and Conditions of Use — <https://data.gov.hk/en/terms-and-conditions> (free re-use for commercial and non-commercial purposes, with attribution)
- **Attribution:** "Contains data from the Companies Registry of the Government of the Hong Kong Special Administrative Region, made available via DATA.GOV.HK (data.cr.gov.hk)."
- **Entry point:** `hk_brn` (8-digit BRN, or a letter-prefixed dummy BRN such as `C1572528`) derived from GLEIF RA codes `RA000388` (Companies Registry) and `RA000389` (Business Registration Office, Inland Revenue Department); also free-text name search (prefix match)
- **Note:** No API key or registration required. The register answers a miss with HTTP 400 "No result found.", and refuses requests with an empty User-Agent. Chinese name comparison uses [OpenCC](https://github.com/yichen0831/opencc-python) (Apache-2.0).

## ΓΕΜΗ — Greek General Commercial Registry (Γενικό Εμπορικό Μητρώο)

- **Data:** company details (name in Greek and Latin script, ΑΦΜ, legal form, status, registered office, incorporation date), filed publicity documents and board decisions, and `persons[]` — board members for an ΑΕ, and for ΙΚΕ / ΕΕ / ΟΕ / ΕΠΕ the partners with their percentage holdings.
- **API:** <https://opendata.businessportal.gr/> — spec at <https://opendata-api.businessportal.gr/api-docs>
- **License:** ODC-BY-1.0 — <http://www.opendefinition.org/licenses/odc-by>
- **Attribution:** "Contains data from the Greek General Commercial Registry (ΓΕΜΗ), published by the Κεντρική Υπηρεσία ΓΕΜΗ / Κεντρική Ένωση Επιμελητηρίων Ελλάδος under ODC-BY-1.0 via opendata.businessportal.gr."
- **Entry point:** `gr_argemi` (Αριθμός ΓΕΜΗ, zero-padded to 12 digits, e.g. `003031801000`) derived from GLEIF RA code `RA000685`
- **Note:** Requires a free `GEMI_API_KEY`, issued on approval of the form at <https://opendata.businessportal.gr/register/>. **Rate limited to 8 requests per minute** (raise by request to support@uhc.gr), so the adapter paces its calls and caps how many a single lookup may spend. An **ΑΕ publishes no shareholders** — its share register is not part of ΓΕΜΗ publicity, which is the Greek regime rather than missing data. ΓΕΜΗ is a commercial register, not a beneficial ownership regime (Greece's Κεντρικό Μητρώο Πραγματικών Δικαιούχων is separate and non-public), so no `beneficialOwnershipOrControl` is asserted.

## Open DART — Financial Supervisory Service (금융감독원 전자공시시스템, South Korea)

- **Data:** a disclosure filer's company profile (names, business and corporate registration numbers, founding date, address, listing class) and, from its latest periodic report, the largest shareholder and its related persons (최대주주 및 특수관계인) and the executives (임원 현황), plus 5% holding reports (주식등의 대량보유상황보고서).
- **API:** Open DART <https://opendart.fss.or.kr/> — `company.json`, `list.json`, `hyslrSttus.json`, `exctvSttus.json`, `majorstock.json`, and `corpCode.xml` for the weekly crosswalk
- **License:** Korean public data with no restriction on the scope of use (이용허락범위 제한 없음 — data.go.kr lists the FSS DART APIs that way, e.g. dataset 15060609); Open DART's terms of use <https://opendart.fss.or.kr/intro/terms.do>
- **Attribution:** "Source: Financial Supervisory Service, Open DART (opendart.fss.or.kr)" — not required, given anyway
- **Entry point:** `kr_bizr_no` (10 digits) from GLEIF RA code `RA000657` or `kr_jurir_no` (13 digits) from `RA000419`, resolved to DART's `corp_code` through OpenCheck's crosswalk
- **Note:** Requires a free individual API key (`OPENDART_API_KEY`), which the terms forbid sharing; 20,000 calls a key a day. The filings are the filers' own disclosures; the FSS does not vouch for their accuracy. Korea has no public beneficial ownership register.

## Taiwan company register — Ministry of Economic Affairs (經濟部商工登記公示資料)

- **Data:** the company (Chinese name, Unified Business Number, status, capital, issued shares, registered address, registering authority, setup and last-change dates) and the register of directors and supervisors — position, name, the legal person a director represents, and the holding Company Act art. 393 makes public.
- **API:** GCIS open data platform (商工行政資料開放平臺) <https://data.gcis.nat.gov.tw/> — Swagger at <https://data.gcis.nat.gov.tw/resources/swagger/index.html>; datasets 公司登記基本資料-應用一, 公司登記董監事資料集, 統編查是否為公司、分公司及商業, 公司登記關鍵字查詢
- **License:** Open Government Data License, version 1.0 (政府資料開放授權條款－第1版) — <https://data.gov.tw/license> (use for any purpose, commercial included; compatible with CC BY 4.0; attribution in the licence's Exhibit form is a condition)
- **Attribution:** "Ministry of Economic Affairs, Administration of Commerce (經濟部商業發展署) [2026] [公司登記基本資料-應用一; 公司登記董監事資料集]. Released under the Open Government Data License, version 1.0 (https://data.gov.tw/license); users may use it subject to the licence's terms." — in the licence's own words: 此開放資料依政府資料開放授權條款 (Open Government Data License) 進行公眾釋出，使用者於遵守本條款各項規定之前提下，得利用之。
- **Entry point:** `tw_ubn` (8-digit Unified Business Number, check digit verified) derived from GLEIF RA code `RA000551`; also name search
- **Note:** No API key. The platform asks API users to file a usage notification form (使用告知書) with opendata.gcis@gmail.com and whitelists the caller's IP, with per-user connection and daily caps it does not publish; OpenCheck paces its calls. Natural persons' names in this data remain personal data under Taiwan's Personal Data Protection Act. Simplified-to-traditional conversion for name search uses [OpenCC](https://github.com/yichen0831/opencc-python) (Apache-2.0).

## Ministry of Corporate Affairs — Company Master Data (India)

- **Data:** CIN, company name, status, class/category/sub-category, authorised and paid-up capital, registration date, Registrar of Companies, registered office address, listing status, and NIC industrial classification, from the "Registrars of Companies (RoC)-wise Company Master Data" resource (~3.67M companies) on the Open Government Data (OGD) Platform India. Entity-level only — no officers or beneficial owners — mapped to a single BODS entity statement.
- **Portal / API:** <https://www.data.gov.in/catalog/company-master-data> · API: `https://api.data.gov.in/resource/4dbe5667-7b6b-41d7-82af-211562424d9a`
- **License:** [Government Open Data License – India (GODL)](https://data.gov.in/government-open-data-license-india)
- **Attribution:** "Contains Ministry of Corporate Affairs Company Master Data, published by the Open Government Data (OGD) Platform India and used under the Government Open Data License – India. MCA and the OGD Platform do not endorse this use."
- **Entry point:** `in_cin` (21-character CIN) derived from GLEIF RA code `RA000394` (Ministry of Corporate Affairs); queried as an exact `filters[CIN]` match.
- **Auth:** `DATA_GOV_IN_API_KEY` — a free data.gov.in account key (JanParichay/MeriPehchaan login required to register).
- **Note:** all API fields are exact-match keyword type (names stored uppercase), so name search is exact-only; the LEI → CIN bridge is the primary flow.

## New Zealand Companies Register (NZBN)

- **Data:** company details (name, status, type, registration date, registered address, trading and previous names) **plus directors, shareholders with share allocations, and the ultimate holding company** from the NZBN `FullEntity` endpoint. Mapped to a BODS entity statement, `seniorManagingOfficial` relationships for directors, `shareholding` relationships carrying `share.exact` for shareholders, and an `otherInfluenceOrControl` relationship for the ultimate holding company.
- **API:** <https://portal.api.business.govt.nz/api/nzbn> (`https://api.business.govt.nz/gateway/nzbn/v5`)
- **License:** CC BY 4.0 — <https://creativecommons.org/licenses/by/4.0/>
- **Attribution:** "Contains data from the New Zealand Companies Register / NZBN (Ministry of Business, Innovation and Employment) via the NZBN API, licensed CC BY 4.0."
- **Entry point:** `nz_company_number` derived from GLEIF RA code `RA000466`; resolved to the NZBN via the directory search before fetching the full entity.
- **Auth:** free `NZBN_API_KEY` sent as the `Ocp-Apim-Subscription-Key` header (no OAuth for the read operations used).

## Bolagsverket (Sweden)

- **Data:** company profiles and register status from the Swedish Companies Registration Office
- **How OpenCheck reads it:** a SQLite index of the weekly open bulk file, built by `backend/scripts/build_bolagsverket_index.py`, without sole traders, estates, c/o lines or business descriptions; the API answers for a number the index lacks
- **API:** <https://bolagsverket.se/apierochoppnadata>
- **License:** Open (PSI Directive / Swedish open data policy)
- **Attribution:** "Contains data from Bolagsverket (Swedish Companies Registration Office), open data."
- **Entry point:** `se_org_number` (10-digit Swedish organisation number) derived from GLEIF RA code `RA000544`

## Zefix — Central Business Name Index (Switzerland)

- **Data:** company profiles and authorised signatories from the Swiss central business name index
- **API:** <https://www.zefix.admin.ch/en/search/entity/welcome>
- **License:** Open (Swiss open government data)
- **Attribution:** "Contains data from Zefix (Swiss Federal Commercial Registry Office), open data."
- **Entry point:** `che_uid` (Swiss UID, format `CHE-XXX.XXX.XXX`) derived from GLEIF RA codes `RA000412` / `RA000548` / `RA000549`

## Firmenbuch — Austrian Commercial Register

- **Data:** company name, business address, entity status, and officers (managing directors, authorised signatories, supervisory board members, liquidators) from the Austrian commercial register (Firmenbuch), available as a High-Value Dataset (HVD) under EU open data legislation (EU Implementing Regulation 2023/138, Annex 5)
- **API:** Firmenbuch HVD SOAP 1.2 API at `https://justizonline.gv.at/jop/api/at.gv.justiz.fbw/ws` — requires a free API key issued by Justiz Online
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains data from the Austrian commercial register (Firmenbuch), open data under CC BY 4.0, provided by the Austrian Federal Ministry of Justice."
- **Entry point:** `at_fn` (Firmenbuchnummer, e.g. `123456a`) derived from GLEIF RA code `RA000017`
- **Key registration:** Free API key available at <https://justizonline.gv.at/jop/web/iwg/register>. Set the `FIRMENBUCH_API_KEY` environment variable to enable live data. Without it, the adapter returns a stub entry.
- **Note — data scope:** The free HVD API key supports `UMFANG=Kurzinformation`, which returns company name, business address, and officers (managing directors / Geschäftsführer, authorised signatories / Prokuristen, supervisory board / Aufsichtsrat, liquidators). Shareholder data (Gesellschafter, Kommanditisten) and registered capital require `UMFANG=aktueller Auszug` or `historischer Auszug`, which need a paid Justiz Online subscription — OpenCheck does not currently support this. Austrian UBO declarations (wirtschaftliche Eigentümer) are held in the separate WiEReG register and are also not available via this API.

## RPO — Register právnických osôb (Slovak Register of Legal Persons)

- **Data:** entity name history, address history, IČO, establishment date, termination date, registration numbers, registration offices, and source register type (e.g. Obchodný register) — sourced from the bulk export and the REST API of the Register of Legal Persons (RPO), operated by the Statistical Office of the Slovak Republic (Štatistický úrad SR / ŠÚ SR)
- **How OpenCheck reads it:** a SQLite index of the bulk export, built daily by `backend/scripts/build_rpo_slovakia_index.py`, without sole traders; the API answers for a number the index lacks
- **API:** `https://api.statistics.sk/rpo/v1/search` — no authentication required
- **Portal:** <https://rpo.statistics.sk/>
- **Documentation:** <https://susrrpo.docs.apiary.io/>
- **Open data catalogue:** <https://data.slovensko.sk/datasety/b2325a3a-e702-47d0-8fa1-13739f3d2370>
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains data from the Slovak Register of Legal Persons (RPO), published by the Statistical Office of the Slovak Republic (ŠÚ SR) under CC BY 4.0. Source: rpo.statistics.sk."
- **Entry point:** `sk_ico` (8-digit IČO, zero-padded) derived from GLEIF RA code `RA000526` (Obchodný register SR / Slovak Commercial Register, Ministry of Justice)
- **Note on data scope:** OpenCheck reads entity-level data only. The bulk export also names statutory bodies and shareholders, which OpenCheck does not read. Beneficial ownership for companies supplying public bodies is covered separately by the RPVS adapter — see below.
- **Note on IČO:** Some entities in RPO have `identifiers[].value = "Neuvedené"` (not provided) — these are non-commercial entities (e.g. state organisations) registered before IČO assignment became mandatory. OpenCheck skips those entities as they cannot be cross-referenced by identifier.

## RPVS — Register partnerov verejného sektora (Slovak Public Sector Partners Register)

- **Data:** public-sector partner registrations and verified beneficial ownership (KUV — konečný užívateľ výhod) declarations for entities that supply goods, services, or other assets to Slovak public bodies above statutory value thresholds. The register covers the partner entity itself (name, IČO, validity dates) plus one or more beneficial owners per partner entry. KUV records include the person's name, date of birth, titles, a public-official flag (`JeVerejnyCinitel`), and the validity window of the declaration. Each entry is verified by an authorised person (a lawyer, notary, bank, or other qualifying entity recorded as `OpravnenaOsoba`).
- **API:** OData v4 at `https://rpvs.gov.sk/opendatav2/` — no authentication required
- **Swagger:** `https://rpvs.gov.sk/opendatav2/swagger/index.html`
- **Portal:** `https://rpvs.gov.sk/rpvs`
- **Publisher:** Ministry of Justice of the Slovak Republic (Ministerstvo spravodlivosti Slovenskej republiky)
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Contains data from the Slovak Public Sector Partners Register (RPVS), published by the Ministry of Justice of the Slovak Republic under CC BY 4.0. Source: rpvs.gov.sk."
- **Entry point:** `sk_ico` (8-digit IČO, zero-padded) — the same identifier used by the RPO adapter, both derived from GLEIF RA code `RA000526`. RPVS and RPO are fetched independently when a Slovak entity is resolved; RPVS is only present in the response when the entity is (or was) registered in the RPVS.
- **BODS mapping:** each RPVS partner entry produces an entity statement (scheme `SK-RPVS`), a person or entity statement per active KUV, and an ownership-or-control relationship statement per KUV using interest type `unknownInterest` with `beneficialOwnershipOrControl: true`. The RPVS does not publish the specific ownership mechanism (share percentage, voting rights, etc.) — only the identity of the KUV — so `unknownInterest` is the appropriate BODS v0.4 type. KUV validity windows are mapped to `startDate`/`endDate` on the interest; `JeVerejnyCinitel` is mapped to the BODS `politicalExposure` block.
- **Coverage note:** Participation in the RPVS is mandatory for entities meeting the legal thresholds (broadly: contracts with public bodies worth ≥ €100,000 for single contracts, ≥ €250,000 for recurring arrangements, or receiving state aid or subsidies above €100,000). Voluntary registration is also permitted. The register was established under the Act on Register of Public Sector Partners (Act No. 315/2016) and is cross-referenced with the Slovak BODS dataset published by Open Ownership at `https://bods-data.openownership.org/source/slovakia/`.
- **Historical BODS mapping:** Open Ownership mapped an earlier version of this data to BODS v0.2 via the `register-ingester-sk` + `register-transformer-sk` pipeline. OpenCheck maps directly to BODS v0.4 from the live OData API.
- **Note on IČO uniqueness:** a single IČO may have multiple versioned partner entries (`PartneriVerejnehoSektora`) over time as the entity re-registers or updates its KUV declarations. OpenCheck resolves to the internal `CisloVlozky` (register entry number) and fetches all versioned entries, presenting only the currently active KUVs (`PlatnostDo == null`) in the BODS output.

## RÚZ — Register účtovných závierok (Slovak Register of Financial Statements)

- **Data:** the accounting unit's identity (name, IČO, seat, founding and cancellation dates) and the facts about its filed financial statements and annual reports (periods, filing and approval dates, template, whether an auditor's report is attached). OpenCheck reads no figure from the statements, nor the unit's size band or the Statistical Office's ownership class, and links the register's own PDFs rather than fetching them.
- **API:** RÚZ Open API v2.5 at `https://www.registeruz.sk/cruz-public/api/` — no authentication required
- **Documentation:** <https://www.registeruz.sk/cruz-public/home/api>
- **Publisher:** Ministry of Finance of the Slovak Republic (Ministerstvo financií Slovenskej republiky)
- **License:** [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/) — the API page: "Všetky dáta v rámci RÚZ Open API sú zverejňované pod licenciou CC0."
- **Attribution (given though not required):** "Contains data from the Register of Financial Statements (RÚZ), published by the Ministry of Finance of the Slovak Republic under CC0. Source: registeruz.sk."
- **Entry point:** `sk_ico` (8-digit IČO) derived from GLEIF RA code `RA000526`, shared with the RPO and RPVS adapters. Measured on 1 Dec 2026: 463 of 465 ISSUED RA000526 LEIs resolve to one live accounting unit (deleted duplicates under the same IČO are skipped).

## BCE / KBO — Belgian Crossroads Bank for Enterprises (Banque-Carrefour des Entreprises / Kruispuntbank van Ondernemingen)

- **Data:** entity name (Dutch/French/German), legal status, juridical form, start date, and registered-office address for Belgian enterprises. The BCE/KBO is the authoritative central business register for Belgium, maintained by the FPS Economy (FOD Economie / SPF Économie). It covers approximately 1.5 million enterprises.
- **Open data portal:** <https://kbopub.economie.fgov.be/kbo-open-data/>
- **Download:** Monthly ZIP (enterprise.csv, denomination.csv, address.csv, and others) at <https://kbopub.economie.fgov.be/kbo-open-data/affiliation/xml/files/>
- **License:** KBO Reuse Licence — free reuse with attribution; non-commercial reuse requires notification to <kbo-bce-webservice@economie.fgov.be>; commercial reuse requires a formal agreement. Full licence text: <https://kbopub.economie.fgov.be/kbo-open-data/static/doc/Licentie/Licentie.pdf>
- **Attribution:** "Data from the Belgian Crossroads Bank for Enterprises (BCE/KBO), made available by the FPS Economy, SMEs, Self-Employed and Energy, Belgium."
- **Entry point:** `be_enterprise_number` (10-digit, no dots, e.g. `0433795975`) derived from GLEIF `registeredAs` field when `registeredAt.id == "RA000025"` (BCE/KBO GLEIF RA code). Belgian enterprise numbers are published in dotted format (`NNNN.NNN.NNN`) in GLEIF records; OpenCheck normalises them by stripping dots.
- **Access:** the monthly full file is built into a SQLite index by `scripts/build_bce_belgium_index.py` (a GitHub workflow, `refresh-bce-belgium-index.yml`, logs in with the portal's free account from the `KBO_OPEN_DATA_USERNAME` / `KBO_OPEN_DATA_PASSWORD` secrets), shipped as the `bce-belgium-index` release asset and downloaded by the backend at boot. The file holds the register's active entities only.
- **BODS mapping:** each BCE entity produces a single `entityStatement` with scheme `BE-BCE_KBO` (the number dotted, `0202.239.951`, as the register and GLEIF write it), a derived Belgian VAT number identifier (`BE` + enterprise number, scheme `XI-VAT`), founding date from `StartDate`, and registered-office address. No beneficial ownership data is available from the BCE open data publication.
- **UBO register exclusion:** Belgium's UBO register (UBO-register / Registre UBO) is not included. It is not available as open data — access requires demonstrating legitimate interest and Belgium is in the process of legislating that public access will be limited to users with a justified legal basis (in line with AMLD6 implementation). This aligns with the C-601/20 CJEU judgment and the EU's sixth Anti-Money Laundering Directive.
- **Enterprise number format:** Belgian enterprise numbers are 10-digit numeric strings formatted as `NNNN.NNN.NNN` (e.g. `0433.795.975` for Ageas SA/NV). The first digit is always 0 for legal persons registered before 2023 and 1 for natural persons carrying on an enterprise. The enterprise number also serves as the base for the Belgian VAT number (prefix `BE`).
- **Name languages:** most Belgian enterprises have names in at least Dutch and French; enterprises in the German-speaking eastern cantons may also have German names. The index keeps one name per language for display and every filed name of a legal person — official, commercial, abbreviation — in the FTS5 search index, so name search works regardless of the language of the query. Natural-person enterprises are not name-searchable.

## Corporations Canada — Innovation, Science and Economic Development Canada (ISED)

- **Data:** corporation records (name, status, act of incorporation, registered address, business number, directors) for companies incorporated under Canadian federal statutes including the Canada Business Corporations Act and the Boards of Trade Act
- **Open data:** the [Federal Corporations](https://open.canada.ca/data/en/dataset/0032ce54-c5dd-4b66-99a0-320a7b5e99f2) dataset on open.canada.ca — four daily English CSVs (active and inactive/dissolved, CBCA and other federal acts), rebuilt into the `corporations-canada-index` release asset by `.github/workflows/refresh-corporations-canada-index.yml`
- **API:** ISED API Gateway — `https://apigateway-passerelledapi.ised-isde.canada.ca/corporations/api`; without a key, the record (no directors) from the keyless legacy endpoint `https://ised-isde.canada.ca/cc/lgcy/api/corporations/<corpId>.json`
  - `GET /v1/corporations/<corpId>.json?lang=eng` — full corporation record
  - `GET /v2/corporations/<corpId>/directors.json?lang=eng` — current directors
- **Individuals with significant control:** the Federal Corporation API (released November 2026) — `https://apigateway-passerelledapi.ised-isde.canada.ca/cc/api/v1/corporations/<corpId>?include=isc`, with its own key (`CORPORATION_CANADA_V1_API_KEY`, from <https://api.ised-isde.canada.ca/en/docs?api=corporation>). The API states no licence of its own; OpenCheck treats it as the same Open Government Licence – Canada that covers the open data (Stephen, 17 Dec 2026; Government of Canada [terms and conditions](https://www.canada.ca/en/transparency/terms.html)), and has asked Corporations Canada to confirm
- **License:** [Open Government Licence – Canada (OGL-Canada 2.0)](https://open.canada.ca/en/open-government-licence-canada)
- **Attribution:** "Contains information licensed under the Open Government Licence – Canada. Source: Corporations Canada, Innovation, Science and Economic Development Canada."
- **Entry point:** `ca_corp_id` (numeric corporation number) derived from GLEIF RA code `RA000072`
- **Key registration:** `CORPORATIONS_CANADA_API_KEY` (public-plan API key from <https://api.ised-isde.canada.ca/corporations/api>) is needed for directors only; the index and the legacy record need none
- **Note:** The V1 API always returns HTTP 200 even for unknown corporations; OpenCheck detects not-found responses by checking whether the first element of the response array is a dict (found) or a string (error message). Directors are mapped to BODS v0.4 `seniorManagingOfficial` relationship statements.

## Registre des entreprises du Québec (Quebec, Canada)

- **Data:** every enterprise registered in Quebec, struck-off ones included: NEQ, current and former names (and the version in another language), legal form, legal regime, constitution date and place, head-office address, registration status and its date, the bankruptcy flag, a unanimous shareholder agreement, and the merger, split and continuation partners the register names. No directors, shareholders or beneficial owners are in the open data (they are on the online register only, which is not licensed for reuse and is never read).
- **Portal:** <https://www.donneesquebec.ca/recherche/dataset/registre-des-entreprises>
- **Access:** one keyless zip, refreshed about twice a month, built into a SQLite index by `scripts/build_req_quebec_index.py` twice a month on GitHub Actions (`refresh-req-quebec-index.yml`), shipped as the `req-quebec-index` release asset and downloaded by the backend at boot.
- **License:** [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/) — **non-commercial, share-alike**.
- **Attribution:** "Contains data from the Registre des entreprises open data of the Registraire des entreprises du Québec (Données Québec), used under CC BY-NC-SA 4.0. The open data may lag the official register at Québec.ca; the Registraire des entreprises does not endorse OpenCheck or this use."
- **Entry point:** `ca_qc_neq` (10-digit NEQ) from GLEIF RA code `RA000081`.
- **Note:** No name of a sole proprietorship is kept: the register publishes none, only the trade names they use, which often carry the person's own name; GLEIF's name is used with a note. Establishments and the object clause are not read. A strike-off is said in the register's words and never as a dissolution.

## CVR — Det Centrale Virksomhedsregister (Danish Central Business Register)

- **Data:** company profiles (legal name, address, legal form, sector code, entity status, start date) for all businesses registered in Denmark. CVR is the authoritative statutory register maintained by Erhvervsstyrelsen (the Danish Business Authority). It covers approximately 900,000 active entities.
- **API:** Datafordeler GraphQL API at `https://graphql.datafordeler.dk/CVR/v2` — authenticated via API key; free registration at <https://portal.datafordeler.dk/>
- **Portal:** <https://datacvr.virk.dk/> (public CVR browser); <https://datafordeler.dk/> (API distribution)
- **License:** Danish Open Government Data — CVR brugervilkår (terms of use). The CVR data may be used freely for any purpose with attribution; see <https://datacvr.virk.dk/artikel/vilkaar-og-betingelser> for the full terms. Commercial use is permitted with attribution.
- **Attribution:** "Indeholder data fra Det Centrale Virksomhedsregister (CVR), Erhvervsstyrelsen / Danish Business Authority. Data distribueret via Datafordelerens CVR GraphQL API."
- **Entry point:** `dk_cvr` (8-digit CVR number, zero-padded) derived from GLEIF RA code `RA000170` (Erhvervsstyrelsen)
- **Key registration:** Free API key from <https://portal.datafordeler.dk/>. Set the `CVR_DENMARK_API_KEY` environment variable to enable live data. Without it, the adapter returns a stub entry.
- **Technical notes:** The Datafordeler CVR API uses a bitemporal data model (`virkningFra` / `virkningTil` effect periods). OpenCheck filters to the current valid records at query time (Python-side, `virkningTil = null`). Fetch uses two sequential GraphQL queries: (1) `CVR_Virksomhed` by `CVRNummer` to obtain the internal `CVREnhedsId`; (2) a batch query for `CVR_Navn`, `CVR_Adressering`, `CVR_Branche`, `CVR_Virksomhedsform`, and `CVR_FuldtAnsvarligDeltagerRelation` (fully-liable participants, e.g. general partners in a K/S) using that ID.
- **Scope:** Natural persons (CVRPerson) require MitID Erhverv credentials and are not available via the standard API key. OpenCheck maps entity data only; beneficial ownership disclosures are not published via CVR open data.

## Sudski registar (Croatian Court Register)

- **Data:** company profiles (legal name, short name, MBS and OIB identifiers, legal form, status, founding date, registered seat, share capital) for entities registered in the Croatian Court Register. The Sudski registar is the authoritative court-administered business register, maintained by the Ministry of Justice and Public Administration (Ministarstvo pravosuđa i uprave).
- **API:** public `sudreg_javni` v3 JSON API at `https://sudreg-data.gov.hr/api/javni` — OAuth2 client-credentials authentication. OpenAPI: <https://sudreg-data.gov.hr/api/javni/dokumentacija/open_api>
- **Portal:** <https://sudreg.pravosudje.hr> (public register search); dataset listing at <https://data.gov.hr/ckan/dataset/sudski-registar>
- **License:** open data published via data.gov.hr under Croatia's open licence (Otvorena dozvola). Free reuse with attribution.
- **Attribution:** "Contains data from the Sudski registar (Court Register), Ministry of Justice and Public Administration of the Republic of Croatia, published as open data via data.gov.hr."
- **Entry point:** `hr_mbs` (MBS — court register number, 9-digit zero-padded form) derived from GLEIF RA code `RA000156` (Croatian Court Registry). GLEIF publishes the MBS in the `registeredAs` field as the zero-padded `potpuni_mbs` (e.g. `080000604`).
- **Key registration:** Free Client ID and Client Secret from <https://sudreg-data.gov.hr/>. Set `SUDREG_CLIENT_ID` and `SUDREG_CLIENT_SECRET` to enable live data. Without them, the adapter returns a stub entry. Note: both credentials end in literal dots (`..`), which are an integral part of each value.
- **Technical notes:** Fetch uses the OAuth2 client-credentials grant (token endpoint `https://sudreg-data.gov.hr/api/oauth/token`, 6-hour TTL, cached in-process), then a single `GET /detalji_subjekta?tip_identifikatora=mbs&identifikator=<mbs>&expand_relations=true` call. Not-found and invalid identifiers return HTTP 400 with an `error_code` body (not a 404), which the adapter treats as a stub.
- **Scope:** The public API exposes entity identity data only — officer/board-member and beneficial ownership data are not published. OpenCheck emits a single BODS entity statement. Croatian beneficial ownership is held in a separate FINA-administered register (Registar stvarnih vlasnika).

## OpenCorporates

- **Data:** global company registry data — company profiles, registered addresses, officer appointments, and network relationships
- **API:** <https://api.opencorporates.com/>
- **License:** [OpenCorporates Terms and Conditions](https://opencorporates.com/info/terms-and-conditions) — free tier for non-commercial use; requires attribution
- **Attribution:** "Company data from OpenCorporates (opencorporates.com)."
- **Entry point:** `ocid` field on GLEIF Level 1 records, format `jurisdiction/company_number` (e.g. `gb/00102498`)

## BrightQuery (OpenData.org)

- **Data:** US company and executive data covering 185,000+ entities with LEIs
- **Source:** <https://opendata.org/>
- **License:** [ODC Attribution License (ODC-By)](https://opendatacommons.org/licenses/by/)
- **Attribution:** "Contains data from BrightQuery / OpenData.org, licensed under ODC-By."
- **Entry point:** LEI direct lookup from a local SQLite database. Activated when `BRIGHTQUERY_DB_FILE` is set.

## SEC EDGAR (Schedule 13D / 13G)

- **Data:** major shareholders (>5 %) of US-listed companies from mandatory Schedule 13D and 13G XML filings (December 2024 onward)
- **Portal:** <https://www.sec.gov/cgi-bin/browse-edgar>
- **License:** Public Domain (US government works)
- **Attribution:** "Contains data from SEC EDGAR (U.S. Securities and Exchange Commission), public domain."
- **Entry point:** legal name search for US-jurisdiction entities; no API key required

## SEC Form 13F data sets (institutional investment managers' positions)

- **Data:** the long positions institutional investment managers with over $100 million under discretion report each quarter on Form 13F, flattened by the SEC into quarterly data sets; and the shares-outstanding figure on issuers' 10-Q/10-K covers (`dei:EntityCommonStockSharesOutstanding`, XBRL frames API). **Not beneficial ownership** — a 13F filer is a manager with investment discretion; the data is never mapped to BODS, never drawn in the ownership graph and never read by a risk signal
- **Portal:** <https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets>
- **License:** Public Domain (US government works)
- **Attribution:** "Contains data from the SEC's Form 13F data sets (U.S. Securities and Exchange Commission), public domain." The SEC's own caveat is repeated wherever the data is shown: reported by the filers, not verified by the SEC, and no substitute for the filings themselves
- **Entry point:** a weekly-checked index built by `backend/scripts/build_form13f_index.py` (release asset `form13f-index`); the SEC asks for a contact address in the User-Agent. See `docs/form13f.md`

## LSEG PermID (primary stock-exchange listing)

- **Data:** for a listed company, the organisation's primary quote — ticker, RIC and the venue's ISO 10383 MIC — resolved from the LEI. One main quote only; other listings are not shown
- **Website:** <https://permid.org>
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) (PermID's basic fields, by API, for registered users; the extended CC-NC fields are not used)
- **Attribution:** "Primary listing from LSEG PermID, licensed CC BY 4.0."
- **Entry point:** `q=lei:` search, then the organisation and quote records; requires a free `PERMID_API_KEY` (sent as the `access-token` query parameter). See `docs/listing.md`

## OpenSanctions

- **Data:** sanctions lists, PEPs, crime-linked entities, and cross-dataset references (including the OpenOwnership dataset and the GEM energy ownership dataset)
- **API:** <https://api.opensanctions.org/>
- **License:** [CC BY-NC 4.0](https://creativecommons.org/licenses/by-nc/4.0/)
- **Attribution:** "Data from OpenSanctions.org, licensed CC BY-NC 4.0."
- **Entry point:** LEI string search

## EveryPolitician

- **Data:** current politicians and positions across 258 countries and territories, maintained by the OpenSanctions team via the Poliloom crowdsourcing tool
- **Website:** <https://everypolitician.org>
- **Poliloom launch article:** <https://www.opensanctions.org/articles/2026-03-24-poliloom/>
- **License:** [CC BY-NC 4.0](https://creativecommons.org/licenses/by-nc/4.0/)
- **Attribution:** "EveryPolitician data, maintained by OpenSanctions. Licensed CC BY-NC 4.0."
- **Entry point:** name cross-check against BODS person statements derived from other sources

## Wikidata

- **Data:** structured entity data; used as the primary identifier bridge between sources via Q-IDs
- **API:** <https://query-next.wikidata.org/> (SPARQL, the QLever-based WDQS v2) and <https://www.wikidata.org/w/api.php>
- **License:** [CC0 1.0 Universal](https://creativecommons.org/publicdomain/zero/1.0/) for structured data
- **Attribution:** "Wikidata structured data, CC0 1.0."
- **Entry point:** Q-ID resolved via SPARQL on property P1278 (LEI)

## TED — Tenders Electronic Daily (EU public procurement)

- **Data:** EU public procurement notices from the Supplement to the Official Journal of the EU (OJ S) — contract award notices where an entity appears as tenderer or winner, matched on eForms organisation identifiers (BT-501)
- **API:** <https://api.ted.europa.eu/v3/notices/search> (Search API v3, anonymous) and per-notice eForms XML at `https://ted.europa.eu/en/notice/{publication-number}/xml`
- **Portal:** <https://ted.europa.eu/>
- **License:** free reuse, for commercial or non-commercial purposes, under [Commission Decision 2011/833/EU](https://eur-lex.europa.eu/legal-content/EN/TXT/?uri=CELEX:32011D0833) (source acknowledgement required); TED metadata is CC0 1.0
- **Attribution:** "Contains procurement notice data from Tenders Electronic Daily (TED), © European Union, via ted.europa.eu."
- **Entry point:** LEI + GLEIF `registeredAs` + derived national registration numbers via the `organisation-identifier-tenderer` search field

## ChileCompra — Mercado Público (Chilean public procurement)

- **Website:** https://www.mercadopublico.cl/ · open data at https://datos-abiertos.chilecompra.cl/descargas
- **License:** treated as CC0 1.0 — the licence the Open Contracting Partnership's Data Registry lists for ChileCompra's OCDS publications. The monthly CSV downloads carry no licence statement of their own; confirmation was requested from ChileCompra (datosabiertos@chilecompra.cl) in October 2026. Mercado Público's API terms ask that unmodified republished data cite Dirección ChileCompra as its source.
- **Attribution:** Fuente: Dirección ChileCompra.
- **Data:** for each company supplier, its latest tenders (won or bid, with title, buyer, status and the amount awarded to it) and its largest purchase orders (title, buyer, peso total and how the order came about), each linked to Mercado Público, plus totals over the last twelve complete months — built from the monthly tender (`lic-da`) and purchase-order (`oc-da`) files. Matched on the RUT.
- **Note:** sole traders are not indexed: for a natural person the RUT is the national ID number (RUN), so rows with a RUT below 50,000,000 are dropped when the index is built.

## Find a Tender (UK public procurement)

- **Website:** https://www.find-tender.service.gov.uk/ · data via the Open Contracting Partnership's Data Registry, https://data.open-contracting.org/en/publication/41
- **License:** [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/) — stated in the `license` field of every Find a Tender OCDS release package; the Data Registry republishes the data unchanged.
- **Attribution:** "Contains public sector information licensed under the Open Government Licence v3.0: Find a Tender service notices (Cabinet Office), as collected by the Open Contracting Partnership's Data Registry."
- **Data:** for each company supplier identified by its Companies House number (or a PPON the notices pair with one), the contracts awarded to it since January 2021 — title, buyer, value, date, status and a link to the notice. Built weekly from the registry's compiled releases.
- **Note:** contact points, addresses and the free-text "connected persons" (`parties[].control`) are never read.

## AusTender — Australian Government contracts

- **Website:** https://www.tenders.gov.au/ · OCDS copy at the Open Contracting Partnership's Data Registry, https://data.open-contracting.org/en/publication/19
- **License:** [Creative Commons Attribution 3.0 Australia (CC BY 3.0 AU)](https://creativecommons.org/licenses/by/3.0/au/), as the OCP Data Registry states for AusTender's OCDS data.
- **Attribution:** "Contains AusTender contract notice data © Commonwealth of Australia (Department of Finance), licensed under CC BY 3.0 AU, via the Open Contracting Partnership's Data Registry." OpenCheck changes the data: it keeps a supplier's latest and largest contracts, sums published values and converts dates to the Canberra day.
- **Data:** for each supplier ABN, its latest and largest contract notices (agency, published value, period, procedure, amendment count, a link to the notice on AusTender) and totals across every notice since 2013. Matched on the ABN GLEIF files, or the ABN a company's ACN implies.
- **Note:** the registry warns that a cancelled amendment overwrites a contract's status, period and value in the OCDS data; OpenCheck shows no contract status for that reason.

## ΚΗΜΔΗΣ — Greek public contracts

- **Website:** https://cerpp.eprocurement.gov.gr/khmdhs-opendata/help (Open Data API of the Central Electronic Registry of Public Contracts, General Secretariat of Commerce, Hellenic Republic)
- **License:** [Creative Commons Attribution 4.0 (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/), the licence the open-data service names under Directive 2019/1024.
- **Attribution:** "Contains public contract data from ΚΗΜΔΗΣ (Central Electronic Registry of Public Contracts), General Secretariat of Commerce, Hellenic Republic, licensed under CC BY 4.0." OpenCheck changes the data: it keeps a supplier's latest and largest contracts, counts an amended contract once at its latest version and sums the values without VAT.
- **Data:** for each contractor tax number (ΑΦΜ), its latest and largest contracts (authority, value without VAT, period, procedure, bids, a link to the contract document on ΚΗΜΔΗΣ) and totals since 2017. Matched on the ΑΦΜ the company's ΓΕΜΗ record publishes.
- **Note:** the authority officer's e-mail, the signers and any other contractor's name or tax number are never kept. Payment orders are not read.

## DGCP — Dominican Republic public procurement

- **Website:** https://datosabiertos.dgcp.gob.do/ (open-data API of the Dirección General de Contrataciones Públicas, Dominican Republic) · contract pages on https://comunidad.comprasdominicana.gob.do/
- **License:** [Open Database License (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/), the licence the DGCP's open-data portal names. Share-alike: OpenCheck's `dgcp-dominican-index` release asset (supplier number, RNC and register number, and the classified register actions) is a derived database and is published under ODbL 1.0 too.
- **Attribution:** "Contains public procurement data from the Dirección General de Contrataciones Públicas (DGCP) of the Dominican Republic, made available under the Open Database License (ODbL) 1.0." OpenCheck changes the data: it keeps a supplier's latest and largest contracts, sums Dominican-peso values over contracts not cancelled, converts dates to the Santo Domingo day and classifies the register's free-text reasons for an action.
- **Data:** for each supplier RNC, its contracts since 2016 (buying unit, value, award day, link) and totals, and the supplier register's actions on it (suspensions, prohibitions, cancellations, debarments). Matched on the RNC GLEIF files, or on the Registro Mercantil number through the index, with the name checked.
- **Note:** natural-person suppliers (cédulas) are never read or indexed; contact names, phones and e-mails are never kept. The free text of an action is read once to classify it and is not stored.

## MTender — Moldovan public procurement

- **Website:** https://mtender.gov.md/ · OCDS API at https://public.mtender.gov.md/tenders/ (read weekly by OpenCheck) · OCDS copy at the Open Contracting Partnership's Data Registry, https://data.open-contracting.org/en/publication/34 (for older procedures)
- **License:** no specific licence. The Ministry of Finance confirmed in writing (letter No. 13-09/820, 13 November 2026) that MTender's OCDS data are open data, available for access and re-use by anyone, including for commercial purposes, and that they are not subject to a specific licence: re-use is governed by Moldova's national legal framework for open data and the re-use of public-sector information. OpenCheck records it as `MTender-Open-Data`, commercial use permitted with attribution.
- **Attribution:** "Source: MTender, Ministry of Finance of the Republic of Moldova (public procurement data, in OCDS format)" — the wording the Ministry confirmed as appropriate. Procedures older than OpenCheck's harvest are read from the Open Contracting Partnership's Data Registry copy of the same data. OpenCheck changes the data: it keeps a supplier's latest and largest awards, sums MDL award values and converts dates to the Chișinău day.
- **Data:** for each supplier with a legal person's IDNO, its latest and largest winning awards (buyer, value, procedure, lots, a link to the procurement on MTender) and totals across every winning award in the file. Matched on the IDNO GLEIF files.
- **Note:** MTender publishes awards, not contracts. Natural persons and sole traders are not stored, and the contact points on every party are never read.

## Prozorro — Ukrainian public procurement

- **Website:** https://prozorro.gov.ua/ · API at https://public.api.openprocurement.org/api/2.5/ (read daily by OpenCheck; documentation at https://prozorro-api-docs.readthedocs.io/en/master/)
- **License:** [Creative Commons Attribution 4.0 (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/).
- **Attribution:** "Contains public procurement data from Prozorro, the electronic public procurement system of Ukraine, licensed under CC BY 4.0." OpenCheck changes the data: it keeps a supplier's latest and largest contracts, counts active and terminated contracts only, sums UAH values and converts dates to the Kyiv day.
- **Data:** for each supplier with an eight-digit EDRPOU, its latest and largest contracts (buyer, value, signing day, procedure, a link to the contract on Prozorro) and totals across the contracts changed on Prozorro since OpenCheck's harvest began. Matched on the EDRPOU GLEIF files.
- **Note:** contracts with natural persons (a ten-digit РНОКПП, sole traders included) and with a withheld defence supplier are not stored; signatories, addresses and contact points are never read.

## Compras.gov.br — Brazilian public procurement

- **Website:** https://www.gov.br/compras/pt-br · OCDS copy at the Open Contracting Partnership's Data Registry, https://data.open-contracting.org/en/publication/157
- **License:** [Creative Commons Attribution 4.0 International (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/), as the OCP Data Registry states for the publication.
- **Attribution:** "Contains Compras.gov.br public procurement data published by the Secretaria de Gestão e Inovação (Ministério da Gestão e da Inovação em Serviços Públicos), licensed under CC BY 4.0, via the Open Contracting Partnership's Data Registry." OpenCheck changes the data: it keeps a supplier's latest and largest awards, joins every establishment of a company on its CNPJ root, sums published award values and rounds them to whole reais.
- **Data:** for each supplier CNPJ root, its latest and largest awards (buyer, sphere of government, published value, award day, procedure, legal basis, the establishment that won) and totals across every award since August 2021. Matched on the CNPJ GLEIF files under any Brazilian registration authority.
- **Note:** no supplier name, address or contact point is stored; suppliers identified by a CPF (natural persons) are never read, and CPF-shaped numbers are removed from award descriptions. Values are award values, not money paid: the publication has no contract stage.

## CAIS EOP — Bulgarian public contracts

- **Website:** https://app.eop.bg/today/reporting/open-data (open data of CAIS EOP, the Public Procurement Agency's national e-procurement system) · files at https://storage.eop.bg/ · publishing rules at https://www2.aop.bg/e-uslugi/otvoreni-danni-ot-rop/ · OCDS copy at the Open Contracting Partnership's Data Registry, https://data.open-contracting.org/en/publication/162
- **License:** [Creative Commons Zero 1.0 (CC0 1.0)](https://creativecommons.org/publicdomain/zero/1.0/), as the agency's publishing rules for both the JSON files (§ 6) and the OCDS files (§ 7) state, and as each OCDS package's `license` says. The agency recommends a link to the original source.
- **Attribution:** "Contains public procurement data published by the Public Procurement Agency of Bulgaria (Агенция по обществени поръчки) from CAIS EOP, dedicated to the public domain under CC0 1.0." OpenCheck changes the data: it keeps a supplier's latest and largest contracts, sums published contract values per currency (leaving out framework agreements) and rounds them to whole units, and replaces a contract with its latest OCDS amendment.
- **Data:** for each supplier ЕИК, its latest and largest contracts (buyer, value in the currency published, signing day, procedure, EU funding, a link to the procurement on CAIS EOP) and totals across every contract since 2020: the JSON contracts files for contracts published before 2026, the OCDS files from 2026. Matched on the ЕИК GLEIF files under the Registry Agency, BULSTAT or the non-profit register.
- **Note:** no supplier name, address or contact point is stored. Suppliers whose identifier is withheld (natural persons), ten-digit numbers (a personal ЕГН has ten digits), placeholders and OCDS suppliers with an address outside Bulgaria are never read, and ten-digit numbers are removed from contract titles. Values are contract values, not money paid, and leva and euros are never added together.
## SEAO — Québec public contracts

- **Website:** https://www.donneesquebec.ca/recherche/dataset/systeme-electronique-dappel-doffres-seao (the Système électronique d'appel d'offres open data on Données Québec) · notices on https://seao.gouv.qc.ca/ · OCDS copy at the Open Contracting Partnership's Data Registry, https://data.open-contracting.org/en/publication/79
- **License:** [Creative Commons Attribution 4.0 International (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/), the licence Données Québec gives the dataset (checked 14 Dec 2026).
- **Attribution:** "Contains information from \"Système électronique d'appel d'offres (SEAO)\", published by the Secrétariat du Conseil du trésor on Données Québec under CC BY 4.0, via the Open Contracting Partnership's Data Registry. OpenCheck is not endorsed by the Gouvernement du Québec." OpenCheck changes the data: it keeps a supplier's latest and largest awards, leaves out cancelled awards, sums published award values and rounds them to whole dollars, and rebuilds notice links on the current SEAO host.
- **Data:** for each supplier with a NEQ, its latest and largest awards (buyer, municipal or provincial, published value, award day, procurement method, category, contract amendments, a link to the SEAO notice) and totals across every award since 2004. Matched on the NEQ GLEIF files under the REQ.
- **Note:** no supplier name, address or contact point is stored, losing bids are not read, and sole proprietorships (whose SEAO name is the proprietor's own) are left out. Données Québec asks reusers not to suggest official status or endorsement; Québec government marks are not covered by the licence.

## Peru — OECE Registro Nacional de Proveedores (declared legal make-up of suppliers)

- **Website:** https://www.gob.pe/oece · dataset at https://www.datosabiertos.gob.pe/dataset/personas-declaradas-en-la-conformaci%C3%B3n-jur%C3%ADdica-de-proveedores-en-el-registro-nacional-de-0
- **License:** [Open Data Commons Attribution License (ODC-By 1.0)](https://opendatacommons.org/licenses/by/1-0/), as stated in the publisher's metadata document attached to the dataset (the portal's licence field reads "License Not Specified"; OECE was asked to correct it).
- **Attribution:** "Contains information from the Registro Nacional de Proveedores (Personas declaradas en la conformación jurídica de proveedores), Organismo Especializado para las Contrataciones Públicas Eficientes (OECE), Peru, published under the Open Data Commons Attribution License."
- **Data:** for each supplier registered to sell to the Peruvian state, keyed on its RUC, the partners or shareholders, legal representatives and governing-body members it declared to the RNP, and its legal form — no percentages, no supplier name and no status. A supplier's self-declaration to a procurement regulator, not a company or beneficial ownership register.
- **Access:** the monthly `conformacion_juridica.csv` attached to OECE's Confluence page, built into a SQLite index by `scripts/build_oece_rnp_index.py` on GitHub Actions (`refresh-oece-rnp-index.yml`, skipped when the attachment is unchanged), shipped as the `oece-rnp-index` release asset and downloaded by the backend at boot.
- **Note:** every person's document number (DNI, carnet de extranjería, passport) is removed when the index is built, and a natural person's `10…` RUC too (Ley 29733); a company member's RUC is kept.
- **Entry point:** `pe_ruc` (11-digit RUC with its check digit) derived from GLEIF RA codes `RA000689` (SUNAT), `RA000482` (SUNARP), `RA000979` (SMV) and `RA000980` (SBS).

## Chile — SII company lists and Registro de Empresas y Sociedades (RES)

- **Website:** https://www.sii.cl/ (Servicio de Impuestos Internos) · names list at https://www.sii.cl/estadisticas/nominas/nominapersonasjuridicas.htm · composition list at https://www.sii.cl/sobre_el_sii/composicion_sociedades.zip · RES at https://datos.gob.cl/dataset/registro-de-empresas-y-sociedades
- **License (SII lists):** none published. Asked through a transparency request (AE006W50032917), the SII replied on 7 Dec 2026 (Res. Ex. LTNot 0032917) that the request fell outside Ley 20.285 and that the lists are public information. The SII's site terms (https://www.sii.cl/sobre_el_sii/terminos_sitio_web.html, §4) speak of personal, non-commercial use. OpenCheck carries them as `SII-Public-Information`, commercial use and redistribution conditional, and every SII-derived statement says so in a note.
- **License (RES):** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), as datos.gob.cl publishes it.
- **Attribution:** "Fuente: Servicio de Impuestos Internos (SII), Chile — nómina de personas jurídicas y composición de sociedades. Contains information from the Registro de Empresas y Sociedades, Ministerio de Economía, Fomento y Turismo, Chile, published under CC BY 4.0."
- **Data:** every legal person the SII lists (name, tax subtype, start of activities, término de giro notice) and each company's partners and shareholders with their percentages as the SII records them; the RES adds the constitution date, legal form, capital and comuna of companies formed through it. Natural persons are never named: the SII's aggregated "Personas Naturales" row becomes an unspecified party, and the builder drops the personal-data subtypes (311–315).
- **Access:** the SII's two zip files and the RES CSVs on datos.gob.cl, built monthly into a SQLite index by `scripts/build_sii_chile_index.py` on GitHub Actions (`refresh-sii-chile-index.yml`), shipped as the `sii-chile-index` release asset and downloaded by the backend at boot.
- **Entry point:** `cl_rut` (a RUT with a valid check digit) derived from GLEIF RA codes `RA000787`, `RA000090`, `RA000091`, `RA000785` and `RA000846`.

## Global Energy Monitor (GEM) / Climate TRACE

- **Data (GEM):** Ownership of fossil-fuel infrastructure assets worldwide — power plants, oil and gas fields, coal mines, pipelines, and related facilities. The ownership tracker (`all_entities.csv` and related files inside `ownership.zip`, with fresher bi-monthly copies in the Climate TRACE GCS bucket at `storage.googleapis.com/climate_trace/ownership/`) maps facility owners to named legal entities with LEI codes where known. OpenCheck downloads this data at startup and uses it to bridge LEI → GEM entity ID, enabling ESG screening by LEI.
- **Data (GEM Global Energy Ownership Tracker):** Per-tracker ownership-closure data (coal, oil & gas and bioenergy plants, coal and iron ore mines, gas and oil/NGL pipelines, steel, cement, and — from the November 2026 release — LNG terminals and chemicals plants) from the [Global Energy Ownership Tracker](https://globalenergymonitor.org/projects/global-energy-ownership-tracker/) xlsx releases. Because the xlsx sits behind a download form it cannot be fetched at runtime; `backend/scripts/build_geot_projects.py` condenses each release into the committed artifact `backend/opencheck/data/geot_projects.json.gz` (per-entity live/operating/≥50%-controlled project counts per tracker). Recommended citation: "Global Energy Monitor, Global Energy Ownership Tracker, November 2026 release." (The citation names the release the committed artifact was built from — `meta.release` in the artifact — and moves with each rebuild; it had stayed on May 2026 through two rebuilds.)
- **Data (Climate TRACE):** Satellite- and sensor-derived greenhouse gas emissions estimates per asset and per owner. OpenCheck queries the Climate TRACE API v7 to retrieve aggregate CO₂e (GWP 100-year) totals and sector-level breakdowns for any entity found in the GEM ownership index.
- **GEM ownership data:** <https://globalenergymonitor.org/> — `ownership.zip` published at <https://github.com/climatetracecoalition/climate-trace-tools/tree/main/climate_trace_tools/data/ownership>
- **Climate TRACE API:** <https://api.climatetrace.org/> — documentation at <https://api.climatetrace.org/docs>
- **License (GEM):** [Creative Commons Attribution 4.0 International Public License](https://globalenergymonitor.org/creative-commons-license), as Global Energy Monitor publishes it (licence id `GEM-CC-BY-4.0` in OpenCheck)
- **License (Climate TRACE):** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** "Fossil-fuel asset ownership data from Global Energy Monitor, CC BY 4.0. Emissions estimates from Climate TRACE, CC BY 4.0."
- **Entry point:** LEI matched against the GEM ownership index; Climate TRACE API queried for entities found in that index
- **Category:** ESG — this data is surfaced in a separate Environmental, Social, and Governance (ESG) Data panel in the OpenCheck UI, distinct from the customer due diligence sources above
- **Note:** OpenCheck uses the GEM ownership data directly under its CC BY 4.0 licence. The OpenSanctions GEM dataset is **not** used, as OpenSanctions applies a CC BY-NC 4.0 licence to all its datasets (including the GEM-derived one), which would restrict commercial use. The source file is re-downloaded on each server start because Render's filesystem is ephemeral.

## EITI — Extractive Industries Transparency Initiative

- **Data:** Company-level payments to governments (taxes, royalties, licence fees and other fiscal flows) disclosed under the EITI Standard by 65+ implementing countries, with GFS revenue classification and USD-normalised amounts. Organisation matching uses the committed index `backend/opencheck/data/eiti_organisations.json.gz`, built by `backend/scripts/build_eiti_index.py` from the full `/api/v2.0/organisation` table (the API's documented `identification` filter is not implemented server-side, verified 2026-07-07). Per-company payment rows are fetched live from `/api/v2.0/revenue?organisation={id}`.
- **API:** <https://eiti.org/api> — OAS spec at <https://eiti.org/openapi/rest?_format=json>
- **License:** EITI content-use policy — free republication with credit; open-data commitment at <https://eiti.org/open-data>
- **Attribution:** "EITI International Secretariat, eiti.org"
- **Entry point:** GLEIF `registeredAs` + jurisdiction matched against EITI national identifications (verified formats: GB Companies House numbers, NO orgnr, NL KvK-adjacent)
- **Category:** ESG — payments-to-governments card in the ESG panel, alongside GEM/Climate TRACE

## EITI Company Assessment

- **Data:** EITI's assessment of its **supporting companies** — the multinationals that fund and endorse the EITI — against nine expectations, published in the EITI global database at <https://eiti-database.eiti.org/>. Two matter here: **expectation 6, "Company disclose beneficial ownership"** (a per-company, per-year result, with links to the disclosure where EITI captured them) and **expectation 2, "Company publish a list of controlled subsidiaries"**, together with the declared list itself — 1,230 parent-to-child rows across 51 EITI implementing countries. This records a company's *disclosure posture*, not its ownership. The declared subsidiaries are names and countries only: EITI publishes no identifier, percentage or share class for them, so OpenCheck renders them as evidence and does not map them into the ownership graph. Supporting companies are resolved to LEIs once, offline, by `backend/scripts/build_eiti_assessment_index.py`, which refuses to write an index until a human has reviewed every match; 64 of 99 are resolved. EITI publishes a `legal_entity_id` column but it is populated for 3 companies of 10,116, and its `eiti_id_company` is a name-derived deduplication key rather than a registry number, so **no identifier from this source is asserted as a cross-source identifier**.
- **API:** Datasette 1.0 JSON/CSV/SQL — <https://eiti-database.eiti.org/eiti_database/-/query.json>
- **License:** EITI content-use policy — free republication with credit; open-data commitment at <https://eiti.org/open-data>
- **Attribution:** "EITI International Secretariat, eiti.org"
- **Entry point:** subject LEI matched against the committed assessment index
- **Category:** ESG — beneficial ownership disclosure and declared-subsidiary card in the Climate & ESG panel

## EITI State-Owned Enterprises Database

- **Data:** State-owned enterprises reported through the EITI (~100 SOEs across implementing countries), published via a Datasette instance at <https://soe-database.eiti.org/eiti_database>. Provides the state-ownership classification plus SOE context (sector, commodities, audited-financial-statement links, stock-exchange listings, `opencorporates_id`). Distinct from the main EITI adapter (payments to governments): its value is a state-ownership context signal, not payments. Each SOE is resolved to an LEI once, at index-build time, via GLEIF (`opencorporates_id` → reverse lookup, name+country fallback) by `backend/scripts/build_eiti_soe_index.py`, producing the committed `backend/opencheck/data/eiti_soe_index.json.gz`. The SOE database does not publish the LEI, so it is not asserted as a cross-source identifier.
- **API:** Datasette JSON/CSV/SQL — <https://soe-database.eiti.org/eiti_database/companies.json>
- **License:** EITI content-use policy — free republication with credit; open-data commitment at <https://eiti.org/open-data>. (Used directly from EITI rather than via the OpenSanctions `eiti_soe` mirror, which applies CC BY-NC 4.0.)
- **Attribution:** "EITI International Secretariat, eiti.org"
- **Entry point:** subject LEI matched against the committed SOE index
- **Category:** CDD — surfaces the `STATE_CONTROLLED` risk signal via a `stateBody` government + `controlByLegalFramework` relationship in the BODS mapping

## EITI countries — national beneficial ownership registers (pooled)

- **Data:** Beneficial ownership of extractive companies pooled from the national BO registers of EITI implementing countries — one OpenCheck source, several registers, each harvested offline by `backend/scripts/build_eiti_bo_index.py` into the committed, LEI-keyed `backend/opencheck/data/eiti_bo_index.json.gz`. At launch: **DRC** — ITIE-RDC Registre des propriétaires effectifs at <https://www.itierdc.net/donnees/> (bulk XLSX export; ownership %, voting rights, PEP flags; Loi n°25/048 du 1 juillet 2025); **Armenia** — beneficial ownership declarations on the State Register at <https://old.e-register.am/> (per-declaration BODS v0.2 JSON, upconverted to v0.4; seed list: EITI Armenia's declaring mining companies at eiti.am); **Nigeria** — the CAC PSC harvest (see the Nigeria CAC section) filtered to NEITI solid-minerals-covered companies, with dated filter evidence per record. Indonesia slot reserved (AHU API in maintenance). The index is LEI-only: each company is resolved to an LEI at build time via GLEIF; unmatched companies remain in the committed raw harvests and the artifact manifest counts them.
- **License:** Public registers. The DRC and Armenia registers state no licence terms — their data is included with attribution (decision recorded 2026-08-18); Nigeria CAC is a public register with no non-commercial restriction. Tajikistan's register was excluded because it asserts all rights reserved.
- **Attribution:** "ITIE-RDC (itierdc.net)"; "Ministry of Justice of the Republic of Armenia — State Register (old.e-register.am)"; "Corporate Affairs Commission (CAC), Federal Republic of Nigeria — bor.cac.gov.ng"; seed lists: "EITI Armenia (eiti.am)", "NEITI (neiti.gov.ng)"
- **Entry point:** subject LEI matched against the committed pooled index
- **Category:** CDD — register-published beneficial ownership (BODS v0.4) for extractive companies; asserts only register-published identifiers (`am_regnum`, `am_tin`, `ng_cac_rc`, `cd_nif`), never the derived LEI

## Zambia EITI data portal

- **Data:** Zambia Revenue Authority (ZRA) tax receipts by year and tax type (2022–2024), the EITI reconciliation payment report (2021–2023), company employment (2022–2023), the mining-rights cadastre (2023 – Q2 2025) and the Water Resources Management Authority (WARMA) water-permit offences list, from the Zambia EITI (ZEITI) portal at <https://portal.zambiaeiti.org/> (keyless JSON API at `/api/public/v1`). Every row is keyed on the ZRA Taxpayer Identification Number (TPIN), while GLEIF files the PACRA registration number for Zambian LEIs, so `backend/scripts/build_eiti_zambia_index.py` matches each Zambian LEI to the ZRA tables by normalised legal name to find its TPIN, then joins every other table on the TPIN. Output: the committed, LEI-keyed `backend/opencheck/data/eiti_zambia_index.json.gz` (12 of 69 Zambian LEIs, 7 October 2026). ZRA receipts are taken one table per payment year — the portal's tables overlap — and never summed across tables.
- **License:** ZEITI Open Data Policy (2016) — <https://eiti.org/sites/default/files/attachments/zambia_open_data_policy.pdf>. The policy adopts the Open Definition (data "freely used, modified, and shared by anyone for any purpose") but names no specific licence; the 2026 EITI Validation scores Zambia "Very good" on Requirement 7.2 and notes the policy permits unrestricted publication and use.
- **Attribution:** "Zambia Extractive Industries Transparency Initiative (ZEITI) — portal.zambiaeiti.org"; underlying data from the Zambia Revenue Authority, the Ministry of Mines and Minerals Development and WARMA
- **Entry point:** subject LEI matched against the committed index
- **Category:** ESG — payments, employment, mining rights and water-permit offences; asserts the portal-published TPIN (`zm_tpin`, BODS scheme `ZM-TPIN`), never the name-matched LEI

## ESTMA — payments to governments (Natural Resources Canada, via Statistics Canada)

- **Data:** Reports filed under Canada's Extractive Sector Transparency Measures Act (ESTMA): payments of CAD 100,000 or more to governments in Canada and abroad, by payee and by project, per reporting period. Collected by Natural Resources Canada and republished by Statistics Canada as one SDMX-CSV file, rebuilt weekly (`https://www150.statcan.gc.ca/n1/pub/71-607-x/2022008/STC_DF_ESTMA-eng.csv`, keyless; landing page <https://www150.statcan.gc.ca/n1/pub/71-607-x/71-607-x2022008-eng.htm>). `backend/scripts/build_estma_index.py` packs it into the `estma-index` release asset weekly (`.github/workflows/refresh-estma-index.yml`).
- **License:** Statistics Canada Open Licence — <https://www.statcan.gc.ca/en/reference/licence> (commercial use permitted, attribution required, no share-alike)
- **Attribution:** "Source: Statistics Canada, Extractive Sector Transparency Measures Act data, collected by Natural Resources Canada"
- **Entry point:** subject LEI matched against the committed, hand-reviewed crosswalk `backend/opencheck/data/estma_lei_crosswalk.csv` (the ESTMA file carries no LEI or business number)
- **Category:** ESG — asserts only the ESTMA entity ID (`ca_estma_id`, BODS scheme `CA-ESTMA`); the LEI is carried as an annotation, never an identifier

## NRGI National Oil Company Database (Natural Resource Governance Institute)

- **Data:** Comparable financial, fiscal-transfer, production and reporting indicators for 71 national oil companies, 2011–2025, from <https://www.nationaloilcompanydata.org/> (one keyless CSV at `/api/export`). `backend/scripts/build_nrgi_noc.py` keeps the indicators the Climate & ESG card shows in the committed `backend/opencheck/data/nrgi_noc.json.gz`; rebuilt by hand when NRGI publishes a new edition (current: December 2025).
- **License:** CC BY-SA 4.0 — <https://creativecommons.org/licenses/by-sa/4.0/> (share-alike); terms of use <https://www.nationaloilcompanydata.org/legal/terms-of-use>. NRGI says the data is not intended for use in investment decisions and gives no warranty.
- **Attribution:** "Natural Resource Governance Institute, National Oil Company Database" (NRGI's own citation)
- **Entry point:** subject LEI matched against the committed, hand-reviewed crosswalk `backend/opencheck/data/nrgi_noc_lei_crosswalk.csv` (NRGI names companies by a short name and carries no LEI)
- **Category:** ESG — asserts no identifier; the LEI is carried as an annotation. No ownership or state share is read into inclusion in NRGI's list.

## Taxplorer (links only)

- **Data:** Links to group pages on <https://www.taxplorer.eu/>, which collects public country-by-country tax reports. OpenCheck copies no figure and no reporting year; `backend/opencheck/data/taxplorer_lei_crosswalk.csv` holds the group name, the parent company's name, the page address and the LEI OpenCheck matched to it.
- **License:** Taxplorer's data is CC BY-NC-ND 4.0, and its terms (<https://www.taxplorer.eu/licence/>) ask for permission before a substantial part is republished. Nothing in an OpenCheck export comes from it.
- **Attribution:** Taxplorer; Aliprandi, G., Borders, K., Gabriel, F., von Zedlitz, G. (2022)
- **Entry point:** subject LEI looked up in the crosswalk, which was matched on the parent's legal name and country (Taxplorer carries no LEI)
- **Category:** context on the Climate & ESG tab. Not a source: no identifier, no BODS, no signal.

## Wikirate

- **Data:** Open, community-researched corporate ESG metric answers (environment, human rights, supply chains, governance) from metric designers such as the World Benchmarking Alliance, Net Zero Tracker, Fashion Revolution and the Business & Human Rights Resource Centre. OpenCheck shows the total number of data points plus a sample of the most recent researched answers (sorted most-recent-year-first) and links out to wikirate.org for the full record. Wikirate Company cards independently publish LEI, Wikidata QID, OpenCorporates ID, UK company number, SEC CIK, ABN/ACN and ISIN identifiers, making Wikirate a strong cross-source corroborator. Wikirate is a GODIN member.
- **API:** Wikirate REST API (Wikirate 2.0) — <https://wikirate.org/api>, `https://data.wikirate.org/rest/v1`: company resolution via `GET /v1_companies?company_identifiers->>legal_entity_identifier=eq.{LEI}` (Wikidata fallback on `->>wikidata`), totals via `GET /v1_answers?company_id=eq.{id}` with `Prefer: count=exact`, latest researched answers via `metric_type=eq.researched&order=year.desc,id.asc`; headers `apikey` (publishable key), `x-api-token` (personal token), `Accept-Profile: api`. Used when `WIKIRATE_PUBLISHABLE_KEY` and `WIKIRATE_API_TOKEN` are set; otherwise the Decko card REST API on the legacy platform — <https://legacy.wikirate.org/use_the_API> (moved from wikirate.org on 1 Nov 2026, available until 31 Dec 2026); company resolution via `GET /Companies.json?filter[company_identifier[value]]={LEI|QID}` (the flat `filter[company_identifier]` shape 500s server-side, verified 2026-07-07); answers via `GET /~{card_id}+Answer.json` (`filter[metric_type][]=researched&sort_by=year&sort_dir=desc` per the Wikirate team, 2026-07-24; `view=count`)
- **License:** CC BY 4.0 — stated in every API response (the REST API states it per answer; a sample answer under another licence is left out and counted)
- **Attribution:** "Wikirate.org, licensed under CC BY 4.0" — <https://wikirate.org/Attribution_Guide>
- **Entry point:** LEI (Wikidata Q-ID fallback); requires either `WIKIRATE_PUBLISHABLE_KEY` + `WIKIRATE_API_TOKEN` (REST API) or `WIKIRATE_API_KEY` (legacy API; Cloudflare blocks anonymous server-side requests and the `X-API-Key` header bypasses it; rate limit 60 req/min)
- **Category:** ESG — metric-answers card in the ESG panel, alongside GEM/Climate TRACE and EITI

## OpenAleph

- **Data:** investigative data collections (company registries, leaks, sanctions lists, court records)
- **Endpoint:** <https://darc.zone/> (DARC.ZONE, formerly search.openaleph.org)
- **License:** per-collection (CC BY, CC BY-SA, or restricted). OpenCheck reads each collection's license metadata from the API and surfaces it on the source card.
- **Attribution:** per-collection, e.g. "Data from [collection name] in OpenAleph, licensed [license]."
- **Note:** The OpenAleph adapter is implemented but currently disabled in the registry. Its API is name-keyed rather than identifier-keyed, which does not fit the LEI-anchored flow cleanly yet.

## OECD-UNSD Multinational Enterprise Information Platform (MEIP)

- **Data:** the annual "Global Register" of the world's 500 largest multinational enterprise groups and their subsidiaries (126,658 entities in the 31 December 2024 edition), published by the OECD in **BODS v0.4** since September 2026 — an entity statement per company and an `unknownInterest` relationship from each subsidiary to its group head, with the OECD's hierarchy classification. The Global Register spreadsheet supplies each member's immediate parent, which the BODS file omits.
- **Platform:** <https://www.oecd.org/en/data/dashboards/oecd-unsd-multinational-enterprise-information-platform.html>
- **License:** [OECD Terms and Conditions](https://www.oecd.org/termsandconditions/) — reuse and redistribution permitted with attribution.
- **Attribution:** "OECD-UNSD Multinational Enterprise Information Platform (MEIP), Global Register — © OECD."
- **Entry point:** subject LEI matched against the local `meip.sqlite` store, packed from the OECD's BODS JSONL and the Global Register XLSX by `backend/scripts/build_meip.py` and published as a GitHub release asset (`meip-bods-2024`) that the backend downloads at boot. The Phase 69 JSON tables remain as a fallback for the Subsidiaries tab only.
- **Category:** **CDD** — a source since Phase 208 (it was a signpost card from Phase 69). The OECD's statements are passed through unmodified (`map_meip`), so what OpenCheck shows is what the OECD published: the finding sentence names the group a company is *listed in* and never says "owned by", because the register records group membership under a statistical methodology, not shareholding. Where a head record carries the LEI of a different legal entity in the group (about 4% of heads), or a company is listed in two groups, that is shown as published beside GLEIF Level 2 rather than corrected.

---

## Companies at one registered address (counts derived from nine registers)

- **Data:** for each registered address with ten or more live companies, a hash of the address and the number of companies. No address, name or company number.
- **Derived from:** CRO (Ireland), Companies House (UK), KBO/BCE (Belgium), Bolagsverket (Sweden), Corporations Canada, DRCOR (Cyprus), ICA (Israel), JAR (Lithuania) and AJPES (Slovenia), each under the licence and attribution given in its own section
- **Access:** built monthly from the registers' bulk files by `backend/scripts/build_address_counts.py` (`refresh-address-counts.yml`), shipped as the `address-counts-index` release asset and downloaded by the backend at boot

---

## BODS — Beneficial Ownership Data Standard

Exports conform to the [Beneficial Ownership Data Standard (BODS)](https://standard.openownership.org/en/0.4.0/), a project of Open Ownership.

---

If you export OpenCheck data that includes content derived from any CC BY-NC source (OpenSanctions, EveryPolitician, some OpenAleph collections), your use of that data is constrained by the non-commercial license. OpenCheck warns you about this at export time.

## Bundled fonts (share-card renderer)

- **Bitter** (Bold) — copyright The Bitter Project Authors, licensed under the SIL Open Font License 1.1 (<https://openfontlicense.org>). Bundled at `backend/opencheck/assets/fonts/` for server-side rendering of the `/og/{lei}.png` share card.
- **DM Sans** (Regular/Medium/Bold) — copyright The DM Sans Project Authors, licensed under the SIL Open Font License 1.1. Same location and purpose.

## Bundled fonts (web app)

- **Bitter** (variable), **DM Sans** (variable) and **DM Mono** (400, 500) — copyright The Bitter Project Authors, The DM Sans Project Authors and The DM Mono Project Authors, each licensed under the SIL Open Font License 1.1 (<https://openfontlicense.org>). The woff2 files come from Fontsource 5.3.0 and are served by the app itself from `frontend/src/assets/fonts/` (licence texts beside them), declared in `frontend/src/fonts.css`, in place of Google Fonts.
