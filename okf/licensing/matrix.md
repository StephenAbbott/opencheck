---
type: Reference
title: Licensing compatibility matrix
description: Per-source licence terms (commercial use, attribution, share-alike) for combining OpenCheck data in exports. Most-restrictive licence wins.
resource: /license-matrix
tags: [licensing, export, compliance]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-30T18:42:10Z
verified:
- by: human:StephenAbbott
  at: 2026-12-16T00:00:00Z
stale_after: 2027-12-16T00:00:00Z
sources:
- id: licensing-module
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/licensing.py
  title: OpenCheck licence classification (opencheck.licensing)
  author: team:opencheck
  last_modified: 2026-12-28T15:54:55Z
- id: attributions
  resource: https://github.com/StephenAbbott/opencheck/blob/main/ATTRIBUTIONS.md
  title: OpenCheck source attributions
  author: team:opencheck
---

# Source licence matrix

Generated from the live registry. The OpenCheck `/license-matrix` API endpoint and the `LICENSES.md` in every export bundle carry the same data.[^attributions]

| Source | Licence | Commercial | Attribution | Share-alike |
|---|---|---|---|---|
| Australian Business Register (ABN Lookup) (`abr_australia`) | `CC-BY-3.0-AU` | yes | yes | no |
| Singapore ACRA — Accounting and Corporate Regulatory Authority (`acra_singapore`) | `Singapore-OGL-1.0` | yes | yes | no |
| ANAF — Agenția Națională de Administrare Fiscală (Romania) (`anaf_romania`) | `No stated licence — public register, attribution requested` | conditional | yes | no |
| APR — Business Registers Agency company register (Serbia) (`apr_serbia`) | `SODL-1.0` | yes | yes | no |
| ARES (Czechia) (`ares`) | `CC-BY-4.0` | yes | yes | no |
| Estonian e-Business Register (e-Äriregister) (`ariregister`) | `CC-BY-4.0` | yes | yes | no |
| ASIC company register (`asic_companies`) | `CC-BY-3.0-AU` | yes | yes | no |
| ASP — State Register of Legal Entities (Moldova) (`asp_moldova`) | `DATASET.GOV.MD-Reuse` | yes | yes | no |
| Registro Único de Audiencias de Gestión de Intereses (Argentina) (`audiencias_argentina`) | `CC-BY-4.0` | yes | yes | no |
| AusTender — Australian Government contracts (`austender`) | `CC-BY-3.0-AU` | yes | yes | no |
| Belgian Crossroads Bank for Enterprises (BCE/KBO) (`bce_belgium`) | `Custom-KBO-Reuse` | conditional | yes | no |
| CAIS EOP — Bulgarian public contracts (`bg_ppa`) | `CC0-1.0` | yes | no | no |
| Commercial Register — Bulgaria (Registry Agency) (`bg_tr`) | `CC0-1.0` | yes | no | no |
| Bolagsverket — Swedish Companies Registration Office (`bolagsverket`) | `SE-PSI` | yes | yes | no |
| BORME — Boletín Oficial del Registro Mercantil (Spain) (`borme`) | `BOE-Reuse-2024` | yes | yes | no |
| Brønnøysundregistrene — Norwegian Register Centre (`brreg`) | `NLOD-2.0` | yes | yes | no |
| Mongolia — General Authority for State Registration (`burtgel_mongolia`) | `CC-BY-4.0` | yes | yes | no |
| Nigeria CAC — Persons with Significant Control register (`cac_nigeria`) | `Public register (bor.cac.gov.ng)` | conditional | yes | no |
| Charity Commission for England and Wales — Register of Charities (`ccew`) | `OGL-3.0` | yes | yes | no |
| Charity Commission for Northern Ireland — Register of Charities (`ccni`) | `OGL-3.0` | yes | yes | no |
| ChileCompra — Mercado Público (Chilean public procurement) (`chilecompra`) | `CC0-1.0` | yes | no | no |
| Global Energy Monitor / Climate TRACE (`climatetrace`) | `GEM-CC-BY-4.0` | yes | yes | no |
| Receita Federal — CNPJ register (Brazil) (`cnpj_brazil`) | `BR-Open-Data` | conditional | yes | no |
| UK Companies House (`companies_house`) | `Crown-Copyright` | yes | no | no |
| Compras.gov.br — Brazilian public procurement (`compras_gov_br`) | `CC-BY-4.0` | yes | yes | no |
| Corporations Canada — ISED federal register (`corporations_canada`) | `OGL-Canada-2.0` | yes | yes | no |
| Hong Kong Companies Registry (`cr_hongkong`) | `DATA.GOV.HK-Terms` | yes | yes | no |
| CRO — Companies Registration Office Ireland (`cro`) | `CC-BY-4.0` | yes | yes | no |
| Connecticut Secretary of the State — Business Registry (`ct_sots`) | `CT-Open-Data` | yes | no | no |
| CVR — Det Centrale Virksomhedsregister (`cvr_denmark`) | `Danish Open Government Data (CVR brugervilkår)` | yes | yes | no |
| Cyprus DRCOR — Registrar of Companies (`cyprus_drcor`) | `CC-BY-4.0` | yes | yes | no |
| Open DART — Korean disclosure filings (FSS) (`dart_korea`) | `KR-Public-Data` | yes | no | no |
| DGCP — Dominican Republic public procurement (`dgcp_dominican`) | `ODbL-1.0` | yes | yes | yes |
| DLCP — Department of Licensing and Consumer Protection Corporations Division (Washington, DC) (`dlcp_dc`) | `CC-BY-4.0` | yes | yes | no |
| ЄДР — Unified State Register of Legal Entities (Ukraine) (`edr_ukraine`) | `CC-BY-4.0` | yes | yes | no |
| EITI — Extractive Industries Transparency Initiative (`eiti`) | `EITI open data (free reuse with attribution)` | yes | yes | no |
| EITI Company Assessment (`eiti_assessment`) | `EITI content-use policy (free reuse with attribution)` | conditional | yes | no |
| EITI countries — national beneficial ownership registers (`eiti_bo`) | `Public registers; DRC and Armenia state no licence — included with attribution (see the artifact manifest for per-register terms)` | conditional | yes | no |
| EITI State-Owned Enterprises Database (`eiti_soe`) | `EITI open data (free reuse with attribution)` | yes | yes | no |
| Zambia EITI data portal (`eiti_zambia`) | `ZEITI Open Data Policy (2016) — open data, no named licence` | yes | yes | no |
| ESTMA payments to governments (Canada) (`estma`) | `StatCan-Open-Licence` | yes | yes | no |
| EveryPolitician (`everypolitician`) | `CC-BY-NC-4.0` | no | yes | no |
| Find a Tender (UK public procurement) (`find_tender_uk`) | `OGL-3.0` | yes | yes | no |
| FINTRAC Money Services Business registry (Canada) (`fintrac_msb`) | `OGL-Canada-2.0` | yes | yes | no |
| Firmenbuch — Austrian Commercial Register (`firmenbuch`) | `CC-BY-4.0` | yes | yes | no |
| Taiwan company register (MOEA GCIS) (`gcis_taiwan`) | `OGDL-Taiwan-1.0` | yes | yes | no |
| ΓΕΜΗ — Greek General Commercial Registry (`gemi_greece`) | `ODC-BY-1.0` | yes | yes | no |
| GLEIF (`gleif`) | `CC0-1.0` | yes | no | no |
| Grants and Contributions — Government of Canada proactive disclosure (`grants_canada`) | `OGL-Canada-2.0` | yes | yes | no |
| HATVP — Register of interest representatives (France) (`hatvp_lobbying`) | `Licence Ouverte / Open Licence 2.0` | yes | yes | no |
| Israel Corporations Authority — Registrar of Companies and Partnerships (`ica_israel`) | `data.gov.il open data (free use with attribution; partnerships CC BY)` | yes | yes | no |
| INPI — Registre National des Entreprises (`inpi`) | `Licence Ouverte / Open Licence 2.0` | yes | yes | no |
| JAR — Lithuanian Register of Legal Entities (`jar_lithuania`) | `CC-BY-4.0` | yes | yes | no |
| ΚΗΜΔΗΣ — Greek public contracts (`kimdis_greece`) | `CC-BY-4.0` | yes | yes | no |
| KRS — Polish National Court Register (`krs_poland`) | `PL-OGD` | yes | yes | no |
| KvK — Netherlands Chamber of Commerce (`kvk`) | `CC-BY-4.0` | yes | yes | no |
| Malta Business Registry (MBR) (`malta_mbr`) | `CC-BY-4.0` | yes | yes | no |
| Ministry of Corporate Affairs — Company Master Data (India) (`mca_india`) | `GODL-India` | conditional | yes | no |
| OECD-UNSD Multinational Enterprise Information Platform (MEIP) (`meip`) | `OECD-Terms` | yes | yes | no |
| MTender — Moldovan public procurement (`mtender_moldova`) | `MTender-Open-Data` | yes | yes | no |
| NRGI National Oil Company Database (`nrgi_noc`) | `CC-BY-SA-4.0` | yes | yes | yes |
| National Tax Agency — Corporate Number (Japan) (`nta_japan`) | `PDL-1.0` | yes | yes | no |
| New York Department of State — Division of Corporations (`ny_dos`) | `OPEN-NY-Terms` | yes | no | no |
| New Zealand Companies Register (NZBN) (`nz_companies`) | `CC-BY-4.0` | yes | yes | no |
| OECE — Registro Nacional de Proveedores, declared legal make-up of suppliers (Peru) (`oece_rnp`) | `ODC-BY-1.0` | yes | yes | no |
| ONRC — Oficiul Național al Registrului Comerțului (Romania) (`onrc_romania`) | `CC-BY-4.0` | yes | yes | no |
| OpenAleph (`openaleph`) | `per-collection` | conditional | yes | no |
| OpenCorporates (`opencorporates`) | `OC-Terms` | conditional | yes | yes |
| OpenSanctions (`opensanctions`) | `CC-BY-NC-4.0` | no | yes | no |
| Pennsylvania Department of State — registered businesses (`pa_dos`) | `PA-Open-Data` | yes | no | no |
| PRH — Finnish Patent and Registration Office (`prh`) | `CC-BY-4.0` | yes | yes | no |
| Prozorro — Ukrainian public procurement (`prozorro_ukraine`) | `CC-BY-4.0` | yes | yes | no |
| Argentina — Registro Nacional de Sociedades and IGJ (`registro_sociedades_argentina`) | `CC-BY-4.0` | yes | yes | no |
| Registre des entreprises du Québec (`req_quebec`) | `CC-BY-NC-SA-4.0` | no | yes | yes |
| RPO Slovakia (`rpo_slovakia`) | `CC-BY-4.0` | yes | yes | no |
| RPVS Slovakia (`rpvs_slovakia`) | `CC-BY-4.0` | yes | yes | no |
| Colombia RUES — chambers of commerce (Confecámaras) (`rues_colombia`) | `CC-BY-SA-4.0` | yes | yes | yes |
| RÚZ Slovakia (`ruz_slovakia`) | `CC0-1.0` | yes | no | no |
| SEAO — Québec public contracts (`seao_quebec`) | `CC-BY-4.0` | yes | yes | no |
| SEC EDGAR (Schedule 13D/13G) (`sec_edgar`) | `Public Domain` | yes | no | no |
| AJPES — Slovenian Business Register (PRS) (`si_prs`) | `CC-BY-4.0` | yes | yes | no |
| SII company lists and Registro de Empresas y Sociedades (Chile) (`sii_chile`) | `SII-Public-Information` | conditional | yes | no |
| Sirene — INSEE register of legal units (France), with the RNA (`sirene`) | `Licence Ouverte / Open Licence 2.0` | yes | yes | no |
| Sudski registar — Croatian Court Register (`sudreg_croatia`) | `HR-OpenData` | yes | yes | no |
| Florida Division of Corporations (Sunbiz) (`sunbiz_florida`) | `FL-Public-Records` | yes | no | no |
| TED — Tenders Electronic Daily (EU procurement) (`ted_eu`) | `EU open data — Commission Decision 2011/833/EU (free reuse incl. commercial, with attribution)` | yes | yes | no |
| UR — Latvian Register of Enterprises (`ur_latvia`) | `Open Government Data (PSI Directive)` | yes | yes | no |
| Wikidata (`wikidata`) | `CC0-1.0` | yes | no | no |
| Wikirate (`wikirate`) | `CC-BY-4.0` | yes | yes | no |
| Zefix — Swiss Commercial Registry (`zefix`) | `CC-BY-4.0` | yes | yes | no |

# How combined licensing is assessed

When a result combines several sources, the **most restrictive** licence applies to the bundle: a single non-commercial source (e.g. OpenSanctions `CC-BY-NC-4.0`) makes the whole export non-commercial. OpenCheck computes this verdict at export time (`opencheck.licensing.assess`).[^licensing-module]

> This licensing summary is informational only and is not legal advice. Verify each source's licence terms before commercial use or redistribution.

[^licensing-module]: OpenCheck licence classification (opencheck.licensing)
[^attributions]: OpenCheck source attributions
