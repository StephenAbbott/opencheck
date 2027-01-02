---
type: Reference
title: OpenCheck glossary
description: 'What OpenCheck''s words mean: risk and context signals, degraded sources, possible name matches, integrated ownership, disclosure status and every signal code, with the general terms of beneficial ownership.'
resource: /glossary
tags: [glossary, terminology, beneficial-ownership, risk-signals]
status: stable
generated:
  by: process:generate_okf
  at: 2026-12-30T14:24:33Z
sources:
- id: risk-signals
  resource: https://github.com/StephenAbbott/opencheck/blob/main/docs/risk-signals.md
  title: 'OpenCheck risk signals: the codes and their rules'
  author: team:opencheck
  last_modified: 2026-12-30T14:24:33Z
- id: signal-tally
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/signal_tally.py
  title: How OpenCheck counts signals (opencheck.signal_tally)
  author: team:opencheck
  last_modified: 2026-12-26T19:40:37Z
- id: degradation
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/degradation.py
  title: Sources that did not answer (opencheck.degradation)
  author: team:opencheck
  last_modified: 2026-12-11T18:30:30Z
- id: coverage
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/coverage.py
  title: Which sources applied to a lookup (opencheck.coverage)
  author: team:opencheck
  last_modified: 2026-12-01T14:37:25Z
- id: disclosure
  resource: https://github.com/StephenAbbott/opencheck/blob/main/docs/disclosure-status.md
  title: What each source says about owners (docs/disclosure-status.md)
  author: team:opencheck
  last_modified: 2026-12-30T08:35:48Z
- id: knowability
  resource: https://opencheck.world/knowability
  title: What can be known, by country
  author: team:opencheck
- id: integrated-ownership
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/integrated_ownership.py
  title: Integrated ownership along the path (opencheck.integrated_ownership)
  author: team:opencheck
  last_modified: 2026-12-26T19:40:37Z
- id: consistency
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/consistency.py
  title: Records compared (opencheck.consistency)
  author: team:opencheck
  last_modified: 2026-12-21T11:55:52Z
- id: discrepancy-note
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/discrepancy_note.py
  title: The discrepancy note (opencheck.discrepancy_note)
  author: team:opencheck
  last_modified: 2026-12-04T17:05:13Z
- id: dates
  resource: https://github.com/StephenAbbott/opencheck/blob/main/docs/dates.md
  title: Dates in OpenCheck (docs/dates.md)
  author: team:opencheck
  last_modified: 2026-12-28T22:04:41Z
- id: data-dictionary
  resource: https://github.com/StephenAbbott/opencheck/blob/main/docs/data-dictionary.md
  title: The OpenCheck output data dictionary
  author: team:opencheck
  last_modified: 2026-12-30T18:42:25Z
- id: check-modes
  resource: https://github.com/StephenAbbott/opencheck/blob/main/frontend/src/lib/checkMode.ts
  title: The check modes (frontend/src/lib/checkMode.ts)
  author: team:opencheck
  last_modified: 2026-09-24T10:50:53Z
- id: saved-reports
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/saved_reports.py
  title: Saved reports (opencheck.saved_reports)
  author: team:opencheck
  last_modified: 2027-01-02T00:00:53Z
- id: nominees
  resource: https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/bods/nominees.py
  title: Nominee arrangements a register states (opencheck.bods.nominees)
  author: team:opencheck
  last_modified: 2026-08-15T09:38:06Z
- id: bods
  resource: https://standard.openownership.org/en/0.4.0/
  title: Beneficial Ownership Data Standard v0.4
  author: team:open-ownership
- id: bovs
  resource: https://www.openownership.org/en/publications/beneficial-ownership-visualisation-system/
  title: Beneficial Ownership Visualisation System
  author: team:open-ownership
- id: fatf-glossary
  resource: https://www.fatf-gafi.org/en/pages/fatf-glossary.html
  title: FATF Glossary
  author: team:fatf
- id: gleif-lei
  resource: https://www.gleif.org/en/about-lei/introducing-the-legal-entity-identifier-lei
  title: 'GLEIF: Introducing the Legal Entity Identifier'
  author: team:gleif
- id: gleif-level-2
  resource: https://www.gleif.org/en/lei-data/access-and-use-lei-data/level-2-data-who-owns-whom
  title: 'GLEIF Level 2 data: who owns whom'
  author: team:gleif
- id: gleif-ra-list
  resource: https://www.gleif.org/en/about-lei/code-lists/gleif-registration-authorities-list
  title: GLEIF Registration Authorities List
  author: team:gleif
- id: uk-psc
  resource: https://www.gov.uk/guidance/people-with-significant-control-pscs
  title: 'UK guidance: people with significant control'
  author: team:uk-companies-house
- id: uk-roe
  resource: https://www.gov.uk/guidance/register-an-overseas-entity
  title: 'UK guidance: register an overseas entity'
  author: team:uk-companies-house
- id: eu-amld6
  resource: https://eur-lex.europa.eu/eli/dir/2024/1640/oj
  title: Directive (EU) 2024/1640 (the sixth Anti-Money Laundering Directive)
  author: team:european-union
---

# Terms

Generated from `opencheck.glossary`, where each definition is written once. The same text is the page at https://opencheck.world/glossary, and a term's anchor there is its id here.

## Reading a result

OpenCheck's own words for what a check found, and for what it could not find.

<a id="risk-signal"></a>**Risk signal** (`risk_signals[]`, `kind: risk`)

A signal with `kind: risk`. An adverse finding about the company or a party related to it, counted in "N risk signals". Each one states its code, a confidence (high, medium or low), a one-sentence summary and the evidence behind it. It is a factor to weigh, not a suspicion, and does not by itself establish one. OpenCheck does not score or rank companies.[^risk-signals]

See also: [Context signal](#context-signal), [Signal count](#signal-count), [Signal codes](#signal-codes).

<a id="context-signal"></a>**Context signal** (`kind: context`)

A signal with `kind: context`. A structural observation worth showing, never counted as a finding. Examples: an owner registered outside the EU and EEA, a permitted GLEIF reporting exception, the records-compared note.[^risk-signals]

See also: [Risk signal](#risk-signal), [Signal codes](#signal-codes).

<a id="signal-count"></a>**Signal count** (`counts.risk_signals`, `counts.context_signals`)

How many signals a check found, counted one way on every surface: risk findings are the distinct codes of risk signals that are not name-only leads; possible name matches are counted by party and listed for review; context is the distinct codes of context signals.[^signal-tally]

See also: [Possible name match](#possible-name-match).

<a id="possible-name-match"></a>**Possible name match**

A match between a related party, or the company itself, and a sanctions, PEP, debarment or leaks record where nothing but the name agrees: no identifier, birth date, nationality or country in common. However close the names are, it is a lead to review. It is never in the headline, never counted as a risk finding and never asserted as the same person or company.[^signal-tally]

See also: [Signal count](#signal-count), [Related party](#related-party).

<a id="degraded-source"></a>**Degraded source** (`degraded_sources[]`)

A source or screen that did not fully run: it failed, timed out, was rate limited or answered only in part. Each entry names the source, the check it was running and the reason. A check with any degraded source is incomplete for what that source would have covered.[^degradation]

See also: [Coverage](#coverage).

<a id="coverage"></a>**Coverage** (`coverage`)

Which of the sources that apply to a company answered. A source is counted as with data (it returned a record), no record (it answered that it holds nothing on the company) or did not answer (it failed). No record is an answer; did not answer is not.[^coverage]

See also: [Degraded source](#degraded-source), [Knowability](#knowability).

<a id="disclosure-status"></a>**Disclosure status** (`disclosure_status`)

What each source says about the company's owners, in a fixed set of values: Declared, Source says none exist, Exempt, Not provided, None on record, Not public, Not read, No record of the company, Not an ownership source. It describes and never judges: exempt (a listed company) and not public (a closed register) are different from none.[^disclosure]

See also: [Knowability](#knowability), [Coverage](#coverage).

<a id="knowability"></a>**Knowability** (`opencheck_knowability`)

What a country's registers publish about owners, who may see it, and which OpenCheck sources read it, stated as dated facts. It separates a register that does not publish owners from one OpenCheck does not read, so that "no owner found" is not mistaken for a finding.[^knowability]

See also: [Disclosure status](#disclosure-status), [Legitimate interest access](#legitimate-interest).

<a id="integrated-ownership"></a>**Integrated ownership** (`integrated_ownership`)

How much of the company each party holds, directly and through the companies it holds: shares are multiplied along each path and added across paths, and a company's own shares are given back to its other holders. Where one filing states a direct and an indirect share without saying whether they overlap, the figure is a range, from the larger to the two added. Each source is computed on its own; figures from two sources are listed side by side, never added. Shareholdings only — voting rights, roles and control are not shares. For a person it is arithmetic on what was filed, not a determination of beneficial ownership. Context, not a finding.[^integrated-ownership]

See also: [Accounting consolidation](#accounting-consolidation), [Ended relationship](#ended-relationship).

<a id="accounting-consolidation"></a>**Accounting consolidation**

The relationship GLEIF Level 2 records: which parent consolidates a company in its financial statements. It is not a shareholding and carries no percentage, so OpenCheck says "consolidated by", never "owned by", and leaves these links out of ownership figures.[^gleif-level-2]

See also: [Integrated ownership](#integrated-ownership), [GLEIF](#gleif).

<a id="records-compared"></a>**Records compared** (`RECORD_CONSISTENCY`)

The one note OpenCheck makes when two or more sources describe the same company: the fields on which independent sources agree, and each disagreement with both values. A context signal, never a finding.[^consistency]

See also: [Discrepancy note](#discrepancy-note), [Context signal](#context-signal).

<a id="discrepancy-note"></a>**Discrepancy note** (`opencheck_discrepancy_note`)

A drafted note that hands a disagreement between two sources back to the register that holds the record, naming both values and where each was read. OpenCheck drafts it; the reader decides whether to send it.[^discrepancy-note]

See also: [Records compared](#records-compared).

<a id="subject"></a>**Subject**

The company a check is about. Owners and controllers sit above it on the ownership path; subsidiaries sit below it and are reported separately.[^data-dictionary]

See also: [Related party](#related-party), [Declaration subject](#declaration-subject).

<a id="related-party"></a>**Related party**

A person or entity the sources connect to the subject as an owner, controller or officer. A former related party held a role or stake that has ended.[^data-dictionary]

See also: [Subject](#subject), [Ended relationship](#ended-relationship).

<a id="check-mode"></a>**Check mode**

The view of a report. QuickCheck: identity, owners, controllers and risk signals. FullCheck: the ownership network, grown one layer at a time. BackgroundCheck: the people around the company, screened. Subsidiaries, History and Climate & ESG are topic tabs on the same report.[^check-modes]

<a id="saved-report"></a>**Saved report** (`opencheck_save_report`)

OpenCheck's own stored copy of one check, at a link, with a SHA-256 the reader can verify. It replays what the sources said on the day it ran.[^saved-reports]

## Dates and records

How a statement is dated and identified in the BODS v0.4 data OpenCheck writes.

<a id="statement-date"></a>**Statement date** (`statementDate`)

The date a statement's content was true according to its source: the source's own date for the claim where it gives one, else the date of the source's file or extract. It is the source's clock, not OpenCheck's.[^dates]

See also: [Retrieved at](#retrieved-at).

<a id="retrieved-at"></a>**Retrieved at** (`source.retrievedAt`)

When OpenCheck read the record from the source: the live request, or the download or build time of a bulk file. It is OpenCheck's clock and says nothing about when the claim became true.[^dates]

See also: [Statement date](#statement-date).

<a id="ended-relationship"></a>**Ended relationship**

An ownership or control relationship whose every interest has an end date that has passed. It is kept and marked closed, never dropped, and it is left out of current ownership figures.[^dates]

See also: [Undated relationship](#undated-relationship).

<a id="undated-relationship"></a>**Undated relationship**

An ownership or control relationship that no source dates: it is not closed and none of its interests has a start or end date. It is kept and labelled "no date given".[^dates]

See also: [Ended relationship](#ended-relationship).

<a id="declaration-subject"></a>**Declaration subject** (`declarationSubject`)

In BODS v0.4, the record id of the subject of a beneficial ownership network, carried by every statement about that network. In OpenCheck each source's statements name that source's own record of the subject.[^bods]

See also: [Statement id and record id](#statement-id-and-record-id), [Subject](#subject).

<a id="statement-id-and-record-id"></a>**Statement id and record id** (`statementId`, `recordId`)

A record id names the thing a statement is about (a company, a person, a relationship) and stays the same over time. A statement id names one version of what is said about it and changes when the content changes.[^bods]

See also: [Declaration subject](#declaration-subject).

## Beneficial ownership terms

The general vocabulary of beneficial ownership registers and due diligence.

<a id="beneficial-owner"></a>**Beneficial owner (BO)**

The natural person or persons who ultimately own or control a legal entity or arrangement, directly or through other entities. Each country's law sets its own test, often a holding of more than 25%.[^fatf-glossary]

See also: [Ultimate beneficial owner (UBO)](#ubo), [Person with significant control (PSC)](#psc).

<a id="ubo"></a>**Ultimate beneficial owner (UBO)**

Another name for a beneficial owner. "Ultimate" stresses that the owner is the natural person at the end of the chain, not a company along it. OpenCheck says beneficial owner.[^fatf-glossary]

See also: [Beneficial owner (BO)](#beneficial-owner).

<a id="psc"></a>**Person with significant control (PSC)**

The United Kingdom's term for a beneficial owner of a company, filed at Companies House: a person who holds more than 25% of the shares or voting rights, can appoint or remove a majority of the board, or otherwise has significant influence or control.[^uk-psc]

See also: [Relevant legal entity (RLE)](#rle), [Beneficial owner (BO)](#beneficial-owner).

<a id="rle"></a>**Relevant legal entity (RLE)**

A company entered on a UK PSC register in place of a person: it meets a PSC condition and is itself subject to disclosure rules, so its own controllers can be found on its own record.[^uk-psc]

See also: [Person with significant control (PSC)](#psc).

<a id="roe"></a>**Register of Overseas Entities (ROE)**

The UK register, held at Companies House since August 2022, on which an overseas entity that owns UK land must declare its beneficial owners.[^uk-roe]

See also: [Person with significant control (PSC)](#psc), [Nominee arrangement](#nominee).

<a id="nominee"></a>**Nominee arrangement**

An arrangement in which one party (the nominee) holds an interest on behalf of another (the nominator). OpenCheck reports one only where a register states it or a filing says so, as the NOMINEE signal.[^nominees]

See also: [Signal codes](#signal-codes).

<a id="pep"></a>**Politically exposed person (PEP)**

A person who holds or has held a prominent public function, and under most rules their family members and close associates. Being a PEP is not an accusation; it calls for closer due diligence.[^fatf-glossary]

See also: [Signal codes](#signal-codes).

<a id="legitimate-interest"></a>**Legitimate interest access**

The basis on which people other than authorities and obliged entities may see a beneficial ownership register in the European Union, since the Court of Justice ended general public access in November 2022.[^eu-amld6]

See also: [Knowability](#knowability).

## Identifiers and standards

The identifier OpenCheck anchors on and the standards it writes.

<a id="lei"></a>**Legal Entity Identifier (LEI)**

A 20-character identifier for a legal entity, defined by ISO 17442. OpenCheck anchors a check on it: the LEI record names the company's register and number, which lead to the other sources.[^gleif-lei]

See also: [GLEIF](#gleif), [Registration Authority code (RA code)](#ra-code), [Register-anchored lookup](#register-anchored-lookup).

<a id="gleif"></a>**GLEIF**

The Global Legal Entity Identifier Foundation, which oversees the LEI system and publishes every LEI record as open data, including Level 2 parent relationships.[^gleif-lei]

See also: [Legal Entity Identifier (LEI)](#lei), [Accounting consolidation](#accounting-consolidation).

<a id="ra-code"></a>**Registration Authority code (RA code)**

GLEIF's code for the register a company is registered at, for example RA000585 for UK Companies House. OpenCheck uses it to choose which national source to read.[^gleif-ra-list]

See also: [Legal Entity Identifier (LEI)](#lei).

<a id="register-anchored-lookup"></a>**Register-anchored lookup** (`opencheck_register_lookup`)

A check that starts from a company's register number where it has no LEI. Sources that are keyed on the LEI are not read, and the report says so.[^data-dictionary]

See also: [Legal Entity Identifier (LEI)](#lei).

<a id="bods"></a>**Beneficial Ownership Data Standard (BODS)**

Open Ownership's open standard for publishing who owns and controls companies as linked statements. OpenCheck maps every source to BODS v0.4.[^bods]

See also: [Entity, person and relationship statements](#bods-statements), [Interest type](#interest-type).

<a id="bods-statements"></a>**Entity, person and relationship statements**

The three BODS record types. An entity statement describes a company, arrangement or state body; a person statement a natural person; a relationship statement the interests one party holds in another.[^bods]

See also: [Beneficial Ownership Data Standard (BODS)](#bods), [Interest type](#interest-type), [Statement id and record id](#statement-id-and-record-id).

<a id="interest-type"></a>**Interest type**

The kind of ownership or control a relationship statement records, from BODS' codelist: for example `shareholding`, `votingRights`, `appointmentOfBoard` or `seniorManagingOfficial`.[^bods]

See also: [Entity, person and relationship statements](#bods-statements).

<a id="bovs"></a>**Beneficial Ownership Visualisation System (BOVS)**

Open Ownership's conventions for drawing ownership structures: the icons and line styles OpenCheck's ownership diagram follows.[^bovs]

See also: [Beneficial Ownership Data Standard (BODS)](#bods).

## Signal codes<a id="signal-codes"></a>

Every code a check can return, with the label the results page gives it and its kind. The full rule behind each code is in the risk signals reference.[^risk-signals]

| Code | Label | Kind | Meaning |
|---|---|---|---|
| `PEP` | PEP | risk | The subject's own record is a politically exposed person's, or a relative's or close associate's. |
| `SANCTIONED` | Sanctioned | risk | The subject's own record is on a sanctions list. |
| `COUNTER_SANCTIONED` | Counter-sanctioned | risk | The record is listed under a counter-sanctions regime: designations a country imposes in answer to sanctions on it. |
| `SANCTIONED_SECURITY` | Sanctioned securities | risk | Securities the company issued are subject to sanctions or an investment ban. |
| `SANCTIONS_CONTROLLED` | Sanction ownership or control | risk | OpenSanctions records the company as owned or controlled, directly or indirectly, by a designated party. No percentage threshold is applied. |
| `SANCTIONS_OWNERSHIP_TEST` | Sanctions 50% test met | risk | Designated parties hold enough of the company, on the lowest reading of the stated shareholdings, to meet a sanctions ownership test (OFAC, EU, UK or Canada). It does not say the company is sanctioned. |
| `SANCTIONS_OWNERSHIP_TEST_POSSIBLE` | Sanctions 50% test: may meet | context | The same computation where a test may be met: only the high ends of the stated bands reach the threshold, or a name-only match would tip it. For the EU and the UK, and in part Canada, it also covers a designated party that may control the company through voting rights or power to appoint the board. |
| `SANCTIONS_LINKED` | Sanctions-linked | risk | The record is one step from a designated party (an owner, director, associate or family member) and is not itself designated. |
| `DEBARMENT` | Debarred | risk | The record is on an exclusion list. The signal says what it is excluded from: public contracts, contracts funded by a development bank, a US health programme, or the list by name. |
| `INVESTOR_EXCLUSION` | Investor exclusion | context | Norway's sovereign wealth fund will not invest in the company, because of what it makes or how it has acted. It is not a bar on public contracts. |
| `CRIME_RECORD` | Crime record | risk | The company's own OpenSanctions record, matched on its LEI, carries a crime topic. The tag does not say how a case ended. |
| `REGULATORY_ACTION` | Regulatory action | context | The company's own record carries a supervisor's enforcement action, which the record does not grade. |
| `REGULATORY_WARNING` | Regulator warning | context | The company's own record carries a supervisor's warning or notice. |
| `EXPORT_CONTROLLED` | Export controlled | risk | The record is itself subject to export-control restrictions. |
| `EXPORT_CONTROL_LINKED` | Export control-linked | risk | The record is adjacent to an export-controlled party and is not itself restricted. |
| `EXPORT_RISK` | Trade risk | risk | OpenSanctions tags the record for trade risk, and the tag comes from a government's list or from one the record does not show. The signal names the list and its publisher when it can. It is not an export-control listing. |
| `TRADE_RISK_REPORTED` | Reported trade risk | context | OpenSanctions tags the record for trade risk because a campaign or research group lists it, as in the Iran UANI Business Registry. The signal names the list and its publisher. It is not a government or export-control listing. |
| `OFFSHORE_LEAKS` | Offshore leaks | risk | A name on the ownership path matches a record in the ICIJ Offshore Leaks database. |
| `OPAQUE_OWNERSHIP` | Opaque ownership | risk | A source states that an owner exists whose identity is withheld or could not be obtained. |
| `GLEIF_REPORTING_EXCEPTION` | GLEIF parent exception | context | The company gave GLEIF a permitted reason for reporting no consolidating parent, such as control by natural persons. |
| `IDENTITY_VERIFICATION_OVERDUE` | Identity verification overdue | context | Companies House shows an officer or individual person with significant control of the company with no identity verification statement after the register's own due date. Common, so never a finding on its own. |
| `REGISTERED_OFFICE_DEFAULT_ADDRESS` | Registered office at default address | context | The company's registered office is Companies House's own default address. The registrar moves a company there when satisfied that the address it gave was not appropriate. Not proof of wrongdoing, but the company may be struck off if it gives no new address. |
| `SHARED_ADDRESS` | Shared registered address | context | At least 100 live companies on the same register have the company's registered address, counted monthly from the register's bulk file. Often a formation agent, fund administrator, serviced office or group head office, so never a finding on its own. |
| `RECORD_CONSISTENCY` | Records compared | context | Where two or more sources describe the company: what they agree on and each disagreement, with both values. |
| `STATE_CONTROLLED` | State-controlled | risk | A state or state body holds 50% or more of the company's shares or votes, directly or through companies it controls, or a source states that it has a right to control the company. A smaller holding is a state shareholder, never state control. |
| `STATE_SHAREHOLDER` | State shareholder | context | A state or state body holds shares in the company, directly or further up the path, and no source shows it holding 50% or a right to control the company. The summary gives the share. A smaller holding can still carry influence the sources do not state. |
| `STATE_OWNERSHIP_UNSTATED` | State ownership, share not stated | context | A source names a state or state body above the company without saying how much it holds or whether it controls the company. |
| `TRUST_OR_ARRANGEMENT` | Trust / arrangement | risk | The company, or an entity above it on the ownership path, is a trust or similar legal arrangement. A foundation is not counted as one. |
| `NON_EU_JURISDICTION` | Outside EU/EEA | context | An entity above the company on the ownership path is registered outside the EU and EEA. |
| `NOMINEE` | Nominee | risk | A register or filing states a nominee shareholder or director arrangement. |
| `COMPLEX_OWNERSHIP_LAYERS` | Layered ownership | risk | Two or more intermediate corporate layers sit between the company and the top of its ownership path. |
| `POSSIBLE_OBFUSCATION` | Opacity with layering (advisory) | risk | A withheld or unidentified owner together with layered ownership. Advisory, low confidence. |
| `COMPLEX_CORPORATE_STRUCTURE` | Complex structure (withdrawn draft rule) | risk | Retired and never emitted. It appears only in reports saved before the draft rule it mirrored was withdrawn. |
| `FATF_BLACK_LIST` | FATF black list | risk | The company or an owner is registered in a FATF high-risk jurisdiction subject to a call for action. |
| `FATF_GREY_LIST` | FATF grey list | risk | The company or an owner is registered in a jurisdiction under increased FATF monitoring. |
| `EU_HIGH_RISK_THIRD_COUNTRY` | EU high-risk country | risk | The company or an owner is registered in a country on the EU's list of high-risk third countries. |
| `EU_TAX_NON_COOPERATIVE` | EU tax list | risk | The company or an owner is registered in a jurisdiction on Annex I of the EU list of non-cooperative jurisdictions for tax purposes. |
| `SUBSIDIARY_LISTED_JURISDICTION` | Subsidiaries in listed jurisdictions | context | Subsidiaries of the company are registered in a jurisdiction on one of the lists above. |
| `RELATED_PEP` | Related PEP | risk | A related person matches the record of a politically exposed person, or of a PEP's relative or close associate. |
| `RELATED_PEP_SUBJECT_ROLE` | PEP by virtue of this role | context | A related person is listed as politically exposed only because of a role at this company. |
| `RELATED_PEP_NOT_CURRENT` | PEP, not a current officer | context | A person who matches the record of a politically exposed person, or of a PEP's relative or close associate, is listed with a role at the company that its register has ended, or does not name them in. |
| `JOINT_BO_WITH_PEP` | Joint beneficial owner with a PEP | context | A person recorded as a beneficial owner of the same entity as someone who matches a PEP record. |
| `RELATED_SANCTIONED` | Related sanctioned | risk | A related party matches a record on a sanctions list. |
| `RELATED_COUNTER_SANCTIONED` | Related counter-sanctioned | risk | A related party matches a record listed under a counter-sanctions regime. |
| `RELATED_SANCTIONS_CONTROLLED` | Related sanction ownership or control | risk | A related party matches a record owned or controlled by a designated party. |
| `RELATED_SANCTIONS_LINKED` | Related sanctions-linked | risk | A related party matches a record one step from a designated party. |
| `RELATED_DEBARMENT` | Related debarred | risk | A related party matches a record on an exclusion list, and the signal says what it is excluded from. |
| `RELATED_INVESTOR_EXCLUSION` | Related investor exclusion | context | A related party matches a record that Norway's sovereign wealth fund will not invest in. |
| `RELATED_EXPORT_CONTROLLED` | Related export controlled | risk | A related party matches a record subject to export-control restrictions. |
| `RELATED_EXPORT_CONTROL_LINKED` | Related export control-linked | risk | A related party matches a record adjacent to an export-controlled party. |
| `RELATED_EXPORT_RISK` | Related trade risk | risk | A related party matches a record tagged for trade risk. It is not an export-control listing. |
| `RELATED_TRADE_RISK_REPORTED` | Related reported trade risk | context | A related party matches a record that a campaign or research group lists for trade risk. |

[^risk-signals]: OpenCheck risk signals: the codes and their rules
[^signal-tally]: How OpenCheck counts signals (opencheck.signal_tally)
[^degradation]: Sources that did not answer (opencheck.degradation)
[^coverage]: Which sources applied to a lookup (opencheck.coverage)
[^disclosure]: What each source says about owners (docs/disclosure-status.md)
[^knowability]: What can be known, by country
[^integrated-ownership]: Integrated ownership along the path (opencheck.integrated_ownership)
[^consistency]: Records compared (opencheck.consistency)
[^discrepancy-note]: The discrepancy note (opencheck.discrepancy_note)
[^dates]: Dates in OpenCheck (docs/dates.md)
[^data-dictionary]: The OpenCheck output data dictionary
[^check-modes]: The check modes (frontend/src/lib/checkMode.ts)
[^saved-reports]: Saved reports (opencheck.saved_reports)
[^nominees]: Nominee arrangements a register states (opencheck.bods.nominees)
[^bods]: Beneficial Ownership Data Standard v0.4
[^bovs]: Beneficial Ownership Visualisation System
[^fatf-glossary]: FATF Glossary
[^gleif-lei]: GLEIF: Introducing the Legal Entity Identifier
[^gleif-level-2]: GLEIF Level 2 data: who owns whom
[^gleif-ra-list]: GLEIF Registration Authorities List
[^uk-psc]: UK guidance: people with significant control
[^uk-roe]: UK guidance: register an overseas entity
[^eu-amld6]: Directive (EU) 2024/1640 (the sixth Anti-Money Laundering Directive)
