---
title: "AMLA wants firms to notice when ownership changes. Here is what that looks like as data"
subtitle: ""
published: "2026-12-02T19:32:59.000Z"
medium_url: "https://medium.com/@stephenabbottpugh/amla-wants-firms-to-notice-when-ownership-changes-here-is-what-that-looks-like-as-data-4da58562ff31"
medium_id: "4da58562ff31"
topics:
  - "Open Standards"
  - "Beneficial Ownership"
  - "Open Data"
  - "Beneficial Ownership Data"
image: "/blog/media/amla-wants-firms-to-notice-when-ownership-changes-here-is-what-that-looks-like-as-data/01.webp"
image_alt: ""
---

Today the EU’s Anti-Money Laundering Authority (AMLA) [published](https://www.amla.europa.eu/press-release-amla-publishes-guidelines-assessing-and-monitoring-money-laundering-risks_en) two sets of guidelines under the [Anti-Money Laundering Regulation](https://eur-lex.europa.eu/eli/reg/2024/1624/oj/eng).

The first covers how banks, notaries, lawyers, company service providers and other obliged entities [assess risk](https://www.amla.europa.eu/document/download/7d7a7071-aa17-4a5d-a726-108047df1a81_en?filename=Final%20Report%20-%20Guidelines%20under%2010%284%29%20AMLR.pdf) across their own business. The second, on the [ongoing monitoring](https://www.amla.europa.eu/document/download/566dc3b5-6b3c-433b-80c2-e55d1380fa80_en?filename=Final%20Report%20-%20Guidelines%20under%2026%285%29%20AMLR.pdf) of a business relationship under Article 26(5), is the one that matters for anyone working with beneficial ownership data.

> It makes a simple point many times over: knowing who owns your customer is not a one-off check at onboarding. Ownership changes, and firms are expected to notice.

## What the monitoring guidelines say about ownership

When a firm reviews a customer, the key information to look at includes “up-to-date beneficial ownership information including understanding the ownership and control structure” and “a valid and updated legal form and valid statutory legal representation of legal entities or legal arrangements” (paragraph 27).

The guidelines then say how a firm should find out that something has changed. Events that may trigger a review include “changes to legal form, ownership structure, persons authorised to act on behalf of a customer” (paragraph 34). To detect them, firms should use “information included in company registries and public databases, to detect changes, such as changes in corporate ownership or status” (paragraph 36).

Quiet customers are not exempt. For a low-risk customer with no activity, a lighter review can still include “consulting business registers and other reliable and independent sources to verify that a legal entity’s form remains valid and to identify any changes or inconsistencies regarding the beneficial ownership and control structure” (paragraph 24). As paragraph 38 puts it, risks “may still arise, where assets are held or managed and changes occur in beneficial ownership or control.”

The [explainer](https://www.amla.europa.eu/document/download/aa9e71e9-3b53-4c5a-9473-ba8943c8e38e_en?filename=Explainer%20-%20GLs%20on%20ongoing%20monitoring.pdf) turns this into examples. A trust and company service provider checks “company registers, beneficial ownership registers where available, reliable and reputable commercial organisations” to make sure a customer’s ownership has not changed. A notary spots “a recent change in ownership” and asks “who ultimately controls the purchasing company”. And, most simply: “A client introduces a new shareholder → triggers immediate review and update of beneficial ownership information.”

Two more passages concern sanctions. Monitoring should be able to spot evasion of targeted financial sanctions “through intermediaries, ownership or control structures” (paragraph 42), and detect networks “that may indicate attempts to conceal ownership, control or the economic purpose of an activity” (paragraph 50).

## What AMLA chose not to say

The guidelines do not tell firms which sources to use. The impact assessment considered a prescriptive option, which “could include consultation of specific registers”, and rejected it in favour of principles. Firms may use official registers, commercial data providers or “reliable and independent open sources” (paragraph 13). Where information has to be verified, “a customer’s statement alone should not be considered sufficient” (paragraph 16).

That leaves a practical question open. If a firm is expected to notice that ownership has changed, what should the evidence look like? It needs to say who holds what interest in whom, since when, until when, and according to which source. Without those it cannot show a change at all.

## BODS already has that shape

The [Beneficial Ownership Data Standard](https://standard.openownership.org/) (BODS) - the world’s leading open standard for ownership and control information - was designed for exactly this. [Version 0.4](https://standard.openownership.org/en/0.4.0/) describes people, entities and the relationships between them, and it describes how those records change:

- **A record keeps its** [**identity**](https://standard.openownership.org/en/main/standard/modelling/record-ids.html) **across versions**. Each person, entity and relationship has a recordId that stays the same, and each version of it is a new statement with its own statementId and statementDate.
- **Changes are explicit**. A record is published as new, then updated when its details [change](https://standard.openownership.org/en/main/standard/modelling/information-updates.html), and closed when it ends. A relationship whose parties change is closed, and a new one is opened.
- **Interests carry dates**. Shareholdings, voting rights and [other interest types](https://standard.openownership.org/en/main/standard/reference.html#interest-type) have a startDate and an endDate.
- **Every statement names its** [**source**](https://standard.openownership.org/en/main/standard/reference.html#source): whether it is an [official register or a third party](https://standard.openownership.org/en/main/standard/reference.html#source-type), where it came from and when it was retrieved.

Put together, those are the “changes or inconsistencies regarding the beneficial ownership and control structure” that paragraph 24 asks about, in a form a machine can compare from one month to the next.

## A change of parent, as BODS statements

![](/blog/media/amla-wants-firms-to-notice-when-ownership-changes-here-is-what-that-looks-like-as-data/02.webp)

[OpenCheck](https://opencheck.world/) is an open-source tool built using BODS to show who owns and controls a company, from open data. It maps live ownership information from company registers, global data sources and beneficial ownership registers to BODS before republishing the data openly in a range of user-friendly formats.

[OpenCheck](https://opencheck.world/) publishes a [monthly series](https://github.com/StephenAbbott/opencheck/blob/main/docs/bods-series.md) built on top of data published by the Global Legal Entity Identifier Foundation (GLEIF), following the BODS rules above. Each edition publishes only what changed since the last one.

Take the most common change AMLA’s examples describe: a company gets a new parent. In BODS that is two statements, not an overwrite. The relationship to the old parent gets a closed statement, dated by the record that replaced it. The relationship to the new parent is published as new. Nothing is lost: anyone reading the series can see who the parent was on any day, and when the record changed.

A caveat: records from GLEIF show accounting consolidation, not shareholdings, and name no people. A new consolidating parent is a change in corporate ownership and structure, not a beneficial ownership declaration. The same statement shapes carry beneficial owners from registers that publish them.

Take the most common change AMLA’s examples describe: a company gets a new parent. In BODS that is two statements, not an overwrite. The relationship to the old parent gets a closed statement, dated by the record that replaced it. The relationship to the new parent is published as new. Nothing is lost: anyone reading the series can see who the parent was on any day, and when the record changed.

A caveat: records from GLEIF show accounting consolidation, not shareholdings, and name no people. A new consolidating parent is a change in corporate ownership and structure, not a beneficial ownership declaration. The same statement shapes carry beneficial owners from registers that publish them.

## What OpenCheck does with it

![](/blog/media/amla-wants-firms-to-notice-when-ownership-changes-here-is-what-that-looks-like-as-data/03.webp)

Beyond the series, [OpenCheck](https://opencheck.world/) shows how much of what AMLA describes can be done with open data and an open standard:

- **Understanding the ownership and control structure**. A [FullCheck](https://opencheck.world/features#fullcheck) follows ownership up the chain across registers, and calculates integrated ownership along each path, per source, without adding different sources together.
- **Noticing changes**. The [watchlist](https://opencheck.world/features#watchlist) re-checks a company when GLEIF’s daily changes, OpenSanctions’ updates or national register deltas (currently Estonia, Japan, Israel and France’s BODACC notices) name it. A [History](https://opencheck.world/features#time-machine) tab shows each register’s recorded changes over time.
- **Sources you can check**. Every statement names its register, licence and date. Where two registers disagree on a company’s status or jurisdiction, OpenCheck says so, and can draft a note to send back to the register.
- **Sanctions through ownership**. OpenCheck screens every person and company in the structure, not only the customer. It also applies the 50% ownership test under each regime’s own rules, for the US, EU, UK and Canada, from the shareholdings the registers state.
- **Saying what the registers do not publish**. Some countries publish no beneficial owners, and some companies are exempt. OpenCheck [states this for each source](https://github.com/StephenAbbott/opencheck/blob/main/docs/knowability.md) rather than leaving a blank that reads as “nothing found”.

There are limits. [OpenCheck](https://opencheck.world/) is a demonstration, not a global screening service. It connects to [more than 80 sources](https://opencheck.world/sources), but only to registers and datasets that publish their data openly, so many countries are covered thinly or not at all.

[OpenCheck](https://opencheck.world/) compares registers on status and jurisdiction but not yet on who the owners are. It can only notice changes in registers that publish them as data. Many registers still publish only the current state, so a change can be seen only by comparing two snapshots.

## The opportunity

AMLA’s guidelines expect firms to keep ownership information current and to notice when it moves. They leave open what form that information should take.

Registers that publish in BODS, with [stable record identifiers, dated interests and change statements](https://opencheck.world/blog/where-did-this-come-from-and-is-it-still-true), make that expectation much easier to act on. Every firm would be reading the same changes in the same shape, rather than each one building its own way of spotting them.

The standard exists. [OpenCheck](https://opencheck.world/) shows it working on real registers. The next step is for registers to publish their changes in it.

*For four years, I was the product owner of the* [*Beneficial Ownership Data Standard*](https://standard.openownership.org/)*, the world’s leading open standard for beneficial ownership information and continue to advocate to improve beneficial ownership data quality and standardisation. To learn more or if you need technical guidance or consultancy support, contact me via* [*beneficialownership.co.uk*](https://www.beneficialownership.co.uk/)*.*
