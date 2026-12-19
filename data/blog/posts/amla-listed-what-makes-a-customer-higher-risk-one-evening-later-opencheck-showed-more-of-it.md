---
title: "AMLA listed what makes a customer higher risk. One evening later, OpenCheck showed more of it"
subtitle: ""
published: "2026-12-19T19:43:22.000Z"
medium_url: "https://medium.com/@stephenabbottpugh/amla-listed-what-makes-a-customer-higher-risk-one-evening-later-opencheck-showed-more-of-it-b51f0fc8c6ff"
medium_id: "b51f0fc8c6ff"
topics:
  - "Beneficial Ownership"
  - "Beneficial Ownership Data"
  - "Open Standards"
  - "Alma"
image: "/blog/media/amla-listed-what-makes-a-customer-higher-risk-one-evening-later-opencheck-showed-more-of-it/01.webp"
image_alt: ""
---

On 18 December, the EU’s Anti-Money Laundering Authority (AMLA) [opened a consultation](https://www.amla.europa.eu/press-release-amla-consults-new-eu-wide-risk-factor-guidelines_en) on new EU-wide risk factor guidelines.

The [consultation paper](https://www.amla.europa.eu/policy/public-consultations/consultation-draft-guidelines-risk-factors_en) brings seven mandates under the Anti-Money Laundering Regulation into one instrument. It is set to replace the European Banking Authority’s risk factor guidelines and, for the first time, give accountants, lawyers, notaries, estate agents, company service providers and other non-financial businesses a common EU list of what makes a customer higher or lower risk.

> I read it the day it came out, with one question: how much of what AMLA expects firms to weigh about ownership can be read from open data?

By that evening, eight changes to [OpenCheck](https://opencheck.world/) were written and tested. They went [live](https://opencheck.world/changelog) the next morning.

Here I want to explain what changed, why it was quick and what that says about the Guidelines.

## What AMLA expects firms to weigh

Most of the consultation paper is about transactions, products and sectors. But ownership runs through all of it. The nature of the customer includes “the complexity and transparency of its ownership and control structure” (paragraph 3). Among the factors that may raise risk:

- “The customer is a complex structure, taking into account the number of legal entities and legal arrangements within the structure and their jurisdictions of incorporation, and the extent of the presence of nominee shareholders” (23(p)).
- The customer works in a sector exposed to corruption, such as public procurement or extractives, or depends on public contracts (23(b)).
- The customer is newly established (23(t)).
- The customer, or its beneficial owner, is a politically exposed person (23(a)). Heads of state or government, ministers and deputy ministers are named as the higher-risk group (Section 6, paragraph 14), and a former PEP stays one for at least 12 months (paragraph 4).
- A close associate of a PEP now includes anyone in “joint beneficial ownership” of an entity with one (Section 6, paragraphs 6 and 7).

Geography counts too: a jurisdiction’s “beneficial ownership transparency frameworks” are a risk variable (paragraph 7). And the indicators in Part IV include patterns that only show across a person’s companies, such as repeated involvement in companies that became insolvent (F.4.1).

## A risk factor is not a suspicion

The most careful paragraph in the draft is number 13. Risk factors “do not, in themselves, establish suspicion”, and “a structure involving numerous subsidiaries does not in itself indicate wrongdoing”.

OpenCheck already kept risk and context apart: every signal is marked as one or the other, context is never counted as a finding, and there is no score. The first change was to write paragraph 13’s point down as a rule: “A risk signal is a factor to weigh, not a suspicion of wrongdoing.” It now sits in OpenCheck’s glossary and in the instructions given to AI agents that use it, and a test fails the build if suspicion wording creeps into anything a user reads.

![](/blog/media/amla-listed-what-makes-a-customer-higher-risk-one-evening-later-opencheck-showed-more-of-it/02.webp)

A [crosswalk](https://github.com/StephenAbbott/opencheck/blob/main/docs/risk-signals.md#regulatory-crosswalk) in the documentation maps each AMLA paragraph to what OpenCheck shows for it.

## What changed on OpenCheck

Each link below opens a live check for an entity on OpenCheck:

**1. Structure counts**OpenCheck already counted the layers between a company and its owners. The evidence behind that signal now also states how many legal entities and legal arrangements sit in the structure, and in how many jurisdictions: the three things 23(p) names. For [ASDA Stores](https://opencheck.world/?lei=549300IVCS91O4IUFA35), that is 14 entities across eight intermediate layers, all in the UK, with no trusts or similar arrangements. The counts are in the [API response](https://api.opencheck.world/lookup?lei=549300IVCS91O4IUFA35) and the export rather than on screen.

**2. Company age and sector**A new section under Risk signals, “Company age and sector”, states facts from the records that the draft asks firms to weigh, and says plainly that they are context, not findings.

- A company under a year old gets its age: [Santander Alternative Investments UK](https://opencheck.world/?lei=648800NMCDJZPTX4LP73) was incorporated on 7 July 2026, five months before the check.
- A company that appears as a supplier in a public procurement source gets one line: [Nestlé UK](https://opencheck.world/?lei=5493004DKAGDNS9NFR36) has “2 UK public contract awards from 2 buyers, October 2025 to June 2026.”
- A company that owns a coal or iron ore mine in Global Energy Monitor’s trackers gets an extractives line, as [Glencore](https://opencheck.world/?lei=2138002658CPO9NBH955) does. Power plants, pipelines and steelworks are in the same trackers but are not extraction, so they do not count.

**3. What each country publishes, from QuickCheck**OpenCheck’s [FullCheck mode](https://opencheck.world/features#fullcheck) already had a panel on what each country’s registers publish about beneficial owners and who may see it. QuickCheck now points to it when the ownership path crosses borders. For Glencore: “The ownership path also runs through 4 other countries.”

**4. Which kind of PEP, and since when** Where OpenSanctions records a person as a head of state or government, OpenCheck now says that the position is in AMLA’s higher-risk group, and for a former PEP, when the position ended. Ministers are not yet categorised: in today’s data their records share a topic with senior civil servants, and OpenSanctions [plans to expand its PEP data](https://www.opensanctions.org/articles/2026-12-17-year-in-review/) in 2027. Saying less is better than saying something wrong.

**5. Joint beneficial ownership with a PEP**When a beneficial owner is a confirmed PEP match, OpenCheck names the other people who hold an ownership or control interest in the same company, as a context note citing paragraphs 6 and 7. It fires only on a match corroborated by an identifier, never on a name alone, and directors and officers do not count, because the draft speaks of beneficial ownership.

**6. Company status across a person’s companies**[BackgroundCheck](https://opencheck.world/features#backgroundcheck), which lists a person’s positions across registers, now states the register status of their companies when any is not active. Run BackgroundCheck on the officers of [Shell](https://opencheck.world/?lei=21380068P1DRHMJ8KU70) and a former director’s line reads: “Company status on the register now, for these 10 companies: 6 dissolved, 3 active, 1 converted closed.” It never says “insolvent”: a dissolved company has usually just been closed, and liquidation can be voluntary.

Two of these, the PEP category and the joint-ownership note, have not yet appeared on a live check, because none of the companies I tested has a beneficial owner who is a head of state or government. They are covered by tests on example data, and I will link a live case when one turns up.

## Why it was quick

None of these changes was large. Each was its own pull request, between about 100 and 470 lines, and most of those lines are tests and documentation. They were quick because almost everything they needed was already in place on OpenCheck:

- **One data model -** OpenCheck maps every [source](https://opencheck.world/sources), from Companies House to OpenSanctions, to the [Beneficial Ownership Data Standard](https://standard.openownership.org/) (BODS). Each statement [says](https://opencheck.world/blog/where-did-this-come-from-and-is-it-still-true) who holds what interest in whom, of what kind, since when, and according to which source. Counting entities, arrangements and jurisdictions in a structure is a query over statements OpenCheck already builds, the same way for every company in every country.
- **Reliable identifiers -** Lookups are keyed on the [Legal Entity Identifier](https://www.gleif.org/en/organizational-identity/lei-vlei/the-legal-entity-identifier-lei) and register numbers, so a supplier in a procurement file or a mine owner in a tracker is matched to the company by identifier, not by guessing at names. That is also why the joint-ownership note can insist on a corroborated match.
- **Facts already held -** Incorporation dates, procurement awards, mine ownership, people’s positions and company status were all already read. What was missing was saying them as the factor AMLA names.
- **Earlier work -** The [table](https://github.com/StephenAbbott/opencheck/blob/main/docs/knowability.md) of what each country’s registers publish was built months ago from a long research effort. The pointer is one sentence on top of it.
- **One rule for each thing -** Signals are counted by one function and every definition lives in one glossary, so a new line appears the same way on every page, in exports and to AI agents, without five copies to keep in step.

The slow part was not the code. It was deciding what each factor should mean in practice: which PEPs count as higher risk, whether a director is a joint beneficial owner, whether a pipeline is extraction. Those decisions took longer than writing the changes, and they are the part the Guidelines leave open. It will be just as quick to update OpenCheck following any changes made during the consultation.

## What OpenCheck still cannot do

The draft is also a list of what OpenCheck does not do. It knows nothing about transactions, products, delivery channels or source of funds, which is most of the paper. It cannot see bearer shares. It does not label a company a shell, because the draft does not define one and the EU’s proposed definition, in the Unshell directive, was withdrawn in October 2026 and relied on accounts and tax data that registers do not publish. And it reads only registers that publish openly, so many countries are covered thinly or not at all.

## What I will tell AMLA

I plan to respond to the consultation in January. My main points:

- Say where ownership facts are expected to come from. Registers are the obvious independent source, and AMLA’s [ongoing monitoring guidelines](https://www.amla.europa.eu/press-release-amla-publishes-guidelines-assessing-and-monitoring-money-laundering-risks_en) of 2 December already point to them.
- Describe a complex structure in the same words as the customer due diligence standards, and define “shell company”.
- Give the geographic factor on beneficial ownership transparency a definition and a source. A register that a firm cannot consult does not help it check anything.
- Add a lower-risk factor for a structure that is simple and can be corroborated from a register. As drafted, ownership only ever counts against a customer.
- Recognise that these factors can be applied consistently only where ownership information is structured and carries identifiers.

The last point is the one this work showed. With ownership data in a common standard and keyed on identifiers, a new rulebook became a handful of small changes in an evening, and every firm that uses the tool sees the same thing. Without it, each firm reads PDFs and decides for itself what “complex” means.

*AMLA is holding a* [*public hearing*](https://www.amla.europa.eu/events/public-hearing-draft-guidelines-risk-factors-2027-02-05_en) *on the draft on 5 February 2027. The consultation closes on 19 March 2027.*

*For four years, I was the product owner of the* [*Beneficial Ownership Data Standard*](https://standard.openownership.org/)*, the world’s leading open standard for beneficial ownership information and continue to advocate to improve beneficial ownership data quality and standardisation. To learn more or if you need technical guidance or consultancy support, contact me via* [*beneficialownership.co.uk*](https://www.beneficialownership.co.uk/)*.*
