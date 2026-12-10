---
title: "Discrepancy reports are data too: how to record them in BODS with annotations"
subtitle: ""
published: "2026-12-10T11:15:50.000Z"
medium_url: "https://medium.com/@stephenabbottpugh/discrepancy-reports-are-data-too-how-to-record-them-in-bods-with-annotations-d64061092e20"
medium_id: "d64061092e20"
topics:
  - "Beneficial Ownership"
  - "Open Standards"
  - "Open Source"
  - "Beneficial Ownership Data"
image: "/blog/media/discrepancy-reports-are-data-too-how-to-record-them-in-bods-with-annotations/01.webp"
image_alt: ""
---

When a bank finds that the beneficial owners in a central register do not match what its customer told it, the law often expects the bank to say so. The register then has to mark the record, look into it and fix it, or record why it could not.

Every step of that is information about a record: who reported what, about which field, when, and what happened next. So it can be published as data, in the same format as the record itself. This post shows how to do that with the [Beneficial Ownership Data Standard](https://standard.openownership.org/) (BODS) as it stands today, using annotations, and how [OpenCheck](https://opencheck.world/) already uses them.

It is part of a longer argument I keep making. The international rules on beneficial ownership describe data: fields, dates, statuses and the history of a record. BODS can carry nearly all of it, and where it cannot, the gaps are specific and fixable.

## What the rules ask of a register

In the European Union, the duty to report sits in the [Anti-Money Laundering Regulation](https://eur-lex.europa.eu/eli/reg/2024/1624/oj/eng) (AMLR). [Article 24](https://eur-lex.europa.eu/legal-content/EN/TXT/HTML/?uri=OJ:L_202401624#art_24) says obliged entities “shall report to the central registers any discrepancies they find” between the register and the information they collected on their customer, within 14 calendar days of finding them.

The report has to come with the information that shows the discrepancy. For minor differences, such as a missing date or an out-of-date entry, the entity may first ask the customer to correct the register, and must report if the customer does not.

EU requirements on the register’s side are in the [Sixth Anti-Money Laundering Directive](https://eur-lex.europa.eu/eli/dir/2024/1640/oj/eng) (6AMLD). [Article 10](https://eur-lex.europa.eu/legal-content/EN/TXT/HTML/?uri=OJ:L_202401640#art_10)(7) has competent authorities report discrepancies too. Article 10(10) sets out what the register does:

- take action to resolve the discrepancy within 30 working days of the report;
- include “a specific mention of the fact that there are discrepancies reported” in the register until it is resolved, visible to the people who have access under Articles 11 and 12 (authorities, obliged entities and those with a legitimate interest);
- where a discrepancy is too complex to resolve in that time, record the instance and the steps taken.

The UK has had its own version since 2020: regulation 30A of the Money Laundering Regulations, under which obliged entities report “material discrepancies” in the PSC register to Companies House. Other registers publish the result. Estonia’s e-Business Register puts a flag in its open data when a discrepancy report has been filed against a beneficial owner entry. Sweden’s register has statuses saying the information “is reported potentially incorrect” and, later, “is reported incorrect and is therefore removed”.

Put those together and the data model writes itself. A good scheme treats a report as structured data, not a letter: which record, which field, what the register holds, what the reporter holds, and the evidence. The register then marks the record, resolves the report, and publishes the corrected record with a note of what changed.

## What BODS has today

There is no dedicated discrepancy feature in [BODS version 0.4](https://standard.openownership.org/en/0.4.0/). The discussion sits in three places on the [standard’s issue tracker](https://github.com/orgs/openownership/projects/9):

- **Verification** ([data-standard#366](https://github.com/openownership/data-standard/issues/366)) collects the legal texts on checking beneficial ownership information, from the Fifth AMLD to the AMLR, 6AMLD and the UK’s Register of Overseas Entities
- **Missing information** ([data-standard#389](https://github.com/openownership/data-standard/issues/389)) lists what registers say about a declaration rather than about the owners, including the Swedish statuses above
- **Annotations** ([data-standard#792](https://github.com/openownership/data-standard/issues/792)), which I opened this week, asks for a guidance page on annotations: how to record a transformation, and how to record a discrepancy report from the moment it is made to the moment it is resolved. It is documentation only, with no change to the schema

Commercial data providers have met the same gap. Kyckr’s [beneficial ownership API](https://developer.kyckr.com/bo-v2/schemas/bo-profile), which says its values “carry the meanings” of BODS 0.4, adds a value of its own, BeneficialOwnerDiscrepancy: the company's beneficial ownership details "contain a discrepancy, as recorded by the register, for example following a discrepancy report". (Disclosure: I worked with Kyckr from September 2025 to June 2026 as a UBO research and insights consultant, and helped write an early iteration of its UBO API)

My suggestion on [#389](https://github.com/openownership/data-standard/issues/389) is that register flags like these, Sweden’s, Estonia’s and Kyckr’s, [may need a codelist of their own](https://stephenabbott.github.io/bods-registry/learnings/2026-12-03-register-statements-beyond-unspecified-reason/), separate from the reasons BODS already gives for an owner not being named. A flag says something about the state of a record. A reason says why a party is missing. They are different questions.

But a register does not have to wait for that. Annotations can carry the whole lifecycle now, and the rest of this post shows how, along the lines [#792](https://github.com/openownership/data-standard/issues/792) proposes.

## How to use BODS annotations

Any BODS statement can carry an annotations array. Each annotation points at the exact part of the statement it is about, with a JSON Pointer in statementPointerTarget (/recordDetails/interests/0/share, say), and gives a motivation from a [closed list of five](https://standard.openownership.org/en/main/standard/reference.html#annotation-motivation):

![](/blog/media/discrepancy-reports-are-data-too-how-to-record-them-in-bods-with-annotations/02.webp)

An annotation can also say who made it (createdBy) and when (creationDate).

It might be tempting to record a correction by putting the corrected value in transformedContent but the BODS schema does not allow it. transformedContent "MUST only be used when the motivation is 'transformation'", and the schema enforces that: on any other motivation the field must be empty, and the validator rejects a correcting annotation that fills it. A correction is not a transformation of a value. It replaces a wrong value with a right one, so it gets its own route.

## A discrepancy in three statements

BODS never edits a statement once it is published. A record changes by a new statement with the same recordId, as the standard's [information updates](https://standard.openownership.org/en/main/standard/modelling/information-updates.html) page sets out. Its [error correction](https://standard.openownership.org/en/main/standard/modelling/information-updates.html#error-correction) section says errors "SHOULD be corrected by the issuing of new statements including an annotation with the motivation 'correcting'". So a discrepancy's life is a short series of statements about one relationship.

The example below is a fictional company and register. The [full file](https://gist.github.com/StephenAbbott/a4f6a6ceac6de7a143ca8eedd4ea2f7b), with the entity and person statements, passes the BODS 0.4 schema and the additional checks in lib-cove-bods (the only warning is that the made-up register’s identifier scheme is not a known one).

![](/blog/media/discrepancy-reports-are-data-too-how-to-record-them-in-bods-with-annotations/03.webp)

1. **Declared**. The company declares Ana Example as holding more than 25% and up to 50% of its shares. The register publishes a relationship statement with recordStatus: "new"

2. **Reported**. On 2 March an obliged entity reports that its own records show more than 50%. On 4 March the register publishes the same record again, recordStatus: "updated", with the declared value unchanged and two annotations on the share:

```
"annotations": [  
  {  
    "statementPointerTarget": "/recordDetails/interests/0/share",  
    "motivation": "commenting",  
    "description": "Discrepancy reported on 2026-03-02 by an obliged entity: the reporter holds this shareholding as more than 50% and up to 75%. Under review by the register; the value shown is the one declared.",  
    "creationDate": "2026-03-04",  
    "createdBy": {"name": "Ruritania Business Register", "uri": "https://register.example/"}  
  },  
  {  
    "statementPointerTarget": "/recordDetails/interests/0/share",  
    "motivation": "linking",  
    "description": "The discrepancy report and the register's handling of it. Open to authorities, obliged entities and people granted legitimate-interest access.",  
    "url": "https://register.example/discrepancies/2026-000123",  
    "creationDate": "2026-03-04",  
    "createdBy": {"name": "Ruritania Business Register", "uri": "https://register.example/"}  
  }  
]
```

The commenting annotation is 6AMLD's "specific mention". The linking annotation points at the report, which can sit behind the register's access controls while the flag itself is published. A register that does not want to say what the reporter holds can leave that part of the description out and still say that a report is open, which is what Estonia does.

3. **Corrected**. On 29 March the register resolves the report and publishes the record a third time, with the corrected share and a correcting annotation that gives the old value:

```
"share": {"exclusiveMinimum": 50, "maximum": 75},  
...  
"annotations": [  
  {  
    "statementPointerTarget": "/recordDetails/interests/0/share",  
    "motivation": "correcting",  
    "description": "Corrected after discrepancy report 2026-000123 was resolved on 2026-03-29. The value previously declared was more than 25% and up to 50%.",  
    "creationDate": "2026-03-29",  
    "createdBy": {"name": "Ruritania Business Register", "uri": "https://register.example/"}  
  }  
]
```

The flag is gone, because the report is closed. Nothing is lost: the earlier statements are still there, so anyone can see what was declared, when it was challenged and when it was put right. If the register found the declaration was right after all, the third statement would keep the share and carry a commenting annotation saying the report was closed with no change. If the report is too complex to resolve in 30 working days, the register can say so in another commenting annotation, with the steps taken, which is the record 6AMLD Article 10(10) asks for.

## What annotations cannot do yet

This works, but it leans on free text. A machine can find a commenting annotation on a share. It cannot tell from the annotation alone that it is a discrepancy flag rather than any other comment, whether the report is open or closed, or who reported it. Three small additions would fix that:

- **A codelist of register flags** (discrepancy reported, discrepancy confirmed, information removed, declaration overdue), so the state of a record is a value, not a sentence. This is the [#389](https://github.com/openownership/data-standard/issues/389) suggestion.
- **Guidance on annotations**, with the discrepancy lifecycle shown as above, so registers do it the same way. This is what [#792](https://github.com/openownership/data-standard/issues/792) asks for: a worked example for each motivation, and a clear rule on what goes in the field, the description and transformedContent.
- **A note on visibility**. 6AMLD limits who must see the flag. BODS has no view of access, and should not need one, but guidance could say that a flag may be published to a restricted audience while the record it is about is public, or the other way round.

## How OpenCheck uses annotations

![](/blog/media/discrepancy-reports-are-data-too-how-to-record-them-in-bods-with-annotations/04.webp)

[OpenCheck](https://opencheck.world/) reads company and ownership data from more than 80 open sources and publishes everything it finds as BODS 0.4. It uses all five motivations, each for one job, and the [code](https://github.com/StephenAbbott/opencheck/blob/main/backend/opencheck/bods/annotations.py) has one function per motivation:

- **transformation: what the register said**. Where OpenCheck turns a register's own code into a BODS one (Companies House's ownership-of-shares-75-to-100-percent into a shareholding, for example), the statement carries the usable value and the annotation carries the register's words. Only lossy or non-obvious changes are annotated
- **identifying: keys that are not identity documents**. BODS keeps a person's identifiers for passports, tax numbers and ID cards. A register's own key for a person, or a Wikidata ID, goes into an identifying annotation instead, so it can still be used to match people without being mistaken for an identity document
- **commenting: context a reader could miss**. The Estonian discrepancy flag is one: when the register's open data marks a beneficial owner entry as reported, OpenCheck adds a commenting annotation on that interest saying a discrepancy report is recorded and that the register publishes the flag, not the report. It is never read as a finding against the person
- **linking: a value from somewhere else**. When OpenCheck adds a company's stock exchange listing from LSEG PermID to its GLEIF statement, a linking annotation with the quote's URL says where it came from, so no one reads it as something GLEIF published
- **correcting: our own corrections**. [OpenCheck's monthly BODS series](https://github.com/StephenAbbott/opencheck/releases/tag/bods-series-2026-12) publishes only what changed. If a record differs from its last statement because OpenCheck changed how it reads a source, the new statement carries a correcting annotation saying so, so the difference is not mistaken for a change in the register

## Where two registers disagree

OpenCheck also finds discrepancies of its own.

When several independent sources describe the same company, matched on an LEI or a register number and never on a name, it compares what they say about the company’s status (live or dissolved) and its jurisdiction, and shows the result as “Records compared”.

Only comparisons that production traffic has shown to be reliable are shown: a pair of sources must disagree on fewer than 10% of companies before its disagreements are displayed. The [record consistency page](https://github.com/StephenAbbott/opencheck/blob/main/docs/record-consistency.md) has the measurements.

A disagreement reads like this:

> *Four sources describe this entity (three independent). They agree on jurisdiction. One disagreement: UK Companies House records the register status as dissolved (since 3 Apr 2019); GLEIF records ACTIVE.*

In the BODS export, each shown disagreement becomes a commenting annotation on **both** statements, pointed at the field, naming the other source, its statement and its value. Either side can be the stale one, so neither statement is marked as wrong.

Then OpenCheck can draft the report. The [discrepancy note](https://github.com/StephenAbbott/opencheck/blob/main/docs/record-consistency.md#the-discrepancy-note) is one note per register that holds a disputed value, GLEIF included (through its data challenge facility). It gives the register’s own value in the register’s words, the other value with its source and licence, and the dates each was stated and retrieved, with blank lines for the reporter to fill in. It describes and never alleges. And it says plainly what it is not: the fields compared are a company’s status and jurisdiction, not who owns or controls it, so it is a note about two records, not a beneficial ownership discrepancy report under the AMLR or the UK’s rules.

That is the other half of the loop. A register that takes reports as structured data, flags them with annotations and publishes the correction with a correcting annotation gives tools like OpenCheck something to read. A tool that reads several registers at once can send structured reports back.

## The point

Discrepancy reporting is one of the places where the law already describes data: a field, two values, a date, a status, a resolution. Registers are building it now, for the AMLR’s application from 10 July 2027.

If they build it as data in BODS, the flag, the report and the correction travel with the record, and anyone checking a company can see not only what a register says but whether anyone has said it is wrong.

*The example file, the annotations code and the record consistency documentation are linked above. Comments on* [*data-standard#792*](https://github.com/openownership/data-standard/issues/792) *are the best place to take the guidance forward, and on* [*data-standard#389*](https://github.com/openownership/data-standard/issues/389) *the codelist idea.*

*For four years, I was the product owner of the* [*Beneficial Ownership Data Standard*](https://standard.openownership.org/)*, the world’s leading open standard for beneficial ownership information and continue to advocate to improve beneficial ownership data quality and standardisation. To learn more or if you need technical guidance or consultancy support, contact me via* [*beneficialownership.co.uk*](https://www.beneficialownership.co.uk/)*.*
