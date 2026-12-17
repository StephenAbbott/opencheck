---
title: "Canada has chosen the Beneficial Ownership Data Standard for its federal register"
subtitle: ""
published: "2026-12-17T19:37:21.000Z"
medium_url: "https://medium.com/@stephenabbottpugh/canada-has-chosen-the-beneficial-ownership-data-standard-for-its-federal-register-ccd717995076"
medium_id: "ccd717995076"
topics:
  - "Open Standards"
  - "Beneficial Ownership"
  - "Open Data"
  - "Beneficial Ownership Data"
image: "/blog/media/canada-has-chosen-the-beneficial-ownership-data-standard-for-its-federal-register/01.webp"
image_alt: ""
---

Canada’s federal corporate register now publishes its [beneficial ownership information](https://ised-isde.canada.ca/site/corporations-canada/en/individuals-significant-control) using the [Beneficial Ownership Data Standard](https://standard.openownership.org/) (BODS).

In November, Corporations Canada released a new [Federal Corporation API](https://api.ised-isde.canada.ca/en/docs?api=corporation). Anyone with a free key can read who has significant control over a federal corporation, one corporation at a time or across the whole register in a single file. And the answer comes back as BODS 0.4 statements.

> That is a national register, in a G7 country, choosing an open standard for its beneficial ownership data. It is the outcome that everyone who has worked on BODS has hoped to see.

For years, my former team at [Open Ownership](https://www.openownership.org/en/) worked with people in [Canada](https://www.openownership.org/en/map/country/canada/) pushing for greater beneficial ownership transparency. This lead to [high-level political commitments to use BODS](https://www.openownership.org/en/news/canada-passes-law-to-create-public-beneficial-ownership-register/) for the federal register so that it could “communicate with and speak the same technical language as beneficial ownership registries around the world, as well as with our provincial and federal authorities”.

Canada does not yet have a pan-Canadian beneficial ownership register as several of its provinces have yet to pass legislation to create their registers.

The [Beneficial Ownership in Canada Policy to Practice project](https://ised-isde.canada.ca/mras/partners/bop2p/) delivered in 2023 and 2024 by the [Systemscope](https://levioconsulting.com/news/levio-acquires-systemscope/) team showed how BODS could be used to help bring together federal and provincial beneficial ownership data.

[Canada’s latest mutual evaluation report](https://www.fatf-gafi.org/en/publications/Mutualevaluations/canada-mer-2026.html) - published by the Financial Action Task Force in September - noted that the “overall effectiveness [of beneficial ownership reforms] is impacted by uneven implementation across provinces and territories”.

## What Canada publishes

Canada calls its beneficial owners individuals with significant control (ISC). Each corporation’s record in the new API has a controlStatements field, and inside it are BODS statements: an entity statement for the corporation, a person statement for each individual, and a relationship statement joining the two.

The API’s specification contains the BODS 0.4 schema, whole. All 16 parts are there with their original descriptions. Every codelist is complete: the 23 interest types, the seven reasons an owner may not be named, the entity and person types. Nothing is renamed and nothing is added.

The same statements are in a bulk file of the full register. The one I downloaded held 1,560,229 corporations and 2,127,960 BODS statements, including 749,368 person statements.

## What Canada got right

![](/blog/media/canada-has-chosen-the-beneficial-ownership-data-standard-for-its-federal-register/02.webp)

- **The standard’s vocabulary, unchanged**. Interests are shareholding or otherInfluenceOrControl. Each says whether it is direct or indirect and when it began. Someone who has read BODS data from another country can read Canada's without a guide.
- **Bands as bands**. Canada reports holdings as 25–50, 51–75 or 76–100 per cent. BODS’ minimum and maximum hold that exactly, with no false precision.
- **“Nobody” is said out loud**. 32,551 corporations say no individual has significant control. 3,962 say they cannot identify one. 5,419 say they are exempt. Each uses BODS’ own code for that reason. A corporation that has said nothing has no statements, and the difference is visible.
- **Stable identifiers**. The same statement has the same identifier in the API and in the bulk file, and from one request to the next.
- **One format, two routes**. The API and the bulk file serve the same statements, so a single lookup and a study of the whole register read the same data.

## Using the data

I have added the federal register’s ISC information to [OpenCheck](https://opencheck.world/). Look up a federal corporation and its individuals with significant control appear beside what other sources say about it, with the register’s own date on each. Because the data arrives as BODS, there was very little to map.

I have also written a [field-by-field crosswalk](https://github.com/StephenAbbott/bods-registry/blob/main/crosswalks/canada-isc-bods/README.md) from the register’s terms to BODS and recorded the implementation in the [BODS Registry](https://github.com/StephenAbbott/bods-registry/blob/main/implementations/corporations-canada-isc.md).

## Two small fixes

I validated every statement in the bulk file against the official [BODS 0.4 schema](https://standard.openownership.org/en/0.4.0/). All 631,613 entity statements pass. The person and relationship statements are held back by two small things, repeated on every record.

![](/blog/media/canada-has-chosen-the-beneficial-ownership-data-standard-for-its-federal-register/03.webp)

First, a relationship names its parties like this: "subject": {"description": "18179271"}. BODS wants "subject": "18179271". The links themselves are all correct.

Second, a person’s address gives the country as {"code": "CA"}. BODS 0.4 also asks for the country's name.

I corrected only those two things on a sample of 611 statements from 200 corporations. All 611 then passed the schema, and passed the further checks in Open Ownership’s validation library. So the register is a few lines of code from fully valid BODS 0.4.

## What could come next

The API is new, and some of it is still being finished: the filter for recently updated corporations returned errors for me, and the bulk file I downloaded was about four months old. Beyond that, BODS already has a place for several things the register does not yet publish.

- **Provenance**. BODS’ source field can say who supplied the information and whether it was checked. Publication details can state the publisher, the BODS version and the licence.
- **History**. At present a new declaration replaces the last one. BODS can keep both.
- **The chain**. An interest can be marked indirect, but the companies in between are not given. BODS can describe each step.
- **People across companies**. Each person’s identifier is used under one corporation only. A shared identifier would let the same person be recognised in two corporations.
- **The corporation itself**. The entity statement holds the corporation number. The name and address are elsewhere in the record and could sit in the statement too.

One modelling choice is worth a note for the standard. The “nobody” declarations are placed on the corporation’s entity statement, where BODS guidance puts them on a relationship. The schema allows both, which is something for BODS to make clearer, and I have written it up in the [BODS Registry](https://github.com/StephenAbbott/bods-registry/blob/main/learnings/2026-12-17-no-owner-declarations-placed-on-the-subject-entity.md).

None of this takes away from the decision that matters. Canada looked at how to publish who controls its federal corporations, and chose the open standard built for the job.

*For four years, I was the product owner of the* [*Beneficial Ownership Data Standard*](https://standard.openownership.org/)*, the world’s leading open standard for beneficial ownership information and continue to advocate to improve beneficial ownership data quality and standardisation. To learn more or if you need technical guidance or consultancy support, contact me via* [*beneficialownership.co.uk*](https://www.beneficialownership.co.uk/)*.*
