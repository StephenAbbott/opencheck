---
name: opencheck-ownership-questions
description: Answer who owns a company, what its ownership structure looks like, or what it owns, using opencheck_owners, opencheck_ownership_map, opencheck_subsidiaries and opencheck_export_bods. Use when a question is about shareholders, beneficial owners, a threshold such as 25%, a group structure or subsidiaries.
---

# Ownership questions with OpenCheck

Pick the tool by the question. Each one runs or reuses the same lookup, so
the cost is one check, and a repeat within 15 minutes is free.

## "Who owns it?" → `opencheck_owners(lei)`

It answers with separate lists. Keep them apart:

- `calculated_owners`: holders whose integrated ownership, computed from one
  source's stated shareholdings, is at or above the threshold (`above`) or
  might be (`may_be_above`, when the source gives a range or no size).
  Calculated, not declared.
- `declared_beneficial_owners`: parties a register names as beneficial owners
  of this company.
- `registered_controllers`: companies a register names as controllers (a UK
  relevant legal entity, for example). They are a step in the chain, not the
  people at the top of it.
- `in_both`: the same party on both lists, matched on a register key, never
  on a name alone.

The threshold is the jurisdiction's own rule (for example more than 25% in
the UK) unless you pass `threshold`; `rule="amlr"` uses the EU AML
Regulation's 25% or more. Say which rule applied. When `rule.basis` is
`caller`, the threshold is yours: never present it as the law's. `depth=2` or `3` also looks
up each corporate owner with an LEI at or above the threshold. Each extra
hop is a lookup, at most ten per call. `chain_stops` says where and why the
walk stopped ("no LEI to follow"). A state or state body is the top of a
chain, not a stop.

Under the EU AML Regulation's own rule, `owners_through_control.people` are
people it reaches through control although their multiplied share is below
25% (60% of a company that holds 30%, say). Name them beside
`calculated_owners`, give the `routes` text, and read `may_meet` as unknown.
`applied: false` means it was not computed, not that nobody qualifies.

`owners_through_rights.parties` (same rule) are parties whose voting rights,
or rights to profits or surplus assets, come to 25% or more, and who are not
already listed for shares or control. Say which `right` it is. It is not a
share: never add the two.

`entity_rule` is set when the entity itself is a foundation, trust,
association or fund. The 25% test is for companies. Say what `counts` says and
name the `article`. For a foundation or trust, name the `people` by role, then
say which roles no source gives (`roles_not_given`). A founder or settlor with
an `ended` date was removed from the record then: say so, and count them apart. For an association or a
fund OpenCheck finds nobody: never report "no beneficial owner". A `chain_stops` row with `entity` is a holder of that kind:
a foundation has no owners, so do not say its owners are missing. Its people
are in `owners_through_arrangements`: under Article 55 they count for the
company.

`senior_managers` is set only when no person is found to own the company. Call
them senior managers, never beneficial owners, and repeat its `note`. When
`executive_not_stated` is true, say the register does not say who is executive.

`listed_without_a_figure` holds voting-only and former holders. Mention them,
without a percentage. `largest_below_threshold` names up to five holders under
the threshold: when nobody meets it, give these. `unnamed_holdings` is a share
whose holders the source does not name, such as "small shareholders". It shows
a company is widely held. It is not a shareholder: never count it as one.

`by_source` sets the sources side by side: one row per direct owner, one cell
per source. Use it for "do the sources agree?". Where `differs` is true, give
both figures with their sources and dates; never average them or choose one.
They can differ because of their dates, or because one counts shares and the
other votes. `matched_by: "name"` means the two records share no identifier:
say so. `others` says what a source that names no owner did say.

## "What does the structure look like?" → `opencheck_ownership_map(lei)`

You get one JSON part and one SVG image. The image draws at most 16 current
ownership and control edges, with officers and board roles left out, and
labels each edge with its source. An edge reading "Consolidates (accounting)"
is GLEIF Level 2: say "consolidated by", never "owned by" or "controlled by".
The JSON carries every edge as a row,
including ended ones. Show the image if the client can and summarise the
rows. Do not describe edges the image does not draw as "shown".
`reporting_exceptions` are GLEIF filings that name no parent: a filing, not
a party. `undisclosed_parents` are parents GLEIF records as withheld.

For what each company in the chain *is*, read `chain_entities`: register
number, legal form, jurisdiction and current holdings, one entry per company,
nearest first. A null means the source did not publish it. Say that, never
"none" or "no legal form". It does not cover nominees, a trust's governing law
or a listing, so do not present it as a complete customer due diligence record.

## "What does it own?" → `opencheck_subsidiaries(lei)`

GLEIF Level 2 is **accounting consolidation**: a consolidating parent need
not be a shareholder, and GLEIF publishes no percentages. Say "consolidates"
or "is consolidated by", never "owns". `include_declared=True` adds other
lists (OECD-UNSD MEIP group membership, EITI declared subsidiaries, Global
Energy Monitor). Keep each list separate and never merge them, because they
measure different things.

## "Give me the data" → `opencheck_export_bods(lei)`

This is the full Beneficial Ownership Data Standard v0.4 graph, as JSON or
JSON Lines, with statements from every source and their licences. Use it
when the user wants to load the graph somewhere else, not to answer a
question in prose.

The answer is a link, not the graph: counts by record type, the licence
notices and a `download_url` that serves this run for about 15 minutes
(`link_expires_at`) without spending a lookup. If you can run code, fetch the
file there and filter it, so only the rows you need reach the conversation.
If you cannot, call again with `delivery="inline"`, narrowed with
`record_types` and `max_statements`; `truncated` says when rows were left out.

## Words to use

- "holds", "is recorded as holding", "consolidated by". Use "owns" only for a
  stated shareholding.
- A percentage only where a source stated one, with that source named.
- Never add two sources' figures for the same holder.
- An ended relationship is "former" or "ended on <date>". It is never
  current.

Before reporting, apply [reading-opencheck-results](../reading-opencheck-results/SKILL.md).
