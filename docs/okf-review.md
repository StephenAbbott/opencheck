# Reviewing the OKF bundle

The bundle in `okf/` tells whoever imports it how far to trust each concept.
A concept reads as **human-reviewed** only when a person has read it against
its sources and that review is recorded. Nothing else can give it that tier.

## What a review is

Reading one concept and confirming that what it says is true today:

- **A source** (`okf/sources/<id>.md`): the description is accurate; the
  licence is what the source's own terms page states; the commercial-use,
  attribution and share-alike verdicts follow from that licence; the
  attribution line is the wording the source asks for; whether it needs an
  API key.
- **A hand-written page** (overview, architecture, standards, API):
  every statement is still true of OpenCheck.
- **The glossary** (generated from `opencheck/glossary.py`): each definition
  is right. It is read most easily at https://opencheck.world/glossary.
- **The licensing matrix**: the rule is right, and a spot-check of rows.

A review vouches for the concept for 12 months
(`review_interval_months` in `backend/opencheck/data/okf_reviews.json`).
After that the concept is marked stale and comes back onto the list.

## The process

1. **See what is waiting.** The Notion board "OKF concept reviews" has one row
   per concept with what to check and links to the source and its licence
   text. The same list, always current, from the repo:

   ```
   cd backend && uv run python3 scripts/okf_review.py --pending
   ```

2. **Review in batches.** For each concept, open the links, check each point,
   and set the row to **Confirmed** with the date, or **Needs change** with a
   note saying what is wrong.

3. **Record it.** Ask Claude to "sync the OKF reviews". It reads the board,
   records each Confirmed row, fixes each Needs change row in the code (the
   adapter's `SourceInfo`, `licensing.py` or the hand-written page) and sets
   it back to To review, then opens one pull request. Or record a batch
   yourself:

   ```
   cd backend
   uv run python3 scripts/okf_review.py --confirm sources/gleif.md sources/brreg.md --on 2026-12-20
   uv run python3 scripts/generate_okf_viz.py
   ```

   `--on` is the day you read them, never a later day. Commit the changes to
   `backend/opencheck/data/okf_reviews.json` and `okf/`.

## Rules

- Never edit `verified` or `stale_after` in a concept by hand: they are
  written from the record, and the check refuses a concept that disagrees
  with it.
- A review is of the concept as it read that day. If a source's licence or
  description changes later, review it again.
- Confirm only what you checked. A concept left unreviewed is honest; a
  concept confirmed unread is not.

## The other tier: machine-confirmed

Each Monday the source-health sweep reads every registered source live, and a
workflow records the result in the bundle. A source the latest sweep did not
fail reads as **machine-confirmed**. That says the source answers and has the
shape OpenCheck expects. It says nothing about the licence, which only a
person can confirm.
