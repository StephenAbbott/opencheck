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

## When OpenCheck changes

The bundle follows the code, and a review follows the bundle. Each recorded
review stores a fingerprint of what was vouched for. When that changes, the
review stops counting, the concept reads as machine-confirmed or unverified
again, and `--pending` lists it as "changed since the review of <date>".
Nobody has to remember to ask for a second review.

| What happened | What the developer (or Claude) does | What then needs a review |
| --- | --- | --- |
| **A new source** | Run `generate_okf.py` and `generate_okf_viz.py` and commit `okf/` with the adapter. If the source's name is an unexplained acronym, add its longer title to `OKF_TITLES`. Add a row for it to the Notion board. | The new concept. It is unverified until the next Monday sweep, then machine-confirmed, and human-reviewed once you confirm it. |
| **A source's description, licence, attribution line, home page or key requirement changed** | Regenerate and commit. Set its row on the board back to To review. | That concept again. Its earlier review has ended. |
| **A source was removed** | Regenerate (the concept is deleted), remove its entry from `okf_reviews.json` and archive its row on the board. | Nothing. |
| **An adapter is kept but no longer queried** | Add it to `UNREGISTERED` in `generate_okf.py` with `draft` or `deprecated` and the reason. Regenerate. | The concept, with its new status. |
| **A new feature, endpoint or standard that deserves its own page** | Write `okf/<area>/<name>.md` by hand: frontmatter with `type`, `title`, `description`, `tags`, `status` and `generated: {by: human:<id>, at: <today>}`, then the body. Link it from the folder's `index.md`, add a line to `okf/log.md`, run both generators. Add a row to the board. | The new page. |
| **A hand-written page was edited** | Update its `generated.at`, run both generators, add a line to `okf/log.md`. Set its row back to To review. | That page again. Any change to its body ends the review. |
| **A glossary definition changed** | Edit `opencheck/glossary.py` (never `okf/glossary.md`) and regenerate. Set the glossary's row back to To review. | The glossary. |
| **Only a title changed** | Regenerate. | Nothing. A title is a label, not a claim. |
| **A year has passed** | Nothing. | Every concept whose `stale_after` has passed. `--pending` lists them. |

The licensing matrix is the one exception to the fingerprint: it lists every
source's licence, so it would lapse each time a source is added. Its rows are
covered by the source reviews, and it comes back for review once a year.

The Notion board is a worklist for you. The record that counts is
`okf_reviews.json` in the repo, and `okf_review.py --pending` is always the
true list of what is waiting, whatever the board says.

## Rules

- Never edit `verified` or `stale_after` in a concept by hand: they are
  written from the record, and the check refuses a concept that disagrees
  with it.
- A review is of the concept as it read that day. A later change to what it
  claims ends the review automatically (see "When OpenCheck changes").
- Confirm only what you checked. A concept left unreviewed is honest; a
  concept confirmed unread is not.

## The other tier: machine-confirmed

Each Monday the source-health sweep reads every registered source live, and a
workflow records the result in the bundle. A source the latest sweep did not
fail reads as **machine-confirmed**. That says the source answers and has the
shape OpenCheck expects. It says nothing about the licence, which only a
person can confirm.
