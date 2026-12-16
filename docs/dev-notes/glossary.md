# The glossary

## Each definition is written once, in `opencheck/glossary.py` (the glossary ticket, 16 Dec 2026)

Why: the terms a reader or an agent most often misreads are OpenCheck's own
(context signal, degraded source, possible name match, integrated ownership),
and their definitions were typed in six places: the MCP instructions, three
skills, the data dictionary, `okf/glossary.md`, `/llms.txt` and frontend copy.
They had drifted: the results-reading skill called ownership layers, a trust
and state control "context", while the engine emits all three as `risk`.
Databricks' Unity Ontology prefers a definition a person approved over one an
agent infers, and will import OKF, which is what made this worth doing now.

Stephen's decisions (16 Dec 2026): **one glossary page**, not one OKF concept
per term; and **the glossary is a page on opencheck.world** (`/glossary`), so
people and agents can link to a term.

- **One place.** `backend/opencheck/glossary.py` holds `TERMS` (id, term,
  definition, group, authority, see-also, an optional one-sentence `rule`) and
  `SIGNALS` (code, label, kind, meaning). A definition that code already
  holds is read from it, not retyped: integrated ownership is
  `integrated_ownership.METHOD_DESCRIPTION`, the disclosure values are
  `disclosure.VALUE_WORDS`. To change a definition, change it there.
- **Generated copies.** `generate_okf.py` writes `okf/glossary.md` and
  `frontend/src/lib/glossary.json` (what `GlossaryPage.tsx` renders), and
  `--check` fails CI when either drifts. `site_markdown._glossary` renders
  `/glossary.md` and the no-JavaScript page at request time, with a schema.org
  `DefinedTermSet`. `data_dictionary` reads the two signal kinds. The MCP
  instructions' step 4 and the "Reading results honestly" list in `/llms.txt`
  are built from `glossary.reading_rules()`.
- **Pinned where it cannot be generated** (`tests/test_glossary.py`). The
  signal table must name every code the backend can emit; each `kind` must be
  the one the engine constructs the signal with (an `ast` scan of
  `RiskSignal(code=…, kind=…)`); each label must be `RiskChip.tsx`'s; and each
  reading rule must appear word for word in the results-reading skill and its
  plugin copy (the section "The rules in one line each").
- **A term's id is its anchor** (`/glossary#integrated-ownership`) and is
  published. Do not rename one; `test_term_ids_are_stable_anchors` lists the
  ones already linked.
- **A new signal code** fails `test_the_signal_table_names_every_code…` until
  it has a row here, beside the label tables `test_signal_label_coverage`
  already checks.
- **`verified` comes from the review record.** Stephen reviewed the
  definitions on 16 Dec 2026 and the review is recorded under `glossary.md`
  in `backend/opencheck/data/okf_reviews.json`, so the concept carries
  `verified: human:StephenAbbott` and a `stale_after` 12 months later. The
  review is of the definitions as they read that day: after a material change
  to a definition, ask him to review again and record it with
  `scripts/okf_review.py --confirm glossary.md --on <day>`. Never add it by hand.
- **Not yet read from the glossary:** `docs/risk-signals.md` (the long rule
  per code, hand-written), `narrative/packet._RISK_LABELS` and
  `og_image.SIGNAL_STYLE` (shorter labels for a card and a prompt), and the
  two other skills' prose. They are checked for code coverage, not wording.
