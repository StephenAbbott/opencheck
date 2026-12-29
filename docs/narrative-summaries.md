# Grounded narrative summaries (Phases 0 + 1)

Adds an LLM-written, **source-cited** narrative summary of an OpenCheck entity
result for a CDD / financial-crime audience. The defining constraint: every
statement in the summary is grounded in OpenCheck's own data — nothing is
inferred, retrieved, or asserted beyond what the sources say. This is enforced
mechanically, not just by prompt wording.

## How grounding is guaranteed

The model never sees raw sources and never retrieves anything. The pipeline is:

1. **`build_evidence_packet()`** distils a lookup/report result into an
   `EvidencePacket` — atomic, already-evidenced **facts** (each carrying its
   source name, adapter id, BODS statement ids and a confidence derived from
   source authority), structured **risk items**, **sources consulted** (with
   licence), and **gaps** (absences that matter for due diligence). This packet
   is the *only* thing the model sees.
2. **`summarise()`** asks Claude (structured tool output, low temperature) for a
   single executive paragraph plus per-claim citations, each claim referencing
   evidence ids (`f`/`r`/`g`) from the packet.
3. **`validate_narrative()`** drops any claim citing an unknown id or nothing at
   all, and withholds the paragraph on violation. A claim that can't be tied to
   packet evidence never reaches the user.

Absence is treated as evidence: a clean entity carries a synthesised "the risk
engine ran and found nothing" fact, and every gap is itself a citable item, so
the model can state "no beneficial owner was disclosed" or "no risks were found"
*with* a citation rather than fabricating one.

## Phase 0 — offline core (commit `4fa5296`)

- `opencheck/narrative/`: `packet.py`, `prompt.py` (versioned system prompt +
  structured-output schema), `summarise.py` (Anthropic call, gated on
  `ANTHROPIC_API_KEY`), `validate.py` (citation validator).
- `scripts/eval_narrative.py`: offline eval harness over six synthetic golden
  packets, scoring a machine-checkable rubric (grounded / names subject / flags
  name-matches / surfaces risks / surfaces gaps / no raw codes / length / within
  caps). This is
  where prompt wording is iterated before any UI exists.
- `tests/golden_narrative/`: six synthetic packets (clean, sanctioned related
  party, no-PSC gap, name-matched/sparse, complex ownership layers, errored
  source). No PII.
- `tests/test_narrative.py`: offline builder + validator tests.
- Config: `ANTHROPIC_API_KEY`, `OPENCHECK_NARRATIVE_MODEL` (default
  `claude-sonnet-5-6` since the Sonnet 5.6 change of 28 Dec 2026,
  `claude-sonnet-5-5` from 8 Dec 2026, `claude-sonnet-4-6` before); `anthropic` added as a dependency.

Prompt is tuned to **compliance-analyst tone, one executive paragraph**: risks
described as structural/jurisdictional indicators (never determinations of
wrongdoing), confidence stated per signal, name-matches and incomplete screening
caveated rather than smoothed over, raw signal codes kept out of the prose.

## Phase 1 — endpoint + UI

**Backend** — `GET /narrative?lei=…`:

- Reuses the **same cached lookup pipeline** as `/lookup`, so the narrative can
  never describe a different result than the page shows.
- Builds the packet, runs `summarise` off the event loop (`asyncio.to_thread`),
  validates, and returns the summary, surviving claims, limitations and the full
  packet (so the UI can resolve cited ids to evidence).
- Flag- and key-gated: `404` when `OPENCHECK_NARRATIVE_ENABLED=false`, `503`
  when no API key.
- No token streaming by design: grounding can only be checked once the whole
  structured answer exists, so streaming raw tokens would put unvalidated text on
  screen. A "stream after validation" path can be added later without changing
  the contract.
- Facts and risks now carry the adapter `source_id` (via a REGISTRY name→id map)
  so citation chips link to the right source card reliably.

**Frontend** — on-demand `NarrativePanel` at the top of the entity result page:

- "Generate summary" button — no model call until the user asks.
- Renders the paragraph, an **Evidence** list with per-claim **citation chips**
  (labelled by source, with a confidence dot), a limitations block, and a
  disclaimer naming the model + prompt version.
- Clicking a chip scrolls to and flashes the originating source card, and emits
  an `oc:cite` event the BODS graph listens for — expanding and highlighting the
  cited statement node when present.

## Tests

- Backend: full suite green (**1953 passed**, 10 skipped, 5 xfailed), including
  new builder, validator and endpoint tests.
- Frontend: `tsc -b` and `vite build` both clean.

## How to run

```bash
# backend: put ANTHROPIC_API_KEY in backend/.env, then
cd backend && uv run uvicorn opencheck.app:app --reload
# frontend
cd frontend && npm run dev
# offline prompt iteration
cd backend && uv run python scripts/eval_narrative.py --show
```

## Output size is bounded (prompt v10)

Rosneft's summary (`253400JT3MQWNDKMJE44`) answered **502** on 14 Oct 2026:
the `emit_summary` call stopped at `max_tokens`, and `summarise.py` refuses a
truncated answer rather than ship a summary with no claims. It was intermittent
— the packet (86 risks, 131 facts, ~38k input tokens) sat just under the
ceiling. Measured on 15 Oct under prompt v9: 2,663–3,292 output tokens across
six runs, against `MAX_TOKENS = 4000`. The output was the paragraph written
twice — a ~2,250-character summary (4–6 sentences of 300–500 characters each)
restated across 16–25 claims — and it grew with the number of risks.

Two levers, both in place:

- **`MAX_TOKENS = 8000`** — headroom, not the bound. A ceiling costs nothing
  unless the tokens are generated.
- **Caps in the prompt and the tool schema** (`prompt.py`):
  `SUMMARY_MAX_WORDS` (180; the prompt states it in words, because a
  characters-only cap was overrun on every run), `SUMMARY_MAX_CHARS` (1,500,
  the outer limit — `maxLength` in the schema), `MAX_CLAIMS` (12, `maxItems`)
  and `MAX_LIMITATIONS` (6). Many items of one kind are summarised by kind with
  a count and at most three examples; a claim about a group cites every id it
  covers. The API treats the schema limits as guidance, so the validator
  records an overshoot in `validation_issues` — it never drops a grounded
  claim to meet a cap.

Measured on the same Rosneft packet under v10: 1,736–1,974 output tokens
(eight runs), 1,398–1,513-character summaries, 12 claims, ~30 s instead of
45–55 s. Eli Lilly: ~1,710 output tokens, 1,114 characters, 11 claims.

`summarise._raw_tool_output` also decodes `claims` / `limitations` sent as one
JSON-encoded string (one v10 run did), and refuses text that is not a list.
`tests/golden_narrative/07_many_related_party_risks.json` is a synthetic packet
of Rosneft's shape (88 risks, no real names) so the eval harness exercises the
heavy case; the harness's `within_caps` column and its per-packet output-token
line show how close each packet comes to the ceiling.

## Follow-ups (Phase 2)

- ~~Variance check: run each golden packet 3–5× to confirm wording stability
  before trusting the prompt in production.~~ Done 17 Dec 2026: see "Does it say
  the same thing twice?" below.
- Reuse the packet for the PDF export.
- A/B Sonnet vs Opus via `OPENCHECK_NARRATIVE_MODEL`; broaden the golden set.
- Optional "stream the paragraph after validation" for perceived latency.

## Who reviewed it: the reviewer name (the ACRA responsible-AI ticket, 16 Dec 2026)

Singapore's ACRA asks auditors who use AI to record who checked an output and
to own the result (Audit Practice Guidance No. 1 of 2026), and the same
question is asked of KYB teams. The disposition sheet said *what* was decided
and *when*, but not *by whom*: `DispositionRecord.reviewer` had been reserved
since the sheet existed.

- **Free text, self-declared, not verified.** OpenCheck has no accounts, so
  the field records the name the analyst typed, nothing more. Every place it
  is shown says so: the panel's hint ("Shown in saved reports and exports.
  Not verified."), the saved report ("Reviewer: … (self-declared)") and the
  exports ("reviewer … (self-declared)" in the run line under the summary).
- **One name per sheet** — whoever saved it last, like the rest of the
  whole-sheet overwrite. A save that omits the field clears it.
- **Tidied, or refused.** `normalise_reviewer()` collapses whitespace, turns
  blank into `null` (not given) and refuses control characters, newlines and
  anything over `MAX_REVIEWER_LENGTH` (120) with a 400: the name is printed
  inline in the exports.
- **A name alone writes nothing.** The panel remembers the name in this
  browser (`localStorage`, `oc:reviewer-name`) so it is typed once, but it
  reaches the server only with a decision — a claim disposition or "Mark as
  reviewed". When a stored sheet already names a reviewer, the panel shows
  that name rather than this browser's.
- It travels everywhere the sheet does: `PUT`/`GET /narrative/dispositions`,
  the frozen sheet in a saved report, and the PDF / HTML / Markdown exports.
  It is the agent of the summary's review in the provenance record.

## What leaves OpenCheck when a summary is generated (the ACRA responsible-AI ticket, 17 Dec 2026)

Generating a summary sends the check's evidence packet, which can name officers
and owners, to Anthropic's API. ACRA's guidance asks users of an AI tool to know
how it processes, retains and shares what they put in, so the panel now says so
**before** "Generate summary" is pressed (that is when the data leaves), and
again under the summary. The PDF / HTML / Markdown exports say "Generated by
<model> through Anthropic’s API".

The sentences live in `frontend/src/lib/aiDataNote.ts` with their sources, both
read on 17 Dec 2026:

- Retention: "For Anthropic API users, we automatically delete inputs and
  outputs on our backend within 30 days of receipt or generation"; up to two
  years for content flagged under the Usage Policy
  ([privacy centre](https://privacy.claude.com/en/articles/7996866-how-long-do-you-store-my-organization-s-data),
  updated 1 July 2026).
- Training: "Anthropic may not train models on Customer Content from Services"
  ([Commercial Terms of Service](https://www.anthropic.com/legal/commercial-terms),
  effective 17 June 2025).

Re-check both pages when Anthropic changes its terms, or when an instance
moves the summary to another provider: the note names Anthropic, so a reuser
who swaps the model provider must change `aiDataNote.ts` too. A saved report
shows no "before" note, because nothing is sent from it.

## Does it say the same thing twice? The variance check (the ACRA responsible-AI ticket, 17 Dec 2026)

ACRA asks whether an AI tool gives consistent results for the same inputs.
Sonnet 5.6, like 5.5, refuses a set `temperature`, so sampling cannot be pinned;
`scripts/eval_narrative_variance.py` measures what that leaves. It runs each
golden packet N times through the production `summarise()` and reports grounded
runs, rubric passes, the evidence ids cited in every run against those cited in
any, risk and gap coverage, pairwise overlap of the cited ids and of the words,
the confidence returned, and length. `tests/test_narrative_variance.py` pins its
arithmetic; the run itself needs a key and is done by hand
(`uv run python scripts/eval_narrative_variance.py --runs 5`).

First run, 17 Dec 2026: `claude-sonnet-5-5`, prompt `2026-12-10-v12`, 5 runs
of each of the 7 packets, 35 of 35 calls answered, 184 s.

| Packet | Grounded | Rubric | Core / union ids | All risks cited | All gaps cited | Id overlap | Word overlap | Confidence | Chars | Claims |
|---|---|---|---|---|---|---|---|---|---|---|
| 01_clean_uk | 5/5 | 5/5 | 4 / 4 | 5/5 | 5/5 | 1.00 | 0.88 | high | 485–573 | 4 |
| 02_sanctioned_related_party | 5/5 | 5/5 | 7 / 7 | 5/5 | 5/5 | 1.00 | 0.72 | medium | 763–829 | 6–7 |
| 03_no_psc_gap | 5/5 | 5/5 | 4 / 4 | 5/5 | 5/5 | 1.00 | 0.87 | high | 588–616 | 4 |
| 04_name_matched_sparse | 5/5 | 5/5 | 5 / 5 | 5/5 | 5/5 | 1.00 | 0.82 | low | 637–658 | 4–6 |
| 05_complex_layers | 5/5 | 5/5 | 6 / 6 | 5/5 | 5/5 | 1.00 | 0.83 | high, medium | 803–891 | 6 |
| 06_source_errored | 5/5 | 5/5 | 5 / 5 | 5/5 | 5/5 | 1.00 | 0.78 | medium | 588–675 | 5 |
| 07_many_related_party_risks | 5/5 | 0/5 | 24 / 33 | 0/5 | 5/5 | 0.86 | 0.70 | high | 934–1050 | 9–11 |

What it shows:

- **Every run was grounded** (35 of 35) and no claim was dropped by the
  validator. Variation never reached the facts a reader is shown.
- **Six of seven packets cited exactly the same evidence every time** (id
  overlap 1.00), every gap included. The wording moves (word overlap
  0.72–0.88), as expected without a fixed temperature; what is said does not.
- **The overall confidence label moved once**: packet 05 came back "high" in
  some runs and "medium" in others. That label is the model's own judgement,
  not computed from the packet; if it is to be relied on, compute it from the
  facts' confidences instead.
- **Packet 07 (88 risks) groups its risks**, as prompt v10 tells it to (a count
  and at most three examples per kind, one claim citing every id it covers).
  Which examples it picks varies, so 24 ids are cited every time and 33 in some
  run. The rubric's `surfaces_risks` (every risk id cited) and `within_length`
  (at most 7 sentences) were written before that rule and cannot both hold for
  a packet this size, so 07 fails them on every run: a rubric that disagrees
  with the prompt, not a model that disagrees with itself. Its gaps (including
  "screening covered 25 of 96 related parties") were cited every time.

Re-run it when the model or the prompt changes, and add the table here.

### Sonnet 5.6 and prompt v13 (28 Dec 2026)

Sonnet 5.5 and 5.6 were compared under prompt v12 on 26-27 Dec 2026, 35 calls
each, all answered and all grounded: the full rubric passed on 26 and 30 runs
of 35. Sonnet 5.6 gave counts of related parties by kind where 5.5 mostly
wrote "many", but on all 5 runs of packet 07 it left the OpenSanctions
non-commercial licence out of the paragraph and the claims. Prompt v13 asks
for every gap in the paragraph and in a claim, licence limits named.

Then `claude-sonnet-5-6`, prompt `2026-12-28-v13`, 5 runs of each packet, 35 of
35 calls answered, 222 s:

| Packet | Grounded | Rubric | Core / union ids | All risks cited | All gaps cited | Id overlap | Word overlap | Confidence | Chars | Claims |
|---|---|---|---|---|---|---|---|---|---|---|
| 01_clean_uk | 5/5 | 5/5 | 4 / 4 | 5/5 | 5/5 | 1.00 | 0.83 | high | 496–551 | 4 |
| 02_sanctioned_related_party | 5/5 | 5/5 | 7 / 7 | 5/5 | 5/5 | 1.00 | 0.89 | medium | 867–958 | 6 |
| 03_no_psc_gap | 5/5 | 5/5 | 4 / 4 | 5/5 | 5/5 | 1.00 | 0.85 | high | 613–681 | 4 |
| 04_name_matched_sparse | 5/5 | 5/5 | 5 / 5 | 5/5 | 5/5 | 1.00 | 0.90 | low | 608–637 | 5 |
| 05_complex_layers | 5/5 | 5/5 | 6 / 6 | 5/5 | 5/5 | 1.00 | 0.72 | medium | 903–1154 | 6–8 |
| 06_source_errored | 5/5 | 5/5 | 5 / 5 | 5/5 | 5/5 | 1.00 | 0.90 | medium | 683–729 | 5 |
| 07_many_related_party_risks | 5/5 | 1/5 | 98 / 157 | 1/5 | 5/5 | 0.85 | 0.74 | medium | 1193–1243 | 12 |

- **The licence is stated and cited on every run** of packets 02 and 07.
- **Packet 07's four failures each miss one id of 88**, the "Outside EU/EEA"
  context item, not a risk finding.
- **It is slower on large groups**: packet 07 took a median 15.8 s, against
  7.8 s for Sonnet 5.5 under v12. The median over all packets was 4.4 s.
- Read by eye, small slips remain: packet 05 sometimes says GLEIF is "not an
  official ownership register", which the packet does not say; packet 07
  sometimes shortens "no AML enhanced due diligence obligation" to "no AML
  obligation", or says the company, not Russia, is on the EU lists.
