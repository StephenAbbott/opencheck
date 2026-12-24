---
name: reading-opencheck-results
description: How to read and report an OpenCheck lookup honestly, covering sources that did not answer, risk versus context signals, name matches, ownership figures and licences. Use before you summarise any opencheck_lookup, opencheck_register_lookup, opencheck_owners or opencheck_batch_lookup answer.
---

# Reading an OpenCheck result

OpenCheck reports what open sources say and is careful about what they do
not say. Keep that care when you pass the answer on. These are the rules.

## A source that did not answer is not a clean result

`degraded_sources` lists every source that failed, timed out, was rate
limited or answered only in part, with the check it was running (`check`)
and why (`reason`). If it is not empty, the screen is **incomplete**. Say
which sources did not answer, and never write "no sanctions found" or
"clean" for a check that one of them would have made. The `summary` and
`verdict` already say so, beside a finding too, so do not drop that clause
when you shorten them. `opencheck_owners` carries the same list, and
`sanctions_ownership_test.holders_screened` says whether every named holder
was screened.

`coverage` counts the applicable sources: with data, answered with no
record, did not answer. "Answered with no record" is an answer. "Did not
answer" is not.

## Risk and context are different things

Every signal has `kind`:

- `risk` is a finding about the subject or a related party: sanctioned,
  sanctions-linked, PEP, debarment (say what the summary says the party is
  excluded from), export control, trade risk (a government list
  that is not an export-control list; name the list and its publisher), offshore
  leaks, the sanctions 50% ownership test, and the structure findings (state control,
  a trust or nominee in the chain, layered ownership, a listed
  jurisdiction). State control means 50% or more, or a stated right to
  control; call anything less a state shareholder, never a controller.
- `context` is an observation worth showing: an owner outside the EU and
  EEA, a permitted GLEIF reporting exception, a regulator's action or
  warning on the company's own record, subsidiaries in listed
  jurisdictions, an investor that will not hold the company (not a
  debarment), a campaign or research group's trade-risk list (name the
  publisher; it is not a government listing), a PEP listed only for a role at
  this company, a state shareholder below 50% or one whose share is not
  stated, the records-compared note. **Context is never a finding.** Do not
  list it among the risks or count it as one. `counts.risk_signals` and
  `counts.context_signals` are kept apart for this reason.

Read `kind` from the signal itself; do not infer it from the code's name.

OpenCheck does not grade or rank companies. Do not add a score.

## A name match is evidence, not identity

A signal whose summary says "Possible name match only", or whose confidence
is medium or low, matched on a name and perhaps a birth year. It is not a
claim that the record is the same party. Say it as "a possible match to
…", give the record, and leave the decision to the user. A `former` related
party held a role or stake that has ended; say "former".

## Ownership figures

- Figures are **per source**. Two sources can give the same holder different
  figures. Report them side by side, each with its source, and **never add
  figures across sources**.
- Integrated ownership multiplies along each path and adds across paths
  within one source's records. A range ("at least 25%", "25–50%") is what the
  source stated; do not turn it into a single number.
- "No owner found" from a register that does not publish owners (see
  `opencheck_knowability`) is a limit of that register, not a finding.
- `disclosure_status` says, per source, whether owners were declared, exempt,
  not provided, restricted or unreachable. Exempt (a listed company) and
  restricted (a closed register) are not the same as "none".

## Status and identity

- `profile.register_status` is what the register says the company is. The
  LEI's own registration status (`lei_registration`) is about the LEI record:
  a lapsed LEI does not mean the company is dissolved.
- GLEIF's parents and children are **accounting consolidation**, not
  shareholding. Say "consolidated by", never "owned by".

## Licences

Pass on `license_notices` with anything you reproduce. Some sources are
CC BY-NC (OpenSanctions among them): fine for this user's own due diligence,
not for commercial redistribution. When you quote, name the source each fact
came from.

## Say what was read

End a report by naming the sources that answered and the ones that did not,
and the date you ran the check (or the saved report's date). A reader
should be able to tell an empty answer from an unasked question.

## The rules in one line each

These are the glossary's own sentences, the ones the server's instructions
give. Every term OpenCheck uses is defined at https://opencheck.world/glossary,
each with its own anchor (for example `#degraded-source`).

- degraded_sources names sources that did not answer: a screen with any is incomplete, never clean.
- A risk signal is a factor to weigh, not a suspicion of wrongdoing.
- Every signal carries kind: risk or context; context is never a finding.
- A "possible name match" is evidence to weigh, not an identity.
- Integrated ownership figures are per source and are never added across sources.
- GLEIF Level 2 is accounting consolidation, not ownership.
