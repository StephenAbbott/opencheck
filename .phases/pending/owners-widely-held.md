---
title: opencheck_owners says who holds a widely held company, what its screen missed and whose threshold it applied, and a verdict with a finding also says when a check was incomplete.
readme: The MCP owners answer names the largest holders below the threshold and the share held by unnamed shareholders, says whether every holder was screened, and never cites a law for a threshold the caller chose.
tests: backend +21
---
Three tickets from the MCP agent-user test of 22 December 2026, all found on RIO TINTO PLC (213800YOEO5OQ72G2R82).

(1) The default answer said nobody met the threshold and "Shareholders: Declared (3)", naming none. The third "shareholder" was a 77.6% holding by small shareholders Global Energy Monitor does not name. `disclosure.py` now counts named holders only and says the rest in words ("Declared (2) — 77.6% held by parties the source does not name: …"), which also changes the source card, reports, exports and any other source that files unnamed holders (Ukraine, Chile, Peru, Canada). `opencheck_owners` gains `largest_below_threshold` (up to five, named in the summary when nobody is or may be above) and `unnamed_holdings`.

(2) `verdict.build_verdict` omitted the incomplete-screen clause by design when it stated a finding. It now adds it as a last sentence whatever it found (`VERDICT_TEMPLATE` 12), and the findings regression's `degraded_reads_clean` checks every verdict. `opencheck_owners` carries `degraded_sources`, and `sanctions_ownership_test.holders_screened` says whether the screen read every named holder, by repeating the screen's own selection (`cross_check.screened_statement_ids`). A holder found by an extra lookup at depth 2 or 3 is listed as not screened, because the test reads the first lookup's signals only.

(3) A `threshold` the caller passes has `basis: "caller"` and reads "more than 1%, a threshold you set; United Kingdom's own rule is more than 25% (Companies Act 2006 …)".

After deploy: `opencheck_owners` for Rio Tinto at the default threshold should name Shining Prospect and BlackRock and the 77.6%; at 1 it should say the threshold is the caller's; the Rio Tinto verdict should end "One check answered only in part — not every related party was screened."
