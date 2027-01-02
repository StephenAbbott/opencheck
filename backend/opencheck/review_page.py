"""The optional review page at the end of a report: labels and blank space.

Recommendation 8 of the Article 77 ticket (Stephen, 2 Jan 2027: "Yes. Add this
review page"). A report says what the sources said; the EU AML Regulation also
asks a firm to record what it decided and why (Article 21(3)), and the steps
and difficulties where no beneficial owner was identified (Article 22(2)).
Those are the firm's words, so:

* the page is **off unless asked for**, and every field on it is empty;
* nothing written on it reaches OpenCheck: it is paper, or a file the firm
  holds. It is never stored, and it is not part of a saved report's record;
* it never says that a report with this page meets a rule.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .instance import name

HEADING = "Your firm's review"

#: (label, what to write, height in millimetres on paper)
FIELDS: tuple[tuple[str, str, int], ...] = (
    ("Purpose of the check", "", 13),
    (
        "Beneficial owners identified",
        "If none was identified, say so, and name the senior managing officials identified instead.",
        24,
    ),
    ("Evidence relied on", "Documents and sources with their dates, including any outside this report.", 24),
    ("Difficulties met", "", 20),
    ("Decision", "Include a decision to refuse or end a relationship.", 13),
    ("Reasons for the decision", "", 30),
    ("Name and role", "", 9),
    ("Date", "", 9),
)

LAW = (
    "It is there to support the records that Articles 21(3) and 22(2) of the EU AML Regulation "
    "ask firms to keep from 10 July 2027: the decisions taken and why, and the steps taken and "
    "difficulties met where no beneficial owner was identified."
)
AI = (
    "This report includes a summary written by AI. Article 76(5) of the same Regulation asks for "
    "meaningful human intervention in decisions about a customer that involve AI."
)
NOT_SAVED = "This page is not part of the saved report."


def sentences(*, narrative: Mapping[str, Any] | None, saved: Mapping[str, Any] | None) -> list[str]:
    """What is said above the blanks."""
    out = [
        "To be completed by the person who makes the decision. "
        f"{name()} leaves this page blank and receives nothing written on it. {LAW}"
    ]
    if (narrative or {}).get("summary"):
        out.append(AI)
    if saved:
        out.append(NOT_SAVED)
    return out
