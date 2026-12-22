"""Which interests are GLEIF Level 2 accounting consolidation.

BODS has no interest type for accounting consolidation, so OpenCheck (and Open
Ownership's GLEIF files) type it ``otherInfluenceOrControl`` and say what it is
in ``details``. A reader that words an edge from the type alone calls it
"Controls"; GLEIF records whose accounts include the company, which on its own
does not say who controls it (the ownership-map tickets, 22 Dec 2026).

Mirrored by ``consolidationLevels`` in ``frontend/src/lib/bodsGraph.ts`` and
pinned by ``tests/test_reporting_diagram_parity.py``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

LEVELS = ("direct", "ultimate")

#: Reporting exceptions that record a consolidating parent which exists and is
#: known, but is not published.
GLEIF_UNDISCLOSED_REASONS: frozenset[str] = frozenset(
    {
        "NON_PUBLIC",
        "BINDING_LEGAL_COMMITMENTS",
        "LEGAL_OBSTACLES",
        "DISCLOSURE_DETRIMENTAL",
        "DETRIMENT_NOT_EXCLUDED",
        "CONSENT_NOT_OBTAINED",
    }
)

#: OpenCheck's own details sentence, or GLEIF's relationship type as Open
#: Ownership's GLEIF files quote it.
CONSOLIDATION_PATTERN = (
    r"^GLEIF Level 2 (direct|ultimate)-(?:parent|child)\b"
    r"|\bIS_(DIRECTLY|ULTIMATELY)_CONSOLIDATED_BY\b"
)
#: The clause ``map_gleif_subsidiaries`` adds when one statement says both.
ALSO_ULTIMATE = "also its ultimate consolidating parent"
EXCEPTION_PATTERN = r"^GLEIF reporting exception:?\s*([A-Z_]+)"

_CONSOLIDATION = re.compile(CONSOLIDATION_PATTERN)
_EXCEPTION = re.compile(EXCEPTION_PATTERN)


def consolidation_levels(interest: Mapping[str, Any]) -> list[str]:
    """The parent levels a consolidation interest names, ``[]`` for any other
    interest. A withheld parent is a consolidating parent too; the other
    reporting exceptions, and a branch's head office, are not."""
    details = str(interest.get("details") or "")
    m = _CONSOLIDATION.search(details)
    if m:
        first = m.group(1) or ("direct" if m.group(2) == "DIRECTLY" else "ultimate")
        both = first == "direct" and ALSO_ULTIMATE in details
        return list(LEVELS) if both else [first]
    m = _EXCEPTION.match(details)
    if m and m.group(1) in GLEIF_UNDISCLOSED_REASONS:
        return ["direct" if interest.get("directOrIndirect") == "direct" else "ultimate"]
    return []


def parent_words(levels: Iterable[str]) -> str:
    """``{"ultimate", "direct"}`` → "direct and ultimate parent"."""
    return " and ".join(sorted(set(levels), key=LEVELS.index)) + " parent"
