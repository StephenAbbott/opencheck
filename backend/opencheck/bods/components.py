"""Summary relationships: one that BODS builds from other records.

A relationship may list ``componentRecords``: the companies and relationships
it is assembled from. For a UK chain ``map_companies_house`` writes one from
the person at the top to the company, so the owner is stated and not only
implied. It is the same holding as the filings it lists, never a second one.

Arithmetic on ownership reads the filings, not the summary. Counted as well,
a summary with no share turns a known range into "at least", says a person
holds "directly" what they hold through a company, and calls votes shares
(its interest type is the first filing's, not that of the whole chain).

``frontend/src/lib/bodsComponents.ts`` is the mirror.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

_SHARE_KEYS = ("exact", "minimum", "exclusiveMinimum", "maximum", "exclusiveMaximum")


def _states_share(interest: Any) -> bool:
    share = interest.get("share") if isinstance(interest, Mapping) else None
    return isinstance(share, Mapping) and any(share.get(k) is not None for k in _SHARE_KEYS)


def without_summaries(statements: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The statements without what a summary relationship only repeats.

    A summary is dropped when every record it lists is here, one of them a
    relationship. With a record missing it may be all there is of the chain,
    so it stays. An interest that states a share of its own is kept too: it
    says something the filings may not (``ownership_math.resolve_indirect``
    then takes off what the chain gives). Nothing is changed in place."""
    statements = list(statements)
    present: dict[str, bool] = {}  # id → is it a relationship
    for s in statements:
        for key in ("recordId", "statementId"):
            ref = s.get(key)
            if isinstance(ref, str) and ref:
                present[ref] = present.get(ref, False) or s.get("recordType") == "relationship"

    out: list[dict[str, Any]] = []
    for s in statements:
        rd = s.get("recordDetails")
        components = rd.get("componentRecords") if isinstance(rd, dict) else None
        if (
            not isinstance(rd, dict)
            or s.get("recordType") != "relationship"
            or not isinstance(components, list)
            or not all(isinstance(c, str) and c in present for c in components)
            or not any(present[c] for c in components)
        ):
            out.append(s)
            continue
        stated = [i for i in rd.get("interests") or [] if _states_share(i)]
        if stated:
            out.append({**s, "recordDetails": {**rd, "interests": stated}})
    return out
