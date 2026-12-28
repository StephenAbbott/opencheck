"""Registers whose ownership entries are read as a claim, not as fact.

The MTN Nigeria ticket (Stephen, 28 Dec 2026). Nigeria's register of persons
with significant control lists the MTN group's chief executive as holding 73.39%
of MTN Nigeria; the company's accounts give those shares to its parent. The
filing is wrong and OpenCheck copied it faithfully, so the entry is neither
corrected nor hidden. It is said to be the register's, wherever the shares are
put into words (``ownership_answer``, ``owner_comparison``,
``ownership_paths``), and a person's percentage is never the lowest reading of
a stake in the sanctions 50% test (``sanctions_ownership``).

The same filings reach a report twice: from ``cac_nigeria``, and pooled in
``eiti_bo`` for the companies NEITI covers.

A leaf: ``risk``'s side and ``ownership_answer``'s both import it.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .bods.source_ids import source_id_of

#: How the register is named in a sentence.
CAC_REGISTER = "Nigeria's register"
_CAC_HOST = "bor.cac.gov.ng"


def claiming_register(stmt: Mapping[str, Any]) -> str | None:
    """"Nigeria's register" when the statement repeats one of its entries,
    None for every other source."""
    sid = source_id_of(stmt)
    if sid == "cac_nigeria":
        return CAC_REGISTER
    source = stmt.get("source")
    url = str(source.get("url") or "") if isinstance(source, Mapping) else ""
    return CAC_REGISTER if sid == "eiti_bo" and _CAC_HOST in url else None
