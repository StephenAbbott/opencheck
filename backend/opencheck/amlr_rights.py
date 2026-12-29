"""Owners by voting rights and other ownership rights, under the AMLR.

Article 52(1) of the EU AML Regulation (2024/1624) is met by "25 % or more of
the shares or voting rights or other ownership interest", rights to a share of
profits or of the liquidation balance included, each multiplied along the
chain. ``opencheck_owners`` multiplied shares only: until 29 Dec 2026 a person
holding 30% of the votes was named by neither ``calculated_owners`` nor
``owners_through_control`` (votes count there only when they give control).

Each right is measured on its own, with the arithmetic shares use
(``integrated_ownership.compute``): votes are multiplied by votes, never by
shares, and never added to them. A chain that changes from one kind to
another part of the way up is not multiplied, because no source says that
shares there carry votes in proportion.

Context, never a signal: ``risk``, ``verdict``, ``signalstats`` and
``narrative`` must not import this module (the guard in
``tests/test_owners_phase340.py``).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from . import integrated_ownership as io

#: BODS interest type → how the answer says it.
RIGHTS: dict[str, str] = {
    "votingRights": "voting rights",
    "rightsToProfitOrIncome": "rights to profit or income",
    "rightsToSurplusAssetsOnDissolution": "rights to surplus assets on dissolution",
}

NOTE = (
    "Parties whose voting rights, or rights to profits or to surplus assets on "
    "dissolution, come to 25% or more under Article 52(1) of the EU AML "
    "Regulation (2024/1624), and who are not already listed for their shares or "
    "for control. Each right is multiplied along its own chain, per source, and "
    "never added to shares or to another right. Not computed: a chain that "
    "changes from one kind of right to another."
)
NOT_APPLIED = (
    "Computed only under the EU AML Regulation's own 25% rule. Pass rule='amlr' "
    "with no threshold to compute it."
)


def _only(stmt: dict[str, Any], right: str) -> dict[str, Any] | None:
    """The relationship with ``right`` alone, read as the measured holding."""
    rd = stmt.get("recordDetails") or {}
    kept = [
        {**i, "type": io.SHAREHOLDING}
        for i in rd.get("interests") or []
        if isinstance(i, dict) and i.get("type") == right
    ]
    return {**stmt, "recordDetails": {**rd, "interests": kept}} if kept else None


def payloads(
    bods: list[dict[str, Any]],
    subject_ids: Iterable[str],
    as_of: str,
    canon: Mapping[str, str],
) -> dict[str, dict[str, Any]]:
    """right → an ``integrated_ownership`` payload measuring that right.
    ``canon`` must already fold a holder filed twice (``owners.party_canon``)."""
    from .same_owner import group_same_owner

    subject_ids = list(subject_ids)
    parties = [s for s in bods if s.get("recordType") != "relationship"]
    out: dict[str, dict[str, Any]] = {}
    for right in RIGHTS:
        held = [
            k for s in bods if s.get("recordType") == "relationship"
            if (k := _only(s, right)) is not None
        ]
        if held:
            view = parties + held
            out[right] = group_same_owner(
                io.compute(view, subject_ids, as_of, canon), view, dict(canon)
            )
    return out


def block(applied: bool, rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {"applied": applied, "parties": rows, "note": NOTE if applied else NOT_APPLIED}


def sentence(rows: Iterable[Mapping[str, Any]]) -> str:
    """The summary's clause, or "" when nobody is reached this way."""
    out = []
    rows = list(rows)
    for position, lead in (
        ("above", "At or above 25% by other rights, counted apart from shares "
                  "(EU AML Regulation, Article 52)"),
        ("may_be_above", "May be at or above 25% by other rights (a band or an unstated size)"),
    ):
        placed = [r for r in rows if r["position"] == position]
        if placed:
            out.append(f" {lead}: " + "; ".join(
                f"{r['name']} ("
                + ", ".join(
                    f"{f['text']} {f['source']}" + (f" as {f['as']}" if f.get("as") else "")
                    for f in r["figures"]
                )
                + f", {r['right']})"
                for r in placed[:8]
            ) + ("; …" if len(placed) > 8 else "") + ".")
    return "".join(out)
