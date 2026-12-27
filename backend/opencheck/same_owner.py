"""Two sources' rows for one owner, listed as one (the listed-several-times
ticket, 26 Dec 2026).

``integrated_ownership.compute`` gives one row per party, and parties merge
only on an identifier. Volkswagen's list therefore showed Porsche Automobil
Holding SE twice at 31.9%, once from Wikidata and once from Global Energy
Monitor, and read like two holders of 63.8%.

:func:`group_same_owner` puts such rows on one line, one figure per source,
never added. **It changes the list and nothing else**: the BODS statements stay
two entities, and each figure keeps the ``party`` it was computed for. The row
says how it was made (``matched_by: "name"``).

Rows are grouped only when nothing speaks against it: the same comparable name
and no conflicting country or birth year (:func:`same_name`, the rule of the
side-by-side table, ``owner_comparison``), no two different identifiers of one
scheme, no source with a row on both sides, and one answer only. If a name fits
two rows of one source, they all stay apart.

``frontend/src/lib/integratedOwnership.ts`` (``groupSameOwner``) is the mirror
for FullCheck's live list.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from . import integrated_ownership as io
from .names import display_name_key, org_comparable_name, org_name_residue

MATCHED_BY_NAME = "name"


def same_name(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """The same comparable name, and nothing recorded against it. Each row
    carries ``name``, ``kind``, ``country`` and ``birth`` (a year)."""
    if (a["kind"] == "person") != (b["kind"] == "person"):
        return False
    if a["country"] and b["country"] and a["country"] != b["country"]:
        return False
    if a["birth"] and b["birth"] and a["birth"] != b["birth"]:
        return False
    if display_name_key(a["name"]) == display_name_key(b["name"]):
        return True
    if a["kind"] == "person":
        return False
    ka, kb = org_comparable_name(a["name"]), org_comparable_name(b["name"])
    if not ka or not kb:
        return False
    if ka == kb:
        return True
    # "Qatar Holding" and "Qatar Holding LLC": one source leaves the legal form
    # out. Two different forms are two companies until something says otherwise.
    ra, rb = org_name_residue(a["name"]), org_name_residue(b["name"])
    return bool(ra) and ra == rb and (ka == ra or kb == rb)


def _country(statements: list[dict[str, Any]]) -> str | None:
    for s in statements:
        jur = io._rd(s).get("jurisdiction")
        code = str(jur.get("code") or "").upper().split("-")[0] if isinstance(jur, Mapping) else ""
        if len(code) == 2:
            return code
    return None


def _is_state(stmt: Mapping[str, Any]) -> bool:
    etype = io._rd(stmt).get("entityType")
    return isinstance(etype, Mapping) and etype.get("type") in ("state", "stateBody")


def _is_official(stmt: Mapping[str, Any]) -> bool:
    src = stmt.get("source")
    return isinstance(src, Mapping) and "officialRegister" in (src.get("type") or ())


def group_same_owner(
    payload: dict[str, Any], bods: list[dict[str, Any]], canon: Mapping[str, str]
) -> dict[str, Any]:
    """``payload`` (``integrated_ownership.compute``) with the rows that are
    one owner under one name on one row. ``canon`` is the map it was computed
    with."""
    rows = [
        h for h in payload["holders"]
        if h.get("status") == io.STATUS_CURRENT and h.get("figures")
    ]
    filed_under = {i: h["party"] for h in rows for i in io.party_ids(h)}
    statements: dict[str, list[dict[str, Any]]] = {}
    for s in bods:
        sid = s.get("statementId")
        if s.get("recordType") in ("entity", "person") and isinstance(sid, str):
            party = filed_under.get(sid) or filed_under.get(canon.get(sid, sid))
            if party:
                statements.setdefault(party, []).append(s)

    facts = {}
    for h in rows:
        own = statements.get(h["party"]) or []
        births = (str(io._rd(s).get("birthDate") or "")[:4] for s in own)
        facts[h["party"]] = {
            "name": h["name"], "kind": h["kind"],
            "country": None if h["kind"] == "person" else _country(own),
            "birth": next((b for b in births if b), None),
            "state": any(map(_is_state, own)),
        }

    def one_owner(a: dict[str, Any], b: dict[str, Any]) -> bool:
        fa, fb = facts[a["party"]], facts[b["party"]]
        return (
            {f["source_id"] for f in a["figures"]}.isdisjoint(f["source_id"] for f in b["figures"])
            and fa["state"] == fb["state"]
            and same_name(fa, fb)
            and not any(
                io.records_conflict(x, y)
                for x in statements.get(a["party"]) or []
                for y in statements.get(b["party"]) or []
            )
        )

    # A row joins only when it fits every row of its group, and its group fits
    # it: any name that could go two ways is left where it was.
    fits = {
        a["party"]: {b["party"] for b in rows if b is not a and same_name(facts[a["party"]], facts[b["party"]])}
        for a in rows
    }
    by_party = {h["party"]: h for h in rows}
    merged: dict[str, dict[str, Any] | None] = {}
    for h in rows:
        ids = {h["party"], *fits[h["party"]]}
        if h["party"] in merged or len(ids) == 1:
            continue
        group = [r for r in rows if r["party"] in ids]
        if any({p, *fits[p]} != ids for p in ids) or not all(
            one_owner(a, b) for i, a in enumerate(group) for b in group[i + 1:]
        ):
            continue
        official = [p for p in ids if any(map(_is_official, statements.get(p) or []))]
        lead = next((r for r in group if r["party"] in official), group[0])
        merged.update(dict.fromkeys(ids))
        merged[lead["party"]] = _one_row(lead, [by_party[p] for p in sorted(ids - {lead["party"]})])
    if not merged:
        return payload
    out = [merged.get(h["party"], h) for h in payload["holders"]]
    return {**payload, "holders": sorted((h for h in out if h is not None), key=io.holder_order)}


def _one_row(lead: dict[str, Any], others: list[dict[str, Any]]) -> dict[str, Any]:
    figures = sorted(
        ({**f, "party": h["party"]} for h in [lead, *others] for f in h["figures"]),
        key=io.figure_order,
    )
    return {
        **lead,
        "figures": figures,
        "sources": [f["source"] for f in figures],
        "other_records": sorted({i for h in [lead, *others] for i in io.party_ids(h)} - {lead["party"]}),
        "matched_by": MATCHED_BY_NAME,
    }


__all__ = ["MATCHED_BY_NAME", "group_same_owner", "same_name"]
