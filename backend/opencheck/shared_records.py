"""One record cannot be two people (the Ahrens / Åhrén ticket, 23 Dec 2026).

The related-party screens read one person at a time, so nothing stopped one
record being matched to two people at the same company: DZ Bank's "Thomas
Ahrens" and "Thomas Arendt" were both Thomas Åhrén of the Sami Parliament.
At most one of such matches is right, and :func:`mark_contested` says so on
each of them.

* A match whose name differs from the record's (``evidence.name_differs``) is
  a lead already. It gains the sentence that names the other person.
* Two people whose names both agree with the record contest it, and both become
  leads, unless exactly one of them is confirmed by something beyond the name
  (an identifier, a birth year, a nationality). That one keeps the match.
* A near miss never contests a match whose name agrees: a director called
  Sechkin does not make the match on Igor Sechin any weaker.

Who counts as "two people" is ``names.are_different_people``, which is slow to
say so: one director spelt two ways by two sources is one person.
"""

from __future__ import annotations

from typing import Any

from . import names
from .pep_merge import upstream_record_id
from .sources import source_display_name


def _party(signal: dict[str, Any]) -> tuple[str, str]:
    evidence = signal.get("evidence") or {}
    return (
        str(evidence.get("subject_statement_id") or ""),
        str(evidence.get("search_name") or ""),
    )


def _record(signal: dict[str, Any]) -> str | None:
    """The record a person match points at, the same for each mirror of it."""
    evidence = signal.get("evidence") or {}
    if evidence.get("kind") != "person" or not evidence.get("search_name"):
        return None
    upstream = upstream_record_id(signal)
    if upstream:
        return f"upstream:{upstream}"
    hit_id = str(signal.get("hit_id") or "")
    return f"{signal.get('source_id')}:{hit_id}" if hit_id else None


def _different(a: tuple[str, str], b: tuple[str, str]) -> bool:
    return a[0] != b[0] and names.are_different_people(a[1], b[1])


def _contested(signal: dict[str, Any], others: list[str], *, demote: bool) -> dict[str, Any]:
    evidence = dict(signal.get("evidence") or {})
    evidence["record_also_matches"] = others
    listed = " and ".join(f"'{n}'" for n in others)
    summary = str(signal.get("summary") or "").rstrip()
    out = {**signal, "evidence": evidence}
    if demote:
        shared = evidence.get("corroboration") or []
        if shared:
            evidence["agrees_on"] = list(shared)
            evidence["corroboration"] = []
            summary = f"Possible name match only: {summary[:1].lower()}{summary[1:]}"
        evidence["name_match_only"] = True
        out["confidence"] = "low"
    out["summary"] = (
        f"{summary} The same record on {source_display_name(str(signal.get('source_id') or ''))} "
        f"is also similar to {listed} in this company's records, and it can be "
        "only one of them."
    )
    return out


def mark_contested(signals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """``signals`` with every contested person match said, and made a lead
    where nothing settles whose record it is. Pure; order is kept."""
    by_record: dict[str, list[int]] = {}
    for i, sig in enumerate(signals):
        record = _record(sig)
        if record:
            by_record.setdefault(record, []).append(i)

    out = list(signals)
    for idxs in by_record.values():
        parties = list(dict.fromkeys(_party(signals[i]) for i in idxs))
        if len(parties) < 2:
            continue
        agreeing: set[tuple[str, str]] = set()
        confirmed: set[tuple[str, str]] = set()
        for i in idxs:
            evidence = signals[i].get("evidence") or {}
            if evidence.get("name_differs"):
                continue
            agreeing.add(_party(signals[i]))
            if evidence.get("corroboration") or evidence.get("identifier_match"):
                confirmed.add(_party(signals[i]))
        for i in idxs:
            me = _party(signals[i])
            rivals = [p for p in parties if _different(me, p)]
            if me in agreeing:
                rivals = [p for p in rivals if p in agreeing]
                if me in confirmed and not any(p in confirmed for p in rivals):
                    continue
            if not rivals:
                continue
            others = list(dict.fromkeys(p[1] for p in rivals))
            out[i] = _contested(signals[i], others, demote=me in agreeing)
    return out


__all__ = ["mark_contested"]
