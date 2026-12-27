"""One record against one party is one signal, however it was reached
(the listed-several-times ticket, 26 Dec 2026).

Shell reported "CHARLES FERGUSSON ROXBURGH" and "ROXBURGH, Charles Fergusson,
Sir" as two PEP signals on one OpenSanctions record. Rosneft had 114 signals:
the same sanctions, debarment and export-control records reached once per
source that names the party, and again through OpenAleph's copy of them.

:func:`fold_same_record` keeps one signal per code and upstream record: the
best evidenced one. ``evidence.reached_through`` lists every party name and
source behind it, each with its own confidence, so nothing the fold set aside
is lost. ``routers.lookup._merge_signals`` calls it, so every surface and every
count reads folded signals.

What stays apart:

* two different records, even of one name: they may be two people;
* a record that matches two people (``shared_records``, or names that
  conflict): at most one of them is right;
* a name-only match and a confirmed one, unless the two names agree. The
  confirmed match must not lend its confidence to a lookalike;
* a former party and a current one, and a party the register no longer lists:
  the sentence says which;
* anything resting on a source this instance withholds from exports
  (``proprietary``), so that withholding it never takes a public match away.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from . import names
from .pep_merge import _RANK, _source_list, _upstreamness, upstream_record_id

#: Evidence that describes the match, not the record. The rest is true of the
#: record whichever copy was read, so a member may fill a gap in the winner's.
_MATCH_KEYS = frozenset({
    "subject_statement_id", "subject_statement_ids", "search_name", "matched_name",
    "surface_form", "percolator_match", "score", "kind", "corroboration", "agrees_on",
    "name_match_only", "name_differs", "identifier_match", "former", "register_role",
    "collection", "collection_url", "collections", "also_reported_by", "reached_through",
    "record_also_matches",
})
#: What each entry of ``reached_through`` carries of its own signal's evidence.
_MEMBER_KEYS = (
    "search_name", "subject_statement_id", "subject_statement_ids", "corroboration",
    "name_match_only", "identifier_match", "collection", "collection_url",
)


def _evidence(signal: dict[str, Any]) -> dict[str, Any]:
    return signal.get("evidence") or {}


def _foldable(signal: dict[str, Any]) -> bool:
    """A related party matched to a record: every ``RELATED_*`` name screen,
    and a related party's Offshore Leaks node."""
    code = str(signal.get("code") or "")
    ev = _evidence(signal)
    return (
        (code.startswith("RELATED_") or code == "OFFSHORE_LEAKS")
        and bool(signal.get("hit_id"))
        and bool(ev.get("subject_statement_id"))
        and bool(ev.get("search_name"))
        and not ev.get("subject")
        and not ev.get("record_also_matches")
    )


def _record(signal: dict[str, Any]) -> str:
    return upstream_record_id(signal) or f"{signal.get('source_id')}:{signal.get('hit_id')}"


def _confirmed(signal: dict[str, Any]) -> bool:
    ev = _evidence(signal)
    return bool(ev.get("corroboration") or ev.get("identifier_match"))


def _names_agree(a: dict[str, Any], b: dict[str, Any]) -> bool:
    x, y = str(_evidence(a)["search_name"]), str(_evidence(b)["search_name"])
    if _evidence(a).get("kind") == "person":
        return names.person_name_key(x) == names.person_name_key(y)
    ra, rb = names.org_name_residue(x), names.org_name_residue(y)
    return bool(ra) and ra == rb


def _one_party(a: dict[str, Any], b: dict[str, Any]) -> bool:
    if _evidence(a).get("kind") != _evidence(b).get("kind"):
        return False
    if _names_agree(a, b):
        return True
    if _evidence(a).get("kind") == "person" and names.are_different_people(
        _evidence(a)["search_name"], _evidence(b)["search_name"]
    ):
        return False
    return _confirmed(a) and _confirmed(b)


def _statement_ids(signal: dict[str, Any]) -> list[str]:
    ev = _evidence(signal)
    ids = [ev.get("subject_statement_id"), *(ev.get("subject_statement_ids") or ())]
    return list(dict.fromkeys(str(i) for i in ids if i))


def _withheld_statements(bods: Iterable[dict[str, Any]] | None) -> tuple[frozenset[str], set[str]]:
    from . import proprietary
    from .bods.source_ids import source_id_of

    sources = proprietary.withheld()
    if not sources:
        return sources, set()
    return sources, {
        str(s["statementId"]) for s in bods or ()
        if s.get("statementId") and source_id_of(s) in sources
    }


def _member(signal: dict[str, Any]) -> dict[str, Any]:
    ev = _evidence(signal)
    return {
        "source_id": str(signal.get("source_id") or ""),
        "hit_id": str(signal.get("hit_id") or ""),
        "confidence": signal.get("confidence"),
        **{k: ev[k] for k in _MEMBER_KEYS if ev.get(k) not in (None, "", [])},
    }


def _fold(ranked: list[dict[str, Any]]) -> dict[str, Any]:
    winner, rest = ranked[0], ranked[1:]
    evidence = dict(_evidence(winner))
    for m in rest:
        for key, value in _evidence(m).items():
            if key not in _MATCH_KEYS:
                evidence.setdefault(key, value)
    evidence["subject_statement_ids"] = sorted({i for m in ranked for i in _statement_ids(m)})
    evidence["reached_through"] = [_member(m) for m in ranked]

    already = list(evidence.get("also_reported_by") or [])
    also = {(o.get("source_id"), o.get("hit_id"), o.get("subject_statement_id")): o for o in already}
    for m in rest:
        for o in (
            {
                "source_id": str(m.get("source_id") or ""),
                "hit_id": str(m.get("hit_id") or ""),
                "subject_statement_id": str(_evidence(m).get("subject_statement_id") or ""),
                "confidence": m.get("confidence"),
            },
            *(_evidence(m).get("also_reported_by") or ()),
        ):
            also.setdefault((o.get("source_id"), o.get("hit_id"), o.get("subject_statement_id")), o)
    evidence["also_reported_by"] = list(also.values())

    said = str(winner.get("summary") or "").rstrip()
    shown = [str(_evidence(winner)["search_name"])]
    for m in rest:
        name = str(_evidence(m)["search_name"])
        if not any(names.same_name_as_written(name, s) for s in shown):
            shown.append(name)
    if len(shown) > 1:
        listed = [f"'{n}'" for n in shown[1:]]
        joined = listed[0] if len(listed) == 1 else f"{', '.join(listed[:-1])} and {listed[-1]}"
        said += f" The same record was also reached through the name {joined}."
    mentioned = {winner.get("source_id"), *(o.get("source_id") for o in already)}
    others = [s for s in dict.fromkeys(o["source_id"] for o in also.values()) if s not in mentioned]
    if others:
        said += f" The same record is also reported by {_source_list(others)}."
    return {**winner, "summary": said, "evidence": evidence}


def fold_same_record(
    signals: list[dict[str, Any]], bods: Iterable[dict[str, Any]] | None = None
) -> list[dict[str, Any]]:
    """``signals`` with one per code, upstream record and party. Pure; a folded
    signal takes the place of the first of its group."""
    withheld, private = _withheld_statements(bods)
    groups: dict[tuple[Any, ...], list[int]] = {}
    for i, sig in enumerate(signals):
        if not _foldable(sig):
            continue
        ev = _evidence(sig)
        key = (
            sig["code"], sig.get("kind") or "risk", _record(sig),
            bool(ev.get("former")), bool(ev.get("register_role")),
            bool(withheld) and (
                sig.get("source_id") in withheld or not private.isdisjoint(_statement_ids(sig))
            ),
        )
        groups.setdefault(key, []).append(i)

    out: dict[int, dict[str, Any]] = dict(enumerate(signals))
    for idxs in groups.values():
        sources = [str(signals[i].get("source_id") or "") for i in idxs]
        ranked = sorted(idxs, key=lambda i: (
            -_RANK.get(str(signals[i].get("confidence")), 0),
            bool(_evidence(signals[i]).get("name_match_only")),
            -_upstreamness(str(signals[i].get("source_id") or ""), sources),
        ))
        parties: list[list[int]] = []
        for i in ranked:
            for party in parties:
                if _one_party(signals[party[0]], signals[i]):
                    party.append(i)
                    break
            else:
                parties.append([i])
        for party in parties:
            merged = _fold([signals[i] for i in party]) if len(party) > 1 else signals[party[0]]
            # The record, so that a lead on it counts once across codes
            # (``verdict.lead_party_keys``).
            upstream = upstream_record_id(merged)
            if upstream and _evidence(merged).get("upstream_record_id") != upstream:
                merged = {**merged, "evidence": {**_evidence(merged), "upstream_record_id": upstream}}
            for i in party:
                out.pop(i)
            out[min(party)] = merged
    return [out[i] for i in sorted(out)]


def members(signal: dict[str, Any]) -> list[dict[str, Any]]:
    """The matches behind a signal, each as a signal of its own, for a rule
    that weighs every match separately (the sanctions 50% rule). An unfolded
    signal is its own only member."""
    entries = _evidence(signal).get("reached_through")
    if not entries:
        return [signal]
    record = {k: v for k, v in _evidence(signal).items() if k not in _MATCH_KEYS or k == "kind"}
    return [
        {
            **signal,
            "source_id": m["source_id"], "hit_id": m["hit_id"], "confidence": m["confidence"],
            "evidence": {**record, **{k: m[k] for k in _MEMBER_KEYS if k in m}},
        }
        for m in entries
    ]


__all__ = ["fold_same_record", "members"]
