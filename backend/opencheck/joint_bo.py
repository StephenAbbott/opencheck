"""Joint beneficial owners with a PEP — context, never a finding.

AMLA's draft Guidelines on risk factors (consultation of 18 Dec 2026),
Section 6, paras 6 and 7: a person known to be a close associate of a
politically exposed person includes one in "joint beneficial ownership" of an
entity with a PEP, "a situation where a PEP and another natural person are
each identified as beneficial owners of the same entity or legal arrangement",
through ownership (direct or indirect) or control.

The rule, as Stephen set it on 18 Dec 2026 (the joint-BO ticket):

1. **Only a corroborated PEP match.** A name-only lead
   (``verdict.is_name_only_lead``) is never "known" to be the PEP, so it
   produces no note. Context PEP codes (``RELATED_PEP_SUBJECT_ROLE``) do not
   either: that person is a PEP only through a role at the subject.
2. **Both people hold a current ownership or control interest that the source
   records as beneficial** (``beneficialOwnershipOrControl: true``), on the
   same entity, in the same source's graph. A director, a board member, an
   officer (``opencheckOfficerPosition``) and a registered holding the source
   does not call beneficial do not count — "identified as beneficial owners"
   is the draft's own test, and the flag is the one place a register says it
   (``bods/statements.py``, "beneficialOwnershipOrControl — one policy").
3. **Not where a state holds the entity.** Estonia's register lists the
   Minister of Finance as a beneficial owner of Eesti Energia because the
   minister holds the state's share; every co-owner of a state company would
   otherwise read as the minister's close associate. An entity with a current
   ``state`` / ``stateBody`` owner in the graph gets no note.

One ``JOINT_BO_WITH_PEP`` signal per co-owner, per entity, per PEP record,
anchored on the co-owner's person statement so the graph badge lands on them.
Its words say what the records show and what the draft guidelines expect;
they never call the co-owner a close associate.
"""

from __future__ import annotations

from typing import Any, Iterable

from . import names, pep_wording
from .bods.lifecycle import statement_lifecycle, interest_ended
from .bods.refs import resolver
from .cross_check import JOINT_BO_WITH_PEP, RELATED_PEP
from .sources import source_display_name

#: Interest types that name an appointment, not a holding (as
#: ``bods/undated.py`` ``ROLE_INTEREST_TYPES``).
_ROLE_TYPES = frozenset({"seniorManagingOfficial", "boardMember", "boardChair"})
#: Never an identified holding: a nominee holds for someone else, and the two
#: placeholders say nothing about the interest.
_NOT_HOLDINGS = frozenset({"nominee", "unknownInterest", "unpublishedInterest"})
_STATE_TYPES = frozenset({"state", "stateBody"})


def _kind(stmt: dict[str, Any]) -> str:
    return str(stmt.get("recordType") or stmt.get("statementType") or "")


def _name(stmt: dict[str, Any] | None) -> str:
    rd = (stmt or {}).get("recordDetails") or {}
    if rd.get("name"):
        return str(rd["name"])
    for n in rd.get("names") or ():
        if isinstance(n, dict) and n.get("fullName"):
            return str(n["fullName"])
    return ""


def _source_id(stmt: dict[str, Any]) -> str:
    src = stmt.get("source") or {}
    return str(src.get("opencheckSourceId") or "") if isinstance(src, dict) else ""


def beneficial_interest(interest: dict[str, Any]) -> bool:
    """A current ownership or control interest the source calls beneficial."""
    if not isinstance(interest, dict):
        return False
    if interest.get("beneficialOwnershipOrControl") is not True:
        return False
    itype = str(interest.get("type") or "")
    if not itype or itype in _ROLE_TYPES or itype in _NOT_HOLDINGS:
        return False
    if interest.get("opencheckOfficerPosition"):
        return False
    return not interest_ended(interest, False)


def _corroborated_pep(signal: dict[str, Any]) -> bool:
    from .verdict import is_name_only_lead

    if signal.get("code") != RELATED_PEP or (signal.get("kind") or "risk") != "risk":
        return False
    # Section 6 is about the PEP's own co-owners, not a relative's.
    return not is_name_only_lead(signal) and not pep_wording.about_associate(signal)


def _pep_statement_ids(signal: dict[str, Any]) -> list[str]:
    ev = signal.get("evidence") or {}
    ids = [ev.get("subject_statement_id"), *(ev.get("subject_statement_ids") or ())]
    return [i for i in dict.fromkeys(ids) if isinstance(i, str) and i]


def joint_bo_with_pep_signals(
    signals: Iterable[dict[str, Any]], bods: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """The ``JOINT_BO_WITH_PEP`` context signals for ``signals`` over ``bods``.

    Returns only the new signals; the caller appends them. Pure: reads the
    graph already built, calls nothing.
    """
    peps = [s for s in signals if _corroborated_pep(s)]
    if not peps or not bods:
        return []
    resolve = resolver(bods)
    by_sid: dict[str, dict[str, Any]] = {}
    for stmt in bods:
        sid = stmt.get("statementId")
        if isinstance(sid, str) and sid and _kind(stmt) in ("entity", "person"):
            by_sid.setdefault(sid, stmt)

    # entity statementId -> [(person statementId, relationship statementId)]
    holders: dict[str, list[tuple[str, str]]] = {}
    state_held: set[str] = set()
    for stmt in bods:
        if _kind(stmt) != "relationship" or statement_lifecycle(stmt).ended:
            continue
        rd = stmt.get("recordDetails") or {}
        subject = resolve(rd.get("subject"))
        party = resolve(rd.get("interestedParty"))
        owner = by_sid.get(party)
        if not subject or owner is None:
            continue
        if _kind(owner) == "entity":
            etype = ((owner.get("recordDetails") or {}).get("entityType") or {}).get("type")
            if etype in _STATE_TYPES:
                state_held.add(subject)
            continue
        if _kind(owner) != "person":
            continue
        if any(beneficial_interest(i) for i in rd.get("interests") or ()):
            holders.setdefault(subject, []).append((party, str(stmt.get("statementId") or "")))

    out: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for pep in peps:
        pep_ids = set(_pep_statement_ids(pep))
        if not pep_ids:
            continue
        ev = pep.get("evidence") or {}
        pep_name = str(ev.get("search_name") or _name(by_sid.get(next(iter(pep_ids)))))
        pep_norm = names.normalise_name(pep_name)
        record = str(pep.get("hit_id") or "")
        screen = source_display_name(str(pep.get("source_id") or ""))
        for entity_sid, rows in holders.items():
            if entity_sid in state_held:
                continue
            pep_rows = [r for r in rows if r[0] in pep_ids]
            if not pep_rows:
                continue
            entity = by_sid.get(entity_sid)
            entity_name = _name(entity) or "the same entity"
            for person_sid, rel_sid in rows:
                if person_sid in pep_ids:
                    continue
                co_name = _name(by_sid.get(person_sid))
                co_norm = names.normalise_name(co_name)
                if not co_norm or co_norm == pep_norm:
                    continue  # the PEP again, under another statement
                key = (co_norm, entity_sid, record)
                if key in seen:
                    continue
                seen.add(key)
                register = _source_id(by_sid.get(person_sid) or {}) or _source_id(entity or {})
                out.append(
                    {
                        "code": JOINT_BO_WITH_PEP,
                        "kind": "context",
                        "confidence": pep.get("confidence") or "medium",
                        "source_id": register or str(pep.get("source_id") or ""),
                        "hit_id": record,
                        "summary": (
                            f"'{co_name}' and '{pep_name}', who matches a PEP record on "
                            f"{screen}, are both recorded as beneficial owners of "
                            f"{entity_name}"
                            + (f" ({source_display_name(register)})" if register else "")
                            + ". AMLA's draft risk factor guidelines count joint "
                            "beneficial ownership with a PEP as one way to be a close "
                            "associate (Section 6, paras 6 and 7). Context, not a finding."
                        ),
                        "evidence": {
                            "subject_statement_id": person_sid,
                            "search_name": co_name,
                            "kind": "person",
                            "pep_name": pep_name,
                            "pep_statement_id": pep_rows[0][0],
                            "pep_source_id": pep.get("source_id"),
                            "pep_record_id": record,
                            "entity_statement_id": entity_sid,
                            "entity_name": entity_name,
                            "relationship_statement_ids": [
                                r for r in dict.fromkeys((pep_rows[0][1], rel_sid)) if r
                            ],
                            "amla_reference": "Draft Guidelines on risk factors, Section 6, paras 6-7",
                        },
                    }
                )
    return out


__all__ = ["JOINT_BO_WITH_PEP", "beneficial_interest", "joint_bo_with_pep_signals"]
