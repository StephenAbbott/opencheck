"""Which AMLR article finds the owners of an entity that is not a company.

The 25% test of Article 52 is for corporate entities. The EU AML Regulation
(2024/1624) has its own rule for foundations (Article 57), trusts and similar
arrangements (58), collective investment undertakings (61), and associations
and other bodies whose ownership cannot be calculated (52(4)). Where a trust
or foundation stands in a company's chain, its own beneficial owners are the
company's (55). Until 29 Dec 2026 ``opencheck_owners`` applied the company
test to all of them and said "No party is calculated at or above the
threshold", which reads as "nobody owns this".

This module recognises the entity and names the rule; ``amlr_people`` lists the
people a source records in a foundation's or trust's positions. Precision over coverage: a legal form is read from a reviewed
list of ISO 20275 codes and from exactly those forms' own names, and one that
does not clearly fit is left as a company (US statutory and business trusts,
cooperatives, condominium associations, bodies of public law). Member states
notify their own lists by 10 October 2027 (Articles 57(3) and 58(4)): those
should replace ``_CODES`` for the EU.

Context, never a signal: ``risk``, ``verdict``, ``signalstats`` and
``narrative`` must not import this module (the guard in
``tests/test_owners_phase340.py``).
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

from .bods.mapper import GLEIF_FUND_DETAILS
from .integrated_ownership import party_name, source_key

FOUNDATION = "foundation"
TRUST = "trust"
ASSOCIATION = "association"
FUND = "fund"


@dataclass(frozen=True)
class EntityRule:
    article: str
    noun: str
    #: Whom the article counts, for the subject's sentence.
    counts: str
    #: In a chain: why it stops there.
    stop: str


RULES: dict[str, EntityRule] = {
    FOUNDATION: EntityRule(
        "57", "a foundation",
        "the founders, the members of the management and supervisory boards, the "
        "beneficiaries, and anyone else who controls it",
        "a foundation has no owners to follow, only founders, board members and beneficiaries",
    ),
    TRUST: EntityRule(
        "58", "a trust or similar arrangement",
        "the settlors, the trustees, any protectors, the beneficiaries, and anyone "
        "else who controls it",
        "a trust or similar arrangement has no owners to follow, only settlors, trustees, "
        "protectors and beneficiaries",
    ),
    ASSOCIATION: EntityRule(
        "52(4)", "an association",
        "the people who control it by means other than ownership",
        "an association has members, not owners to follow",
    ),
    FUND: EntityRule(
        "61", "a fund",
        "the people who hold 25% or more of the units of a collective investment "
        "undertaking, set or influence its investment policy, or control its activities "
        "in another way",
        "a fund: who holds its units, and who sets its investment policy, are not in the "
        "sources OpenCheck reached",
    ),
}

#: ISO 20275 codes, reviewed one by one against GLEIF's list of 19 Feb 2026.
_CODES: dict[str, str] = {
    FOUNDATION: (
        "VKZD 375P Z2OV LVJZ 5WWO E9OX CRL9 Y1Q4 ZUHK UFG8 92JZ AS4W I4T1 VVOW 2JZ4 N00R "
        "YDNQ G5RR 1T06 2J66 3G3D QS6A V2YH 1MWR PIOI ZUDG 1NKP MDOL NV7C YK5G 9T5S 9XFK "
        "CB98 XDZ7 9PZC ZMY8 BMYJ JHC4 75WC 40A7 29OB EF4Y 4EP1 BSZ8 V19Y 3U3Y JWWT PWX8 "
        "SP0A V44D 3C7U UNCO 96XK Z0NE 3YUS E9BI 6MPY U7QK 8MS6 52AV FI9R 1YA4 520I 1QNZ WMJ9"
    ),
    TRUST: (
        "7TPC FJG4 YCQM ZKTC 8VZ0 6D9L RD0Z 2QMJ W9FI I03S 95AW LA66 NY3P PBQH T5HS T635 "
        "TGWE TF8L JJ1V IKBN BB5Y 1RPE"
    ),
    ASSOCIATION: (
        "RDD3 DX6Z BC38 OLAI T4KB V03J W3WH 3SHX LECS 51WZ FCPM X088 9BIS ANHM J7G9 GJKF "
        "TWLR H781 78VN 7ZMX B8OI O4X3 SMWM WV3I 7OZQ 9XDB CATU G2I3 VIE3 XRK7 79H0 D40E "
        "QZ3L 40R4 D4PU PRTB A0J6 760X UXEW 8HGS N3LC 1GNM KS9B 491H BEWI DWYD HATI HF2L "
        "XH8C TRWS DLUP 274G 876R 1TON SNUK 32HC F2ZF A2GC F2TQ X8J8 2JEI KPG6 J4S1 RJYT "
        "ZTUI 31N9 5AWU JZ1I ANXC PG49 NA09 33MN 8VFX FSBD 3EPR BSN7 ZZKE ALPT Q89X 1TN0 "
        "2UAX HJCS RF3D SMUS SIRY XLXU YVWB 1CSZ QPC9 RS5D TMHL J2DN 10ST SXY3 12N6 OJBU"
    ),
    FUND: "RBHP AIR5 MQU9 S0Z5 UJ35 FLNB 6L6P 7XPP EX8U U8NM",
}
CODES: dict[str, str] = {c: kind for kind, codes in _CODES.items() for c in codes.split()}

#: Register wordings that are no ELF form's name.
_MORE_LABELS = {
    "fundacja rodzinna": FOUNDATION,
    "family foundation": FOUNDATION,
    "nodibinājums": FOUNDATION,
    "stowarzyszenie": ASSOCIATION,
    "biedrība": ASSOCIATION,
    "zapsaný spolek": ASSOCIATION,
    "registered association": ASSOCIATION,
}

#: A holder no source gives a legal form for, by its name alone: only a word
#: that is the whole legal form, at the very end ("Robert Bosch Stiftung") or
#: the very start ("Stichting X"). "X Stiftung & Co. KG" is neither.
_NAME = re.compile(
    r"^(stichting|fondation|fundación|fundacja|fondazione|fundação|sihtasutus)\s+\S"
    r"|\S\s+(foundation|stiftung|stiftelse|stiftelsen|fondation|säätiö|sihtasutus)$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class Found:
    kind: str
    #: Why OpenCheck reads it so: "legal form Sihtasutus, GLEIF".
    basis: str
    #: True when only the party's name says so.
    by_name: bool = False

    @property
    def rule(self) -> EntityRule:
        return RULES[self.kind]


@lru_cache(maxsize=1)
def _labels() -> dict[str, str]:
    """A form's own name, casefolded → kind, for the listed codes. A name
    another form also has (one country's "Fond" is a fund, another's a
    foundation) is left out."""
    path = Path(__file__).parent / "data" / "elf_forms.json"
    kinds: dict[str, set[str | None]] = {}
    for form in json.loads(path.read_text(encoding="utf-8"))["forms"]:
        for n in form["names"]:
            kinds.setdefault(n["local"].strip().casefold(), set()).add(CODES.get(form["code"]))
    out = {name: next(iter(k)) for name, k in kinds.items() if len(k) == 1}
    return {**{n: k for n, k in out.items() if k}, **_MORE_LABELS}


def _pieces(label: str) -> list[str]:
    """A label and its parts: "Nadace — foundation", "fundacja (foundation)"."""
    parts = [p.strip().casefold() for p in re.split(r"\s+—\s+|[;()]", label)]
    return [label.strip().casefold(), *(p for p in parts if p)]


def _rd(stmt: Mapping[str, Any]) -> Mapping[str, Any]:
    rd = stmt.get("recordDetails")
    return rd if isinstance(rd, Mapping) else {}


def classify(records: Iterable[Mapping[str, Any]], *, by_name: bool = False) -> Found | None:
    """What the sources say one party is, or None for a company and for
    anything unclear. ``records`` are every source's statement of it. The
    order is the strength of the evidence: GLEIF's fund category, a legal form
    code, a legal form's name, a source that types it an arrangement, and
    (``by_name``, chain holders only) its name."""
    stmts = [s for s in records if s.get("recordType") == "entity"]
    said: list[Found] = []
    for s in stmts:
        rd, src = _rd(s), source_key(s)[1]
        etype = rd.get("entityType") if isinstance(rd.get("entityType"), Mapping) else {}
        details = str((etype or {}).get("details") or "")
        if details == GLEIF_FUND_DETAILS:
            return Found(FUND, "GLEIF's fund category")
        code = CODES.get(str(rd.get("legalFormCode") or "").upper())
        form = str(rd.get("legalFormLabel") or "").strip()
        if code:
            said.insert(0, Found(code, f"legal form {form or rd['legalFormCode']}, {src}"))
            continue
        for label in filter(None, (form, details)):
            kind = next((k for p in _pieces(label) if (k := _labels().get(p))), None)
            if kind:
                said.append(Found(kind, f"legal form {label}, {src}"))
                break
    if said:
        return said[0]
    for s in stmts:
        etype = _rd(s).get("entityType")
        if isinstance(etype, Mapping) and etype.get("type") == "arrangement":
            if etype.get("subtype") != "nomination":
                return Found(TRUST, f"recorded as an arrangement by {source_key(s)[1]}")
    if by_name and not any(_rd(s).get("legalFormCode") or _rd(s).get("legalFormLabel") for s in stmts):
        for s in stmts:
            if _NAME.search(party_name(s)):
                return Found(FOUNDATION, "its name only", by_name=True)
    return None


def subject_block(
    found: Found | None, applied: bool, holders: Mapping[str, Any] | None = None
) -> dict[str, Any] | None:
    """The answer's ``entity_rule``: None for a company. ``holders``: a
    foundation's or trust's people by role (``amlr_people.role_holders``)."""
    if found is None:
        return None
    return {
        "entity": found.kind, "basis": found.basis, "article": found.rule.article,
        "counts": found.rule.counts, "applied": applied,
        "people": holders["people"] if holders else None,
        "roles_not_given": holders["roles_not_given"] if holders else None,
        "note": ROLES_NOTE if holders else "OpenCheck names the rule; it does not find these people for you.",
    }


#: Beside the people in a foundation's or trust's positions.
ROLES_NOTE = (
    "The people the sources record in these positions, and the positions no source gives. A position "
    "held by a company counts that company's own owners, which OpenCheck does not follow here."
)


def subject_sentence(name: str, found: Found, applied: bool, said: str = "") -> str:
    """The words for a looked-up entity the company test does not fit. ``said``
    is what the sources record of its positions."""
    r = found.rule
    what = f"{name} is {r.noun} ({found.basis})."
    if applied:
        return (f"{what} The 25% ownership test is for companies. For this kind of entity, "
                f"Article {r.article} of the EU AML Regulation counts {r.counts}. "
                + (said or "OpenCheck does not work that out."))
    return (f"{what} From 10 July 2027, Article {r.article} of the EU AML Regulation "
            f"has its own rule for this kind of entity: it counts {r.counts}."
            + (f" {said}" if said else ""))


#: Beside a trust or foundation in a chain, once per answer in the summary.
ARTICLE_55 = (
    "Under Article 55 of the EU AML Regulation, the beneficial owners of a trust or "
    "foundation in the chain count as this company's: see owners_through_arrangements for the "
    "people the sources record."
)


def stop_reason(found: Found, amlr: bool, recorded: int) -> str:
    """Why a chain stops at this party. ``recorded``: people the sources
    record a current link to it for."""
    text = found.rule.stop
    if found.by_name:
        text = f"named as a foundation: {text}"
    if amlr and found.kind not in (FOUNDATION, TRUST):
        text += f" (EU AML Regulation, Article {found.rule.article})"
    if recorded and not (amlr and found.kind in (FOUNDATION, TRUST)):
        people = "1 person" if recorded == 1 else f"{recorded} people"
        text += f"; the sources link {people} to it (see opencheck_export_bods)"
    return text
