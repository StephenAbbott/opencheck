"""What a politically exposed person (PEP) record lets a sentence say.

OpenSanctions tags a PEP (``role.pep``) and a PEP's relative or close
associate (``role.rca``) separately, and some of the people it tags as PEPs
have a record that names no public office. FATF and AMLA treat relatives and
associates alongside PEPs, so both raise the same signal; the words differ
(the PEP-wording ticket, 24 Dec 2026). Shell's Charles Roxburgh carries only
``role.rca`` and read as a PEP; Sir Howard Davies' one position is "Booker
Prize judge (2007)".

Every surface that names a PEP signal reads its words from here. The frontend
reads the same evidence key in ``RiskChip.tsx``'s ``riskLabel``.
"""

from __future__ import annotations

import re
import unicodedata
from typing import Any, Iterable

PEP_TOPIC = "role.pep"
#: Someone tagged for their tie to a PEP. Upstream's vocabulary has only
#: ``role.rca``; the other two are kept for older FtM data.
ASSOCIATE_TOPICS = frozenset({"role.rca", "role.spouse", "role.family"})
PEP_TOPICS = ASSOCIATE_TOPICS | {PEP_TOPIC}

ASSOCIATE_PHRASE = "a relative or close associate of a PEP"

#: The evidence key and value a signal about a relative or associate carries.
RELATION_KEY = "pep_relation"
ASSOCIATE = "associate"

#: Short labels for the codes whose usual label calls the person a PEP.
_ASSOCIATE_LABELS = {
    "PEP": "Relative or associate of a PEP",
    "RELATED_PEP": "Relative or associate of a PEP",
    "RELATED_PEP_NOT_CURRENT": "Relative or associate of a PEP, not a current officer",
}


def associate_only(topics: Iterable[str]) -> bool:
    """Tagged as a PEP's relative or associate, and not as a PEP."""
    found = set(topics)
    return bool(found & ASSOCIATE_TOPICS) and PEP_TOPIC not in found


def relation_evidence(topics: Iterable[str]) -> dict[str, str]:
    return {RELATION_KEY: ASSOCIATE} if associate_only(topics) else {}


def related_finding(topics: Iterable[str]) -> str:
    """What a related party's record says of them, as a clause."""
    return ASSOCIATE_PHRASE if associate_only(topics) else "PEP"


def about_associate(signal: dict[str, Any]) -> bool:
    return (signal.get("evidence") or {}).get(RELATION_KEY) == ASSOCIATE


def label_for(code: str, signals: Iterable[dict[str, Any]]) -> str | None:
    """The label for ``code`` when every signal of that code is about a
    relative or associate, else ``None``: the code's usual label stands."""
    if code not in _ASSOCIATE_LABELS:
        return None
    behind = [s for s in signals if s.get("code") == code]
    return _ASSOCIATE_LABELS[code] if behind and all(map(about_associate, behind)) else None


# ---------------------------------------------------------------------------
# A PEP whose record names no public office
# ---------------------------------------------------------------------------

#: A prize or its jury is no public office, whatever the role is called: "judge"
#: is an office word everywhere but here.
_AWARD = re.compile(r"\b(prize|award|competition|contest|festival|jury)\b")

#: Beginnings of words that may name an office, in the languages Wikidata's
#: position labels turn up in. Deliberately wide: a hit only keeps a sentence
#: from being said.
_MAY_BE_OFFICE = re.compile(
    r"\b(minist|presid|parl|senat|sejm|congres|kongres|deput|diput|mayor|maire|alcald|sindac|"
    r"burg|borg|prefe|council|consei|consej|consig|conselh|alderm|govern|gouvern|gobern|"
    r"ambass|ambaj|embaj|embaix|botschaf|diplom|consul|envoy|secret|sekret|chancel|kanzler|cancill|"
    r"judge|juge|juez|giudic|justic|magistr|prosec|procur|attorney|solicitor|advocate|"
    r"king|queen|prince|monarch|emper|sultan|emir|duke|lord|lady|baron|peer|"
    r"chief|chef|jefe|capo|general|admiral|marshal|command|militar|"
    r"commis|komis|member|membre|miembro|membro|mitglied|director|direct|chair|board|head|"
    r"manag|leader|speaker|whip|treasur|represent|legisl|assembl|politic|polit|advis|adviser|"
    r"ledam|medlem|abgeord|poslan|radny|ordfor|borger|kong|riksd|stort|folket|bundest|landtag|"
    r"knesset|majlis|duma|party|state|estado|national|nacional|federal|region|provinc|county|city|municip|"
    r"m\.?p|m\.?e\.?p|m\.?s\.?p|bank|court|agency|authority|union|nations|officer|official)"
)


def _bare(text: str) -> str:
    folded = unicodedata.normalize("NFKD", text.casefold())
    return "".join(c for c in folded if not unicodedata.combining(c))


def _may_be_office(position: str) -> bool:
    text = _bare(position)
    if _AWARD.search(text):
        return False
    if any(c.isalpha() and ord(c) > 0x24F for c in text):
        return True  # another script: these words cannot judge it
    return bool(_MAY_BE_OFFICE.search(text))


def _strings(value: Any) -> list[str]:
    values = value if isinstance(value, list) else [value] if value else []
    return [t for t in (" ".join(str(v).split()) for v in values) if t]


def flat_positions(entity: dict[str, Any]) -> list[str]:
    """The positions a record lists as plain text, as a search result has them."""
    return list(dict.fromkeys(_strings((entity.get("properties") or {}).get("position"))))


def names_no_office(positions: list[str]) -> bool:
    """There are positions, and none of them reads like a public office."""
    return bool(positions) and not any(map(_may_be_office, positions))


def unexplained_note(entity: dict[str, Any]) -> str:
    """The sentence for a PEP whose full OpenSanctions record names no public
    office, or ``""``.

    OpenSanctions links a post to a person (``positionOccupancies``) only when
    it counts the post as political, so a record with one is explained, even
    where the post itself carries no topic (a French municipal councillor). A
    post too old to count stays as text only, so the text is read for office
    words first. Pass the full record: a search result never shows the posts.
    """
    props = entity.get("properties") or {}
    if PEP_TOPIC not in _strings(props.get("topics")) or props.get("positionOccupancies"):
        return ""
    positions = flat_positions(entity)
    if not positions:
        return "OpenSanctions tags this person as a PEP but its record lists no position that says why."
    if not names_no_office(positions):
        return ""
    listed = (
        f"The only position listed is {positions[0]}."
        if len(positions) == 1
        else f"The positions listed are {'; '.join(positions)}."
    )
    return (
        "OpenSanctions tags this person as a PEP but the positions on its record "
        f"do not say why. {listed}"
    )
