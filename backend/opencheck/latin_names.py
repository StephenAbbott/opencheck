"""A name a reader of English can say, beside the name as filed.

Ukraine files Поночевна Олена Вікторівна, Taiwan 王崇旭, GLEIF has Rosneft and
TAQA under their Russian and Arabic legal names. Often the data already holds
the answer: an English name the source gives, or one of GLEIF's other names.
This module is the one place that chooses it (the Latin-letters ticket, 23 Dec
2026).

The rules:

* **The filed name is never replaced.** Prose and labels say "filed (Latin)"
  (:meth:`LatinNames.show`); data keeps ``name`` as filed and adds
  ``name_latin`` and ``name_latin_basis`` (:meth:`LatinNames.annotate`).
* **Which name is shown is decided first, elsewhere**
  (``integrated_ownership.canonical_names``: an official register's name, else
  the source's main name). This adds a second name only when that one is not
  in Latin letters, so a party shown as "Bank Mellat" gains nothing.
* **The order:** a Latin name the same source gives, GLEIF's, another
  source's, then a transliteration, said to be one. A former name is never
  used.
* **A transliteration is for reading, never for matching.** It is carried by
  an annotation (``latinName``), not written into the statement's names, so
  screening and the statement's id are untouched. Chinese characters are
  spelled in Hanyu Pinyin only for Taiwan's register: a Japanese or Hong Kong
  name in Mandarin would be the wrong name. Arabic, Hebrew and Thai get none,
  because their spelling leaves out what a reader needs.
"""

from __future__ import annotations

import copy
import re
import unicodedata
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

from .bods.annotations import commenting, pointer, transformation
from .bods.former_names import former_names_of
from .names import transliterate_display

try:  # pragma: no cover - the ftm extra brings pyicu; CI and production have it
    import icu as _icu
except ImportError:  # pragma: no cover
    _icu = None

#: The annotation property carrying the name as data:
#: ``{"name": ..., "basis": ..., "filed": ...}``.
LATIN_NAME_PROPERTY = "latinName"

SOURCE_NAME = "source_name"
GLEIF_NAME = "gleif_name"
TRANSLITERATION = "transliteration"

BASIS_WORDS = {
    SOURCE_NAME: "name in Latin letters given by a source",
    GLEIF_NAME: "name in Latin letters given by GLEIF",
    TRANSLITERATION: "transliteration, not a name the party is known to use",
}

_GLEIF_SOURCES = frozenset({"gleif", "bods_gleif"})
_PINYIN_SOURCES = frozenset({"gcis_taiwan"})


@dataclass(frozen=True)
class Latin:
    name: str
    basis: str

    def as_fields(self, key: str = "name") -> dict[str, str]:
        return {f"{key}_latin": self.name, f"{key}_latin_basis": self.basis}


# ----------------------------------------------------------------------
# Letters
# ----------------------------------------------------------------------
def _is_latin(ch: str) -> bool:
    return ch.isascii() or "LATIN" in unicodedata.name(ch, "")


@lru_cache(maxsize=8192)
def needs_latin(text: str) -> bool:
    """Is most of this name in a script other than Latin?"""
    letters = [ch for ch in text if ch.isalpha()]
    return bool(letters) and sum(map(_is_latin, letters)) * 2 < len(letters)


def _all_latin(text: str) -> bool:
    letters = [ch for ch in text if ch.isalpha()]
    return bool(letters) and all(map(_is_latin, letters))


#: Letters ``names``' matching tables do not hold (Mongolian, Kazakh,
#: Macedonian). Not added there: that would change matching and statement ids.
_MORE_CYRILLIC = {
    "ө": "o", "ү": "u", "ұ": "u", "ә": "a", "ғ": "g", "қ": "k", "ң": "n", "һ": "h", "ѕ": "dz", "ќ": "k", "ѓ": "g",
}
_WORD = re.compile(r"\w+")
#: The Greek letter pairs the matching tables read letter by letter (ELOT 743,
#: the standard Greek passports use): Παρασκευή is Paraskevi, Ευάγγελος
#: Evangelos, Μπούρας Bouras.
_GREEK_PAIRS = re.compile("[Οο][ΥυΎύ]|[ΑαΕεΗη][ΥυΎύ]|[Γγ][ΓγΞξΧχ]|^[Μμ][Ππ]")
_GREEK_SOUNDS = {
    "ου": "ou", "αυ": "av", "ευ": "ev", "ηυ": "iv", "γγ": "ng", "γξ": "nx", "γχ": "nch", "μπ": "b",
}


def _greek_pair(match: re.Match[str]) -> str:
    pair = match.group(0)
    sound = _GREEK_SOUNDS[pair.lower().replace("ύ", "υ")]
    after = match.string[match.end():match.end() + 1]
    if sound.endswith("v") and (not after.isalpha() or after in "ΘΚΞΠΣΤΦΧΨθκξπσςτφχψ"):
        sound = sound[0] + "f"
    return sound.upper() if pair.isupper() else sound.capitalize() if pair[0].isupper() else sound


def _spell(text: str) -> str:
    text = _GREEK_PAIRS.sub(_greek_pair, unicodedata.normalize("NFC", text))
    out = "".join(
        (_MORE_CYRILLIC[low].capitalize() if ch != low else _MORE_CYRILLIC[low])
        if (low := ch.lower()) in _MORE_CYRILLIC else ch
        for ch in text
    )
    return transliterate_display(out) or out


def _transliterate_word(match: re.Match[str]) -> str:
    # "ОБЩЕСТВО" is spelled OBSHCHESTVO, not OBShchESTVO; and the matching
    # tables read some small letters (a final ς, ΐ) as capitals.
    word = match.group(0)
    spelled = _spell(word)
    if len(word) > 1 and word.isupper():
        return spelled.upper()
    return spelled[:1] + spelled[1:].lower() if word[1:].islower() else spelled


#: Two-character surnames, so 歐陽娜娜 is Ouyang Nana.
_COMPOUND_SURNAMES = ("歐陽", "司馬", "司徒", "諸葛", "上官", "皇甫", "夏侯", "東方", "尉遲", "公孫", "張簡", "范姜")
_LEGAL_FORMS = (
    ("股份有限公司", "Gufen Youxian Gongsi"),
    ("有限公司", "Youxian Gongsi"),
)
_HAN = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]+")


def _pinyin(text: str, names: bool = False) -> list[str]:
    spelled = _icu.Transliterator.createInstance(
        "Han-Latin/Names; Latin-ASCII" if names else "Han-Latin; Latin-ASCII"
    ).transliterate(text)
    return str(spelled).split()


def _from_chinese(text: str, person: bool) -> str | None:
    if _icu is None:
        return None
    text = text.strip()
    if person:
        if not _HAN.fullmatch(text) or not 2 <= len(text) <= 5:
            return None
        cut = 2 if len(text) > 2 and text.startswith(_COMPOUND_SURNAMES) else 1
        parts = _pinyin(text, names=True)
        if len(parts) != len(text):
            return None
        return f"{''.join(parts[:cut])} {''.join(parts[cut:])}".title()
    for filed, form in _LEGAL_FORMS:
        if text.endswith(filed) and text != filed:
            head = text[: -len(filed)]
            break
    else:
        head, form = text, ""
    spelled = _HAN.sub(lambda m: " " + " ".join(_pinyin(m.group(0))).title() + " ", head)
    return " ".join(f"{spelled} {form}".split())


#: Revised Romanization, letter by letter: the official rule for a given name,
#: where sound changes between syllables are not written.
_KO_INITIAL = "g kk n d tt r m b pp s ss _ j jj ch k t p h".replace("_", "-").split()
_KO_VOWEL = "a ae ya yae eo e yeo ye o wa wae oe yo u wo we wi yu eu ui i".split()
_KO_FINAL = "- k k k n n n t l k m l l l p l m p p t t ng t t k t p t".split()


def _from_korean(text: str) -> str | None:
    text = text.strip()
    if not 2 <= len(text) <= 4 or not all("가" <= ch <= "힣" for ch in text):
        return None
    out = []
    for ch in text:
        n = ord(ch) - 0xAC00
        out.append("".join(
            x for x in (_KO_INITIAL[n // 588], _KO_VOWEL[n % 588 // 28], _KO_FINAL[n % 28]) if x != "-"
        ))
    return f"{out[0]} {''.join(out[1:])}".title()


def transliterate(name: str, *, person: bool = False, source_id: str | None = None) -> str | None:
    """The name spelled in Latin letters, or None when OpenCheck has no
    spelling it would stand behind."""
    if source_id in _PINYIN_SOURCES and _HAN.search(name):
        out = _from_chinese(name, person)
    elif person and (korean := _from_korean(name)):
        out = korean
    else:
        out = _WORD.sub(_transliterate_word, name)
    return out if out and _all_latin(out) else None


# ----------------------------------------------------------------------
# One statement
# ----------------------------------------------------------------------
def _source_id(stmt: Mapping[str, Any]) -> str:
    source = stmt.get("source")
    return str(source.get("opencheckSourceId") or "") if isinstance(source, Mapping) else ""


def _filed(stmt: Mapping[str, Any]) -> str:
    from .integrated_ownership import party_name  # lazy: it reads this module's callers

    return party_name(stmt)


def _choose(stmt: Mapping[str, Any], filed: str) -> Latin | None:
    rd = stmt.get("recordDetails") or {}
    sid = _source_id(stmt)
    person = stmt.get("recordType") == "person"
    # What ``bods.statements`` adds by itself is a transliteration, not a name
    # the source gives.
    ours = transliterate_display(filed)
    given: list[str] = []
    if person:
        by_type: dict[str, list[str]] = {}
        for n in rd.get("names") or []:
            if isinstance(n, Mapping) and str(n.get("fullName") or "").strip():
                by_type.setdefault(str(n.get("type")), []).append(str(n["fullName"]).strip())
        given = [
            *by_type.get("translation", []),
            *by_type.get("transliteration", []),
            # One word may be a nickname.
            *(n for n in by_type.get("alternative", []) if len(n.split()) > 1),
        ]
    else:
        former = {f["name"] for f in former_names_of(dict(stmt))}
        given = [
            n.strip() for n in rd.get("alternateNames") or []
            if isinstance(n, str) and n.strip() and n not in former
        ]
    for name in given:
        name = " ".join(name.split())
        if name != ours and _all_latin(name):
            return Latin(name, GLEIF_NAME if sid in _GLEIF_SOURCES else SOURCE_NAME)
    spelled = transliterate(filed, person=person, source_id=sid)
    return Latin(spelled, TRANSLITERATION) if spelled else None


def _annotated(stmt: Mapping[str, Any], filed: str) -> Latin | None:
    for a in stmt.get("annotations") or []:
        fields = a.get(LATIN_NAME_PROPERTY) if isinstance(a, Mapping) else None
        if (
            isinstance(fields, Mapping) and fields.get("filed") == filed
            and fields.get("name") and fields.get("basis") in BASIS_WORDS
        ):
            return Latin(str(fields["name"]), str(fields["basis"]))
    return None


def latin_name(stmt: Mapping[str, Any]) -> Latin | None:
    """The Latin name of the party one statement describes, or None when its
    name is already in Latin letters or none can be given."""
    filed = _filed(stmt)
    if not filed or not needs_latin(filed):
        return None
    return _annotated(stmt, filed) or _choose(stmt, filed)


def latin_name_annotation(stmt: Mapping[str, Any], latin: Latin) -> dict[str, Any]:
    """The annotation that carries ``latin`` on the statement's own name."""
    filed = _filed(stmt)
    target = (
        pointer("recordDetails", "names", 0, "fullName") if stmt.get("recordType") == "person"
        else pointer("recordDetails", "name")
    )
    if latin.basis == TRANSLITERATION:
        annotation = transformation(
            target, f"Filed as {filed}. In Latin letters: {latin.name} (a transliteration).",
        )
    else:
        annotation = commenting(target, f"Filed as {filed}. In Latin letters: {latin.name}.")
    annotation[LATIN_NAME_PROPERTY] = {"name": latin.name, "basis": latin.basis, "filed": filed}
    return annotation


def with_latin_name(stmt: dict[str, Any], latin: Latin | None = None) -> dict[str, Any]:
    """The statement with its Latin name annotated: a copy, or the same object
    when there is nothing to add. ``latin`` is a mapper's own choice, made
    where the source types its names."""
    if stmt.get("recordType") not in ("entity", "person"):
        return stmt
    filed = _filed(stmt)
    if not filed or not needs_latin(filed) or _annotated(stmt, filed):
        return stmt
    latin = latin or _choose(stmt, filed)
    if latin is None:
        return stmt
    out = copy.copy(stmt)
    out["annotations"] = [*(stmt.get("annotations") or []), latin_name_annotation(stmt, latin)]
    return out


def spelled_or(given: Iterable[str], filed: str) -> Latin | None:
    """The first Latin name among ``given``, the names a mapper knows to be the
    company's own, else a transliteration of ``filed``."""
    for name in given:
        if _all_latin(name):
            return Latin(" ".join(name.split()), SOURCE_NAME)
    spelled = transliterate(filed)
    return Latin(spelled, TRANSLITERATION) if spelled else None


#: GLEIF types its other names. The filer's own names come before one a
#: machine spelled, which for a Chinese name can be wrong. A trading name is
#: another name, not a reading of this one ("ΣΚΟΠΕΛΙΤΗ ΜΑΡΙΑ ΚΑΙ ΣΙΑ" trades as
#: "NUM SUITES"), so it comes after OpenCheck's own spelling.
_MACHINE, _TRADING = "AUTO_ASCII_TRANSLITERATED_LEGAL_NAME", "TRADING_OR_OPERATING_NAME"
_GLEIF_TYPES = (
    "ALTERNATIVE_LANGUAGE_LEGAL_NAME", "PREFERRED_ASCII_TRANSLITERATED_LEGAL_NAME", _MACHINE, _TRADING,
)


def from_gleif(entity: Mapping[str, Any]) -> Latin | None:
    """The Latin name among a GLEIF record's other names, an English one
    first within its type."""
    ranked: list[tuple[int, bool, int, str]] = []
    for block in (*(entity.get("otherNames") or []), *(entity.get("transliteratedOtherNames") or [])):
        name, kind = " ".join(str(block.get("name") or "").split()), str(block.get("type") or "").upper()
        if kind in _GLEIF_TYPES and _all_latin(name):
            english = str(block.get("language") or "").lower().startswith("en")
            ranked.append((_GLEIF_TYPES.index(kind), not english, len(ranked), name))
    rank, _, _, name = min(ranked, default=(len(_GLEIF_TYPES), False, 0, ""))
    if rank >= _GLEIF_TYPES.index(_TRADING):
        spelled = transliterate(str((entity.get("legalName") or {}).get("name") or ""))
        if spelled:
            return Latin(spelled, TRANSLITERATION)
    if not name:
        return None
    return Latin(name, TRANSLITERATION if _GLEIF_TYPES[rank] == _MACHINE else GLEIF_NAME)


# ----------------------------------------------------------------------
# The parties of a run
# ----------------------------------------------------------------------
class LatinNames:
    """The Latin name of every party in a set of statements.

    ``canon`` and ``names`` are the caller's own node ids and shown names
    (``integrated_ownership.canonical_names``); left out, each statement is
    its own party."""

    def __init__(
        self,
        statements: Iterable[Mapping[str, Any]],
        canon: Callable[[str], str] | None = None,
        names: Mapping[str, str] | None = None,
    ) -> None:
        self._canon = canon or str
        best: dict[str, tuple[int, Latin]] = {}
        wanted: dict[str, str] = {}
        #: Every filed name in another script, and what it reads as; None
        #: where two parties of one filed name read differently.
        self._by_name: dict[str, Latin | None] = {}
        for s in statements:
            sid = s.get("statementId")
            if s.get("recordType") not in ("entity", "person") or not isinstance(sid, str):
                continue
            node = self._canon(sid)
            filed = _filed(s)
            if not filed:
                continue
            shown = wanted.setdefault(node, (names or {}).get(node) or filed)
            if not needs_latin(shown):
                continue
            gleif = _source_id(s) in _GLEIF_SOURCES
            if needs_latin(filed):
                latin = latin_name(s)
                if latin is None:
                    continue
                rank = (
                    5 if latin.basis == TRANSLITERATION else 1 if gleif
                    else 0 if filed == shown else 3
                )
                if latin.basis == TRANSLITERATION and filed != shown:
                    rank = 6
            else:
                latin = Latin(filed, GLEIF_NAME if gleif else SOURCE_NAME)
                rank = 1 if gleif else 2
            if node not in best or rank < best[node][0]:
                best[node] = (rank, latin)
        self._by_party = {node: latin for node, (_, latin) in best.items()}
        for node, latin in self._by_party.items():
            name = wanted[node]
            self._by_name[name] = latin if self._by_name.get(name, latin) == latin else None

    @classmethod
    def for_run(
        cls, statements: Iterable[dict[str, Any]], same: Mapping[str, str] | None = None
    ) -> LatinNames:
        """The parties of one lookup, joined and named as every other surface
        joins and names them. ``same`` is the join, where the caller has it."""
        from . import integrated_ownership as io

        stmts = list(statements)
        same = io.lookup_canon(stmts) if same is None else same

        def canon(x: str) -> str:
            return same.get(x, x)

        return cls(stmts, canon, io.canonical_names(stmts, canon))

    def of(self, name: str | None, party: str | None = None) -> Latin | None:
        """What ``name`` reads as; None when it needs nothing."""
        if not name or not needs_latin(name):
            return None
        latin = self._by_party.get(self._canon(party or "")) or self._by_name.get(name)
        if latin is None and (spelled := transliterate(name)):
            latin = Latin(spelled, TRANSLITERATION)
        return latin

    def show(self, name: str, party: str | None = None) -> str:
        """"Поночевна Олена Вікторівна (Ponochevna Olena Viktorivna)"."""
        latin = self.of(name, party)
        return f"{name} ({latin.name})" if latin else name

    def fields(self, name: str | None, key: str = "name", party: str | None = None) -> dict[str, str | None]:
        """``{key: name}``, with the Latin form beside it where there is one."""
        latin = self.of(name, party)
        return {key: name, **(latin.as_fields(key) if latin else {})}

    def annotate(self, value: Any) -> Any:
        """``value`` with ``name_latin`` and ``name_latin_basis`` after every
        ``name`` in another script, at any depth. ``name`` stays as filed."""
        if isinstance(value, list):
            return [self.annotate(v) for v in value]
        if not isinstance(value, dict):
            return value
        out: dict[str, Any] = {}
        for k, v in value.items():
            out[k] = self.annotate(v)
            if k == "name" and isinstance(v, str):
                party = value.get("party")
                out.update(self.fields(v, k, party if isinstance(party, str) else None))
        return out


def legal_name_fields(
    legal_name: str,
    *,
    gleif_entity: Mapping[str, Any] | None = None,
    subject: Mapping[str, Any] | None = None,
) -> dict[str, str]:
    """``legal_name_latin`` and its basis for the company a run is about, from
    its GLEIF record or its own statement; empty when the name needs neither."""
    if not legal_name or not needs_latin(legal_name):
        return {}
    latin = from_gleif(gleif_entity) if gleif_entity else latin_name(subject) if subject else None
    if latin is None and (spelled := transliterate(legal_name)):
        latin = Latin(spelled, TRANSLITERATION)
    return latin.as_fields("legal_name") if latin else {}


def title_name(legal_name: str | None, subject: dict[str, Any] | None) -> str | None:
    """A company's name as a report's title says it. ``subject`` is its own
    statement."""
    name = legal_name or (_filed(subject) if subject else None)
    return LatinNames([subject] if subject else []).show(name) if name else None


def shown_name(row: Mapping[str, Any], key: str = "name") -> str:
    """A row's name with its Latin form in brackets, where it carries one."""
    name, latin = str(row.get(key) or ""), row.get(f"{key}_latin")
    return f"{name} ({latin})" if name and latin else name
