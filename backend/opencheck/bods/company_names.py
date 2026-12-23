"""Is this officer a company? Read from the end of the name, when the source
does not say.

Some sources name an officer and publish nothing about what kind of party it
is: OpenCorporates' officers, Taiwan's register when a company sits on a board
in its own name, New York's chief executive field. A mapper that takes every
such name for a person publishes FIDUCITRUST SECRETARIES LIMITED as a
``person`` statement, and the screens then look it up as one.

:func:`names_a_company` answers True only when the name **ends in a legal
form**. Precision comes first: a name it is unsure of stays what the mapper
would have made it.

* A form no one bears as a surname (Limited, LLP, GmbH, A/S, 有限公司) settles
  it alone (:data:`CERTAIN_ENDINGS`).
* A form that is also a surname or a pair of initials (Company, Co, SA, AS,
  BV, SE…) needs a second business word in the name
  (:data:`AMBIGUOUS_ENDINGS`, :data:`_BUSINESS_WORDS`): CORPORATION SERVICE
  COMPANY is a company, Arcadi Company is not.
* A name with a person beside the company ("JONATHAN MAIO, WHITE ASH
  INDUSTRIES LLC", "C/O ACME LLC") is unclear, so the answer is False.

The endings come from GLEIF's ISO 20275 legal form list
(``data/elf_forms.json``), picked by hand: many of its abbreviations are
ordinary names or initials. A source that *does* say what a party is must be
believed instead; this is never a second opinion. It is not
``names.has_org_form_tokens`` either, which picks a matching rule rather than
a record type: it takes "Kim Se" for an organisation and misses "Company",
有限公司 and Danish compounds.
"""

from __future__ import annotations

import re
import unicodedata
from typing import Any

from .annotations import commenting, pointer

#: Legal forms that settle it alone, casefolded, with full stops removed
#: ("L.L.C." → "llc").
CERTAIN_ENDINGS: frozenset[str] = frozenset(
    {
        # English
        "limited", "ltd", "llc", "llp", "lllp", "pllc", "plc", "inc",
        "incorporated", "corporation", "unlimited", "ultd", "unltd",
        "cyfyngedig", "teoranta",
        # French, Spanish, Portuguese, Italian
        "ltée", "ltee", "limitée", "limitee", "ltda", "limitada", "srl",
        "sprl", "scrl", "eirl",
        # German, Dutch
        "gmbh", "ggmbh", "mbh", "kgaa", "aktiengesellschaft", "bvba", "vzw",
        # Nordic, Baltic
        "a/s", "p/s", "k/s", "i/s", "aktiebolag", "aktiebolaget", "oyj",
        "ehf", "uab", "oü", "mtü",
        # Central and eastern Europe
        "kft", "zrt", "nyrt", "eood", "еоод", "оод", "ооо", "зао", "оао",
        # Greek
        "λτδ", "λιμιτεδ",
    }
)

#: Legal forms that are also surnames, given names or initials.
AMBIGUOUS_ENDINGS: frozenset[str] = frozenset(
    {
        "company", "co", "corp", "lp", "sa", "s/a", "sas", "sarl", "spa", "ag", "kg",
        "ohg", "se", "bv", "nv", "ab", "as", "asa", "aps", "oy", "sia", "doo",
        "ad", "dd", "sro", "trust", "partnership",
    }
)

#: Words that make an ambiguous ending a company's, with "&" / "and" just
#: before it ("Smith & Co"). None is a usual surname except beside an ending.
_BUSINESS_WORDS: frozenset[str] = CERTAIN_ENDINGS | frozenset(
    {
        "advisors", "advisory", "assurance", "bank", "beheer", "capital",
        "consultants", "consulting", "corporate", "development", "enterprises",
        "finance", "financial", "fund", "global", "group", "holding",
        "holdings", "industries", "insurance", "international", "investment",
        "investments", "liability", "management", "nominees", "participations",
        "partners", "properties", "secretarial", "secretaries", "service",
        "services", "solutions", "systems", "technologies", "technology",
        "trading", "trust", "trustee", "trustees", "ventures",
    }
)

#: Endings of one compound word: REVISIONSPARTNERSELSKAB, Aktieselskab.
_COMPOUND_ENDINGS = ("selskab", "selskap", "aktiebolag", "gesellschaft", "genossenschaft")

#: Chinese, Japanese and Korean forms, written without a space. A Japanese or
#: Korean form may open the name instead.
_CJK_ENDINGS = ("公司", "有限合夥", "有限合伙", "有限責任合夥", "合作社")
_CJK_EITHER_END = (
    "株式会社", "有限会社", "合同会社", "合名会社", "合資会社", "(株)",
    "주식회사", "유한회사", "유한책임회사", "(주)",
)

#: Forms written in several words: "Sp. z o.o.", "S.à r.l.", "S.a r.l.".
_SPACED_ENDINGS = re.compile(r"\s(?:sp\.?\s*z\.?\s*o\.?\s*o\.?|s\.?\s*à\s*r\.?\s*l\.?|s\.\s*a\.?\s*r\.\s*l\.?)$")
_BRACKETED_TAIL = re.compile(r"\s*\([^()]*\)\s*$")
_CARE_OF = re.compile(r"(?:^|\s)c/o\b|\bon behalf of\b")


def _words(text: str) -> list[str]:
    out = []
    for raw in re.split(r"[\s,;]+", text):
        word = raw.replace(".", "").strip("()[]\"'’-")
        if word:
            out.append(word)
    return out


def names_a_company(name: str | None) -> bool:
    """True when ``name`` ends in a company's legal form, and only then."""
    text = " ".join(unicodedata.normalize("NFKC", name or "").split()).casefold()
    if not text or _CARE_OF.search(text):
        return False
    if any(text.endswith(f) or text.startswith(f) for f in _CJK_EITHER_END):
        return len(text) > max(len(f) for f in _CJK_EITHER_END if f in text)
    # "Acme Limited (UK)". A CJK company can carry one too.
    while (cut := _BRACKETED_TAIL.sub("", text)) != text and cut:
        text = cut
    if any(text.endswith(f) and len(text) > len(f) for f in _CJK_ENDINGS):
        return True
    if _SPACED_ENDINGS.search(text):
        return True

    words = _words(text)
    if len(words) < 2:
        return False
    # "JONATHAN MAIO, WHITE ASH INDUSTRIES LLC": after a comma, only the form
    # itself ("Acme, Inc.", "Acme Co., Ltd.") leaves the name one party's.
    forms = CERTAIN_ENDINGS | AMBIGUOUS_ENDINGS
    head, comma, tail = text.rpartition(",")
    if comma and head and any(w not in forms for w in _words(tail)):
        return False

    last, before = words[-1], words[:-1]
    if last in CERTAIN_ENDINGS or last.endswith(_COMPOUND_ENDINGS):
        return True
    if last in AMBIGUOUS_ENDINGS:
        return before[-1] in {"&", "and"} or any(w in _BUSINESS_WORDS for w in before)
    return False


def company_name_note(source_name: str) -> dict[str, Any]:
    """Says the record type is OpenCheck's reading, on the entity statement."""
    return commenting(
        pointer("recordType"),
        f"{source_name} does not say whether this party is a person or a company. "
        "OpenCheck published it as an entity because its name ends in a "
        "company's legal form.",
    )


__all__ = ["AMBIGUOUS_ENDINGS", "CERTAIN_ENDINGS", "company_name_note", "names_a_company"]
