"""Federal corporations registered in Québec: the corporation number → NEQ
bridge (the federal (CBCA) companies ticket, 15 Dec 2026).

A federal corporation that does business in Québec holds a Québec enterprise
number (NEQ), but GLEIF files its LEI under **RA000072** with the Corporations
Canada number, and **no open source states which NEQ a corporation number
has**. The REQ's open data carries no federal number; Corporations Canada's
files and API carry no provincial registration (checked 15 Dec 2026).

So the bridge is OpenCheck's own match, made once per index build in
``scripts/build_req_quebec_index.py`` from the REQ index being built and the
``corporations-canada-index`` asset, and stored as the ``federal_bridge``
table. The gate (Stephen's decisions D1–D4 on the ticket):

1. **Candidates** are REQ enterprises whose regime now or at constitution is
   a federal act (``FEDERAL_REGIMES``), where some name the REQ holds —
   current or former, in either language — equals the corporation's name in
   either form after accents and punctuation are removed (``name_key``).
   Only when nothing matches that way is the comparison loosened to ignore
   legal forms (``loose_key``: Inc / Ltd / Ltée / Corporation …).
2. **Accepted, tier ``date``,** when exactly one candidate holds the
   corporation's date among its REQ dates: Corporations Canada's
   "anniversary date" is the incorporation, continuance or amalgamation date,
   and the REQ dates are the constitution date, its continuations and
   transformations, and the amalgamations it resulted from. When several
   candidates agree, the one still registered (``IM``) is taken.
3. **Accepted, tier ``postcode``,** when there is one candidate, no date
   agrees and the REQ head-office postcode equals the federal registered
   office's (an amalgamation the REQ has not recorded; dates a day apart).
4. **Rejected**: a name with nothing else agreeing (D2: no card at all —
   Nutrien's name led to Agrium's NEQ), and any ambiguity.
5. A NEQ claimed by more than one corporation keeps the claim of the best
   tier; on a tie, the one corporation still active; otherwise nobody gets
   it (a predecessor and the company it amalgamated into share a name).

Measured on 15 Dec 2026 against the 3,070 ISSUED RA000072 LEIs: 1,595 matched
on name and date and 55 on name and postcode; 22 name-only matches and 8
ambiguous ones were left out, and 1,390 had no Québec name at all (most are
not registered in Québec).

The card says the link is OpenCheck's, never the registers' (``bridge_sentence``).
"""

from __future__ import annotations

import logging
import re
import sqlite3
import time
import unicodedata
from collections import defaultdict
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

#: The REQ's ``REGIM_JURI`` codes for federal acts: the CBCA (104), the
#: Canada Corporations Act (108, 129), special acts of Parliament (101, 102,
#: 122), the Insurance Companies Act (105, 142), the Bank Act (106), the
#: Indian Act (124) and the Boards of Trade Act (132).
FEDERAL_REGIMES: frozenset[str] = frozenset({
    "101", "102", "104", "105", "106", "108", "122", "124", "129", "132", "142",
})

#: The words a legal form is spelled in, ignored by ``loose_key`` only.
_LEGAL_FORM_WORDS: frozenset[str] = frozenset({
    "INC", "INCORPORATED", "INCORPOREE", "LTD", "LIMITED", "LTEE", "LIMITEE",
    "CORP", "CORPORATION", "CIE", "COMPANY", "CO", "ULC", "LLC",
    "THE", "LA", "LE", "LES", "DU", "DE", "DES", "AND", "ET",
})

TIER_DATE = "date"
TIER_POSTCODE = "postcode"
_TIER_RANK = {TIER_DATE: 0, TIER_POSTCODE: 1}

#: What a REQ date is, by where it came from.
DATE_KIND_CONSTITUTION = "constitution"
_RELATED_KINDS = {"FO": "amalgamation", "FS": "amalgamation"}
_CHANGE_KINDS = {"CONTN": "continuation", "TRANS": "transformation"}

SCHEMA = """
DROP TABLE IF EXISTS federal_bridge;
CREATE TABLE federal_bridge (
  corp_id INTEGER PRIMARY KEY, neq TEXT NOT NULL, tier TEXT NOT NULL,
  federal_date TEXT, date_kind TEXT
);
"""


def name_key(text: str | None) -> str:
    """Accents, case and punctuation removed; ``&`` read as AND."""
    folded = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode()
    folded = folded.upper().replace("&", " AND ")
    return " ".join(re.sub(r"[^A-Z0-9 ]", " ", folded).split())


def loose_key(text: str | None) -> str:
    """``name_key`` without legal-form words and articles."""
    return " ".join(w for w in name_key(text).split() if w not in _LEGAL_FORM_WORDS)


def postcode(text: str | None) -> str | None:
    """The last Canadian postcode in an address, spaces removed."""
    found = re.findall(r"([A-Z]\d[A-Z])\s?(\d[A-Z]\d)", (text or "").upper())
    return found[-1][0] + found[-1][1] if found else None


def corporation_names(*forms: str | None) -> list[str]:
    """The names a corporation goes by: each form, and each half of a
    bilingual form written as one ("Access Industrial Mining inc. / Accès
    Industriel Minier inc.")."""
    out: list[str] = []
    for text in forms:
        text = " ".join(str(text or "").split())
        if not text:
            continue
        out.append(text)
        if "/" in text:
            out.extend(part.strip() for part in text.split("/") if part.strip())
    return out


def _req_side(con: sqlite3.Connection) -> tuple[
    dict[str, tuple[str | None, str | None]],
    dict[str, dict[str, str]],
    dict[str, set[str]],
    dict[str, set[str]],
]:
    """The REQ's federal enterprises: (status, postcode), their dates by kind,
    and two name indexes."""
    marks = ",".join("?" * len(FEDERAL_REGIMES))
    regimes = sorted(FEDERAL_REGIMES)
    enterprises: dict[str, tuple[str | None, str | None]] = {}
    dates: dict[str, dict[str, str]] = defaultdict(dict)
    for neq, status, constituted, address in con.execute(
        f"SELECT neq, status, constituted_on, address FROM company"
        f" WHERE regime IN ({marks}) OR regime_at_constitution IN ({marks})",
        regimes + regimes,
    ):
        enterprises[neq] = (status, postcode(address))
        if constituted:
            dates[neq][constituted] = DATE_KIND_CONSTITUTION
    for neq, kind, effective in con.execute("SELECT neq, kind, effective_on FROM change"):
        if neq in enterprises and effective:
            word = _CHANGE_KINDS.get(str(kind or "").upper(), "continuation")
            dates[neq].setdefault(effective, word)
    # Only the amalgamations an enterprise resulted from: ``related`` rows
    # filed under its own NEQ name its components.
    for neq, code, effective in con.execute("SELECT neq, code, effective_on FROM related"):
        if neq in enterprises and effective:
            kind = _RELATED_KINDS.get(str(code or "").upper())
            if kind:
                dates[neq].setdefault(effective, kind)
    strict: dict[str, set[str]] = defaultdict(set)
    loose: dict[str, set[str]] = defaultdict(set)
    for neq, name, other in con.execute("SELECT neq, name, other_language FROM name"):
        if neq not in enterprises:
            continue
        for text in (name, other):
            if text:
                strict[name_key(text)].add(neq)
                key = loose_key(text)
                if key:
                    loose[key].add(neq)
    return enterprises, dates, strict, loose


def match_corporation(
    names: list[str],
    federal_date: str | None,
    federal_postcode: str | None,
    enterprises: dict[str, tuple[str | None, str | None]],
    dates: dict[str, dict[str, str]],
    strict: dict[str, set[str]],
    loose: dict[str, set[str]],
) -> tuple[str, str, str | None] | None:
    """(neq, tier, date kind) for one federal corporation, or None."""
    candidates: set[str] = set()
    for text in names:
        candidates |= strict.get(name_key(text), set())
    if not candidates:
        for text in names:
            key = loose_key(text)
            if key:
                candidates |= loose.get(key, set())
    if not candidates:
        return None
    if federal_date:
        agree = sorted(n for n in candidates if federal_date in dates.get(n, {}))
        if len(agree) > 1:
            # Several agree: only the one still registered, if there is one.
            agree = [n for n in agree if enterprises[n][0] == "IM"]
            if len(agree) != 1:
                return None
        if len(agree) == 1:
            return agree[0], TIER_DATE, dates[agree[0]][federal_date]
    if len(candidates) == 1:
        neq = next(iter(candidates))
        if federal_postcode and enterprises[neq][1] == federal_postcode:
            return neq, TIER_POSTCODE, None
    return None


def build_bridge(con: sqlite3.Connection, corporations_canada: Path | str) -> dict[str, int]:
    """Write ``federal_bridge`` into the REQ index ``con`` from the
    Corporations Canada index at ``corporations_canada``. Returns counts."""
    t0 = time.time()
    enterprises, dates, strict, loose = _req_side(con)
    cc = sqlite3.connect(f"file:{Path(corporations_canada)}?mode=ro", uri=True)
    claims: dict[str, list[tuple[int, int, bool, str | None, str | None]]] = defaultdict(list)
    stats = {"federal_enterprises": len(enterprises), "corporations": 0, "claims": 0}
    try:
        for corp_id, name, other, anniversary, post, status in cc.execute(
            "SELECT id, name, name_other, anniversary, postal_code, status FROM corp"
        ):
            stats["corporations"] += 1
            names = corporation_names(name, other)
            if not names:
                continue
            found = match_corporation(
                names, anniversary or None, postcode(post), enterprises, dates, strict, loose
            )
            if found is None:
                continue
            neq, tier, kind = found
            stats["claims"] += 1
            claims[neq].append((
                _TIER_RANK[tier], int(corp_id), status == "Active",
                anniversary if tier == TIER_DATE else None, kind,
            ))
    finally:
        cc.close()

    rows: list[tuple[int, str, str, str | None, str | None]] = []
    conflicts = 0
    tier_names = {rank: tier for tier, rank in _TIER_RANK.items()}
    for neq, claimed in claims.items():
        best = min(c[0] for c in claimed)
        top = [c for c in claimed if c[0] == best]
        if len(top) > 1:
            top = [c for c in top if c[2]]
        if len(top) != 1:
            conflicts += 1
            continue
        rank, corp_id, _active, federal_date, kind = top[0]
        rows.append((corp_id, neq, tier_names[rank], federal_date, kind))
    con.executescript(SCHEMA)
    con.executemany("INSERT INTO federal_bridge VALUES (?,?,?,?,?)", rows)
    con.commit()
    stats["bridged"] = len(rows)
    stats["bridged_date"] = sum(1 for r in rows if r[2] == TIER_DATE)
    stats["bridged_postcode"] = sum(1 for r in rows if r[2] == TIER_POSTCODE)
    stats["neq_conflicts_dropped"] = conflicts
    logger.info("federal bridge: %s corporations bridged (%s on date, %s on postcode), %.0fs",
                f"{stats['bridged']:,}", f"{stats['bridged_date']:,}",
                f"{stats['bridged_postcode']:,}", time.time() - t0)
    return stats


def bridge_sentence(bridge: dict[str, Any], *, short: bool = False) -> str:
    """How OpenCheck linked the federal corporation to its Québec
    registration — said wherever the link is used, never as the registers'."""
    corp = bridge.get("corp_id")
    if bridge.get("tier") == TIER_DATE:
        kind = str(bridge.get("date_kind") or DATE_KIND_CONSTITUTION)
        word = "incorporation" if kind == DATE_KIND_CONSTITUTION else kind
        on = f"name and {word} date"
    else:
        on = "name and head-office postcode"
    if short:
        return f"linked by OpenCheck on {on}, not by either register"
    return (
        f"OpenCheck linked federal corporation {corp} (Corporations Canada) to Québec "
        f"enterprise number {bridge.get('neq')} because the {on} agree; neither the "
        "Registraire des entreprises nor Corporations Canada publishes the link."
    )
