"""Public contracts and extractives, gathered for the profile band — context.

AMLA's draft Guidelines on risk factors (consultation of 18 Dec 2026), para
23(b): a customer in a sector "particularly vulnerable to bribery, corruption
or ML/TF risk", naming public procurement and the extractive industries.
OpenCheck already reads procurement and extractives sources, and each writes
its own finding sentence on its source row; this module gathers the ones that
hold the company into ``subject_profile.sector_exposure`` so the band says it
once, near the top. It makes no source call and composes no new claim.

Traps the 18 Dec 2026 exploration found, and how each is kept out:

- **A buyer is not a contractor.** Every procurement source counts the
  company as the *supplier*, except TED, which also counts notices where the
  company is the contracting entity. TED counts only with ``confirmed_wins``.
  Each source is read by its own supplier count (:data:`_SUPPLIER_COUNTS`), so
  a card that says "No Dominican public contracts published" (DGCP's standing
  supplier registration) is not listed.
- **Global Energy Monitor is not all extractives.** The Global Energy
  Ownership Tracker pulls together eleven GEM trackers (plants, pipelines,
  LNG terminals, steel, cement, chemicals, and two kinds of mine). Only the
  mines count: ``coal_mine`` and ``iron_mine`` with live projects (Stephen,
  18 Dec 2026). Oil and gas extraction is not among the eleven.
- **Old data.** Each entry carries the source's own finding sentence, which
  states its years (EITI's 2012–2015, NRGI's last year), so a line never
  reads as current.
- **Dependence on public contracts** (the second half of 23(b)) needs
  turnover: never said.
- **Absence.** No entry is never "no public contracts": the band shows a row
  only when there is one, and coverage is uneven by country.
"""

from __future__ import annotations

from typing import Any, Iterable

from .sources import source_display_name

#: Procurement sources, each with the path to its count of the company *as
#: supplier* in the fetch bundle the hit carries as ``raw``.
_SUPPLIER_COUNTS: dict[str, tuple[str, ...]] = {
    "austender": ("supplier", "contracts"),
    "chilecompra": ("supplier", "orders"),
    "find_tender_uk": ("supplier", "awards"),
    "compras_gov_br": ("supplier", "awards"),
    "bg_ppa": ("supplier", "contracts"),
    "seao_quebec": ("supplier", "awards"),
    "dgcp_dominican": ("totals", "contracts"),
    "kimdis_greece": ("supplier", "contracts"),
    "mtender_moldova": ("supplier", "awards"),
    "prozorro_ukraine": ("supplier", "contracts"),
    # Notices where the company is the buyer do not count.
    "ted_eu": ("confirmed_wins",),
}

#: Extractives sources: a hit means the company reports to, or is held by,
#: an extractive-industries dataset. Global Energy Monitor is handled apart.
EXTRACTIVES_SOURCES: tuple[str, ...] = (
    "eiti",
    "eiti_assessment",
    "eiti_soe",
    "eiti_bo",
    "eiti_zambia",
    "estma",
    "nrgi_noc",
)

#: The GEOT trackers that are extraction, and their words.
GEM_EXTRACTION_TRACKERS: dict[str, tuple[str, str]] = {
    "coal_mine": ("live coal mine project", "live coal mine projects"),
    "iron_mine": ("live iron ore mine project", "live iron ore mine projects"),
}
_GEM_SOURCE = "climatetrace"


def _count(raw: dict[str, Any], path: tuple[str, ...]) -> int:
    node: Any = raw
    for key in path:
        if not isinstance(node, dict):
            return 0
        node = node.get(key)
    try:
        return int(node or 0)
    except (TypeError, ValueError):
        return 0


def _hit_dict(hit: Any) -> dict[str, Any]:
    """The fields read here, from a ``SourceHit`` or its dict (no full dump:
    a hit's ``raw`` can be large)."""
    if isinstance(hit, dict):
        return hit
    return {k: getattr(hit, k, None) for k in ("source_id", "finding", "raw", "is_stub")}


def _usable(h: dict[str, Any]) -> bool:
    raw = h.get("raw") or {}
    return not h.get("is_stub") and not raw.get("is_stub") and not raw.get("not_found")


def _gem_mines(raw: dict[str, Any]) -> str | None:
    projects = raw.get("projects") or {}
    trackers = projects.get("trackers") if isinstance(projects, dict) else None
    if not isinstance(trackers, dict):
        return None
    clauses: list[str] = []
    for key, (one, many) in GEM_EXTRACTION_TRACKERS.items():
        row = trackers.get(key)
        try:
            live = int((row or [0])[0] or 0)
        except (TypeError, ValueError, IndexError):
            live = 0
        if live > 0:
            clauses.append(f"{live} {one if live == 1 else many}")
    if not clauses:
        return None
    release = ((projects.get("meta") or {}).get("release") or "").strip()
    tail = f" in the Global Energy Ownership Tracker ({release} release)" if release else (
        " in the Global Energy Ownership Tracker"
    )
    return " and ".join(clauses) + tail + "."


def sector_exposure(hits: Iterable[Any]) -> dict[str, list[dict[str, str]]] | None:
    """``{"public_contracts": [...], "extractives": [...]}`` or ``None``.

    Each entry is ``{"source_id", "source_name", "finding"}``; the finding is
    the source's own sentence, except Global Energy Monitor's, which names
    only its mine projects. ``None`` when neither list has an entry.
    """
    contracts: list[dict[str, str]] = []
    extractives: list[dict[str, str]] = []
    seen: set[str] = set()
    for hit in hits:
        h = _hit_dict(hit)
        sid = str(h.get("source_id") or "")
        if not sid or sid in seen or not _usable(h):
            continue
        raw = h.get("raw") or {}
        finding = str(h.get("finding") or "").strip()
        if sid in _SUPPLIER_COUNTS:
            if _count(raw, _SUPPLIER_COUNTS[sid]) > 0 and finding:
                seen.add(sid)
                contracts.append({"source_id": sid, "source_name": source_display_name(sid), "finding": finding})
        elif sid in EXTRACTIVES_SOURCES:
            if finding:
                seen.add(sid)
                extractives.append({"source_id": sid, "source_name": source_display_name(sid), "finding": finding})
        elif sid == _GEM_SOURCE:
            mines = _gem_mines(raw)
            if mines:
                seen.add(sid)
                extractives.append({"source_id": sid, "source_name": source_display_name(sid), "finding": mines})
    if not contracts and not extractives:
        return None
    return {"public_contracts": contracts, "extractives": extractives}


#: When Article 67 of the EU AML Regulation starts to apply, as written.
ARTICLE_67_FROM = "10 July 2027"


def eu_contract_note(jurisdiction: str | None, hits: Iterable[Any]) -> dict[str, Any] | None:
    """For a company from outside the EU that has won EU public contracts:
    what Article 67 of the EU AML Regulation (2024/1624) will ask of it.

    A legal entity created outside the Union that is "awarded a public contract
    for goods or services, or concessions by a contracting authority in the
    Union" must send its beneficial ownership information to that member
    state's central register before it signs (67(1)(d), 67(3)(c)). Past wins
    say the company sells to EU buyers, never that it has a duty now or has
    missed one. ``None`` for an EU or EEA company (the text has EEA relevance),
    for one whose country is not known, and without a confirmed win on TED."""
    from .knowability import _EU_EEA

    country = str(jurisdiction or "").strip().upper().split("-")[0]
    if len(country) != 2 or country in _EU_EEA:
        return None
    for hit in hits:
        h = _hit_dict(hit)
        if h.get("source_id") != "ted_eu" or not _usable(h):
            continue
        wins = _count(h.get("raw") or {}, _SUPPLIER_COUNTS["ted_eu"])
        if wins <= 0:
            continue
        won = "1 EU public contract notice names" if wins == 1 else f"{wins} EU public contract notices name"
        return {
            "source_id": "ted_eu", "source_name": source_display_name("ted_eu"), "wins": wins,
            "article": "67", "applies_from": "2027-07-10",
            "text": (
                f"{won} this company as a winner, and it is registered outside the EU. From "
                f"{ARTICLE_67_FROM}, Article 67 of the EU AML Regulation has a company from outside the EU "
                "register its beneficial owners in the member state before it signs a public contract for "
                "goods or services, or a concession. OpenCheck cannot see whether it has registered."
            ),
        }
    return None


__all__ = ["eu_contract_note", "EXTRACTIVES_SOURCES", "GEM_EXTRACTION_TRACKERS", "sector_exposure"]
