"""Production locations on Open Supply Hub, from GLEIF's OS ID to LEI file
(the Open Supply Hub ticket, 8 Dec 2026).

GLEIF and Open Supply Hub publish a monthly file pairing an LEI with the
OS IDs of production locations: ``Site`` when the LEI is the location's own
legal entity, ``Parent`` when it is the location's parent company. The file
is held by ``gleif_mappings`` (kind ``osid-lei``); this module turns one
LEI's pairs into the ``production_locations`` lookup event, frozen with the
run so a saved report says what the file said on the day.

Rules that will be re-derived otherwise:

* **Context, never ownership.** A ``Parent`` pair says Open Supply Hub names
  the company as the location's parent company — not that it owns or
  operates the location. No BODS statement, no relationship, no identifier
  (an OS ID names a facility, not the entity), no signal, no verdict clause,
  no coverage count. ``risk``, ``verdict`` and ``narrative`` never import it.
* **Absence says nothing.** No table or no pair is no event: the file covers
  about 70,000 of Open Supply Hub's 2.5 million locations, so a company it
  does not name is not "without production locations".
* **The level comes from the file.** The live LEI record carries
  ``openSupplyHub[{osid, entityLevel}]`` with the level null (8 Dec 2026).
* **Facility details are not read.** Name, address, sector and Spotlight
  data come from Open Supply Hub's API, which needs a paid or granted key;
  each OS ID links to its public profile instead.
"""

from __future__ import annotations

import logging
from typing import Any

from . import gleif_mappings

log = logging.getLogger(__name__)

KIND = "osid-lei"
FACILITY_URL = "https://opensupplyhub.org/facilities/{os_id}"
OSH_URL = "https://opensupplyhub.org/"
GLEIF_FILE_PAGE = (
    "https://www.gleif.org/en/lei-data/lei-mapping/download-osid-to-lei-relationship-files"
)

#: The file's level → the payload's.
LEVELS = {"Site": "site", "Parent": "parent"}

#: Words, mirrored in ``frontend/src/lib/productionLocations.ts`` (parsed by
#: ``tests/test_production_locations.py``).
HEADING = "Production locations (Open Supply Hub)"
LEVEL_WORDS = {
    "site": "the location's own legal entity",
    "parent": "named as the location's parent company",
}
NOTE = (
    "Open Supply Hub and GLEIF link these locations to the LEI. A parent "
    "company link names this company as the location's parent on Open Supply "
    "Hub; it is not a statement of ownership. The locations' names, addresses "
    "and sectors are on Open Supply Hub."
)
ATTRIBUTION = "OS ID to LEI mapping by GLEIF and Open Supply Hub"


def _plural(n: int, word: str) -> str:
    return f"{n:,} {word}{'' if n == 1 else 's'}"


def summary(payload: dict[str, Any] | None) -> str | None:
    """One sentence about the payload, or None for no payload."""
    if not payload or not payload.get("total"):
        return None
    total = int(payload["total"])
    site = int(payload.get("site") or 0)
    parent = int(payload.get("parent") or 0)
    head = f"Open Supply Hub links {_plural(total, 'production location')} to this LEI"
    if site and parent:
        return (
            f"{head}: {site:,} as {LEVEL_WORDS['site']}, {parent:,} where the "
            "company is named as the parent company."
        )
    if parent:
        return f"{head}, naming the company as the parent company of {'it' if total == 1 else 'each'}."
    return f"{head}, as {LEVEL_WORDS['site']}."


def build_payload(lei: str | None) -> dict[str, Any] | None:
    """The ``production_locations`` event for ``lei``, or None when there is
    no usable table or the file names no location for it. Blocking (one
    indexed SQLite read); never raises."""
    if not lei:
        return None
    try:
        pairs = gleif_mappings.pairs_with_detail(KIND, lei)
    except Exception as exc:  # noqa: BLE001 — never fails a lookup
        log.warning("production_locations: read failed for %s: %s", lei, exc)
        return None
    if not pairs:
        return None
    locations = [
        {"os_id": os_id, "level": LEVELS[level], "url": FACILITY_URL.format(os_id=os_id)}
        for os_id, level in pairs
        if level in LEVELS
    ]
    if not locations:
        return None
    # Own locations first, then parent links; each in OS ID order.
    locations.sort(key=lambda loc: (loc["level"] != "site", loc["os_id"]))
    meta = gleif_mappings.read_meta(KIND)
    uploaded = meta.get("uploaded_at") or ""
    payload: dict[str, Any] = {
        "status": "found",
        "total": len(locations),
        "site": sum(1 for loc in locations if loc["level"] == "site"),
        "parent": sum(1 for loc in locations if loc["level"] == "parent"),
        "locations": locations,
        "file_name": meta.get("file_name") or None,
        "as_of": uploaded[:10] or None,
        "source_url": GLEIF_FILE_PAGE,
    }
    payload["summary"] = summary(payload)
    return payload


__all__ = [
    "ATTRIBUTION",
    "FACILITY_URL",
    "HEADING",
    "LEVEL_WORDS",
    "NOTE",
    "build_payload",
    "summary",
]
