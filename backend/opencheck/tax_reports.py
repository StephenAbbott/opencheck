"""Links to public country-by-country tax reports on Taxplorer
(the Taxplorer ticket, 22 Dec 2026).

Taxplorer collects the public country-by-country reports of about 2,400
multinational groups. Its data names each group's parent company and that
company's country, and carries no LEI, ISIN or register number. OpenCheck
matched those names to LEI records and keeps the reviewed result in
``data/taxplorer_lei_crosswalk.csv``; this module turns one LEI's accepted
rows into the ``tax_reports`` lookup event, frozen with the run.

Rules that will be re-derived otherwise:

* **Links, never figures.** The data is CC BY-NC-ND 4.0 and Taxplorer's terms
  ask for permission before a substantial part is republished, free or not. So
  no revenue, profit, tax, employee count or reporting year is stored here,
  sent in the event or shown. Adding one needs Taxplorer's written permission.
* **OpenCheck's match, and it says so.** The match is on the parent's legal
  name and its country. No identifier rides on it, and nothing reads it as
  corroboration.
* **Not a source.** No ``REGISTRY`` entry: a non-commercial licence there
  would label a company's whole export non-commercial, though no Taxplorer
  data is in it. No BODS statement, no relationship, no signal, no verdict
  clause, no coverage count.
* **Absence says nothing.** No accepted row is no event. The group may publish
  a report that Taxplorer does not hold, or that was not matched.
"""

from __future__ import annotations

import csv
import logging
from collections import defaultdict
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

CROSSWALK_PATH = Path(__file__).resolve().parent / "data" / "taxplorer_lei_crosswalk.csv"
TAXPLORER_URL = "https://www.taxplorer.eu/"
COMPANY_URL = "https://www.taxplorer.eu/company/{slug}/"

#: The day the crosswalk was matched against Taxplorer's data and GLEIF's.
MATCHED_ON = "2026-12-22"

#: Words, mirrored in ``frontend/src/lib/taxReports.ts`` (parsed by
#: ``tests/test_tax_reports.py``).
HEADING = "Country-by-country tax reports (Taxplorer)"
MATCH_BASIS = "legal name and country"
NOTE = (
    "Taxplorer publishes no LEI. OpenCheck matched the parent company's legal "
    "name and country to this LEI record, so check that the page is about the "
    "right group. The figures are on Taxplorer and are not copied here. A "
    "parent company named there is not a statement of ownership."
)
ATTRIBUTION = "Public country-by-country reports collected by Taxplorer"

_CROSSWALK: dict[str, list[dict[str, str]]] | None = None


def _load_crosswalk() -> dict[str, list[dict[str, str]]]:
    """LEI → the accepted crosswalk rows naming it (cached)."""
    global _CROSSWALK
    if _CROSSWALK is None:
        by_lei: dict[str, list[dict[str, str]]] = defaultdict(list)
        try:
            with open(CROSSWALK_PATH, encoding="utf-8", newline="") as fh:
                for row in csv.DictReader(fh):
                    if row["decision"] == "accepted":
                        by_lei[row["lei"]].append(row)
        except OSError as exc:  # pragma: no cover - the file is committed
            log.warning("tax_reports: crosswalk unavailable: %s", exc)
        _CROSSWALK = dict(by_lei)
    return _CROSSWALK


def summary(payload: dict[str, Any] | None) -> str | None:
    """One sentence about the payload, or None for no payload."""
    reports = (payload or {}).get("reports") or []
    if not reports:
        return None
    if len(reports) == 1:
        # Name the group: Taxplorer's can be one part of the company's own
        # (TRATON, whose parent is Volkswagen AG), never "this group".
        return (
            "Taxplorer has a page on the public country-by-country tax report of "
            f"{reports[0]['group']} and names {reports[0]['parent']} as that "
            "group's parent company."
        )
    return (
        f"Taxplorer has pages on the public country-by-country tax reports of "
        f"{len(reports)} groups and names {reports[0]['parent']} as the parent "
        "company of each."
    )


def build_payload(lei: str | None) -> dict[str, Any] | None:
    """The ``tax_reports`` event for ``lei``, or None when no accepted match
    names it. Reads one committed file, once; no network."""
    rows = _load_crosswalk().get((lei or "").strip().upper())
    if not rows:
        return None
    payload: dict[str, Any] = {
        "status": "found",
        "reports": [
            {
                "group": row["taxplorer_group"],
                "parent": row["taxplorer_parent"],
                "url": COMPANY_URL.format(slug=row["slug"]),
            }
            for row in rows
        ],
        "match_basis": MATCH_BASIS,
        "matched_on": MATCHED_ON,
        "source_url": TAXPLORER_URL,
    }
    payload["summary"] = summary(payload)
    return payload


__all__ = [
    "ATTRIBUTION",
    "COMPANY_URL",
    "HEADING",
    "MATCHED_ON",
    "MATCH_BASIS",
    "NOTE",
    "build_payload",
    "summary",
]
