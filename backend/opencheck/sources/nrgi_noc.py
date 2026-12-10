"""NRGI National Oil Company Database — finances and transfers to government, ESG.

The Natural Resource Governance Institute publishes comparable figures for 71
national oil companies, 2011–2025: revenue, net income, assets and
liabilities, production, reserves, employees, what each paid its government
(royalties, income tax, dividends, bonuses, profit petroleum) and whether its
reports were audited. One keyless CSV of the whole database is published at
``https://www.nationaloilcompanydata.org/api/export``.

A **committed, LEI-keyed** ESG source, the ``eiti_soe`` arrangement for the
file and the ``estma`` one for the join:

* ``scripts/build_nrgi_noc.py`` keeps the indicators the card shows, per
  company and year, in ``opencheck/data/nrgi_noc.json.gz`` (~50 KB). NRGI
  publishes about once a year, so the extract is rebuilt by hand.
* The file names companies by a short name (``Equinor``, ``Qatar Energy``)
  and carries no LEI or register number. The join to GLEIF is the reviewed
  crosswalk ``opencheck/data/nrgi_noc_lei_crosswalk.csv``; only rows marked
  ``accepted`` are read (``review`` rows wait for Stephen; ``no_lei`` rows
  found none).

What is asserted
----------------
Nothing. NRGI publishes no identifier, so the hit carries none, and the LEI
rides on the entity statement as an ``identifying`` annotation with the
match's basis (the ``estma`` precedent).

What is never said
------------------
* **No state owner and no ownership share.** NRGI lists a company because it
  is a national oil company; it publishes no shareholding. Reading a state
  owner into inclusion in the list would invent a relationship, so the
  mapper draws none and no signal is raised.
* **NRGI's figures are never added to EITI's or ESTMA's** — different
  reports, currencies and periods. The USD figures are NRGI's, mostly
  converted from the reporting currency with World Bank exchange rates, and
  some are NRGI's own derivations (net income is its net income from all
  revenues less income tax), so they can differ from the company's accounts.

Licence: CC BY-SA 4.0 (share-alike). NRGI says the data is not intended for
use in investment decisions; the card says so.
"""

from __future__ import annotations

import asyncio
import csv
import gzip
import json
import logging
from collections import defaultdict
from pathlib import Path
from typing import Any

from .. import provenance
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.nrgi_noc import NrgiNocBundle

logger = logging.getLogger(__name__)

#: ``meta.schema_version`` the reader accepts (written by the builder).
EXTRACT_SCHEMA_VERSION = "1"

HOMEPAGE = "https://www.nationaloilcompanydata.org/"
DATASET_URL = "https://www.nationaloilcompanydata.org/api/export"
TERMS_URL = "https://www.nationaloilcompanydata.org/legal/terms-of-use"
LICENCE = "CC-BY-SA-4.0"
LICENCE_URL = "https://creativecommons.org/licenses/by-sa/4.0/"
#: NRGI's own citation, as its terms ask.
CITATION = "Natural Resource Governance Institute, National Oil Company Database"
#: NRGI's terms, in short; shown on the card.
NOT_FOR_INVESTMENT = "NRGI says the data is not intended for use in investment decisions."

_DATA = Path(__file__).resolve().parent.parent / "data"
EXTRACT_PATH = _DATA / "nrgi_noc.json.gz"
CROSSWALK_PATH = _DATA / "nrgi_noc_lei_crosswalk.csv"

#: What each crosswalk ``method`` means, in words a reader can weigh.
MATCH_BASIS: dict[str, str] = {
    "reviewed": (
        "OpenCheck matched NRGI's company name to this LEI record by hand, "
        "checking the country and GLEIF's legal and other names"
    ),
}


_CROSSWALK: dict[str, list[dict[str, str]]] | None = None
_EXTRACT: dict[str, Any] | None = None


def _load_crosswalk() -> dict[str, list[dict[str, str]]]:
    """LEI → the accepted crosswalk rows naming it (cached)."""
    global _CROSSWALK
    if _CROSSWALK is None:
        by_lei: dict[str, list[dict[str, str]]] = defaultdict(list)
        try:
            with open(CROSSWALK_PATH, encoding="utf-8", newline="") as fh:
                for row in csv.DictReader(fh):
                    lei = (row.get("lei") or "").strip().upper()
                    if row.get("decision") == "accepted" and len(lei) == 20:
                        by_lei[lei].append(row)
        except OSError as exc:  # pragma: no cover - the file is committed
            logger.warning("nrgi_noc: crosswalk unavailable: %s", exc)
        _CROSSWALK = dict(by_lei)
    return _CROSSWALK


def companies_for_lei(lei: str) -> list[str]:
    """NRGI company names the reviewed crosswalk ties to an LEI (may be empty)."""
    return [r["nrgi_company"] for r in _load_crosswalk().get((lei or "").strip().upper(), [])]


def load_extract() -> dict[str, Any]:
    """The committed extract, or ``{}`` when absent or of another schema."""
    global _EXTRACT
    if _EXTRACT is None:
        try:
            with gzip.open(EXTRACT_PATH, "rt", encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, ValueError) as exc:  # pragma: no cover - committed
            logger.warning("nrgi_noc: extract unavailable: %s", exc)
            data = {}
        if (data.get("meta") or {}).get("schema_version") != EXTRACT_SCHEMA_VERSION:
            data = {}
        _EXTRACT = data
    return _EXTRACT


def extract_available() -> bool:
    return bool(load_extract().get("companies"))


def declare_snapshot(meta: dict[str, Any]) -> None:
    """A read of the committed extract is a snapshot. NRGI's edition is a month
    ("December 2025"), not a day, so it is said in the detail and never
    completed into a ``source_as_of``; ``built_at`` is OpenCheck's clock."""
    edition = meta.get("edition")
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=None,
        detail=(
            f"NRGI National Oil Company Database, {edition} edition"
            if edition else "NRGI National Oil Company Database"
        ),
    )


def _reset_for_tests() -> None:
    global _CROSSWALK, _EXTRACT
    _CROSSWALK = None
    _EXTRACT = None


class NrgiNocAdapter(SourceAdapter):
    """NRGI's National Oil Company Database (committed extract) — ESG."""

    id = "nrgi_noc"
    supplies = frozenset({"identity"})
    #: LEI-keyed, dispatched in routers/lookup.py beside the other LEI-keyed
    #: ESG sources (estma, eiti_soe), not by RA code.
    lookup_timeout_s = 10.0

    @property
    def info(self) -> SourceInfo:
        meta = load_extract().get("meta") or {}
        n = len(_load_crosswalk())
        return SourceInfo(
            id=self.id,
            name="NRGI National Oil Company Database",
            homepage=HOMEPAGE,
            description=(
                "Comparable figures for 71 national oil companies, 2011–2025, "
                "from the Natural Resource Governance Institute: revenue, net "
                "income, assets, production, reserves, employees, transfers to "
                "government (royalties, income tax, dividends, bonuses, profit "
                "petroleum) and whether the reports were audited. The database "
                f"names companies by a short name and carries no LEI; OpenCheck "
                f"links {n} of them to LEIs through a hand-reviewed crosswalk. "
                "It publishes no ownership, and OpenCheck reads none into it."
                + (f" Edition: {meta['edition']}." if meta.get("edition") else "")
            ),
            license=LICENCE,
            attribution=(
                f"Source: {CITATION} (nationaloilcompanydata.org), licensed under "
                "CC BY-SA 4.0. " + NOT_FOR_INVESTMENT
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=extract_available(),
            category="esg",
            # No country, like every ESG source: knowability reads
            # SourceInfo.country as a register OpenCheck reads for owners.
            country=None,
        )

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        # LEI-keyed source; free-text search intentionally empty.
        return []

    def covers_lei(self, lei: str) -> bool:
        """Whether the crosswalk names this LEI and the extract is present.

        Absence means OpenCheck could not tie the LEI to a company in NRGI's
        database, not that the company is not a national oil company."""
        return bool(companies_for_lei(lei)) and extract_available()

    async def fetch_by_lei(self, lei: str) -> dict[str, Any] | None:
        lei_norm = (lei or "").strip().upper()
        if not companies_for_lei(lei_norm):
            return None
        bundle = await asyncio.to_thread(self._build, lei_norm)
        return None if bundle.get("is_stub") else bundle

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        """Fetch by LEI hit id (deepen / retry path)."""
        return await asyncio.to_thread(self._build, (hit_id or "").strip().upper())

    def _build(self, lei: str) -> dict[str, Any]:
        rows = _load_crosswalk().get(lei, [])
        data = load_extract()
        meta = data.get("meta") or {}
        stub = {"source_id": self.id, "hit_id": lei, "is_stub": True}
        if not rows or not data.get("companies"):
            return stub
        declare_snapshot(meta)
        companies: list[dict[str, Any]] = []
        for row in rows:
            company = (data["companies"] or {}).get(row["nrgi_company"])
            if company is None or not company.get("years"):
                continue
            companies.append(
                {
                    **company,
                    "nrgi_id": row.get("nrgi_id") or "",
                    "match": {
                        "method": row.get("method") or "",
                        "basis": MATCH_BASIS.get(row.get("method") or "", "a match made by OpenCheck"),
                        "gleif_name": row.get("gleif_name") or "",
                        "note": row.get("note") or "",
                    },
                }
            )
        if not companies:
            return stub
        companies.sort(key=lambda c: -int(c["years"][0]["year"]))
        years = sorted({y["year"] for c in companies for y in c["years"]}, reverse=True)
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "hit_id": lei,
            "lei": lei,
            "is_stub": False,
            "gleif_legal_name": companies[0]["match"]["gleif_name"],
            "companies": companies,
            "latest_year": years[0] if years else None,
            # NRGI publishes no identifier: nothing is asserted.
            "identifiers": {},
            "edition": meta.get("edition"),
            "built_at": meta.get("built_at"),
            "dataset_url": DATASET_URL,
            "homepage": HOMEPAGE,
            "terms_url": TERMS_URL,
            "citation": CITATION,
            "not_for_investment": NOT_FOR_INVESTMENT,
            "licence": LICENCE,
            "licence_url": LICENCE_URL,
        }
        validate_raw(self.id, NrgiNocBundle, bundle)
        return bundle
