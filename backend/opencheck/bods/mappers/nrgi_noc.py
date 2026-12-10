"""NRGI National Oil Company Database → BODS v0.4.

One entity statement per NRGI company the crosswalk ties to the LEI, and
nothing else. NRGI lists a company because it is a national oil company and
publishes no shareholding, so **no state owner and no relationship is drawn**:
reading one into inclusion in the list would invent it. Figures and transfers
to government are activity, not ownership or control (the ``eiti`` and
``estma`` precedent); they stay on the Climate & ESG card.

Identifier corroboration: NRGI publishes no identifier. The LEI is OpenCheck's
reviewed name match and rides as an ``identifying`` annotation. No
``jurisdiction``: NRGI's country is the country the company serves, which the
database does not say is its place of incorporation.
"""

from __future__ import annotations

from typing import Any, Iterable

from ..annotations import annotate, commenting, identifying, pointer
from ..statements import content_addressed, make_entity_statement

NRGI_HOMEPAGE = "https://www.nationaloilcompanydata.org/"


def nrgi_year_span(years: list[str]) -> str:
    ys = sorted({y for y in years if y})
    if not ys:
        return ""
    return ys[0] if len(ys) == 1 else f"{ys[0]}–{ys[-1]}"


@content_addressed
def map_nrgi_noc(bundle: dict[str, Any]) -> Iterable[dict[str, Any]]:
    if not bundle or bundle.get("is_stub"):
        return
    lei = str(bundle.get("lei") or "").strip().upper()
    for company in bundle.get("companies") or []:
        name = str(company.get("name") or "").strip()
        if not name:
            continue
        span = nrgi_year_span([y.get("year") or "" for y in company.get("years") or []])
        country = str(company.get("country") or "").strip()
        details = "National oil company in NRGI's National Oil Company Database"
        if country:
            details += f" ({country})"
        if span:
            details += f"; figures for {span}"
        stmt = make_entity_statement(
            source_id="nrgi_noc",
            local_id=str(company.get("nrgi_id") or name),
            name=name,
            identifiers=[],
            entity_details=details,
            source_url=bundle.get("homepage") or NRGI_HOMEPAGE,
        )
        annotate(
            stmt,
            commenting(
                pointer("recordDetails"),
                (
                    "NRGI includes this company as a national oil company but publishes "
                    "no ownership or state shareholding, so no owner is drawn from it."
                ),
            ),
        )
        if lei:
            match = company.get("match") or {}
            link = identifying(
                pointer("recordDetails"),
                (
                    f"OpenCheck links this NRGI company to LEI {lei}: "
                    f"{match.get('basis') or 'a match made by OpenCheck'}. NRGI's database "
                    "carries no LEI or register number, so the LEI is OpenCheck's match, "
                    "not an identifier the database asserts."
                ),
            )
            link["url"] = f"https://search.gleif.org/#/record/{lei}"
            annotate(stmt, link)
        yield stmt
