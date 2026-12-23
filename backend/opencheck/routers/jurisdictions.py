"""``GET /jurisdictions`` — the data behind the site's Knowability pages.

The list, as JSON or CSV, and one country by its code or its page's address.
The public subset only (``knowability_pages``): ``GET /knowability`` keeps the
full statement a report carries. Reads a local table, never a source.
"""

from __future__ import annotations

from datetime import date
from typing import Literal

from fastapi import APIRouter, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel

from ..knowability import GENERATED_AT
from ..knowability_pages import CountryPage, CountryRow, country_page, country_rows, render_csv
from ..ratelimit import default_tier, limiter

router = APIRouter(tags=["knowability"])

_CACHE = "public, max-age=3600"


class JurisdictionsResponse(BaseModel):
    jurisdictions: list[CountryRow]
    #: When the table was last synced.
    generated_at: str | None


@router.get("/jurisdictions", response_model=JurisdictionsResponse)
@limiter.limit(default_tier)
async def list_jurisdictions(
    request: Request,
    response: Response,
    format: Literal["json", "csv"] = Query("json", description="`json`, or `csv` for a file to download."),
) -> JurisdictionsResponse | Response:
    if format == "csv":
        return Response(
            render_csv(date.today()),
            media_type="text/csv; charset=utf-8",
            headers={
                "Cache-Control": _CACHE,
                "Content-Disposition": 'attachment; filename="opencheck-knowability.csv"',
            },
        )
    response.headers["Cache-Control"] = _CACHE
    return JurisdictionsResponse(jurisdictions=country_rows(date.today()), generated_at=GENERATED_AT)


@router.get("/jurisdictions/{key}", response_model=CountryPage)
@limiter.limit(default_tier)
async def get_jurisdiction_page(
    request: Request,
    response: Response,
    key: str = Path(description="A two-letter country code, or the name in the page's address (`cyprus`)."),
) -> CountryPage:
    page = country_page(key, date.today())
    if page is None:
        raise HTTPException(status_code=404, detail="No country in the table has that code or address.")
    response.headers["Cache-Control"] = _CACHE
    return page
