"""``GET /field-sources`` — which OpenCheck source supplies which field, per jurisdiction.

The field-sources ticket (1 Dec 2026). Pure and cacheable, like
``/knowability``: it reads the adapter registry, the health probes and the
timeline emitters, never a source. An unknown code is answered with its empty
table, never a 404 — "no OpenCheck source reads XX" is itself the fact.
"""

from __future__ import annotations

from fastapi import APIRouter, Query, Request, Response
from pydantic import BaseModel

from ..field_sources import (
    FieldRow,
    FieldSourceTable,
    covered_codes,
    everywhere,
    field_sources,
    place_names,
)
from ..ratelimit import default_tier, limiter

router = APIRouter(tags=["knowability"])

_MAX_CODES = 40


class FieldSourcesResponse(BaseModel):
    #: One table per code asked for, in the order asked.
    jurisdictions: list[FieldSourceTable]
    #: The sources that supply a field in every jurisdiction (GLEIF,
    #: OpenCorporates, OpenAleph, Wikidata, MEIP), listed once rather than in
    #: every table.
    everywhere: list[FieldRow]
    #: Every code with at least one source placed in it, so a client can tell
    #: "no OpenCheck source reads this country" from "not asked for".
    covered_codes: list[str]
    #: Each covered code in words ("New York, United States"), for a picker.
    place_names: dict[str, str]


@router.get("/field-sources", response_model=FieldSourcesResponse)
@limiter.limit(default_tier)
async def get_field_sources(
    request: Request,
    response: Response,
    jurisdictions: str = Query(
        ...,
        description="Comma-separated ISO 3166-1 alpha-2 codes (US-NY style subdivisions accepted).",
        min_length=2,
        max_length=_MAX_CODES * 6,
    ),
) -> FieldSourcesResponse:
    codes = [c.strip().upper() for c in jurisdictions.split(",") if c.strip()][:_MAX_CODES]
    response.headers["Cache-Control"] = "public, max-age=3600"
    return FieldSourcesResponse(
        jurisdictions=[field_sources(c) for c in codes],
        everywhere=everywhere(),
        covered_codes=covered_codes(),
        place_names=place_names(covered_codes()),
    )
