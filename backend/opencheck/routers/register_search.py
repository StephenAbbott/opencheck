"""``/search/registers`` — a name search on the national registers alone,
for companies with no LEI. See :mod:`opencheck.register_search`."""

from __future__ import annotations

import json
from typing import Any

from fastapi import APIRouter, Query, Request, Response
from sse_starlette.sse import EventSourceResponse

from .. import register_search
from ..ratelimit import default_tier, limiter

router = APIRouter()


@router.get("/search/registers")
@limiter.limit(default_tier)
async def search_registers(
    request: Request,
    response: Response,
    q: str = Query(..., min_length=2, max_length=200, description="The company name."),
    limit: int = Query(
        register_search.DEFAULT_LIMIT,
        ge=1,
        le=register_search.MAX_LIMIT,
        description="How many rows to return; the answer says when there were more.",
    ),
) -> dict[str, Any]:
    """Companies on the national registers whose name matches ``q``, each
    with the ``scheme`` and ``id`` ``/lookup-register`` takes, its status
    as the register words it, and the LEI GLEIF holds for that number when
    it holds one (``lei_checked`` false: the number was not checked)."""
    return await register_search.search(q, limit=limit)


@router.get("/search/registers/stream")
@limiter.limit(default_tier)
async def search_registers_stream(
    request: Request,
    q: str = Query(..., min_length=2, max_length=200, description="The company name."),
) -> EventSourceResponse:
    """``/search/registers`` as SSE: ``started``, one ``rows`` event per
    register as it answers, then ``done``."""

    async def events():
        async for event, payload in register_search.stream(q):
            yield {"event": event, "data": json.dumps(payload)}

    return EventSourceResponse(events())
