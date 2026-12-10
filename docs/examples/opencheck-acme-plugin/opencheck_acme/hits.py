"""The card a lookup shows for Acme Registry Data."""

from __future__ import annotations

from typing import Any

from opencheck.sources.base import SearchKind, SourceHit

from .adapter import SOURCE_ID, finding_of, identifiers_of, summary_of


def build_hit(result: dict[str, Any], local_id: str, ctx: Any) -> SourceHit | None:
    """``(fetch result, "<country>:<number>", lookup context) -> SourceHit``.

    None when there is no record: the source is then listed as "answered
    with no record". ``ctx.legal_name`` is GLEIF's name, a fallback only.
    """
    company = result.get("company") or {}
    if result.get("is_stub") or not company:
        return None
    return SourceHit(
        source_id=SOURCE_ID,
        hit_id=local_id,
        kind=SearchKind.ENTITY,
        name=str(company.get("name") or getattr(ctx, "legal_name", "") or ""),
        summary=summary_of(company),
        finding=finding_of(result),
        identifiers=identifiers_of(company),
        raw=result,
        # SourceHit says is_stub unless told otherwise: a read record is not.
        is_stub=False,
    )
