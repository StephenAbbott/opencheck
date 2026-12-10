

def _bh_acme_data(r: dict, local_id: str, ctx: _LookupCtx) -> SourceHit:
    """Acme Company Data (written by scripts/new_source.py)."""
    from ..sources.acme_data import finding_of, identifiers_of, summary_of

    c = r.get("company") or {}
    return _hit(
        "acme_data", local_id,
        name=c.get("name") or ctx.legal_name or "",
        summary=summary_of(c),
        finding=finding_of(r),
        identifiers=identifiers_of(c),
        raw=c,
    )
