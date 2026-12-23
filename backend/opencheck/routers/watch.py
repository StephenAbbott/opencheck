"""Routes for the watchlist (Phase 215): ``/watch``.

A list is a capability: whoever holds the token can read, extend and
re-check it. There is no account behind it, so there is nothing to log in
to, reset or leak — the token is shown once, kept by the browser, and stored
here only as its hash (see ``opencheck/watchlist.py``).

- ``POST /watch/items``            add an LEI (creates a list when no token is sent)
- ``GET /watch/{token}``           the list: watched entities, baselines, the log
- ``DELETE /watch/{token}/items/{lei}``
- ``PATCH /watch/{token}/items/{lei}`` set what the watcher expected (pKYC
                                   stage B): jurisdiction, parent LEI, a one-line
                                   rationale, the onboarding saved report
- ``POST /watch/{token}/recheck``  re-run one entity now — a deliberate human
                                   action, on the heavy tier; not a schedule
- ``GET /watch/{token}.atom``      the Atom feed a reader subscribes to
- ``GET /watchstats``              aggregate state of the watcher, no LEIs

``/watch`` is disallowed in robots.txt: a crawler that found a token in the
wild would otherwise re-check on every visit.
"""

from __future__ import annotations

import asyncio
from typing import Any
from xml.sax.saxutils import escape

from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .. import watchlist as wl
from ..ui_dates import ui_date, ui_moment
from .. import watchlist_context as context_module
from .. import watchlist_decisions as decisions_module
from .. import watchlist_materiality as materiality
from .. import watchlist_ownership as ownership_module
from .. import watchlist_psc as psc_module
from .. import watchlist_review as review_module
from ..bods import gleif_events as _gleif_events
from ..config import get_settings
from ..ratelimit import default_tier, heavy_tier, limiter, lookup_tier
from ..sqlite_schema import SchemaTooNewError

router = APIRouter()


class WatchContext(BaseModel):
    """pKYC stage B: what the watcher expected. Every field optional; a field
    sent as ``null`` clears it, a field left out is left alone
    (``model_fields_set`` tells the two apart). Validation is the module's
    (:mod:`opencheck.watchlist_context`), so the rules live in one place."""

    model_config = {"extra": "forbid"}

    expected_jurisdiction: str | None = Field(default=None, max_length=8)
    expected_parent_lei: str | None = Field(default=None, max_length=40)
    rationale: str | None = Field(default=None, max_length=2000)
    onboarding_report_id: str | None = Field(default=None, max_length=64)

    def given(self) -> dict[str, Any]:
        return {k: getattr(self, k) for k in self.model_fields_set}


class AddItem(BaseModel):
    lei: str = Field(..., min_length=20, max_length=40)
    token: str | None = Field(default=None, max_length=128)
    #: pKYC stage B: context set in the same call — the report page watches a
    #: company and pins the saved report it just made at once.
    context: WatchContext | None = None


class RecheckItem(BaseModel):
    lei: str = Field(..., min_length=20, max_length=40)


class Decision(BaseModel):
    """pKYC stage D: a decision on one log entry. ``evidence`` asks for a
    saved report to be pinned — ``entry_run`` (the re-run that produced the
    entry, while the server still holds it) or ``recheck`` (a fresh re-run
    made now and saved); ``null`` or absent pins nothing. Validation is the
    module's (:mod:`opencheck.watchlist_decisions`)."""

    model_config = {"extra": "forbid"}

    status: str = Field(..., max_length=40)
    note: str | None = Field(default=None, max_length=2000)
    evidence: str | None = Field(default=None, max_length=20)


# Phase 260: every store call below runs on a worker thread. The store opens a
# SQLite connection with a 30 s busy timeout, and the mirror-refresh thread and
# the watcher write the same file — called on the event loop, one /watch
# request waiting on a write lock froze every request on the server for up to
# 30 s. The route bodies stay async; the SQLite work is ``_db(...)``.
async def _db(fn: Any, *args: Any, **kwargs: Any) -> Any:
    return await asyncio.to_thread(fn, *args, **kwargs)


def _store() -> wl.WatchlistStore:
    try:
        store = wl.get_store()
    except SchemaTooNewError as exc:
        # Phase 260: a file written by a newer build (a rollback) is refused,
        # never written to; the route says so rather than 500.
        raise HTTPException(
            status_code=503,
            detail="The watchlist file was written by a newer version of OpenCheck; this instance will not write to it.",
        ) from exc
    if store is None:
        raise HTTPException(
            status_code=503,
            detail="The watchlist is not enabled on this instance (OPENCHECK_WATCHLIST_DB_FILE is unset).",
        )
    return store


def _list_or_404(store: wl.WatchlistStore, token: str) -> str:
    th = wl.token_hash(token)
    if not store.list_exists(th):
        raise HTTPException(
            status_code=404,
            detail=(
                "No watchlist with that token. "
                + review_module.stale_rule_sentence(
                    get_settings().watchlist_stale_days, get_settings().watchlist_delete_grace_days
                )
                if get_settings().watchlist_stale_days > 0
                else "No watchlist with that token."
            ),
        )
    store.touch(th)
    return th


def _lei_or_400(raw: str) -> str:
    lei = wl.valid_lei(raw)
    if lei is None:
        raise HTTPException(status_code=400, detail="That is not a valid LEI (20 characters, ISO 17442 check digits).")
    return lei


def _public_api_base(request: Request) -> str:
    base = (get_settings().public_api_base or "").rstrip("/")
    return base or str(request.base_url).rstrip("/")


def _tiers(
    gaps: list[dict[str, Any]] | None = None,
    register_gaps: list[dict[str, Any]] | None = None,
    psc_gaps: list[dict[str, Any]] | None = None,
    il_gaps: list[dict[str, Any]] | None = None,
    jp_gaps: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """What the tiers are doing — for the page's honesty line."""
    from .. import entity_pages as ep
    from .. import mirror_refresh, psc_stream
    from ..sources import ariregister as ar

    try:
        ee_cut = ar.read_meta().get("cut") or None
    except Exception:  # noqa: BLE001 — no index is a state
        ee_cut = None
    from ..sources import ica_israel

    try:
        il_cut = ica_israel.read_meta().get("cut") or None
    except Exception:  # noqa: BLE001 — no index is a state
        il_cut = None
    stream = psc_stream.state()
    watcher = wl.state()

    mirror = ep.get_store()
    watermark = mirror.watermark() if mirror is not None else None
    mirror_state = mirror_refresh.state()
    settings = get_settings()
    return {
        "gleif": {
            "available": mirror is not None and bool(getattr(mirror, "is_mirror", False)),
            "watermark": watermark.strftime("%Y-%m-%d %H:%M:%S") if watermark else None,
            "refresh_enabled": mirror_state.get("enabled", False),
            "last_applied_at": mirror_state.get("last_applied_at"),
            "last_delta": mirror_state.get("last_delta"),
            "rows_applied": mirror_state.get("rows_applied") or {},
            "record_count": mirror.count() if mirror is not None else None,
        },
        "opensanctions": {
            "available": settings.watchlist_opensanctions_interval_s > 0,
            "last_version": wl.state().get("os_last_version"),
            "last_checked_at": wl.state().get("os_last_checked_at"),
            # Phase 260: versions listed but not read yet, and the most
            # recent versions that could not be read at all.
            "backlog": wl.state().get("os_backlog", 0),
            "gaps": gaps or [],
        },
        # The register tier: the last Estonian index day read, and whether
        # the server holds an index at all (without one it cannot fire).
        "register": {
            "available": ee_cut is not None,
            "index_cut": ee_cut,
            "last_cut": wl.state().get("ee_last_cut"),
            "waiting": bool(wl.state().get("ee_waiting")),
            "gaps": register_gaps or [],
        },
        # The second register: the Israel Corporations Authority's index
        # (11 Nov 2026) — the same shape as Estonia's.
        "register_il": {
            "available": il_cut is not None,
            "index_cut": il_cut,
            "last_cut": wl.state().get("il_last_cut"),
            "waiting": bool(wl.state().get("il_waiting")),
            "gaps": il_gaps or [],
        },
        # The BODACC tier (11 Nov 2026): France's bulletin, read live for each
        # watched SIREN — no index, so "available" is whether it is switched on.
        "register_fr": {
            "available": settings.watchlist_bodacc_interval_s > 0 and settings.allow_live,
            "last_day": watcher.get("fr_last_day"),
            "last_checked_at": watcher.get("fr_last_checked_at"),
            "last_error": watcher.get("fr_last_error"),
        },
        # The Japan tier (2 Dec 2026): the National Tax Agency's daily diff
        # files, keyless — "available" is whether it is switched on.
        "register_jp": {
            "available": settings.watchlist_nta_japan_interval_s > 0 and settings.allow_live,
            "last_day": watcher.get("jp_last_day"),
            "last_checked_at": watcher.get("jp_last_checked_at"),
            "last_error": watcher.get("jp_last_error"),
            "gaps": jp_gaps or [],
        },
        # pKYC stage E, Route 1: the Companies House PSC stream — whether the
        # consumer is on, connected and behind (its own counters are on
        # /pscgraph), and what the watchlist hook has done with it.
        "psc": {
            "available": bool(stream.get("enabled")),
            "connected": bool(stream.get("connected")),
            "last_published_at": stream.get("last_published_at"),
            "gap": bool(stream.get("gap")),
            "matched": watcher.get("psc_matched", 0),
            "queued": watcher.get("psc_queued", 0),
            "last_match_at": watcher.get("psc_last_match_at"),
            "gaps": psc_gaps or [],
        },
        "worker": {
            "enabled": wl.state().get("enabled", False),
            "interval_s": settings.watchlist_interval_s,
        },
    }


def _list_payload(store: wl.WatchlistStore, th: str, token: str, request: Request) -> dict[str, Any]:
    watches = store.watches(th)
    snap_by_lei: dict[str, dict[str, Any]] = {}
    for w in watches:
        # The page shows the baseline's coarse facts, not the whole snapshot.
        snap = w.pop("snapshot", None) or {}
        snap_by_lei[w["lei"]] = snap
        w["baseline"] = {
            "register_status": snap.get("register_status"),
            "risk_codes": [s["code"] for s in snap.get("signals") or [] if s.get("kind") == "risk"],
            "context_codes": [s["code"] for s in snap.get("signals") or [] if s.get("kind") == "context"],
            "coverage": snap.get("coverage"),
            "verdict": snap.get("verdict"),
            "checked": snap.get("checked") or [],
            "degraded_sources": [d.get("source_id") for d in snap.get("degraded_sources") or []],
        }
        _enrich_context(w)
        # pKYC stage E (Q5): which register feed follows this company's own
        # changes, or why none does — a statement about OpenCheck's feeds.
        w["register_tier"] = psc_module.register_tier_of({**w, "snapshot": snap})
    counts = store.counts(th)
    # pKYC stage C: when OpenCheck last fully looked at each company, and
    # how fresh that look was — computed on read, never stored.
    due_days = get_settings().watchlist_review_days
    for w in watches:
        w["review"] = review_module.review_of(
            {**w, "snapshot": snap_by_lei.get(w["lei"]) or {}}, due_days=due_days, label=_source_words
        )
    due = sum(1 for w in watches if w["review"]["due"])
    # pKYC stage D: each entry's current decision and history, and the list's
    # count of material entries nobody has decided on.
    entries = _attach_decisions(store, th, store.entries(th))
    all_decisions = store.decisions(th)
    for w in watches:
        w["review_history"] = [
            {k: d[k] for k in ("entry_id", "status", "decided_at", "saved_report_id", "evidence_kind")}
            for d in all_decisions
            if d.get("lei") == w["lei"]
        ]
    return {
        "watches": watches,
        "review": {
            "due": due,
            "total": len(watches),
            "due_days": due_days,
            "sentence": review_module.list_due_sentence(due, len(watches), due_days),
        },
        "entries": entries,
        "decisions": {
            "undecided_material": sum(1 for e in entries if decisions_module.is_undecided_material(e)),
            "total": len(all_decisions),
            "evidence_available": _saved_reports_on(),
        },
        "caps": {
            "per_list": store.caps.max_per_list,
            "total": store.caps.max_total,
            "in_list": counts["in_list"],
            "total_watched": counts["total"],
        },
        "feed_url": f"{_public_api_base(request)}/watch/{token}.atom",
        "tiers": _tiers(
            wl.os_gaps(store)[-3:], wl.ariregister_gaps(store)[-3:], psc_module.psc_gaps(store)[-3:],
            wl.ica_israel_gaps(store)[-3:], wl.nta_japan_gaps(store)[-3:],
        ),
    }


def _source_words(source_id: str) -> str:
    """A source's display name for a sentence; the id when unknown."""
    from ..bods.statements import SOURCE_NAMES

    return SOURCE_NAMES.get(source_id, source_id)


def _saved_reports_on() -> bool:
    from .. import saved_reports as sr

    return sr.get_store() is not None


def _report_block(report_id: str | None, rstore: Any) -> dict[str, Any] | None:
    """What the page says about a pinned saved report: its id and path, and
    whether it still exists (a report expires; the decision does not)."""
    if not report_id:
        return None
    block: dict[str, Any] = {
        "report_id": report_id,
        "report_path": f"/report/{report_id}",
        "available": False,
    }
    meta = rstore.meta(report_id) if rstore is not None else None
    if meta:
        block.update(
            available=True,
            saved_at=meta.get("saved_at"),
            expires_at=meta.get("expires_at"),
            content_hash=meta.get("content_hash"),
        )
    return block


def _with_report(decision: dict[str, Any], rstore: Any) -> dict[str, Any]:
    return {**decision, "report": _report_block(decision.get("saved_report_id"), rstore)}


def _attach_decisions(
    store: wl.WatchlistStore, th: str, entries: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """pKYC stage D: put each entry's latest decision (``decision``), the
    count and the full history on it. Runs on a thread."""
    from .. import saved_reports as sr

    rstore = sr.get_store()
    by_entry: dict[int, list[dict[str, Any]]] = {}
    for d in store.decisions(th):
        by_entry.setdefault(int(d["entry_id"]), []).append(d)
    for e in entries:
        history = [_with_report(d, rstore) for d in by_entry.get(int(e["id"]), [])]
        e["decision"] = history[-1] if history else None
        e["decision_count"] = len(history)
        e["decision_history"] = history
        e["run_held"] = decisions_module.run_still_held(e)
    return entries


def _enrich_context(w: dict[str, Any]) -> None:
    """pKYC stage B: what the page needs beside the stored fields, read on
    request and never stored — the expected parent's current name from the
    mirror, the pinned report's date, and what the baseline says that the
    watcher did not expect."""
    ctx = w.get("context") or {}
    ctx["expected_parent_name"] = context_module.expected_parent_name(ctx.get("expected_parent_lei"))
    ctx["baseline_disagrees"] = context_module.baseline_disagrees(w)
    report = None
    if ctx.get("onboarding_report_id"):
        from .. import saved_reports as sr

        report = {"report_id": ctx["onboarding_report_id"], "available": False}
        rstore = sr.get_store()
        meta = rstore.meta(ctx["onboarding_report_id"]) if rstore is not None else None
        if meta:
            report.update(
                available=True,
                saved_at=meta.get("saved_at"),
                expires_at=meta.get("expires_at"),
                report_path=f"/report/{ctx['onboarding_report_id']}",
            )
    ctx["onboarding_report"] = report
    w["context"] = ctx


def _apply_context(
    store: wl.WatchlistStore, th: str, lei: str, body: WatchContext
) -> dict[str, Any] | None:
    """Validate and write a context body. Runs on a thread. Raises
    :class:`HTTPException` 422 naming the field that failed."""
    from .. import saved_reports as sr

    try:
        fields = context_module.validate(body.given(), lei, report_store=sr.get_store())
    except context_module.ContextError as exc:
        raise HTTPException(status_code=422, detail={"field": exc.field, "message": exc.message}) from exc
    if not fields:
        return store.get_watch(th, lei)
    return store.set_context(th, lei, fields)


# Every handler under a @limiter.limit that returns a dict MUST take
# ``response: Response``: slowapi writes the X-RateLimit-* headers into it and
# raises ("parameter `response` must be an instance of Response") without
# it. The test suite runs with the limiter off, so only a limiter-on test
# (test_watchlist.py) or production sees the 500 — which is how the first
# deploy found it on /recheck and DELETE.
def _cap_refusal(exc: wl.CapExceededError) -> HTTPException:
    which = "this list" if exc.which == "per_list" else "this instance"
    return HTTPException(
        status_code=409,
        detail=f"The cap of {exc.cap} watched companies for {which} has been reached.",
    )


#: Phase 234: new lists per client. Tokenless adds used to mint a list each
#: time, so one address could fill the instance cap in about four minutes.
_NEW_LISTS = wl.new_list_quota()


@router.post("/watch/items", status_code=201)
@limiter.limit(lookup_tier)
async def add_item(request: Request, response: Response, body: AddItem) -> dict[str, Any]:
    """Watch an LEI. With no token, a new list is created and its token
    returned — the one time it is. The baseline is the lookup as it stands
    (replayed when the reader has just run it, so usually free) plus the
    mirror's material GLEIF fields.

    Phase 234: on the lookup tier, and the baseline is charged to the
    caller's lookup budget when it is a fresh run. Both caps and the
    new-list quota are checked *before* the baseline runs, and a list is
    created only once its first watch can be added."""
    store = await _db(_store)
    lei = _lei_or_400(body.lei)
    th: str | None = None
    token: str | None = None
    if body.token:
        th = await _db(_list_or_404, store, body.token)
        token = body.token
    else:
        wait = _NEW_LISTS.retry_after()
        if wait is not None:
            raise HTTPException(
                status_code=429,
                detail=(
                    "This address has started as many watchlists as OpenCheck allows "
                    f"({_NEW_LISTS.describe()}). Add companies to a list you already "
                    "have, or try again later."
                ),
                headers={"Retry-After": str(int(wait + 0.999))},
            )
    try:
        await _db(store.check_capacity, th, lei)
    except wl.CapExceededError as exc:
        raise _cap_refusal(exc) from exc
    resp, facts, watermark = await wl.baseline(lei)
    snapshot = wl.snapshot_from_response(resp)
    if th is None:
        token = await _db(store.create_list)
        th = wl.token_hash(token)
        _NEW_LISTS.hit()
    try:
        watch = await _db(
            store.add_watch,
            th,
            lei,
            legal_name=resp.legal_name,
            jurisdiction=resp.jurisdiction,
            gleif_facts=facts,
            gleif_watermark=watermark,
            snapshot=snapshot,
        )
    except wl.CapExceededError as exc:
        raise _cap_refusal(exc) from exc
    if body.context is not None and body.context.given():
        watch = await _db(_apply_context, store, th, lei, body.context) or watch
    watch.pop("snapshot", None)
    _enrich_context(watch)
    # Phase 303: what GLEIF's own log showed in the 30 days before this list
    # started watching — one throttled call, only for a new watch, fail-soft.
    history = await wl.record_prewatch_log(th, lei)
    if history is not None:
        watch["gleif_history"] = history
    payload = await _db(_list_payload, store, th, token, request)
    return {"token": token, "watch": watch, **payload}


@router.get("/watch/{token}.atom")
@limiter.limit(default_tier)
async def feed(request: Request, token: str) -> Response:
    store = await _db(_store)
    th = await _db(_list_or_404, store, token)
    entries = await _db(lambda: _attach_decisions(store, th, store.entries(th, limit=50)))
    watches = await _db(store.watches, th)
    due_days = get_settings().watchlist_review_days
    review_due = sum(1 for w in watches if review_module.review_of(w, due_days=due_days)["due"])
    xml = render_atom(
        feed_id=f"urn:opencheck:watchlist:{th[:24]}",
        self_url=f"{_public_api_base(request)}/watch/{token}.atom",
        page_url=f"{_frontend_origin()}/watchlist?token={token}",
        title="OpenCheck watchlist",
        watches=watches,
        entries=entries,
        review_due=review_due,
    )
    return Response(
        content=xml,
        media_type="application/atom+xml; charset=utf-8",
        headers={"Cache-Control": "private, no-store", "X-Robots-Tag": "noindex"},
    )


@router.get("/watch/{token}")
@limiter.limit(default_tier)
async def get_list(request: Request, token: str) -> JSONResponse:
    store = await _db(_store)
    th = await _db(_list_or_404, store, token)
    return JSONResponse(
        await _db(_list_payload, store, th, token, request), headers={"Cache-Control": "private, no-store"}
    )


@router.delete("/watch/{token}/items/{lei}")
@limiter.limit(default_tier)
async def remove_item(request: Request, response: Response, token: str, lei: str) -> dict[str, Any]:
    store = await _db(_store)
    th = await _db(_list_or_404, store, token)
    norm = _lei_or_400(lei)
    if not await _db(store.remove_watch, th, norm):
        raise HTTPException(status_code=404, detail="That LEI is not on this watchlist.")
    return await _db(_list_payload, store, th, token, request)


@router.patch("/watch/{token}/items/{lei}")
@limiter.limit(default_tier)
async def set_context(
    request: Request, response: Response, token: str, lei: str, body: WatchContext
) -> dict[str, Any]:
    """pKYC stage B: record what the watcher expected of this company — the
    jurisdiction, the ultimate parent's LEI, one line on why it is watched,
    the saved report that was the onboarding record. A field sent as
    ``null`` is cleared; one left out is left alone. Writes no entry: a
    watcher's belief changing is not a change to the company. A baseline that
    already disagrees is said on the watch row in the payload."""
    store = await _db(_store)
    th = await _db(_list_or_404, store, token)
    norm = _lei_or_400(lei)
    watch = await _db(_apply_context, store, th, norm, body)
    if watch is None:
        raise HTTPException(status_code=404, detail="That LEI is not on this watchlist.")
    watch.pop("snapshot", None)
    _enrich_context(watch)
    payload = await _db(_list_payload, store, th, token, request)
    return {"watch": watch, **payload}


@router.post("/watch/{token}/recheck")
@limiter.limit(heavy_tier)
async def recheck(request: Request, response: Response, token: str, body: RecheckItem) -> dict[str, Any]:
    """Re-check one watched entity now. A deliberate human action, so it
    bypasses the replay cache; the heavy tier bounds it."""
    store = await _db(_store)
    th = await _db(_list_or_404, store, token)
    lei = _lei_or_400(body.lei)
    if await _db(store.get_watch, th, lei) is None:
        raise HTTPException(status_code=404, detail="That LEI is not on this watchlist.")
    result = await wl.rerun(lei, wl.TIER_MANUAL, {"tier": wl.TIER_MANUAL}, only_token_hash=th)
    if result.get("error"):
        raise HTTPException(status_code=503, detail="The re-check could not run; the baseline is unchanged.")
    result.pop("snapshot", None)
    payload = await _db(_list_payload, store, th, token, request)
    return {"result": result, **payload}


def _decision_422(exc: decisions_module.DecisionError) -> HTTPException:
    return HTTPException(status_code=422, detail={"field": exc.field, "message": exc.message})


def _save_evidence(lei: str, run_completed_at: str | None, deepen_top: int | None) -> dict[str, Any]:
    """Save the held run as a report — the saved-reports route's own path
    (quota checked before, spent after; every refusal is its 4xx and writes
    nothing). Runs on a thread."""
    from .. import saved_reports as sr
    from .saved_reports import _refuse

    rstore = sr.get_store()
    if rstore is None:
        raise HTTPException(
            status_code=503, detail="Saved reports are not enabled on this instance, so no evidence can be kept."
        )
    if not run_completed_at:
        raise HTTPException(
            status_code=409,
            detail=decisions_module.EVIDENCE_WORDS["run_not_held"],
            headers={"X-OpenCheck-Refusal": sr.RunNotHeldError.code},
        )
    try:
        sr.check_client_quota()
        saved = sr.save_from_replay(
            rstore,
            lei=lei,
            run_completed_at=run_completed_at,
            deepen_top=int(deepen_top if deepen_top is not None else wl.RERUN_DEEPEN_TOP),
        )
        sr.spend_client_quota()
    except sr.RunNotHeldError as exc:
        raise HTTPException(
            status_code=409,
            detail=decisions_module.EVIDENCE_WORDS["run_not_held"],
            headers={"X-OpenCheck-Refusal": exc.code},
        ) from exc
    except sr.SavedReportError as exc:
        raise _refuse(exc) from exc
    saved.pop("manage_token", None)
    return saved


async def _record_decision(
    request: Request, token: str, entry_id: int, body: Decision
) -> dict[str, Any]:
    store = await _db(_store)
    th = await _db(_list_or_404, store, token)
    try:
        status = decisions_module.validate_status(body.status)
        note = decisions_module.validate_note(body.note)
        evidence = decisions_module.validate_evidence(body.evidence)
    except decisions_module.DecisionError as exc:
        raise _decision_422(exc) from exc
    entry = await _db(store.entry, th, entry_id)
    if entry is None:
        raise HTTPException(status_code=404, detail="That entry is not in this watchlist's log.")
    if entry["tier"] == wl.TIER_REVIEW and evidence:
        raise _decision_422(
            decisions_module.DecisionError("evidence", "A note about the list has no company to save a report of.")
        )
    report_id: str | None = None
    saved: dict[str, Any] | None = None
    if evidence == decisions_module.EVIDENCE_ENTRY_RUN:
        saved = await _db(_save_evidence, entry["lei"], entry.get("run_completed_at"), entry.get("deepen_top"))
    elif evidence == decisions_module.EVIDENCE_RECHECK:
        if await _db(store.get_watch, th, entry["lei"]) is None:
            raise HTTPException(status_code=404, detail="That company is no longer on this watchlist.")
        result = await wl.rerun(
            entry["lei"],
            wl.TIER_MANUAL,
            {"tier": wl.TIER_MANUAL, "for_decision_on": entry_id},
            only_token_hash=th,
        )
        if result.get("error"):
            raise HTTPException(
                status_code=503, detail="The re-check could not run; no decision was recorded."
            )
        saved = await _db(_save_evidence, entry["lei"], result.get("run_completed_at"), result.get("deepen_top"))
    if saved:
        report_id = saved["report_id"]
    decision = await _db(
        store.add_decision,
        th,
        entry_id,
        lei=entry.get("lei"),
        status=status,
        note=note,
        saved_report_id=report_id,
        evidence_kind=evidence if report_id else None,
    )
    payload = await _db(_list_payload, store, th, token, request)
    from .. import saved_reports as sr

    return {"decision": _with_report(decision, sr.get_store()), **payload}


@router.post("/watch/{token}/entries/{entry_id}/decisions", status_code=201)
@limiter.limit(default_tier)
async def record_decision(
    request: Request, response: Response, token: str, entry_id: int, body: Decision
) -> dict[str, Any]:
    """pKYC stage D: record a decision on a log entry — reviewed with no
    action, re-checked, or escalated — with an optional note and, on request,
    a saved report pinned as the evidence reviewed. Append-only: a later
    decision is a new row and the history is kept. A request that asks for a
    fresh re-check as evidence is on the heavy tier (below); this one never
    runs a pipeline."""
    if body.evidence == decisions_module.EVIDENCE_RECHECK:
        # The re-check costs a pipeline run: it goes through the heavy-tier
        # route, as /recheck does. Refused here rather than quietly run.
        raise HTTPException(
            status_code=400,
            detail="A fresh re-check as evidence is recorded through …/decisions/recheck.",
        )
    return await _record_decision(request, token, entry_id, body)


@router.post("/watch/{token}/entries/{entry_id}/decisions/recheck", status_code=201)
@limiter.limit(heavy_tier)
async def record_decision_with_recheck(
    request: Request, response: Response, token: str, entry_id: int, body: Decision
) -> dict[str, Any]:
    """The same decision, with a fresh re-run of the company saved as the
    evidence. A deliberate human action that runs a pipeline, so it is on the
    heavy tier like ``/recheck``. The re-run writes its own entry if it finds
    a difference; the decision is recorded on the entry asked about."""
    if body.evidence != decisions_module.EVIDENCE_RECHECK:
        raise HTTPException(status_code=400, detail='This route records a decision with evidence "recheck".')
    return await _record_decision(request, token, entry_id, body)


@router.get("/watch/{token}/record.md")
@limiter.limit(default_tier)
async def review_record(request: Request, token: str) -> Response:
    """pKYC stage D: the list's review record as Markdown — every decision,
    with the entry it answers, the note and the pinned saved report's id and
    hash. Reads no clock and runs no pipeline."""
    store = await _db(_store)
    th = await _db(_list_or_404, store, token)

    def _build() -> str:
        from .. import saved_reports as sr

        rstore = sr.get_store()
        return decisions_module.record_markdown(
            watches=store.watches(th),
            entries=store.entries(th, limit=100000),
            decisions=[_with_report(d, rstore) for d in store.decisions(th)],
            headline=_entry_headline,
            list_label=f"OpenCheck watchlist {th[:8]}",
        )

    text = await _db(_build)
    return Response(
        content=text,
        media_type="text/markdown; charset=utf-8",
        headers={"Cache-Control": "private, no-store", "X-Robots-Tag": "noindex"},
    )


@router.get("/watchstats")
async def watch_stats() -> JSONResponse:
    """The watcher's aggregate state — deltas seen, watched LEIs a delta
    named, renewal churn filtered, re-runs, entries. Same contract as
    ``/mirror``: public, no LEI or name can appear."""
    counts: dict[str, Any] = {
        "total": 0,
        "distinct_leis": 0,
        "pending": 0,
        "entries_by_materiality": dict.fromkeys(materiality.TIERS, 0),
        "watches_with_context": 0,
        "expectations_contradicted": 0,
        "watches_review_due": 0,
        "lists_expiring": 0,
        "lists_deleted_total": 0,
        "decisions_by_status": dict.fromkeys(decisions_module.STATUSES, 0),
        "decisions_with_evidence": 0,
        "material_undecided": 0,
        "ownership_changes_by_change": {"added": 0, "ended": 0, "changed": 0},
        "ownership_changes_escalated": 0,
        "ownership_unchecked": 0,
        "ownership_uncompared_by_source": {},
        "baselines_with_ownership_digest": 0,
        "watched_by_registration_authority": {},
    }
    store = await _db(wl.get_store)
    if store is not None:

        def _counts() -> dict[str, Any]:
            c = store.counts()
            return {
                "total": c["total"],
                "distinct_leis": c["distinct_leis"],
                "pending": store.pending_count(),
                # pKYC stage A: the materiality distribution — the one number
                # that says whether the tier lines are drawn in the right
                # place. Closed vocabulary, aggregate only.
                "entries_by_materiality": store.entries_by_materiality(),
                # pKYC stage B: how many watches say what they expected, and
                # how many entries found the expectation contradicted. Counts
                # only — never the rationale or the LEIs.
                **store.context_counts(),
                # pKYC stage C: watches due a review, lists under an expiry
                # notice, lists the rule has deleted. Counts only.
                **store.review_counts(due_days=get_settings().watchlist_review_days),
                # pKYC stage D: decisions by status, how many pinned a saved
                # report, and material entries nobody has decided on. Counts
                # only — never a note, a report id or an LEI.
                **store.decision_counts(),
                # pKYC stage E, Route 2: the ownership diff's counts. Never a
                # key, a band or an LEI.
                **store.ownership_counts(),
                # pKYC stage E: watched LEIs by the registration authority
                # GLEIF files them under — measurement 1 on the scoping page.
                # RA codes and counts only.
                "watched_by_registration_authority": psc_module.watched_by_registration_authority(store),
            }

        counts = await _db(_counts)
    from .. import backups

    return JSONResponse(
        {
            "enabled": store is not None,
            "watched": counts,
            "watcher": wl.state(),
            "materiality_rules": materiality.MATERIALITY_RULES,
            # Phase 260: the off-host backups of this file and the saved
            # reports — dates, sizes and errors only, never the repository.
            "backups": backups.state(),
        },
        headers={"Cache-Control": "no-store"},
    )


# ---------------------------------------------------------------------------
# Atom
# ---------------------------------------------------------------------------


def _frontend_origin() -> str:
    frontend = (get_settings().frontend_origin or "").rstrip("/")
    return frontend if frontend.startswith("http") else "https://opencheck.world"


def _atom_time(iso: str | None) -> str:
    return iso or "1970-01-01T00:00:00Z"


TIER_SENTENCE = {
    wl.TIER_GLEIF: "GLEIF published a change to this record",
    wl.TIER_OPENSANCTIONS: "OpenSanctions published a change naming this entity",
    wl.TIER_MANUAL: "Re-checked on request",
    wl.TIER_CATCHUP: "Re-checked to catch up on OpenSanctions versions the watcher could not read",
    wl.TIER_REGISTER: "A national register recorded a change to this company",
    wl.TIER_REVIEW: review_module.TIER_REVIEW_SENTENCE,
    wl.TIER_PSC: "Companies House recorded a change to this company's people with significant control",
}


def _days_words(cuts: list[str]) -> str:
    cuts = [ui_date(c) for c in cuts if c]
    if not cuts:
        return "its latest open data"
    if len(cuts) == 1:
        return f"its open data of {cuts[0]}"
    return f"its open data of {', '.join(cuts[:-1])} and {cuts[-1]}"


#: How the feed names each register the register tier reads, and its number.
REGISTER_NAMES: dict[str, tuple[str, str]] = {
    "ariregister": ("The Estonian e-Business Register", "registry code"),
    "ica_israel": ("The Israel Corporations Authority", "corporate number"),
    "bodacc": ("BODACC", "SIREN"),
    "nta_japan": ("Japan's National Tax Agency", "corporate number"),
}


def register_sentence(trig: dict[str, Any]) -> str:
    """Why a register tier entry exists, in the feed's words."""
    code = trig.get("code")
    if trig.get("register") == "bodacc":
        n = len((trig.get("changes") or {}).get("notices") or [])
        days = [ui_date(c) for c in trig.get("cuts") or [] if c]
        on = (
            f" on {days[0]}" if len(days) == 1
            else f" on {', '.join(days[:-1])} and {days[-1]}" if days
            else ""
        )
        return (
            f"BODACC, France's official bulletin, published {n} notice{'' if n == 1 else 's'} "
            f"about this company{on}"
            + (f" (SIREN {code})" if code else "")
            + "."
        )
    if trig.get("register") in ("ica_israel", "nta_japan"):
        register, number_words = REGISTER_NAMES[trig["register"]]
        return (
            f"{register} recorded a change to this company in {_days_words(trig.get('cuts') or [])}"
            + (f" ({number_words} {code})" if code else "")
            + "."
        )
    return (
        f"The Estonian e-Business Register recorded a change to this company in {_days_words(trig.get('cuts') or [])}"
        + (f" (registry code {code})" if code else "")
        + "."
    )


#: How the feed names a material GLEIF field. The web page carries the same
#: words in ``lib/watchlist.ts`` (``FIELD_WORDS``); keep the two in step.
FIELD_WORDS: dict[str, str] = {
    "legal_name": "legal name",
    "entity_status": "entity status",
    "registration_status": "LEI registration status",
    "jurisdiction": "jurisdiction",
    "legal_form": "legal form",
    "successors": "successor entities",
    "direct_parent_lei": "direct parent",
    "ultimate_parent_lei": "ultimate parent",
    "direct_exception": "direct-parent reporting exception",
    "ultimate_exception": "ultimate-parent reporting exception",
    "creation_date": "entity creation date",
    "expiration_date": "entity expiration date",
    "expiration_reason": "entity expiration reason",
    "registered_at": "registration authority",
    "registered_as": "register number",
    "validated_at": "validation authority",
    "legal_address_country": "legal address country",
    "hq_address_country": "headquarters country",
    "category": "entity category",
    "sub_category": "entity sub-category",
    "conformity_flag": "policy conformity flag",
    "corporate_events": "legal entity events",
    "direct_children": "direct subsidiaries",
}


def _child_words(lei: str, names: dict[str, str]) -> str:
    name = names.get(lei)
    return f"{name} ({lei})" if name else lei


def describe_children(old: Any, new: Any, names: dict[str, str] | None = None) -> str:
    """One sentence for a ``direct_children`` change (Phase 302): the
    subsidiaries GLEIF now lists as directly consolidated by this company
    that it did not, then those it no longer lists. Names are the ones the
    re-run read from the mirror; an LEI alone when it had none."""
    names = names or {}
    before, after = set(old or []), set(new or [])
    added, removed = sorted(after - before), sorted(before - after)
    parts: list[str] = []
    if added:
        noun = "a new direct subsidiary" if len(added) == 1 else f"{len(added)} new direct subsidiaries"
        parts.append(f"GLEIF lists {noun}: " + "; ".join(_child_words(x, names) for x in added) + ".")
    if removed:
        noun = "a direct subsidiary" if len(removed) == 1 else f"{len(removed)} direct subsidiaries"
        parts.append(f"GLEIF no longer lists {noun}: " + "; ".join(_child_words(x, names) for x in removed) + ".")
    return " ".join(parts) or "GLEIF direct subsidiaries changed."

#: GLEIF Legal Entity Event types in words (Phase 301). Since Phase 305 the
#: tables live in ``bods/gleif_events.py``, which words the BODS annotations
#: too; ``lib/watchlist.ts`` keeps a copy, pinned by a test.
EVENT_TYPE_WORDS = _gleif_events.EVENT_TYPE_WORDS
EVENT_STATUS_WORDS = _gleif_events.EVENT_STATUS_WORDS
_event_type_words = _gleif_events.type_words
_event_status_words = _gleif_events.status_words


def _event_words(e: dict[str, Any]) -> str:
    """``liquidation (in progress), effective 6 Oct 2026`` — the day read
    with :func:`gleif_events.event_day` (Phase 305), as the BODS reads it."""
    when = ui_date(_gleif_events.event_day(e.get("effective")))
    return f"{_event_type_words(e.get('type'))} ({_event_status_words(e.get('status'))})" + (
        f", effective {when}" if when else ""
    )


def describe_events(old: Any, new: Any) -> str:
    """One sentence for a ``corporate_events`` change: the events GLEIF now
    lists that it did not, with a status move on an event of the same type
    worded as one (``liquidation: in progress → completed``); an event GLEIF
    stopped listing only when nothing was added."""
    before = [e for e in (old or []) if isinstance(e, dict)]
    after = [e for e in (new or []) if isinstance(e, dict)]
    added = [e for e in after if e not in before]
    removed = [e for e in before if e not in after]
    parts: list[str] = []
    for e in added:
        prior = next((r for r in removed if r.get("type") == e.get("type")), None)
        if prior is not None:
            removed.remove(prior)
            when = ui_date(_gleif_events.event_day(e.get("effective")))
            parts.append(
                f"{_event_type_words(e.get('type'))}: {_event_status_words(prior.get('status'))} → "
                f"{_event_status_words(e.get('status'))}" + (f", effective {when}" if when else "")
            )
        else:
            parts.append(_event_words(e))
    if parts:
        noun = "a legal entity event" if len(parts) == 1 else "legal entity events"
        return f"GLEIF recorded {noun}: {'; '.join(parts)}."
    if removed:
        return "GLEIF no longer lists: " + "; ".join(_event_words(e) for e in removed) + "."
    return "GLEIF legal entity events changed."


def field_words(field: str | None) -> str:
    if not field:
        return "a field"
    return FIELD_WORDS.get(field, field.replace("_", " "))


def _value_words(value: Any) -> str:
    """A GLEIF value for a sentence: a list (successors) joined with
    semicolons, an absence as an em dash."""
    if isinstance(value, list):
        return "; ".join(str(v) for v in value) or "—"
    return str(value) if value not in (None, "") else "—"


def _describe(change: dict[str, Any]) -> str:
    """One sentence per change, in the feed's own words. The web page has
    its own wording (``lib/watchlist.ts``); both read the same kinds."""
    k = change.get("kind")
    old, new = change.get("old"), change.get("new")
    if k == "gleif_field":
        if change.get("field") == "corporate_events":
            return describe_events(old, new)
        if change.get("field") == "direct_children":
            return describe_children(old, new, change.get("names"))
        return f"GLEIF {field_words(change.get('field'))}: {_value_words(old)} → {_value_words(new)}."
    if k == "register_status":
        o = (old or {}).get("liveness") if isinstance(old, dict) else old
        n = (new or {}).get("liveness") if isinstance(new, dict) else new
        src = (new or {}).get("source_id") if isinstance(new, dict) else None
        return f"Register status: {o or '—'} → {n or '—'}" + (f" ({src})." if src else ".")
    if k in ("legal_name", "jurisdiction", "founding_date", "legal_form", "dissolution_date"):
        return f"{k.replace('_', ' ').capitalize()}: {old or '—'} → {new or '—'}."
    if k == "identifier":
        return f"Identifier {change.get('scheme')}: {old} → {new}."
    if k in ("signal_new", "context_new"):
        return f"New {'signal' if k == 'signal_new' else 'context'}: {change.get('code')} ({', '.join(change.get('sources') or [])})."
    if k in ("signal_retired", "context_retired"):
        return f"No longer reported: {change.get('code')} — the source that reported it answered."
    if k in ("signal_unchecked", "context_unchecked"):
        return f"Could not re-check: {change.get('code')} — {', '.join(change.get('degraded') or change.get('sources') or [])} did not answer."
    if k in ("coverage_changed", "coverage_unchecked"):
        o, n = old or {}, new or {}
        # Phase 241: a baseline stored before then has no ``answered`` in
        # the current sense, so the line compares sources with a record.
        if o.get("answered") is not None and n.get("answered") is not None:
            field, noun = "answered", "sources answered"
        elif "with_data" in o or "with_data" in n:
            field, noun = "with_data", "sources returned a record"
        else:
            field, noun = "answered", "sources answered"
        if k == "coverage_changed":
            return f"Coverage: {o.get(field)} of {o.get('applicable')} → {n.get(field)} of {n.get('applicable')} {noun}."
        return f"Coverage fell to {n.get(field)} of {n.get('applicable')} {noun} because sources could not be reached — not a fact about the company."
    if k == "verdict":
        return f"Verdict: {new}"
    if k in ("ownership_changed", "ownership_unchecked"):
        return ownership_module.change_sentence(change, _source_words(str(change.get("source_id") or "")))
    return f"{k}."


def _change_line(change: dict[str, Any]) -> str:
    """A change's sentence, the stage B expectation clause folded into it
    ("Jurisdiction: GR → KY — your watch expected GR."), then the stage A
    tier word."""
    sentence = _describe(change)
    clause = context_module.expectation_clause(change.get("expectation"))
    if clause:
        sentence = sentence.rstrip(".") + clause
    return sentence + _change_tier_words(change)


def _change_tier_words(change: dict[str, Any]) -> str:
    """" [recheck]" after a change's sentence, for the two non-note tiers."""
    tier = change.get("materiality")
    if tier in materiality.TIERS and tier != materiality.NOTE:
        return f" [{tier}]"
    return ""


def _catch_up_sentence(trig: dict[str, Any]) -> str:
    """Why a catch-up re-run happened, in the feed's words."""
    if trig.get("reason") == "register_gap" and trig.get("register") == psc_module.REGISTER_COMPANIES_HOUSE:
        return (
            f"The Companies House PSC stream was rejoined live at {ui_moment(trig.get('before'))}, so filings before that "
            "were not seen; every watched UK company was re-checked."
        )
    if trig.get("reason") == "register_gap" and trig.get("register") == "nta_japan":
        return (
            f"The National Tax Agency's daily changes after {ui_moment(trig.get('after'))} and before {ui_moment(trig.get('before'))} "
            "were no longer listed when the watcher came to read them, so every watched Japanese company was re-checked."
        )
    if trig.get("reason") == "register_gap" and trig.get("register") == "ica_israel":
        return (
            f"The Israel Corporations Authority's changes between {ui_moment(trig.get('after'))} and {ui_moment(trig.get('before'))} "
            "could not be read, so every watched Israeli company was re-checked."
        )
    if trig.get("reason") == "register_gap":
        return (
            f"The Estonian e-Business Register's changes between {ui_moment(trig.get('after'))} and {ui_moment(trig.get('before'))} "
            "could not be read, so every watched Estonian company was re-checked."
        )
    if trig.get("reason") == "delta_missing":
        return (
            f"OpenSanctions version {ui_moment(trig.get('after'))} was listed but its delta file could not be "
            "downloaded, so every watched company was re-checked."
        )
    return (
        f"OpenSanctions versions published after {ui_moment(trig.get('after'))} and before {ui_moment(trig.get('before'))} "
        "were no longer listed when the watcher came to read them, so every watched company was re-checked."
    )


def _materiality_prefix(entry: dict[str, Any]) -> str:
    """The tier word before the title for the two non-note tiers, so a
    reader that shows only titles still sees it; nothing for note."""
    tier = entry.get("materiality")
    if tier in materiality.TIERS and tier != materiality.NOTE:
        return f"{materiality.TIER_LABELS[tier]} — "
    return ""


def _entry_title(entry: dict[str, Any]) -> str:
    return _materiality_prefix(entry) + _entry_headline(entry)


def _entry_headline(entry: dict[str, Any]) -> str:
    if entry["tier"] == wl.TIER_REVIEW:
        return "This list: nobody has opened it for a while — it will be deleted unless opened"
    name = entry.get("legal_name") or entry["lei"]
    changes = entry.get("changes") or []
    if not changes and entry["tier"] == wl.TIER_REGISTER:
        if (entry.get("trigger") or {}).get("register") == "ica_israel":
            return f"{name}: Israeli register record changed"
        if (entry.get("trigger") or {}).get("register") == "bodacc":
            return f"{name}: notice published in BODACC"
        if (entry.get("trigger") or {}).get("register") == "nta_japan":
            return f"{name}: Japanese register record changed"
        return f"{name}: Estonian register record changed"
    if not changes and entry["tier"] == wl.TIER_PSC:
        return f"{name}: Companies House PSC register changed"
    if not changes:
        return f"{name}: {TIER_SENTENCE.get(entry['tier'], entry['tier'])}; the re-run found no difference"
    kinds = [c.get("kind") for c in changes]
    if any(c.get("kind") == "gleif_field" and c.get("field") == "corporate_events" for c in changes):
        return f"{name}: legal entity event recorded"
    if any(k in ("register_status", "dissolution_date") for k in kinds):
        head = "register status changed"
    elif any(k == "signal_new" for k in kinds):
        head = "new risk signal"
    elif any(k == "ownership_changed" for k in kinds):
        head = "ownership changed"
    elif all(
        c.get("field") == "direct_children" for c in changes if c.get("kind") == "gleif_field"
    ) and any(k == "gleif_field" for k in kinds):
        head = "direct subsidiaries changed"
    elif any(k == "gleif_field" for k in kinds):
        head = "GLEIF record changed"
    else:
        head = f"{len(changes)} change{'s' if len(changes) != 1 else ''}"
    return f"{name}: {head}"


_MODIFICATION_LIMIT = 10


def _log_value(v: Any) -> str:
    return str(v) if v not in (None, "") else "—"


def log_line_words(item: dict[str, Any]) -> str:
    """One line of GLEIF's log: ``16 Sept 2026: registration status ISSUED → LAPSED``."""
    kind = str(item.get("type") or "UPDATE").upper()
    what = item.get("label") or "a field"
    if kind in ("INITIAL", "INSERT"):
        body = f"{what} set to {_log_value(item.get('new'))}"
    elif kind == "DELETE":
        body = f"{what} removed (was {_log_value(item.get('old'))})"
    else:
        body = f"{what} {_log_value(item.get('old'))} → {_log_value(item.get('new'))}"
    return f"{ui_date(item.get('date')) or 'undated'}: {body}"


def gleif_log_lines(glog: dict[str, Any] | None, *, heading: str = "GLEIF's own modification log") -> list[str]:
    """The feed's account of GLEIF's log (Phase 303): its lines since the
    baseline, renewal dates left out; or that GLEIF had none; or that the
    log could not be read. Nothing when no log was fetched."""
    if glog is None:
        return []
    since = str(glog.get("since") or "")[:10]
    span = f" since {ui_date(since)}" if since else ""
    if not glog.get("available"):
        return [f"{heading} could not be read{span}: {glog.get('reason') or 'unavailable'}."]
    items = glog.get("items") or []
    if not items:
        return [f"{heading} has no change to this record{span} other than renewal dates."]
    shown = items[:_MODIFICATION_LIMIT]
    out = [f"{heading}{span}:"] + [" - " + log_line_words(i) for i in shown]
    rest = len(items) - len(shown) + int(glog.get("more") or 0)
    if rest > 0:
        out.append(f" - and {rest} more.")
    return out


def _entry_content(entry: dict[str, Any]) -> str:
    lines = [TIER_SENTENCE.get(entry["tier"], entry["tier"]) + "."]
    trig = entry.get("trigger") or {}
    if entry["tier"] == wl.TIER_GLEIF and trig.get("resync"):
        lines[0] = (
            f"OpenCheck's GLEIF mirror was rebuilt from the Golden Copy of {ui_moment(trig.get('publish'))} and now reads "
            "legal entity events; GLEIF's record changed after this company was first watched."
        )
        if trig.get("fields"):
            lines.append("Fields that changed: " + ", ".join(field_words(f) for f in trig["fields"]) + ".")
    elif entry["tier"] == wl.TIER_GLEIF and trig.get("publish"):
        lines[0] = f"GLEIF published a change to this record in the Golden Copy delta of {ui_moment(trig['publish'])}."
        if trig.get("fields"):
            lines.append("Fields that changed: " + ", ".join(field_words(f) for f in trig["fields"]) + ".")
    if entry["tier"] == wl.TIER_OPENSANCTIONS:
        lines[0] = (
            f"OpenSanctions version {trig.get('version')} {str(trig.get('op') or 'changed').lower()}ed an entity "
            f"({trig.get('caption') or trig.get('entity_id')}) matching this company by {trig.get('matched_on')}"
            + (f"; datasets: {', '.join(trig.get('datasets') or [])}" if trig.get("datasets") else "")
            + "."
        )
        for sc in trig.get("source_changed") or []:
            lists = ", ".join(sc.get("datasets") or []) or "A sanctions list"
            when = ui_date(sc.get("modified_at")) or sc.get("modified_at")
            lines.append(f"The list itself changed its entry: {lists}, on {when}.")
    if entry["tier"] == wl.TIER_CATCHUP:
        lines[0] = _catch_up_sentence(trig)
    if entry["tier"] == wl.TIER_REGISTER:
        lines[0] = register_sentence(trig)
        lines += [" - " + line for line in wl.register_change_lines_for(trig)]
    if entry["tier"] == wl.TIER_PSC:
        lines[0] = psc_module.psc_sentence(trig)
        lines += [" - " + line for line in psc_module.psc_change_lines(trig)]
    if entry["tier"] == wl.TIER_REVIEW:
        # pKYC stage C: the expiry notice — about the list, so none of the
        # per-company lines below apply.
        return "\n".join([review_module.expiry_sentence(trig)] + _decision_lines(entry))
    tier = entry.get("materiality")
    if tier in materiality.TIERS:
        lines.append(
            f"Materiality: {materiality.TIER_LABELS[tier]} — {materiality.TIER_SENTENCES[tier]}"
            + ("" if entry.get("materiality_rules") else " (graded under today's table; the entry predates grading)")
        )
    changes = entry.get("changes") or []
    if changes:
        lines.append("What a re-run found:")
        lines += [" - " + _change_line(c) for c in changes]
        # Route 2: the parties the ownership diff could not compare, per source.
        lines += [" - " + line for line in ownership_module.uncompared_sentence(changes, _source_words)]
    elif entry["tier"] in (wl.TIER_REGISTER, wl.TIER_PSC):
        lines.append("A full re-run found nothing else that differs from the last check.")
    else:
        lines.append("A full re-run found no difference from the last check.")
    lines += gleif_log_lines(entry.get("gleif_log"))
    checked = entry.get("checked") or []
    if checked:
        reached = [c for c in checked if c.get("liveness") in ("live", "cached", "snapshot", "curated")]
        dates = sorted({(c.get("retrieved_at") or "")[:10] for c in reached if c.get("retrieved_at")})
        lines.append(
            f"{len(reached)} source{'s' if len(reached) != 1 else ''} checked as a result"
            + (f" (retrieved {', '.join(ui_date(d) for d in dates if d)})" if dates else "")
            + "."
        )
    degraded = entry.get("degraded") or []
    if degraded:
        lines.append(
            "Could not check: "
            + ", ".join(sorted({d.get("source_id") for d in degraded if d.get("source_id")}))
            + " — absence of a finding there is not a clean result."
        )
    lines += _decision_lines(entry)
    return "\n".join(lines)


def _decision_lines(entry: dict[str, Any]) -> list[str]:
    """pKYC stage D: the entry's current decision as the content's last line
    — "Decision: reviewed, no action — 18 Oct 2026; evidence: saved report …";
    an earlier decision is counted, never repeated."""
    decision = entry.get("decision")
    if not decision:
        return []
    line = decisions_module.decision_sentence(decision)
    earlier = int(entry.get("decision_count") or 1) - 1
    if earlier > 0:
        line += f" Replaces {earlier} earlier decision{'s' if earlier != 1 else ''} on this entry."
    return [line]


def render_atom(
    *,
    feed_id: str,
    self_url: str,
    page_url: str,
    title: str,
    watches: list[dict[str, Any]],
    entries: list[dict[str, Any]],
    review_due: int = 0,
) -> str:
    updated = max([e["created_at"] for e in entries] + [w["added_at"] for w in watches], default=None)
    parts = [
        '<?xml version="1.0" encoding="utf-8"?>',
        '<feed xmlns="http://www.w3.org/2005/Atom">',
        f"  <title>{escape(title)}</title>",
        f"  <id>{escape(feed_id)}</id>",
        f'  <link rel="self" type="application/atom+xml" href="{escape(self_url, {chr(34): "&quot;"})}"/>',
        f'  <link rel="alternate" type="text/html" href="{escape(page_url, {chr(34): "&quot;"})}"/>',
        f"  <updated>{_atom_time(updated)}</updated>",
        "  <author><name>OpenCheck</name></author>",
        f"  <subtitle>{escape(_subtitle(watches, review_due=review_due))}</subtitle>",
        "  <generator>OpenCheck watchlist</generator>",
    ]
    frontend = _frontend_origin()
    for e in entries:
        link = f"{frontend}/?lei={e['lei']}" if e.get("lei") else page_url
        parts += [
            "  <entry>",
            f"    <id>urn:opencheck:watch-entry:{e['id']}</id>",
            f"    <title>{escape(_entry_title(e))}</title>",
            f'    <link rel="alternate" type="text/html" href="{escape(link, {chr(34): "&quot;"})}"/>',
            f"    <updated>{_atom_time(e['created_at'])}</updated>",
            f"    <published>{_atom_time(e['created_at'])}</published>",
            f'    <category term="{escape(e["tier"], {chr(34): "&quot;"})}"/>',
        ]
        if e.get("materiality") in materiality.TIERS:
            parts.append(
                f'    <category scheme="{materiality.ATOM_SCHEME}" term="{e["materiality"]}" '
                f'label="{escape(materiality.TIER_LABELS[e["materiality"]], {chr(34): "&quot;"})}"/>'
            )
        if context_module.contradicted(e.get("changes")):
            parts.append(
                f'    <category scheme="{context_module.ATOM_SCHEME}" '
                f'term="{context_module.ATOM_TERM_CONTRADICTED}" label="Contradicted an expectation"/>'
            )
        if e.get("decision"):
            status = e["decision"]["status"]
            parts.append(
                f'    <category scheme="{decisions_module.ATOM_SCHEME}" term="{escape(status, {chr(34): "&quot;"})}" '
                f'label="{escape(decisions_module.STATUS_LABELS.get(status, status), {chr(34): "&quot;"})}"/>'
            )
        parts += [
            f'    <content type="text">{escape(_entry_content(e))}</content>',
            "  </entry>",
        ]
    parts.append("</feed>")
    return "\n".join(parts) + "\n"


def _subtitle(watches: list[dict[str, Any]], *, review_due: int = 0) -> str:
    n = len(watches)
    due = f", {review_due} due a review" if review_due else ""
    return (
        f"{n} watched {'company' if n == 1 else 'companies'}{due}. Re-checked only when GLEIF, "
        "OpenSanctions or the Estonian e-Business Register publish a change to them — "
        "OpenCheck does not poll the registers."
    )
