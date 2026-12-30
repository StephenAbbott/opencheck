"""Proprietary sources stay out of every copy that leaves the instance.

Step 5 of the "OpenCheck Out" ticket. A data provider runs its own instance
and adds sources for its own API (``docs/source-plugins.md``). Its customers
see that data on the instance's pages, through ``/lookup`` and through the
MCP server's answers: that is the service. What must not happen by accident
is a **copy** of it leaving the instance: a download, a saved report anyone
with the link can read, or a summary written by an AI service. Stephen's
decision (9 Dec 2026): a proprietary source is kept out of every export and
saved report by default, and the provider opts in.

- An adapter declares ``proprietary = True`` (``sources.base.SourceAdapter``;
  the scaffold's template sets it). Its licence is then "Proprietary" in the
  licence matrix (``licensing``).
- ``OPENCHECK_SHARE_PROPRIETARY`` names the proprietary sources the provider
  lets into exports (comma-separated ids, or ``all``). An id that is not a
  proprietary source stops the app at start-up, as ``OPENCHECK_SOURCES_OFF``
  does: a typo must never quietly share or withhold.
- :func:`withheld` is the set held back on this instance; empty on
  opencheck.world, where no source is proprietary, so nothing changes there.

Where it applies (each caller passes ``withhold=True`` or calls this module):
``/export`` in every format, ``/export-network``, the PDF, Markdown and
discrepancy-note reports, ``/batch-export``, a saved report (stripped before
it is stored, so its page, its JSON and its exports are all without it) and
the AI summary (``/narrative``), whose evidence packet goes to an outside
model. MCP's ``opencheck_export_bods`` and ``opencheck_save_report`` reach
the same export and save paths.

What is held back from a run's events (:func:`withhold_events`): the
source's cards, errors, BODS statements, the relationships that name a
withheld party, every signal that comes from the source or points at one of
its statements, its cross-source links and name-only pairs, its licence
notices, liveness and disclosure entry. The subject profile, the verdict,
the integrated-ownership figures, the knowability chain and the graph shape
are worked out again from what is left, so no figure or sentence carries
what the withheld statements said. A ``withheld_sources`` event names the
withheld ids, so the copy says that something was left out and why.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date
from typing import Any, Iterable, Iterator, Mapping

#: The licence id a proprietary source is shown with when it states none of
#: its own that ``licensing`` knows.
PROPRIETARY_LICENSE = "Proprietary"

#: Said wherever a copy names what it left out.
WITHHELD_NOTE = (
    "Left out of this copy: {names}. Their licence does not allow "
    "OpenCheck to pass their data on in exports or saved reports; the "
    "instance shows it on screen only."
)

_ALL = "all"

#: Set while a copy that leaves the instance is being built. ``_lookup_impl``
#: and ``_register_lookup_impl`` read it, so a caller says "this is a copy"
#: once, around the call, and every path inside it (a batch's rows run as
#: tasks, which inherit the context) withholds.
_MAKING_COPY: ContextVar[bool] = ContextVar("opencheck_making_copy", default=False)


@contextmanager
def making_copy() -> Iterator[None]:
    """Around a lookup whose result leaves the instance: an export, a report
    file, a batch download, the AI summary."""
    token = _MAKING_COPY.set(True)
    try:
        yield
    finally:
        _MAKING_COPY.reset(token)


def is_making_copy() -> bool:
    return _MAKING_COPY.get()


class ProprietarySettingError(ValueError):
    """``OPENCHECK_SHARE_PROPRIETARY`` named something it cannot share."""


def _ids(value: str | None) -> list[str]:
    return [part.strip() for part in (value or "").split(",") if part.strip()]


def is_proprietary(adapter: Any) -> bool:
    return bool(getattr(adapter, "proprietary", False))


def select_withheld(sources: Mapping[str, Any], share: str | None = "") -> frozenset[str]:
    """The proprietary sources among ``sources`` that are not shared.

    ``share`` is ``OPENCHECK_SHARE_PROPRIETARY``: blank shares none, ``all``
    every one, else the named ids. A named id that no source has, or that is
    not proprietary, raises."""
    proprietary = {sid for sid, adapter in sources.items() if is_proprietary(adapter)}
    named = _ids(share)
    if [n.lower() for n in named] == [_ALL]:
        return frozenset()
    wrong = sorted(n for n in named if n not in proprietary)
    if wrong:
        raise ProprietarySettingError(
            "OPENCHECK_SHARE_PROPRIETARY names "
            + ", ".join(repr(n) for n in wrong)
            + ", which "
            + ("is not a proprietary source" if len(wrong) == 1 else "are not proprietary sources")
            + " on this instance. Only a source whose adapter sets proprietary = True "
            "can be named; GET /instance lists them."
        )
    return frozenset(proprietary - set(named))


def proprietary_sources() -> frozenset[str]:
    """Every proprietary source this instance runs."""
    from .sources import REGISTRY

    return frozenset(sid for sid, adapter in REGISTRY.items() if is_proprietary(adapter))


def withheld() -> frozenset[str]:
    """The proprietary sources this instance keeps out of exports and saved
    reports. Read on each call, so a test can change the setting."""
    from .config import get_settings
    from .sources import REGISTRY

    return select_withheld(REGISTRY, getattr(get_settings(), "share_proprietary", ""))


def withheld_note(source_ids: Iterable[str]) -> str | None:
    """The sentence a copy carries when it left sources out, or None."""
    from .sources import source_display_name

    ids = sorted(set(source_ids))
    if not ids:
        return None
    return WITHHELD_NOTE.format(names=", ".join(source_display_name(s) for s in ids))


# ---------------------------------------------------------------------------
# Statements, signals and the run's events
# ---------------------------------------------------------------------------


def _statement_source(stmt: Mapping[str, Any]) -> str:
    from .consistency import source_id_of

    return source_id_of(dict(stmt))


def _ids_of(stmt: Mapping[str, Any]) -> set[str]:
    return {v for v in (stmt.get("statementId"), stmt.get("recordId")) if isinstance(v, str)}


def filter_statements(
    statements: Iterable[dict[str, Any]], withheld_ids: frozenset[str]
) -> tuple[list[dict[str, Any]], set[str]]:
    """``statements`` without the withheld sources' own, and without a
    relationship that names a party only they supplied. Returns the kept
    statements and the ids (statementId and recordId) that were dropped."""
    from .bods.refs import party_ref

    stmts = list(statements)
    dropped: set[str] = set()
    kept_parties: set[str] = set()
    for s in stmts:
        if _statement_source(s) in withheld_ids:
            dropped |= _ids_of(s)
        elif s.get("recordType") in ("entity", "person"):
            kept_parties |= _ids_of(s)
    out: list[dict[str, Any]] = []
    for s in stmts:
        if _statement_source(s) in withheld_ids:
            continue
        if s.get("recordType") == "relationship":
            rd = s.get("recordDetails") or {}
            refs = {party_ref(rd.get("subject")), party_ref(rd.get("interestedParty"))}
            if any(r in dropped and r not in kept_parties for r in refs if r):
                dropped |= _ids_of(s)
                continue
        out.append(s)
    return out, dropped


def _mentions(value: Any, ids: set[str]) -> bool:
    if isinstance(value, str):
        return value in ids
    if isinstance(value, Mapping):
        return any(_mentions(v, ids) for v in value.values())
    if isinstance(value, (list, tuple)):
        return any(_mentions(v, ids) for v in value)
    return False


def keep_signal(signal: Mapping[str, Any], withheld_ids: frozenset[str], dropped: set[str]) -> bool:
    """False for a signal from a withheld source, or one whose evidence
    points at a withheld statement (a related-party match, a layer count
    over a path through it)."""
    if signal.get("source_id") in withheld_ids:
        return False
    return not _mentions(signal.get("evidence"), dropped)


def _by_source(items: Iterable[Mapping[str, Any]] | None, withheld_ids: frozenset[str]) -> list[Any]:
    return [i for i in items or [] if (i or {}).get("source_id") not in withheld_ids]


def _keys_without(mapping: Mapping[str, Any] | None, withheld_ids: frozenset[str]) -> dict[str, Any]:
    return {
        k: v
        for k, v in (mapping or {}).items()
        if k not in withheld_ids and k.split(":", 1)[0] not in withheld_ids
    }


def _link_kept(link: Mapping[str, Any], withheld_ids: frozenset[str]) -> dict[str, Any] | None:
    hits = [h for h in link.get("hits") or [] if h.get("source_id") not in withheld_ids]
    if len(hits) < 2:
        return None
    from .sources import lineage

    return {
        **link,
        "hits": hits,
        "independent_source_count": lineage.independent_count(h["source_id"] for h in hits),
    }


def _hit_source(payload: Any) -> str | None:
    if isinstance(payload, Mapping):
        return payload.get("source_id")
    return getattr(payload, "source_id", None)


#: Events that belong to one source, named by ``source_id``.
_PER_SOURCE_EVENTS = frozenset(
    {"hit", "source_started", "source_completed", "source_error", "deepen_error"}
)

Event = tuple[str, Any]


def withhold_events(
    subject: str, events: Iterable[Event], withheld_ids: frozenset[str] | None = None
) -> list[Event]:
    """A run's event stream without the withheld sources (see the module
    docstring). ``subject`` is the run's subject reference (an LEI, or a
    register-anchored run's ``SCHEME:id``). Returns the events unchanged when
    nothing is withheld or no withheld source took part."""
    events = list(events)
    w = withheld() if withheld_ids is None else frozenset(withheld_ids)
    if not w:
        return events
    bods_all = [
        s for name, p in events if name == "deepen_result" for s in (p.get("bods") or [])
    ]
    took_part = any(
        (name in _PER_SOURCE_EVENTS or name == "deepen_result") and _hit_source(p) in w
        for name, p in events
    ) or any(_statement_source(s) in w for s in bods_all) or any(
        # A paid source left for the reader to fetch (``paid_sources``) is
        # named in the run even when it was never asked.
        name == "on_demand_sources"
        and any(o.get("source_id") in w for o in p.get("sources") or [])
        for name, p in events
    )
    if not took_part:
        return events

    # Every statement of the run, so a kept source's relationship to a party
    # only a withheld source supplied is found; a withheld source's own
    # deepen result is dropped whole.
    kept_bods, dropped = filter_statements(bods_all, w)
    for name, p in events:
        if name == "deepen_result" and p.get("source_id") in w:
            for s in p.get("bods") or []:
                dropped |= _ids_of(s)
    kept_bods = [s for s in kept_bods if not _ids_of(s) <= dropped]
    kept_ids = {i for s in kept_bods for i in _ids_of(s)}

    from .graph_shape import _graph_shape
    from .integrated_ownership import for_lookup as _integrated_for
    from .knowability import chain_for_lei
    from .ownership_answer import for_lookup as _answer_for
    from .subject_profile import build_subject_profile
    from .unread_parties import without as _unread_without
    from .verdict import build_verdict

    profile: dict[str, Any] | None = None
    integrated: dict[str, Any] | None = None
    disclosure: dict[str, Any] | None = None
    out: list[Event] = []
    for name, p in events:
        if name in _PER_SOURCE_EVENTS and _hit_source(p) in w:
            continue
        if name == "deepen_result":
            if p.get("source_id") in w:
                continue
            p = {
                **p,
                "bods": [s for s in p.get("bods") or [] if _ids_of(s) & kept_ids],
                "risk_signals": [
                    s for s in p.get("risk_signals") or [] if keep_signal(s, w, dropped)
                ],
            }
        elif name == "sources_applicable":
            p = {**p, "source_ids": [s for s in p.get("source_ids") or [] if s not in w]}
        elif name == "on_demand_sources":
            p = {**p, "sources": [s for s in p.get("sources") or [] if s.get("source_id") not in w]}
        elif name == "bods_counts":
            p = {
                **p,
                "counts": _keys_without(p.get("counts"), w),
                "breakdown": _keys_without(p.get("breakdown"), w),
            }
        elif name == "cross_source_links":
            p = {
                **p,
                "links": [
                    k for k in (_link_kept(link, w) for link in p.get("links") or []) if k
                ],
            }
        elif name == "possibly_same_entities":
            p = {
                **p,
                "pairs": [
                    pair for pair in p.get("pairs") or []
                    if pair.get("a") not in dropped and pair.get("b") not in dropped
                    and pair.get("a_source") not in w and pair.get("b_source") not in w
                ],
            }
        elif name == "declaration_subjects":
            p = {**p, "subjects": _keys_without(p.get("subjects"), w)}
        elif name == "subject_profile":
            old = p.get("profile") or {}
            profile = build_subject_profile(
                subject,
                kept_bods,
                lei_registration=old.get("lei_registration"),
                lei_successor=old.get("lei_successor"),
            )
            if profile is not None and "ted_eu" not in w and old.get("eu_contract_note"):
                profile["eu_contract_note"] = old["eu_contract_note"]
            p = {**p, "profile": profile}
        elif name == "knowability_chain":
            p = chain_for_lei(subject, kept_bods)
        elif name == "integrated_ownership":
            p = _integrated_for(subject, kept_bods, str((p or {}).get("as_of") or date.today().isoformat()))
            integrated = p
        elif name == "disclosure_status":
            p = {**p, "sources": _keys_without(p.get("sources"), w)}
            disclosure = p
        elif name == "ownership_answer":
            # Rebuilt, never edited: a withheld source may have written it.
            p = _answer_for(
                kept_bods,
                jurisdiction=next((
                    e.get("jurisdiction") for n, e in events if n in ("gleif_done", "register_done")
                ), None),
                integrated=integrated, disclosure=disclosure,
            )
            if p is None:
                continue
        elif name == "risk_signals":
            signals = [s for s in p.get("signals") or [] if keep_signal(s, w, dropped)]
            degraded = _by_source(p.get("degraded_sources"), w)
            p = {
                **p,
                "signals": signals,
                "degraded_sources": degraded,
                "source_liveness": _keys_without(p.get("source_liveness"), w),
                "openaleph_screening": [
                    m for m in p.get("openaleph_screening") or [] if not _mentions(m, dropped)
                ],
                "parties_not_screened": _unread_without(p.get("parties_not_screened"), dropped),
                "graph_shape": _graph_shape(kept_bods, signals),
                "verdict": build_verdict(
                    signals, degraded,
                    register_status=(profile or {}).get("register_status"),
                ),
            }
        elif name == "done":
            p = {**p, "license_notices": _by_source(p.get("license_notices"), w)}
            out.append(("withheld_sources", {"source_ids": sorted(w & _took_part_ids(events))}))
        out.append((name, p))
    return out


def _took_part_ids(events: list[Event]) -> frozenset[str]:
    ids: set[str] = set()
    for name, p in events:
        if name in _PER_SOURCE_EVENTS or name == "deepen_result":
            sid = _hit_source(p)
            if sid:
                ids.add(sid)
        if name == "deepen_result":
            ids |= {_statement_source(s) for s in p.get("bods") or []}
    return frozenset(ids)


def withhold_report(payload: Any, withheld_ids: frozenset[str] | None = None) -> Any:
    """A folded ``ReportResponse`` (the free-text ``/export?q=`` path, which
    has no event stream) without the withheld sources: their hits,
    statements, signals, links, errors and notices. Returns the payload
    unchanged when nothing is withheld or none took part."""
    w = withheld() if withheld_ids is None else frozenset(withheld_ids)
    if not w:
        return payload
    took = {h.source_id for h in payload.hits} | {_statement_source(s) for s in payload.bods}
    took |= set(payload.errors)
    if not took & w:
        return payload
    bods, dropped = filter_statements(payload.bods, w)
    signals = [s for s in payload.risk_signals if keep_signal(s, w, dropped)]
    degraded = _by_source(payload.degraded_sources, w)
    from .verdict import build_verdict

    return payload.model_copy(
        update={
            "hits": [h for h in payload.hits if h.source_id not in w],
            "errors": {k: v for k, v in payload.errors.items() if k not in w},
            "cross_source_links": [
                k for k in (_link_kept(link, w) for link in payload.cross_source_links) if k
            ],
            "risk_signals": signals,
            "bods": bods,
            "license_notices": _by_source(payload.license_notices, w),
            "possibly_same_entities": [
                pair for pair in payload.possibly_same_entities
                if pair.get("a") not in dropped and pair.get("b") not in dropped
            ],
            "degraded_sources": degraded,
            "verdict": build_verdict(signals, degraded),
            "withheld_sources": sorted(took & w),
        }
    )


def withhold_statements(
    statements: Iterable[dict[str, Any]], withheld_ids: frozenset[str] | None = None
) -> tuple[list[dict[str, Any]], list[str]]:
    """A posted BODS bundle (``/export-network``) without the withheld
    sources' statements; also returns which withheld sources were present."""
    stmts = list(statements)
    w = withheld() if withheld_ids is None else frozenset(withheld_ids)
    if not w:
        return stmts, []
    present = sorted({_statement_source(s) for s in stmts} & w)
    if not present:
        return stmts, []
    kept, _ = filter_statements(stmts, w)
    return kept, present


#: The response header a downloaded file that is not a zip (no manifest)
#: names the withheld sources in.
WITHHELD_HEADER = "X-OpenCheck-Withheld-Sources"


def withheld_headers(source_ids: Iterable[str]) -> dict[str, str]:
    ids = sorted(set(source_ids))
    return {WITHHELD_HEADER: ",".join(ids)} if ids else {}
