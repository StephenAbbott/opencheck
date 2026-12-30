"""Cross-check related-party names against OpenSanctions and EveryPolitician.

Why this exists
---------------

``/lookup`` today is *identifier-driven*: it bridges GLEIF / Companies
House / Wikidata via LEI / GB-COH / Q-ID. Once we have the BODS bundle
for a subject (which, post-Open-Ownership-override, includes its full
PSC / officer / parent chain), the *names* of the related parties
themselves are still un-checked. That means a sanctioned PSC behind a
clean shell company, or a PEP officer of an otherwise innocuous
holding, would not surface in the risk panel.

This module closes that gap. After the BODS bundle is assembled, every
``personStatement`` and every ``entityStatement`` has its name
(and where available its birth-year) searched against OpenSanctions
and EveryPolitician. Fuzzy matches above a similarity threshold
become scoped risk signals — ``RELATED_PEP`` or ``RELATED_SANCTIONED``
— attached to the related party's statement id, so the UI can place
them next to the right node in the graph rather than at the subject
level.

Scope notes
-----------

* OS and EP only for now. Wikidata SPARQL-by-name is too noisy for a
  deterministic check; revisit when the RDF/Oxigraph backbone lands.
* Bounded by ``max_targets`` to keep the request volume sane on
  large groups. Since Phase 279 the targets are deduped across sources
  and ranked (``related_targets``: current before former, owners and
  officers first, direct links before indirect), and a cap that leaves
  anyone unread is reported as a ``truncated`` ``DegradedSource``.
  Before, the first N in bundle order were read and the rest dropped
  silently, so the result depended on which sources happened to answer.
* Related persons go to OpenSanctions as one batched ``POST /match``
  (FollowTheMoney ``Person`` examples carrying the name, birth year and
  nationalities; the batched-/match ticket, 10 Nov 2026) rather than one
  ``/search`` each. OpenSanctions' score only orders the candidates; every
  gate below still decides. Entities, the Phase 290 subject screen and
  EveryPolitician stay name by name.
* Persons get checked for both ``RELATED_PEP`` and
  ``RELATED_SANCTIONED``. Entities only for ``RELATED_SANCTIONED``
  (entities can't be PEPs).
* Live mode + an OpenSanctions API key are required. Without them
  the module is a no-op — there's no useful "stub" cross-check to
  fabricate.
"""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass, field
from typing import Any, Literal

from . import names, opensanctions_prefilter
from .config import get_settings
from .matching import is_matchable_name
from .reconcile import birth_years, gives_no_merge_key
from .risk import (
    _DEBARMENT_TOPICS,
    _PEP_TOPICS,
    DEGRADED_CHECK_LABELS,
    DEGRADED_NOT_CONFIGURED,
    DEGRADED_TRUNCATED,
    OPENCHECK_SOURCE_ID,
    DegradedSource,
    RiskSignal,
    classify_degradation_reason,
    classify_export_topics,
    classify_sanction_topics,
    former_party_ids,
    pick_degradation_reason,
)
from . import debarment, pep_wording, related_targets, risk as _risk, trade_risk
from .sources import REGISTRY, SearchKind, SourceHit, source_display_name
from .subject_identity import subject_identity

_LOG = logging.getLogger(__name__)


# Risk code names — match strings used by the frontend's
# RISK_PRESENTATION map.
RELATED_PEP = "RELATED_PEP"
#: Phase 247 — a related party who is a PEP only through a position at the
#: looked-up company itself (the board of a state-owned enterprise, read from
#: OpenSanctions' ``no_brreg``-style datasets). Emitted by ``pep_merge`` as
#: ``kind="context"``, never by the screens below.
RELATED_PEP_SUBJECT_ROLE = "RELATED_PEP_SUBJECT_ROLE"
#: A related person who is a PEP but whose only link to the company is a role
#: the company's register has ended, or does not name them in. Emitted by
#: ``register_roles`` as ``kind="context"``, never by the screens below.
RELATED_PEP_NOT_CURRENT = "RELATED_PEP_NOT_CURRENT"
#: AMLA draft risk factor guidelines, Section 6 paras 6-7: a co-owner of an
#: entity with a corroborated PEP. Emitted by ``joint_bo`` as
#: ``kind="context"``, never by the screens below.
JOINT_BO_WITH_PEP = "JOINT_BO_WITH_PEP"
RELATED_SANCTIONED = "RELATED_SANCTIONED"
RELATED_COUNTER_SANCTIONED = "RELATED_COUNTER_SANCTIONED"
RELATED_SANCTIONS_CONTROLLED = "RELATED_SANCTIONS_CONTROLLED"
RELATED_SANCTIONS_LINKED = "RELATED_SANCTIONS_LINKED"
RELATED_DEBARMENT = "RELATED_DEBARMENT"
RELATED_INVESTOR_EXCLUSION = "RELATED_INVESTOR_EXCLUSION"
RELATED_EXPORT_CONTROLLED = "RELATED_EXPORT_CONTROLLED"
RELATED_EXPORT_CONTROL_LINKED = "RELATED_EXPORT_CONTROL_LINKED"
RELATED_EXPORT_RISK = "RELATED_EXPORT_RISK"
RELATED_TRADE_RISK_REPORTED = "RELATED_TRADE_RISK_REPORTED"

#: Phase 290: the subject-level code each related-party code becomes when
#: the match is the looked-up company's own name. A subject anchored on a
#: register number has no LEI-keyed OpenSanctions record to be screened
#: through, so its names are screened here once and worded as the company's
#: own — the same arrangement ``icij_check`` has always needed, because ICIJ
#: has no subject-level adapter for anyone. ``RELATED_PEP`` has no entry:
#: entities are never PEPs, and the subject is an entity.
_SUBJECT_CODE: dict[str, str] = {
    RELATED_SANCTIONED: _risk.SANCTIONED,
    RELATED_COUNTER_SANCTIONED: _risk.COUNTER_SANCTIONED,
    RELATED_SANCTIONS_CONTROLLED: _risk.SANCTIONS_CONTROLLED,
    RELATED_SANCTIONS_LINKED: _risk.SANCTIONS_LINKED,
    RELATED_DEBARMENT: _risk.DEBARMENT,
    RELATED_INVESTOR_EXCLUSION: _risk.INVESTOR_EXCLUSION,
    RELATED_EXPORT_CONTROLLED: _risk.EXPORT_CONTROLLED,
    RELATED_EXPORT_CONTROL_LINKED: _risk.EXPORT_CONTROL_LINKED,
    RELATED_EXPORT_RISK: _risk.EXPORT_RISK,
    RELATED_TRADE_RISK_REPORTED: _risk.TRADE_RISK_REPORTED,
}

#: Name of this derived check in ``DegradedSource.check`` records.
CHECK_NAME = "cross_source_names"

#: How many distinct related parties one lookup screens (Phase 279: after
#: dedupe and ranking — see ``related_targets``).
MAX_TARGETS = 25

#: Which signals each upstream source contributes — the codes whose absence
#: becomes unreliable when that source's probes fail (issue #50).
_AFFECTED_BY_SOURCE: dict[str, list[str]] = {
    "opensanctions": [
        RELATED_SANCTIONED,
        RELATED_COUNTER_SANCTIONED,
        RELATED_SANCTIONS_CONTROLLED,
        RELATED_SANCTIONS_LINKED,
        RELATED_DEBARMENT,
        RELATED_EXPORT_CONTROLLED,
        RELATED_EXPORT_CONTROL_LINKED,
        RELATED_EXPORT_RISK,
        RELATED_TRADE_RISK_REPORTED,
        RELATED_PEP,
    ],
    "everypolitician": [RELATED_PEP],
}


# OpenSanctions topic taxonomy — imported from ``risk.py``, which owns it,
# and re-exported here because ``openaleph_check`` reuses this module's
# ladder. These sets used to be a second hand-maintained copy "so the
# cross-check can be reasoned about in isolation"; in practice that meant
# ``sanction.control`` was mis-classified identically in every copy. The
# sanction family is now split by ``classify_sanction_topics`` — never
# hand-roll a ``startswith("sanction")`` test again.


# ---------------------------------------------------------------------
# Public surface
# ---------------------------------------------------------------------


@dataclass
class NameMatch:
    """One record a related party's name matched, with the party it came from."""

    source_id: str
    hit: SourceHit
    target_name: str
    subject_statement_id: str
    #: Phase 220 — every link the related party has in the bundle has ended.
    former: bool = False


@dataclass
class NameScreen:
    """What the related-party name screen actually did, for the caller to show.

    EveryPolitician is queried on every lookup that reaches this module — each
    related person's name goes to it — but it is queried from the *risk* stage
    rather than the source dispatch, so nothing in the report said so. It had
    no card, no freshness note and no place in "N of N sources answered", and
    a reader comparing it with OpenSanctions could only conclude it was never
    checked.

    This is the out-collector that lets the pipeline say what happened.
    ``names_screened`` is the number of related parties the screen actually
    read (post-cap), and ``matches`` are the hits that produced a signal, kept
    whole so the card can show the record rather than a restatement of it.
    Each match carries the **related party's** name as well as the record's:
    they are similar by construction, and the sentence on the row is about the
    party named in the company's records, not about the politician.
    """

    names_screened: int = 0
    matches: list[NameMatch] = field(default_factory=list)
    #: The related parties the screen did not read, by who failed to read
    #: them: ``opencheck`` for its own limit, a source id for a failed search.
    #: Statement ids only, like everything else that leaves a screen.
    unread: dict[str, list[dict[str, Any]]] = field(default_factory=dict)

    def missed(self, source_id: str, target: dict[str, Any]) -> None:
        """Note one party ``source_id`` did not read. A party read under two
        spellings is one party."""
        party = related_targets.unread_party(target)
        rows = self.unread.setdefault(source_id, [])
        if party["statement_ids"] and party not in rows:
            rows.append(party)


async def assess_cross_source_names(
    bods: list[dict[str, Any]],
    *,
    max_targets: int = MAX_TARGETS,
    min_score: float = names.NAME_MATCH_THRESHOLD,
    degraded: list[DegradedSource] | None = None,
    screen: NameScreen | None = None,
    subject_lei: str | None = None,
    screen_subject: bool = False,
) -> list[RiskSignal]:
    """Return scoped ``RELATED_*`` risk signals for related parties in
    the BODS bundle that match an OpenSanctions / EveryPolitician
    record by name.

    ``subject_lei`` (Phase 235) names the looked-up company: its statements
    — every source's, found by identifier (``subject_identity``) — are not
    related parties and are not screened here. The subject is screened at
    subject level by the LEI-keyed OpenSanctions adapter; screening it again
    here counted its own listing a second time as third-party exposure.
    ``None`` keeps the old behaviour, for callers screening a bundle whose
    anchor is not the looked-up company (the register hop in ``/expand-layer``).

    ``screen_subject`` (Phase 290) is for a subject that has no LEI — a
    lookup anchored on a register number, ``subject_lei`` written
    ``<SCHEME>:<id>``. No LEI-keyed adapter screens such a subject, so its
    own names are screened here once (``_subject_targets``), outside the
    related-party cap, and a match carries the subject-level code
    (``SANCTIONED``, not ``RELATED_SANCTIONED``) and is worded as the
    company's own, anchored on ``evidence.statement_id`` like every subject
    finding. ``EveryPolitician`` is not consulted for it: the subject is an
    entity, and entities are never PEPs.

    ``degraded`` is an optional out-collector (issue #50): when the screen
    could not fully run — missing API key in live mode, upstream errors,
    timeouts — a :class:`DegradedSource` record per affected source is
    appended so callers can surface "this is not a clean screen" instead
    of letting the empty result pass for one. Records carry counts only,
    never the related-party names being screened.

    No-op (returns ``[]``) when:

    * Live mode is off — offline/demo mode is expected, not a degradation.
    * The bundle has no person/entity statements (nothing to screen, so
      nothing degraded either).
    * No OpenSanctions API key is configured in live mode — ``[]`` with
      ``not_configured`` degradation records.
    """
    if not bods:
        return []

    settings = get_settings()
    if not settings.allow_live:
        # Offline/demo mode — expected, not a degradation. Debug only.
        _LOG.debug("Cross-source name screening skipped: live mode is off.")
        return []

    identity = subject_identity(subject_lei, bods)
    selection = related_targets.select(
        _collect_targets(bods, exclude=identity.statement_ids),
        bods,
        limit=max_targets,
        subject_ids=identity.statement_ids,
    )
    subject_targets = _subject_targets(identity) if screen_subject else []
    _pool_identifiers(selection.screened, bods)
    targets = subject_targets + selection.screened
    if not targets:
        return []

    if not settings.opensanctions_api_key:
        # Live mode but no key: the screen genuinely cannot run, and an
        # empty result would otherwise look identical to a clean screen.
        _LOG.warning(
            "Cross-source name screening disabled: OPENSANCTIONS_API_KEY is not "
            "set while live mode is on. RELATED_SANCTIONED / RELATED_PEP signals "
            "will be absent for every lookup — this is NOT a clean screen."
        )
        if degraded is not None:
            for source_id, affected in _AFFECTED_BY_SOURCE.items():
                degraded.append(
                    DegradedSource(
                        source_id=source_id,
                        check=CHECK_NAME,
                        affected_signals=list(affected),
                        detail=(
                            "OPENSANCTIONS_API_KEY is not configured while live "
                            f"mode is on; {selection.total} related-party name(s) "
                            "were not screened."
                        ),
                        reason=DEGRADED_NOT_CONFIGURED,
                    )
                )
        return []

    # The screen is going to run: record what it is about to read, so a
    # caller can say "14 names screened" rather than inferring it from the
    # signals, which only exist where something matched.
    if screen is not None:
        screen.names_screened = len(targets)
        for party in selection.left_out:
            screen.missed(OPENCHECK_SOURCE_ID, party)
    if selection.truncated and degraded is not None:
        # Phase 279: the cap left parties unread. The screen ran, so this is
        # not an upstream failure — but an unread party reads exactly like a
        # screened, clean one, which is the silent-green class issue #50
        # exists for. Counts only; the source is OpenCheck's own limit.
        degraded.append(
            DegradedSource(
                source_id=OPENCHECK_SOURCE_ID,
                check=CHECK_NAME,
                affected_signals=list(_AFFECTED_BY_SOURCE["opensanctions"]),
                detail=selection.detail(DEGRADED_CHECK_LABELS[CHECK_NAME]),
                reason=DEGRADED_TRUNCATED,
            )
        )

    # Related persons go to OpenSanctions together, as one batched
    # ``/match`` (``_os_person_batch``); entities, and every EveryPolitician
    # probe, still go name by name. The batch runs beside the per-target
    # probes, and each person's probe waits only for its own answer.
    os_batch = _os_person_batch(targets)
    tasks: list[asyncio.Task] = []
    for index, target in enumerate(targets):
        tasks.append(
            asyncio.create_task(
                _check_target(
                    target,
                    min_score=min_score,
                    os_batch=os_batch,
                    batch_key=str(index),
                )
            )
        )
    results = await asyncio.gather(*tasks, return_exceptions=True)
    if os_batch is not None and not os_batch.done():
        os_batch.cancel()

    signals: list[RiskSignal] = []
    # Failure bookkeeping. An adapter error must not poison the rest of
    # the bundle, but it must not pass for "screened, nothing found"
    # either — a silently-dropped sanctions probe is a false negative.
    # Counts only: the target names are people/companies from the
    # subject's ownership graph and must not reach hosted logs or the
    # DegradedSource records built from these tallies.
    failed_by_source: dict[str, dict[str, int]] = {}
    target_errors = 0
    target_error_reasons: dict[str, int] = {}
    for index, r in enumerate(results):
        # The subject's own names come first and are not a related party.
        related = targets[index] if index >= len(subject_targets) else None
        if isinstance(r, BaseException):
            target_errors += 1
            if screen is not None and related is not None:
                screen.missed(OPENCHECK_SOURCE_ID, related)
            reason = classify_degradation_reason(r)
            target_error_reasons[reason] = target_error_reasons.get(reason, 0) + 1
            _LOG.warning(
                "Cross-source screening: probe for one related party raised "
                "%s: %s (that party was not screened).",
                type(r).__name__,
                r,
            )
            continue
        target_signals, failures, ep_matches = r
        signals.extend(target_signals)
        if screen is not None:
            for hit, target in ep_matches:
                # One row per statement of the party (Phase 279 dedupe): the
                # card for each source that named them keeps its match.
                for sid in target.get("statement_ids") or [target.get("statement_id")]:
                    if any(
                        m.hit.hit_id == hit.hit_id and m.subject_statement_id == sid
                        for m in screen.matches
                    ):
                        continue  # a second spelling of the party, same record
                    screen.matches.append(
                        NameMatch(
                            source_id="everypolitician",
                            hit=hit,
                            target_name=str(target.get("name") or ""),
                            subject_statement_id=str(sid or ""),
                            former=bool(target.get("former")),
                        )
                    )
        for source_id, reason in failures.items():
            by_reason = failed_by_source.setdefault(source_id, {})
            by_reason[reason] = by_reason.get(reason, 0) + 1
            if screen is not None and related is not None:
                screen.missed(source_id, related)

    if failed_by_source or target_errors:
        detail = ", ".join(
            f"{source_id} failed for {sum(reasons.values())} of {len(targets)} name(s)"
            for source_id, reasons in sorted(failed_by_source.items())
        )
        if target_errors:
            extra = f"{target_errors} of {len(targets)} name(s) errored outright"
            detail = f"{detail}; {extra}" if detail else extra
        _LOG.warning(
            "Cross-source screening degraded for this lookup (%s): "
            "RELATED_SANCTIONED / RELATED_PEP signals may be incomplete — "
            "an empty result here is not a clean screen.",
            detail,
        )
        if degraded is not None:
            for source_id, reasons in sorted(failed_by_source.items()):
                count = sum(reasons.values())
                degraded.append(
                    DegradedSource(
                        source_id=source_id,
                        check=CHECK_NAME,
                        affected_signals=list(
                            _AFFECTED_BY_SOURCE.get(source_id, [])
                        ),
                        detail=(
                            f"Search failed for {count} of {len(targets)} "
                            "related-party name(s); those parties were not "
                            "screened against this source."
                        ),
                        reason=pick_degradation_reason(reasons),
                    )
                )
            if target_errors:
                # The probe died before reaching either upstream, so no
                # single source can be blamed — every RELATED_* code is
                # potentially incomplete.
                degraded.append(
                    DegradedSource(
                        source_id=OPENCHECK_SOURCE_ID,
                        check=CHECK_NAME,
                        affected_signals=list(
                            _AFFECTED_BY_SOURCE["opensanctions"]
                        ),
                        detail=(
                            f"Screening errored for {target_errors} of "
                            f"{len(targets)} related-party name(s) before "
                            "reaching the upstream sources."
                        ),
                        reason=pick_degradation_reason(target_error_reasons),
                    )
                )
    # A deduped party was screened once; its result is one signal per record
    # naming every statement of the party (Phase 279, Stephen: attach to
    # both; Phase 282: one signal, not one copy per statement).
    return _dedupe(related_targets.attach_to_party(signals, targets))


# ---------------------------------------------------------------------
# Target extraction
# ---------------------------------------------------------------------


_KIND_PERSON = "person"
_KIND_ENTITY = "entity"


def screened_statement_ids(
    bods: list[dict[str, Any]],
    subject_lei: str | None,
    *,
    max_targets: int = MAX_TARGETS,
) -> set[str] | None:
    """The statementIds of the related parties ``assess_cross_source_names``
    reads for this bundle, or None when it reads no one (offline, or no key).

    The same selection over the same statements, so it says *which* parties
    the limit left out where a ``DegradedSource`` may only count them. It says
    who was chosen, not whether their probe succeeded: read it beside
    ``degraded_sources``."""
    settings = get_settings()
    if not settings.allow_live or not settings.opensanctions_api_key:
        return None
    subject = subject_identity(subject_lei, bods).statement_ids
    selection = related_targets.select(
        _collect_targets(bods, exclude=subject), bods, limit=max_targets, subject_ids=subject
    )
    return {str(sid) for t in selection.screened for sid in t["statement_ids"]}


def _collect_targets(
    bods: list[dict[str, Any]], *, exclude: frozenset[str] | set[str] = frozenset()
) -> list[dict[str, Any]]:
    """Pull ``{kind, statement_id, name, birth_year, former}`` records out
    of every person and entity statement in the bundle.

    ``exclude`` is the subject identity set's statementIds (Phase 235,
    ``subject_identity``): the looked-up company's own statements are not
    related parties and are never targets.

    Skips placeholder shapes (``unknownPerson`` / ``anonymousEntity``)
    — they have no checkable name. Skips records with empty names.

    ``former`` (Phase 220) is ``True`` for a party whose every link in the
    bundle has ended — a ceased PSC, a resigned director
    (``risk.former_party_ids``). Former parties are still screened: a former
    PSC of a sanctioned company is still relevant to due diligence (Stephen,
    17 Sept 2026). The signal says "former" instead.
    """
    former = former_party_ids(bods)
    officers = related_targets.officer_only_entity_ids(bods)
    out: list[dict[str, Any]] = []
    for stmt in bods:
        record_type = stmt.get("recordType") or stmt.get("statementType", "").replace(
            "Statement", ""
        )
        rd = stmt.get("recordDetails") or {}
        sid = stmt.get("statementId") or ""
        if not sid or sid in exclude:
            continue
        if record_type == "person":
            person_type = rd.get("personType") or stmt.get("personType")
            if person_type and person_type != "knownPerson":
                continue
            name = _person_full_name(rd)
            if not name:
                continue
            out.append(
                {
                    "kind": _KIND_PERSON,
                    "statement_id": sid,
                    "name": name,
                    "birth_year": _person_birth_year(rd),
                    "nationalities": _person_nationalities(rd),
                    "former": sid in former,
                }
            )
        elif record_type == "entity":
            entity_type = (
                (rd.get("entityType") or {}).get("type")
                if isinstance(rd.get("entityType"), dict)
                else stmt.get("entityType")
            )
            if entity_type in {"anonymousEntity", "unknownEntity"}:
                continue
            name = rd.get("name") or stmt.get("name")
            if not name:
                continue
            target = {
                "kind": _KIND_ENTITY,
                "statement_id": sid,
                "name": name.strip(),
                "birth_year": None,
                "nationalities": (),
                "former": sid in former,
                # Its jurisdiction and address countries: what a company
                # offers, beside an identifier, to confirm a name match.
                "countries": sorted(_entity_countries(rd)),
            }
            if sid in officers:
                # Phase 293: a company named only as an officer must share a
                # country with the record to count for more than ``low``.
                target["officer_entity"] = True
            out.append(target)
    return out


def _entity_countries(rd: dict[str, Any]) -> set[str]:
    """Lower-case alpha-2 codes of an entity's jurisdiction and of every
    address it carries (for an entity, a correspondence address does say
    where it is — unlike a person's service address, Phase 282)."""
    found: set[str] = set()

    def _add(code: Any) -> None:
        text = str(code or "").strip()
        if re.match(r"^[A-Za-z]{2}(-|$)", text):
            found.add(text[:2].lower())

    juris = rd.get("jurisdiction")
    if isinstance(juris, dict):
        _add(juris.get("code"))
    for addr in rd.get("addresses") or []:
        if isinstance(addr, dict):
            country = addr.get("country")
            _add(country.get("code") if isinstance(country, dict) else country)
    return found


def _person_full_name(rd: dict[str, Any]) -> str:
    """Pick a usable display name from the BODS person statement.

    BODS stores ``names`` as a list of ``{type, fullName, ...}``. The v0.4
    ``nameType`` codelist is ``legal``, ``translation``, ``transliteration``,
    ``former``, ``alternative``, ``birth`` — **there is no ``individual``**,
    whatever secondary summaries of the standard say, and OpenCheck has never
    emitted one. The old preference for it was therefore dead code, and this
    function survived on the accident that ``make_person_statement`` puts the
    legal name first. Once a statement carries a source's aliases too, that
    accident is load-bearing — so ask for the type.

    ``individual`` is still honoured after ``legal`` because third-party BODS
    data may carry it; the first entry with a ``fullName`` remains the last
    resort.
    """
    names = rd.get("names") or []
    if not isinstance(names, list):
        return ""
    def _typed(wanted: str) -> dict[str, Any] | None:
        return next(
            (
                n
                for n in names
                if isinstance(n, dict) and n.get("type") == wanted and n.get("fullName")
            ),
            None,
        )

    pick = _typed("legal") or _typed("individual") or next(
        (n for n in names if isinstance(n, dict) and n.get("fullName")),
        None,
    )
    if pick is None:
        return ""
    full = pick.get("fullName") or ""
    if full:
        return full.strip()
    given = pick.get("givenName") or ""
    family = pick.get("familyName") or ""
    return f"{given} {family}".strip()


def _person_birth_year(rd: dict[str, Any]) -> int | None:
    bd = rd.get("birthDate") or ""
    m = re.match(r"(\d{4})", bd)
    return int(m.group(1)) if m else None


def _person_nationalities(rd: dict[str, Any]) -> tuple[str, ...]:
    """ISO codes from the BODS person statement's ``nationalities``.

    BODS models these as ``[{"name": …, "code": "GB"}, …]``; only the code
    is usable for comparison, since the name is free text in the
    register's own language.
    """
    out: list[str] = []
    for nat in rd.get("nationalities") or ():
        if isinstance(nat, dict):
            code = nat.get("code")
            if isinstance(code, str) and code.strip():
                out.append(code.strip())
    return tuple(out)


# ---------------------------------------------------------------------
# Per-target probe
# ---------------------------------------------------------------------


async def _counted(purpose: str, awaitable: Any) -> Any:
    """Await ``awaitable`` with its OpenSanctions requests counted under
    ``purpose`` (``opensanctionsstats``)."""
    from . import opensanctionsstats

    with opensanctionsstats.purpose(purpose):
        return await awaitable


def _os_person_batch(
    targets: list[dict[str, Any]],
) -> asyncio.Task[dict[str, list[SourceHit] | BaseException]] | None:
    """Start one batched OpenSanctions ``/match`` for every person target
    (the batched-/match ticket, 10 Nov 2026), keyed by the target's position.

    Persons only: the ticket moves related-party *person* screening, where
    ``/match`` scoring on birth date and nationality helps; entities stay on
    ``/search``. ``None`` — every target probed name by name, as before —
    when there is no person to screen or the registered adapter cannot batch
    (a test double that only answers ``search``).

    The batch decides nothing about a match: each person's hits go through
    ``_signals_from_os`` and its gates exactly as ``/search`` hits did, and a
    failed batch is that source failing for each of those names, so the
    degraded-source records read as they always have.
    """
    os_adapter = REGISTRY.get("opensanctions")
    match_persons = getattr(os_adapter, "match_persons", None)
    if match_persons is None:
        return None
    queries = {
        str(index): {
            "name": target["name"],
            "birth_year": target.get("birth_year"),
            "nationalities": tuple(target.get("nationalities") or ()),
        }
        for index, target in enumerate(targets)
        if target["kind"] == _KIND_PERSON
    }
    if not queries:
        return None
    return asyncio.create_task(_counted("related_person", match_persons(queries)))


async def _batched_os_hits(
    os_batch: asyncio.Task[dict[str, list[SourceHit] | BaseException]], key: str
) -> list[SourceHit]:
    """This target's answer from the shared batch, raised if it failed so
    ``_check_target`` records it exactly as a failed ``search``."""
    answers = await asyncio.shield(os_batch)
    answer = answers.get(key, [])
    if isinstance(answer, BaseException):
        raise answer
    return answer


async def _check_target(
    target: dict[str, Any],
    *,
    min_score: float,
    os_batch: asyncio.Task[dict[str, list[SourceHit] | BaseException]] | None = None,
    batch_key: str | None = None,
) -> tuple[list[RiskSignal], dict[str, str], list[tuple[SourceHit, dict[str, Any]]]]:
    """Run OS (+ EP for persons) searches for one target and score the
    matches. A person's OpenSanctions hits come from ``os_batch`` when one
    is running (``_os_person_batch``); everything else is searched here.

    Returns ``(signals, failed_sources, ep_matches)``. ``failed_sources``
    maps a source id to a closed-vocabulary degradation reason; it lets the
    caller distinguish "screened, nothing found" from "the screen never
    ran" — see the aggregated warning in ``assess_cross_source_names``.
    ``ep_matches`` pairs each EveryPolitician record that produced a signal
    with the target it matched, returned whole so the source card can show the
    record rather than a restatement of it.
    """
    name = target["name"]
    kind = SearchKind.PERSON if target["kind"] == _KIND_PERSON else SearchKind.ENTITY

    os_adapter = REGISTRY.get("opensanctions")
    ep_adapter = (
        REGISTRY.get("everypolitician") if target["kind"] == _KIND_PERSON else None
    )

    tasks: list[asyncio.Task[list[SourceHit]]] = []
    os_purpose = (
        "subject_name"
        if target.get("subject")
        else ("related_person" if target["kind"] == _KIND_PERSON else "related_entity")
    )
    if os_adapter is not None:
        if os_batch is not None and batch_key is not None and target["kind"] == _KIND_PERSON:
            tasks.append(asyncio.create_task(_batched_os_hits(os_batch, batch_key)))
        else:
            tasks.append(asyncio.create_task(_counted(os_purpose, os_adapter.search(name, kind))))
    if ep_adapter is not None:
        tasks.append(asyncio.create_task(
            _counted("related_politician", ep_adapter.search(name, SearchKind.PERSON))
        ))
    if not tasks:
        return [], {}, []

    raw_results = await asyncio.gather(*tasks, return_exceptions=True)

    signals: list[RiskSignal] = []
    failed: dict[str, str] = {}
    ep_matches: list[tuple[SourceHit, dict[str, Any]]] = []
    # OpenSanctions hits — derive RELATED_PEP / RELATED_SANCTIONED from
    # the topics on the underlying record.
    if os_adapter is not None:
        os_raw = raw_results[0]
        if isinstance(os_raw, BaseException):
            failed["opensanctions"] = classify_degradation_reason(os_raw)
            os_hits: list[SourceHit] = []
        else:
            os_hits = os_raw
        for hit in os_hits:
            signals.extend(_signals_from_os(hit, target, min_score=min_score))
        if not isinstance(os_raw, BaseException):
            # Option 3 in shadow: what a local name prefilter would have done
            # with this name. Counts only; the answer above stands.
            opensanctions_prefilter.shadow(
                os_purpose,
                name,
                hits=len(os_hits),
                signals=len(signals),
                same_name=sum(1 for s in signals if not _name_differs(s)),
            )
    # EveryPolitician hits — every hit is by construction a PEP.
    if ep_adapter is not None:
        ep_index = 0 if os_adapter is None else 1
        ep_raw = raw_results[ep_index]
        if isinstance(ep_raw, BaseException):
            failed["everypolitician"] = classify_degradation_reason(ep_raw)
            ep_hits: list[SourceHit] = []
        else:
            ep_hits = ep_raw
        ep_signals = 0
        ep_same_name = 0
        for hit in ep_hits:
            sig = _signal_from_ep(hit, target, min_score=min_score)
            if sig is not None:
                signals.append(sig)
                ep_matches.append((hit, target))
                ep_signals += 1
                ep_same_name += not _name_differs(sig)
        if not isinstance(ep_raw, BaseException):
            opensanctions_prefilter.shadow(
                "related_politician",
                name,
                hits=len(ep_hits),
                signals=ep_signals,
                same_name=ep_same_name,
            )
    return signals, failed, ep_matches


def _name_differs(signal: Any) -> bool:
    """Whether the match says the record bears a different person's name."""
    return bool((getattr(signal, "evidence", None) or {}).get("name_differs"))


def _signals_from_os(
    hit: SourceHit, target: dict[str, Any], *, min_score: float
) -> list[RiskSignal]:
    """Every fact this OpenSanctions hit asserts about the related party.

    Previously returned at most one signal, chosen by a priority ladder. That
    made a related party who is *both* designated and inside another
    designated party's ownership chain report only as sanctioned — losing a
    fact that ``risk.py`` reports for the subject. The two paths now agree:
    each rung fires on its own merit, and the only suppression is
    ``sanction.linked`` when ``sanction.control`` fires, because upstream
    declares linked a superset of control — the same fact stated less
    precisely, not an additional one.

    Order is preserved most-severe-first so a caller taking ``[0]`` still
    gets the headline finding — which is why ``RELATED_COUNTER_SANCTIONED``
    is emitted last despite being, structurally, a direct listing.
    """
    if hit.is_stub:
        return []
    # The Rosneftegaz ticket (10 Nov 2026, Stephen: names + identifier
    # match). The name is scored against every name the record files, not its
    # caption alone; and a party that shares an identifier with the record —
    # OpenSanctions' own owner node carrying the record's id, a register
    # number the record lists — is that record whatever the name score, so
    # the name gates below do not apply to it. The hard conflict filters
    # (birth year, patronymic) still do.
    matched_name, score = names.best_ftm_name(
        target["name"], {**(hit.raw or {}), "caption": hit.name}
    )
    id_match = identifier_match(target, hit)
    if not id_match:
        # Single-token person names ("Fernández", "Ivanov") are too generic
        # to base a related-party match on — a bare surname collides across
        # unrelated people (ftmg drops single-token names from matching).
        # Entities keep single-token names, which are distinctive ("Gazprom").
        if target["kind"] == _KIND_PERSON and not (
            is_matchable_name(_normalise(target["name"]))
            and is_matchable_name(_normalise(matched_name))
        ):
            return []
        if score < min_score:
            return []
    if not _birth_year_compatible(target.get("birth_year"), hit):
        return []
    if not _patronymic_compatible(target, hit):
        return []
    if not id_match and not _given_names_compatible(target, hit):
        return []
    # Distinctive-token gate — the ICIJ screen's Phase 120 rule, on this
    # surface too. A similarity score cannot tell a true organisation match
    # from two names that share only legal-form and filler text: Rosneft's
    # «Общество с ограниченной ответственностью «…»» subsidiaries cleared
    # 0.88 against an unrelated OpenSanctions record on the boilerplate
    # alone. The residues left once legal forms and filler are stripped must
    # agree. Persons with no legal form in either name bypass — their names
    # are all distinctive tokens and the corroboration ladder covers them.
    # The threshold does not move: this is a precision filter at 0.88.
    if (
        not id_match
        and names.screens_as_organisation(
            target["kind"] == _KIND_PERSON, target["name"], matched_name
        )
        and not names.organisation_names_match(target["name"], matched_name)
    ):
        return []
    topics = _extract_topics(hit.raw or {})
    sanctions = classify_sanction_topics(topics)
    exports = classify_export_topics(topics)
    controlled = bool(sanctions.control)

    out: list[RiskSignal] = []

    # ``extra`` is the finding alone. It used to read "sanctioned per
    # OpenSanctions (sanction, sanction.linked)": ``match_summary`` already
    # names the source ("matches a record on OpenSanctions"), so the clause
    # said it twice, and the parenthetical printed FollowTheMoney slugs —
    # taxonomy keys, not words — after a sentence that had just said the same
    # thing in English. The topics ride on ``evidence["topics"]`` instead.
    def add(
        code: str,
        extra: str,
        evidence: dict[str, Any] | None = None,
        *,
        kind: Literal["risk", "context"] = "risk",
    ) -> None:
        signal = _make_signal(
            code=code,
            target=target,
            hit=hit,
            score=score,
            summary_extra=extra,
            topics=topics,
            matched_name=matched_name,
        )
        signal.kind = kind
        signal.evidence.update(evidence or {})
        out.append(signal)

    if sanctions.direct:
        add(RELATED_SANCTIONED, "sanctioned")
    if controlled:
        add(
            RELATED_SANCTIONS_CONTROLLED,
            "inside a sanctioned party's ownership chain",
        )
    if any(t in _DEBARMENT_TOPICS for t in topics):
        excluded = debarment.classify(hit.raw)
        if excluded.debarred:
            add(
                RELATED_DEBARMENT,
                excluded.phrase,
                {"debarment_kinds": list(excluded.kinds)},
            )
    # Export-control listing outranks plain sanction adjacency: it is a
    # restriction on the related party itself. No suppression anywhere in the
    # export family — upstream declares no superset relationship among the
    # export topics (see risk.py).
    if exports.control:
        add(RELATED_EXPORT_CONTROLLED, "subject to export-control restrictions")
    # Suppressed when control fires — see the docstring.
    if not controlled and (sanctions.linked or sanctions.unknown):
        add(RELATED_SANCTIONS_LINKED, "linked to sanctioned entities")
    if exports.linked or exports.unknown:
        add(RELATED_EXPORT_CONTROL_LINKED, "linked to an export-controlled party")
    # A campaign or research group's list is context (``trade_risk.claims``).
    for claim in trade_risk.claims((hit.raw or {}).get("datasets")) if exports.risk else []:
        add(
            RELATED_TRADE_RISK_REPORTED if claim.context else RELATED_EXPORT_RISK,
            trade_risk.related_finding(claim),
            trade_risk.evidence_for(claim.lists),
            kind="context" if claim.context else "risk",
        )
    # An investor's exclusion is filed under the same topic and is context, so
    # it is read after every finding.
    if any(t in _DEBARMENT_TOPICS for t in topics) and debarment.classify(hit.raw).investor:
        add(RELATED_INVESTOR_EXCLUSION, debarment.INVESTOR_PHRASE, kind="context")
    # Entities can never be PEPs by definition — only natural persons
    # hold political office. Skip the RELATED_PEP path for entity
    # targets even when OpenSanctions tags an entity record with a
    # ``role.pep`` topic (which it sometimes does for legal vehicles
    # owned by a PEP).
    if target["kind"] == _KIND_PERSON and any(t in _PEP_TOPICS for t in topics):
        add(
            RELATED_PEP,
            pep_wording.related_finding(topics),
            pep_wording.relation_evidence(topics),
        )
    # Last rung deliberately. A counter-sanction is a direct listing of the
    # related party, but by a regime the reader almost certainly owes no
    # obligation to — so it must never be the headline finding a caller gets
    # from ``[0]``, and must never read as "related party sanctioned".
    if sanctions.counter:
        add(
            RELATED_COUNTER_SANCTIONED,
            "counter-sanctioned — designated by a state with weak democratic "
            "institutions, not by a mainstream sanctions authority",
        )
    return out


def _signal_from_ep(
    hit: SourceHit, target: dict[str, Any], *, min_score: float
) -> RiskSignal | None:
    if hit.is_stub:
        return None
    # EveryPolitician hits are always persons — apply the same single-token
    # guard as the OpenSanctions path.
    if not (
        is_matchable_name(_normalise(target["name"]))
        and is_matchable_name(_normalise(hit.name))
    ):
        return None
    score = _name_score(target["name"], hit.name)
    if score < min_score:
        return None
    if not _birth_year_compatible(target.get("birth_year"), hit):
        return None
    if not _patronymic_compatible(target, hit):
        return None
    if not _given_names_compatible(target, hit):
        return None
    # Phase 247: the record's own position, not a label for it. This used to
    # say "political office-holder" for every EveryPolitician record — an
    # employee-elected director of a state company is in the dataset as a PEP
    # without holding any political office.
    signal = _make_signal(
        code=RELATED_PEP,
        target=target,
        hit=hit,
        score=score,
        summary_extra=_ep_finding(hit),
    )
    signal.evidence.update(pep_wording.relation_evidence(_extract_topics(hit.raw or {})))
    return signal


def _ep_finding(hit: SourceHit) -> str:
    """"PEP (Member of the Storting)" — the position the record names, or
    just "PEP" when it names none, or none that reads like a public office
    ("Booker Prize judge" is not why anyone is a PEP)."""
    topics = _extract_topics(hit.raw or {})
    if pep_wording.associate_only(topics):
        return pep_wording.ASSOCIATE_PHRASE
    # Whitespace collapsed (``flat_positions``): from 15 Dec 2026 OpenSanctions
    # passes a source's \r / \r\n through in ``position`` (au_parliament,
    # se_riksdag), and a line break in a summary breaks the report tables.
    positions = pep_wording.flat_positions(hit.raw or {})
    if not positions or pep_wording.names_no_office(positions):
        return "PEP"
    return f"PEP ({positions[0]})"


def match_confidence(
    target: dict[str, Any],
    score: float,
    corroboration: tuple[str, ...],
    *,
    name_differs: bool = False,
) -> str:
    """Confidence for a name-derived related-party signal.

    Nothing matched on its name alone is ever ``high``: "high confidence
    this is the same party" is precisely the claim a name cannot support.
    **Entities** are capped at ``medium`` unless an identifier or a country
    agrees (the company-name ticket, 24 Dec 2026). Until then they kept a
    score-only ladder and said nothing of what a match rested on: Shell's
    1.2% holder "Clearstream" is one of several companies of that name. (It
    still reads ``high``: both records say Luxembourg, and the sentence now
    says so.) **Persons are capped one
    rung further down** in the fuzzy band.

    The persons' cap is two-tier rather than a flat ``low``, and the distinction
    matters. Sanctions screening *is* name-based: an exact match against a
    designated person is something a reviewer must adjudicate, and burying
    every such hit at ``low`` would misreport standard practice as a weak
    lead. The fuzzy band is different — that is where "Michael Gordon" vs
    "Michael R. Gordon" (0.9333) lives, alongside "Michael R." vs
    "Michael E." (0.9375, definitively different people). So:

    * exact-ish (``>= 0.95``), uncorroborated → ``medium``
    * threshold band, uncorroborated        → ``low``

    Either way the summary says "possible name match only", so the *prose*
    never asserts identity regardless of which rung it lands on.

    ``name_differs`` (``person_match_basis``): the record's name is not the
    person's name in another spelling. Always ``low``, a lead, whatever the
    score: "Thomas Ahrens" scores 0.96 against "Thomas Åhrén".
    """
    if "identifier" in corroboration:
        # The party and the record share an identifier (the Rosneftegaz
        # ticket): not a name match at all.
        return "high"
    if target["kind"] == _KIND_PERSON and name_differs:
        return "low"
    if target["kind"] == _KIND_PERSON and not corroboration:
        return "medium" if score >= 0.95 else "low"
    if target.get("officer_entity") and not corroboration:
        # Phase 293 (Stephen, 6 Oct 2026): a company named only as an officer
        # needs a country in common before it counts for more than ``low``.
        return "low"
    if not corroboration:
        return "medium"
    return "high" if score >= 0.95 else "medium"


def related_party_label(target: dict[str, Any]) -> str:
    """"Related party" / "Related entity", with "Former " in front when every
    link the party has in the bundle has ended (Phase 220). The qualifier sits
    on the party, not on the finding: the listing is current, the
    relationship is not."""
    noun = "related party" if target["kind"] == _KIND_PERSON else "related entity"
    if target.get("former"):
        return f"Former {noun}"
    return noun[0].upper() + noun[1:]


def former_evidence(target: dict[str, Any]) -> dict[str, Any]:
    """``{"former": True}`` for a former party, nothing otherwise — so a
    current party's evidence is exactly what it was before Phase 220."""
    return {"former": True} if target.get("former") else {}


#: What a company matched on its name alone lacks, said the same way by every
#: screen (OpenSanctions, OpenAleph and, for the country, ICIJ).
NO_COMPANY_CORROBORATION = (
    "with no identifier or country in common to confirm they are the same organisation"
)


def match_summary(
    *,
    target: dict[str, Any],
    source_id: str,
    summary_extra: str,
    corroboration: tuple[str, ...],
    matched_name: str | None = None,
    name_differs: bool = False,
    agrees_on: tuple[str, ...] = (),
) -> str:
    """Signal prose. An uncorroborated match must not read as an assertion
    that the related party *is* the listed record.

    ``matched_name`` is printed for a person, and for a company matched on its
    name alone, whenever the record writes the name differently, so a reader
    sees both names and can judge (the Ahrens / Åhrén ticket)."""
    relation = related_party_label(target)
    # The source's own name, not its adapter id. This sentence is read on the
    # report — "shares a name with a record on openaleph" put a snake_case
    # slug in the middle of prose, the defect `sourceLabel` exists to prevent
    # on the frontend.
    source = source_display_name(source_id)
    record = f"a record on {source}"
    if (
        (target["kind"] == _KIND_PERSON or not corroboration)
        and matched_name
        and not names.same_name_as_written(target["name"], matched_name)
    ):
        record = f"a record on {source} under the name '{matched_name}'"
    if target["kind"] == _KIND_PERSON and name_differs:
        basis = (
            f"The names differ, so a shared {_listed(agrees_on)} does not "
            "confirm they are the same person"
            if agrees_on
            else "The names differ, and no birth date or nationality in common "
            "suggests they are the same person"
        )
        return (
            f"Possible name match only: {relation.lower()} '{target['name']}' "
            f"has a similar name to {record}. {basis} — {summary_extra}."
        )
    if target["kind"] == _KIND_PERSON and not corroboration:
        return (
            f"Possible name match only: {relation.lower()} '{target['name']}' "
            f"shares a name with {record}, with no birth date "
            f"or nationality in common to confirm they are the same person "
            f"— {summary_extra}."
        )
    if not corroboration:
        role = " (named as an officer)" if target.get("officer_entity") else ""
        return (
            f"Possible name match only: {relation.lower()} '{target['name']}'"
            f"{role} shares a name with {record}, {NO_COMPANY_CORROBORATION} "
            f"— {summary_extra}."
        )
    via = f" ({_agreement_clause(corroboration)})" if corroboration else ""
    return (
        f"{relation} '{target['name']}' matches {record}{via}: {summary_extra}."
    )


#: The attribute names `corroborating_attributes` returns, as English. They are
#: field names, and "confirmed on birth_year" read like a log line.
_ATTRIBUTE_WORDS = {"identifier": "an identifier", "birth_year": "birth year", "nationality": "nationality", "country": "country"}


def _listed(attributes: tuple[str, ...]) -> str:
    """"birth year", "birth year and nationality"."""
    words = [_ATTRIBUTE_WORDS.get(c, c.replace("_", " ")) for c in attributes]
    if len(words) == 1:
        return words[0]
    return f"{', '.join(words[:-1])} and {words[-1]}"


def _agreement_clause(corroboration: tuple[str, ...]) -> str:
    """"birth year and nationality also agree" — what the match rests on
    beyond the name, said as a clause rather than as a list of fields."""
    return f"{_listed(corroboration)} also agree{'s' if len(corroboration) == 1 else ''}"


@dataclass(frozen=True)
class MatchBasis:
    """What a name match rests on (``person_match_basis``)."""

    #: Attributes that confirm the match. Empty when the names differ.
    corroboration: tuple[str, ...] = ()
    #: The record's name is not the person's name in another spelling.
    name_differs: bool = False
    #: Attributes the two share that confirm nothing, because the names differ.
    agrees_on: tuple[str, ...] = ()

    def evidence(self) -> dict[str, Any]:
        """The extra evidence keys, only on a match whose names differ."""
        if not self.name_differs:
            return {}
        return {"name_differs": True, "agrees_on": list(self.agrees_on)}


def person_match_basis(
    target: dict[str, Any],
    raw: dict[str, Any],
    *,
    caption: str | None,
    matched_name: str | None,
) -> MatchBasis:
    """What a match rests on beyond the similarity score: one rule for the
    OpenSanctions, EveryPolitician and OpenAleph screens and BackgroundCheck.

    A shared birth year or nationality confirms a name; it does not rescue a
    different one (the Ahrens / Åhrén ticket, 23 Dec 2026). So when no name
    the record carries is the person's in another spelling
    (``names.person_name_differs``), nothing they share counts as
    corroboration. A name with a legal form in it is a company filed as a
    person and keeps the organisation rules.
    """
    shared = corroborating_attributes(target, raw)
    if target.get("kind") != _KIND_PERSON or names.screens_as_organisation(
        True, target["name"], matched_name
    ):
        return MatchBasis(corroboration=shared)
    their_names = [caption, matched_name, *_prop_values(raw, *_HIT_NAME_PROPS)]
    given = _prop_values(raw, "firstName", "secondName", "middleName", "fatherName")
    if names.person_name_differs(target["name"], their_names, given_names=given):
        return MatchBasis(name_differs=True, agrees_on=shared)
    return MatchBasis(corroboration=shared)


def _make_signal(
    *,
    code: str,
    target: dict[str, Any],
    hit: SourceHit,
    score: float,
    summary_extra: str,
    topics: list[str] | None = None,
    matched_name: str | None = None,
) -> RiskSignal:
    """One related-party signal.

    ``topics`` are the FollowTheMoney tags the classification was derived
    from. They are recorded because the prose no longer prints them (Phase
    134) and the signal code alone is lossy — ``RELATED_SANCTIONS_LINKED``
    does not say whether it came from ``sanction.linked`` or from an
    unrecognised ``sanction.*``. ``openaleph_check`` has always carried them;
    this is the same field, so a consumer reads one shape from both screens.
    """
    matched = matched_name or hit.name
    if identifier_match(target, hit):
        # The strongest agreement there is, said first ("identifier also
        # agrees") and read by ``match_confidence`` as ``high``. The record is
        # this party, so a name spelt differently takes nothing away.
        basis = MatchBasis(
            corroboration=("identifier", *corroborating_attributes(target, hit.raw or {}))
        )
    else:
        basis = person_match_basis(
            target, hit.raw or {}, caption=hit.name, matched_name=matched
        )
    corroboration = basis.corroboration
    if target.get("subject"):
        # Phase 290: the looked-up company's own name (``_subject_targets``).
        # A subject-level code, anchored on ``statement_id`` the way the
        # LEI-keyed adapters' SANCTIONED / PEP signals are, and a sentence
        # that says whose name matched — never "Related entity".
        source = source_display_name(hit.source_id)
        record = f"a record on {source}"
        if corroboration:
            summary = (
                f"The looked-up company's name '{target['name']}' matches "
                f"{record} ({_agreement_clause(corroboration)}): {summary_extra}."
            )
        else:
            if not names.same_name_as_written(target["name"], matched):
                record = f"{record} under the name '{matched}'"
            summary = (
                f"Possible name match only: the looked-up company's name "
                f"'{target['name']}' matches {record}, "
                f"{NO_COMPANY_CORROBORATION} — {summary_extra}."
            )
        return RiskSignal(
            code=_SUBJECT_CODE.get(code, code),
            confidence=match_confidence(target, score, corroboration),
            summary=summary,
            source_id=hit.source_id,
            hit_id=hit.hit_id,
            evidence={
                "statement_id": target["statement_id"],
                "subject": True,
                "matched_name": matched,
                "search_name": target["name"],
                "score": round(score, 3),
                "kind": target["kind"],
                "corroboration": list(corroboration),
                "name_match_only": not corroboration,
                **({"topics": list(topics)} if topics else {}),
                **_listing_evidence(target, hit),
            },
        )
    return RiskSignal(
        code=code,
        confidence=match_confidence(
            target, score, corroboration, name_differs=basis.name_differs
        ),
        summary=match_summary(
            target=target,
            source_id=hit.source_id,
            summary_extra=summary_extra,
            corroboration=corroboration,
            matched_name=matched,
            name_differs=basis.name_differs,
            agrees_on=basis.agrees_on,
        ),
        source_id=hit.source_id,
        hit_id=hit.hit_id,
        evidence={
            "subject_statement_id": target["statement_id"],
            "matched_name": matched,
            "search_name": target["name"],
            "score": round(score, 3),
            "kind": target["kind"],
            "corroboration": list(corroboration),
            "name_match_only": not corroboration,
            **basis.evidence(),
            **({"topics": list(topics)} if topics else {}),
            **_listing_evidence(target, hit),
            **former_evidence(target),
        },
    )


#: FtM properties that carry a register or market identifier. Phase 342: a
#: related party whose own statements carry one of these values matched the
#: record on an identifier, not only on its name.
_IDENTIFIER_PROPS = (
    "leiCode", "registrationNumber", "innCode", "ogrnCode", "taxNumber",
    "okpoCode", "vatCode", "swiftBic", "kppCode", "permId", "uniqueEntityId",
    "dunsCode", "bikCode", "imoNumber", "idNumber", "npiCode", "wikidataId",
)
#: Shorter values are too likely to collide across registers.
_MIN_IDENTIFIER_LEN = 6


def _identifier_key(value: Any) -> str:
    key = re.sub(r"[^0-9A-Za-z]", "", str(value or "")).upper()
    return key if len(key) >= _MIN_IDENTIFIER_LEN else ""


def _statement_identifier_keys(stmt: dict[str, Any]) -> set[str]:
    rd = stmt.get("recordDetails") or {}
    out: set[str] = set()
    for ident in rd.get("identifiers") or ():
        # A tax or VAT number is never the party's own (a VAT group shares
        # one), so it cannot tie the party to a record either (the VAT-group
        # ticket, 3 Dec 2026; ``reconcile.NO_MERGE_SEGMENTS``).
        if isinstance(ident, dict) and not gives_no_merge_key(str(ident.get("scheme") or "")):
            key = _identifier_key(ident.get("id"))
            if key:
                out.add(key)
    return out


def _pool_identifiers(targets: list[dict[str, Any]], bods: list[dict[str, Any]]) -> None:
    """Give each screened party the identifiers of every statement in its
    cluster (Phase 342), so an identifier match is found whichever source's
    statement represents the party."""
    by_id = {s.get("statementId"): s for s in bods if s.get("statementId")}
    for target in targets:
        keys: set[str] = set()
        for sid in target.get("statement_ids") or [target.get("statement_id")]:
            stmt = by_id.get(sid)
            if stmt is not None:
                keys |= _statement_identifier_keys(stmt)
        target["identifier_keys"] = sorted(keys)


def _hit_identifier_keys(hit: SourceHit) -> set[str]:
    raw = hit.raw or {}
    values: list[Any] = [hit.hit_id, raw.get("id")]
    values.extend(raw.get("referents") or ())
    values.extend(_prop_values(raw, *_IDENTIFIER_PROPS))
    return {k for k in (_identifier_key(v) for v in values) if k}


def _listing_evidence(target: dict[str, Any], hit: SourceHit) -> dict[str, Any]:
    """Phase 342: the record's datasets (which lists it is on: ``us_ofac_sdn``,
    ``eu_fsf``, ``gb_hmt_sanctions`` …) and whether the party matched it on an
    identifier as well as a name. Read by ``sanctions_ownership``."""
    out: dict[str, Any] = {}
    datasets = (hit.raw or {}).get("datasets")
    if isinstance(datasets, list) and datasets:
        out["datasets"] = sorted({str(d) for d in datasets if d})
    if identifier_match(target, hit):
        out["identifier_match"] = True
    return out


def identifier_match(target: dict[str, Any], hit: SourceHit) -> bool:
    """Whether the party's pooled identifiers (``_pool_identifiers``) share a
    value with the record: its id, its referents, or an identifier property.
    OpenSanctions' own node for an owner carries the record's id, so the
    record always reaches the node that holds the stake."""
    mine = set(target.get("identifier_keys") or ())
    return bool(mine and mine & _hit_identifier_keys(hit))


# ---------------------------------------------------------------------
# Helpers — name normalisation, scoring, topic extraction, dedupe.
# ---------------------------------------------------------------------


def _normalise(name: str) -> str:
    """Shared comparable form (Phase B, rigour adoption): see
    ``opencheck/names.py``. Identical output to the old local normaliser for
    Latin-script names (its fold table is a subset of the shared one); adds
    Cyrillic/Greek transliteration so native vs transliterated forms of the
    same person can finally score as similar instead of ~0."""
    return names.normalise_name(name)


def _name_score(a: str, b: str) -> float:
    """Similarity in [0.0, 1.0] for two names — the shared Phase-D scorer
    (see ``names.name_similarity``): the historical difflib ratio plus
    token-sort order invariance and, with rigour installed, its
    edit-budgeted Levenshtein. Also reused by BackgroundCheck person
    screening (routers/person_check.py) at the same 0.88 threshold."""
    return names.name_similarity(a, b)


def _extract_topics(raw: dict[str, Any]) -> list[str]:
    topics = raw.get("topics")
    if not topics:
        topics = (raw.get("properties") or {}).get("topics") or []
    if isinstance(topics, str):
        topics = [topics]
    return [t for t in topics if isinstance(t, str)]


def _prop_values(raw: dict[str, Any], *keys: str) -> list[str]:
    """Collect string values for ``keys`` from an FtM-shaped payload.

    Properties may sit at the top level or under ``properties``, and each
    may be a bare string or a list. Birth years have their own reader,
    ``reconcile.birth_years``.
    """
    out: list[str] = []
    props = raw.get("properties") if isinstance(raw.get("properties"), dict) else {}
    for container in (props, raw):
        if not isinstance(container, dict):
            continue
        for key in keys:
            v = container.get(key)
            if isinstance(v, list):
                out.extend(str(x) for x in v if x)
            elif isinstance(v, str) and v:
                out.append(v)
    return out


def _hit_countries(raw: dict[str, Any]) -> set[str]:
    """Country-ish codes on the hit: nationality, citizenship, country."""
    return {
        v.strip().lower()
        for v in _prop_values(raw, "nationality", "citizenship", "country")
        if v.strip()
    }


def _hit_entity_countries(raw: dict[str, Any]) -> set[str]:
    """Alpha-2 countries of a company record: its country, main country and
    jurisdiction, a subdivision ("us-de") read as its country. Codes that are
    not alpha-2 (``suhh``, the Soviet Union) are never cut down to two letters."""
    return {
        v.strip().lower()[:2]
        for v in _prop_values(raw, "country", "mainCountry", "jurisdiction")
        if re.match(r"^[A-Za-z]{2}(-|$)", v.strip())
    }


def corroborating_attributes(
    target: dict[str, Any], raw: dict[str, Any]
) -> tuple[str, ...]:
    """Attributes beyond the name on which the target and the hit *agree*.

    A name match on its own is weak evidence about a person: "Michael
    Gordon" collides across unrelated people, and the scorer cannot help —
    a middle initial is two characters, so ``Michael R. Gordon`` and
    ``Michael E. Gordon``, who are definitively different people, score
    **higher** (0.9375) than a genuine abbreviation pair (0.9333).
    Tightening the threshold cannot fix that; it drops true positives
    first. So the discrimination has to come from a second attribute.

    Returns the names of the attributes that agree — empty means the match
    rests on the name alone. Note the asymmetry this deliberately does not
    paper over: agreement requires **both** sides to supply the attribute.
    A hit with no birth date is not corroborated by our knowing one; it is
    simply unchecked, and reporting silence as agreement is how the
    Liverpool FC false positive read as a finding.
    """
    found: list[str] = []
    year = target.get("birth_year")
    if year is not None:
        hit_years = birth_years(raw)
        if hit_years and any(abs(y - year) <= 1 for y in hit_years):
            found.append("birth_year")
    ours = {c.lower() for c in (target.get("nationalities") or ()) if c}
    if ours:
        theirs = _hit_countries(raw)
        if theirs and (ours & theirs):
            found.append("nationality")
    # A company's jurisdiction / address countries against the record's
    # country and jurisdiction: corporate officers since Phase 293, every
    # company since the company-name ticket (24 Dec 2026).
    if target.get("kind") == _KIND_ENTITY:
        mine = {c.lower() for c in (target.get("countries") or ()) if c}
        if mine & _hit_entity_countries(raw):
            found.append("country")
    return tuple(found)


#: FtM properties that hold a name of the matched record, for the
#: patronymic gate: every spelling it carries, not only the caption.
_HIT_NAME_PROPS = ("name", "alias", "weakAlias", "previousName")


def _patronymic_compatible(target: dict[str, Any], hit: SourceHit) -> bool:
    """Reject a person match whose patronymics clearly *conflict*.

    The hard filter beside :func:`_birth_year_compatible`, for the screens'
    biggest pool of names with no birth date: the ЄДР's 674,413 beneficial
    owners and its founders (the ЄДР name-gate ticket, 31 Oct 2026). A
    conflict needs a patronymic on both sides and none of the record's
    names — caption, aliases, previous names — nor its ``fatherName`` naming
    the same father once Ukrainian and Russian spellings are folded
    (``names.patronymics_conflict``). A record without a patronymic keeps the
    match, and the match is still reported as a name match only: agreeing
    patronymics are part of the name, not corroboration.
    """
    if target.get("kind") != _KIND_PERSON:
        return True
    raw = hit.raw or {}
    their_names = [hit.name, *_prop_values(raw, *_HIT_NAME_PROPS)]
    fathers = _prop_values(raw, "fatherName")
    return not names.patronymics_conflict(target["name"], their_names, fathers)


def _given_names_compatible(target: dict[str, Any], hit: SourceHit) -> bool:
    """Reject a person match where each name carries a name the other lacks
    (the Bulgarian PEP ticket, 19 Nov 2026).

    "Елица Петрова Рускова" against "НЕЛИ РУСКОВА ПЕТРОВА": the same two
    family tokens in swapped places, two different given names — 0.905 on a
    token-sort score, and a Bulgarian patronymic looks like a surname, so the
    patronymic gate passes it. ``names.person_names_conflict`` reads every
    name the record files; one that does not conflict keeps the match. A
    birth year that agrees keeps it too, because the conflict may be a
    spelling, but only as a lead: ``person_match_basis`` lets nothing confirm
    a name that differs. Entities are never read here.
    """
    if target.get("kind") != _KIND_PERSON:
        return True
    raw = hit.raw or {}
    year = target.get("birth_year")
    if year is not None:
        hit_years = birth_years(raw)
        if hit_years and any(abs(y - year) <= 1 for y in hit_years):
            return True
    their_names = [hit.name, *_prop_values(raw, *_HIT_NAME_PROPS)]
    return not names.person_names_conflict(target["name"], their_names)


def _birth_year_compatible(year: int | None, hit: SourceHit) -> bool:
    """Reject a match whose birth years actively *conflict*.

    Distinct from :func:`corroborating_attributes`: this is the hard
    filter (drop the match), that is the confidence input (keep it, but
    say what it rests on). When either side is missing we keep the match
    — name alone is still worth surfacing — but it will now be reported
    as a name match only rather than as an assertion.
    """
    if year is None:
        return True
    hit_years = birth_years(hit.raw or {})
    if not hit_years:
        return True  # hit has no DOB — keep, but uncorroborated
    return any(abs(y - year) <= 1 for y in hit_years)


def _subject_targets(identity: Any) -> list[dict[str, Any]]:
    """The looked-up company's own names as entity targets (Phase 290) —
    one per distinct normalised name among the subject's statements, every
    one attributed to the anchor statement, flagged ``subject`` so
    ``_make_signal`` words and codes the match as the company's own."""
    if not identity:
        return []
    anchor = identity.anchor_statement_id()
    ordered = sorted(
        identity.statements, key=lambda s: 0 if s.get("statementId") == anchor else 1
    )
    # What can confirm a match on its name: every identifier and country its
    # own statements carry, whichever spelling is being screened.
    keys = sorted({k for s in ordered for k in _statement_identifier_keys(s)})
    countries = sorted(
        {c for s in ordered for c in _entity_countries(s.get("recordDetails") or {})}
    )
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for stmt in ordered:
        name = str((stmt.get("recordDetails") or {}).get("name") or "").strip()
        key = _normalise(name)
        if not name or not key or key in seen:
            continue
        seen.add(key)
        out.append(
            {
                "kind": _KIND_ENTITY,
                "statement_id": anchor,
                "name": name,
                "birth_year": None,
                "nationalities": (),
                "former": False,
                "subject": True,
                "countries": countries,
                "identifier_keys": keys,
            }
        )
    return out


def _dedupe(signals: list[RiskSignal]) -> list[RiskSignal]:
    """Two probes (OS + EP) on the same target may both flag the same
    upstream record id. Keep the highest-confidence single instance per
    ``(code, source_id, hit_id, subject_statement_id)`` — for a subject
    match (Phase 290), per ``statement_id``, so two spellings of the
    company's name that hit one record are one signal."""
    rank = {"high": 3, "medium": 2, "low": 1}
    keyed: dict[tuple, RiskSignal] = {}
    for sig in signals:
        sub = sig.evidence.get("subject_statement_id") or sig.evidence.get("statement_id", "")
        key = (sig.code, sig.source_id, sig.hit_id, sub)
        existing = keyed.get(key)
        if existing is None or rank.get(sig.confidence, 0) > rank.get(
            existing.confidence, 0
        ):
            keyed[key] = sig
    return list(keyed.values())
