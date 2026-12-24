"""When a sanctions listing was made, took effect and last changed at its source.

From 15 Dec 2026 OpenSanctions' ``Sanction`` entities on 27 significant lists
carry three dates that follow the designation's history at the source
(changelog 55): ``listingDate`` (when the source first listed the entity),
``startDate`` (when the designation came into effect) and ``modifiedAt``
(when the source last changed its record of the entity). Many other lists
(the UK FCDO's, Switzerland's SECO, Ukraine's NSDC) already carried some of
them. Measured on the bulk export of 17 Dec 2026, 1,087 of the 1,881
LEI-bearing organisations a Sanction names carry a listing date and 760 a
``modifiedAt`` (the "Use OpenSanctions' new Sanction dates" ticket).

The ``SANCTIONED`` and ``RELATED_SANCTIONED`` signals said only that a record
is listed, and on which datasets (Phase 342). This module reads the nested
``Sanction`` entities of the full record (``/entities/{id}``, as
``debarment`` does for bans) and says when.

Rules, each of which will be re-derived otherwise:

* **Describes, never decides.** No new code, no confidence change, no
  ``SIGNAL_RULES`` bump: the dates add a sentence to the summary and
  ``designation_dates`` to the evidence.
* **A missing date is left out, never guessed.** No fallback from one date to
  another: ``listingDate`` is when the source listed, ``startDate`` when it
  took effect, and they are not the same claim. A missing ``modifiedAt`` is
  not "unchanged" either; OpenSanctions says that only of the changelog's
  datasets, and not for every one of them.
* **"All" is said only of every listing.** A listing that states no date is
  counted, never dropped in silence: the sentence says "16 of 18 listings are
  dated …; 2 carry no date at the source", and ``undated_listings`` names
  them by dataset and authority. Rosneft's record read "Dates for all 16
  listings" while it nested 18 (the post-deploy test of 18 Dec 2026).
* **Which ``Sanction`` is a designation.** One from a debarment list
  (``debarment.is_debarment_list``) keeps the debarment wording it has, and
  one from a counter-sanctions list (``COUNTER_DATASETS``) belongs to
  ``COUNTER_SANCTIONED``, never to an OFAC-style listing.
* **The authority as the source names it.** OpenSanctions' ``authority``
  values, untranslated; its own name (added to some lists' records) and a
  bare country code ("UK") are passed over when a fuller name is there.
* **Related parties are read, not searched**, through the same cached
  ``fetch`` and cap as debarments. A record that cannot be read leaves its
  signal as it was: the listing stands without its dates.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Iterable

from .debarment import _read_record, is_debarment_list
from .findings import human_date

_LOG = logging.getLogger(__name__)

SANCTION_CODES: frozenset[str] = frozenset({"SANCTIONED", "RELATED_SANCTIONED"})

#: Datasets OpenSanctions' catalogue tags ``list.sanction.counter``, read from
#: https://data.opensanctions.org/datasets/latest/index.json on 17 Dec 2026.
#: China's list (``cn_sanctions``) is one: its dates belong to a
#: counter-sanction, not a designation.
COUNTER_DATASETS: frozenset[str] = frozenset(
    {"ru_mfa_sanctions", "cn_sanctions", "tr_fcib", "az_fiu_sanctions", "ir_sanctions"}
)

#: Records read for related-party sanctions matches, per lookup (the
#: debarment cap).
MAX_READS = 25
_READ_CONCURRENCY = 4

#: Authority values passed over when the record names a fuller one.
_NOT_AN_AUTHORITY = frozenset({"opensanctions"})


def _first(values: list[str]) -> str | None:
    return values[0] if values else None


def _values(props: dict[str, Any], key: str) -> list[str]:
    v = props.get(key)
    if isinstance(v, str):
        v = [v]
    if not isinstance(v, list):
        return []
    return [str(x).strip() for x in v if x is not None and str(x).strip()]


def _day(values: list[str], pick: Any = min) -> str | None:
    """An ISO day from a property's values (the earliest for a listing, the
    latest for a change). A value that is not a date is dropped."""
    days = [v[:10] for v in values if human_date(v[:10])]
    return pick(days) if days else None


def authority_name(props: dict[str, Any]) -> str | None:
    """The authority as the source names it: the first value that is not
    OpenSanctions' own name nor a bare code, else the first value."""
    names = _values(props, "authority")
    full = [n for n in names if n.lower() not in _NOT_AN_AUTHORITY and len(n) > 3]
    return _first(full or names)


def _listings(entity: dict[str, Any] | None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The record's designations, split into those that state a date and those
    that state none: ``(dated, undated)``. Debarment and counter-sanctions
    listings are in neither."""
    if not isinstance(entity, dict):
        return [], []
    nested = (entity.get("properties") or {}).get("sanctions") or []
    if not isinstance(nested, list):
        return [], []
    dated: list[dict[str, Any]] = []
    undated: list[dict[str, Any]] = []
    for item in nested:
        if not isinstance(item, dict):
            continue
        datasets = sorted({str(d) for d in item.get("datasets") or [] if d})
        if is_debarment_list(datasets) or set(datasets) & COUNTER_DATASETS:
            continue
        p = item.get("properties") or {}
        listed = _day(_values(p, "listingDate"))
        start = _day(_values(p, "startDate"))
        modified = _day(_values(p, "modifiedAt"), max)
        if not (listed or start or modified):
            bare = {"datasets": datasets, "authority": authority_name(p)}
            undated.append({k: v for k, v in bare.items() if v not in (None, [], "")})
            continue
        row: dict[str, Any] = {
            "datasets": datasets,
            "authority": authority_name(p),
            "program": _first(_values(p, "program")),
            "listing_date": listed,
            "start_date": start,
            "modified_at": modified,
            "end_date": _day(_values(p, "endDate"), max),
            "source_url": _first(_values(p, "sourceUrl")),
        }
        dated.append({k: v for k, v in row.items() if v not in (None, [], "")})
    dated.sort(key=lambda r: (r.get("listing_date") or r.get("start_date") or "9999", r.get("authority") or ""))
    undated.sort(key=lambda r: (r.get("datasets") or [""], r.get("authority") or ""))
    return dated, undated


def designation_dates(entity: dict[str, Any] | None) -> list[dict[str, Any]]:
    """The dates each sanctions listing on an OpenSanctions record states,
    earliest listing first. Only listings that carry at least one of
    ``listingDate`` / ``startDate`` / ``modifiedAt``; empty for a search card
    (nothing nested) or a record with none."""
    return _listings(entity)[0]


def undated_listings(entity: dict[str, Any] | None) -> list[dict[str, Any]]:
    """The sanctions listings on a record that state no date at all, each as
    its datasets and authority. Counted in the sentence so that "all" is
    never said of the dated ones alone (the "dates for all N listings"
    ticket, 18 Dec 2026)."""
    return _listings(entity)[1]


def _by(row: dict[str, Any]) -> str:
    return f" ({row['authority']})" if row.get("authority") else ""


def _count_sentence(dated: int, undated: int) -> str:
    """How many listings the evidence dates, said against every listing read."""
    if not undated:
        return f"Dates for all {dated} listings are in the evidence." if dated > 1 else ""
    total = dated + undated
    rest = f"{undated} carries" if undated == 1 else f"{undated} carry"
    if not dated:
        if undated == 1:
            return "Its one listing carries no date at the source."
        return f"None of its {undated} listings carries a date at the source."
    if dated == 1:
        return f"1 of {total} listings is dated, and its dates are in the evidence; {rest} no date at the source."
    return f"{dated} of {total} listings are dated, and their dates are in the evidence; {rest} no date at the source."


def dates_summary(rows: list[dict[str, Any]], undated: int = 0) -> str:
    """The sentence the signal's summary gains: the earliest listing, the
    latest change at a source, and how many listings the evidence dates out
    of all the listings read (``undated``: those that state no date)."""
    parts: list[str] = []
    listed = [r for r in rows if r.get("listing_date")]
    if listed:
        first = min(listed, key=lambda r: r["listing_date"])
        parts.append(f"First listed on {human_date(first['listing_date'])}{_by(first)}.")
    else:
        started = [r for r in rows if r.get("start_date")]
        if started:
            first = min(started, key=lambda r: r["start_date"])
            parts.append(f"In effect since {human_date(first['start_date'])}{_by(first)}.")
    changed = [r for r in rows if r.get("modified_at")]
    if changed:
        last = max(changed, key=lambda r: r["modified_at"])
        parts.append(
            f"The source last changed its record on {human_date(last['modified_at'])}{_by(last)}."
        )
    count = _count_sentence(len(rows), undated)
    if count:
        parts.append(count)
    return " ".join(parts)


def describe_entity(entity: dict[str, Any] | None) -> tuple[str, dict[str, Any]]:
    """The sentence and the evidence keys a record's listings give a sanctions
    signal: ``("", {})`` when it nests no designation at all."""
    dated, undated = _listings(entity)
    if not (dated or undated):
        return "", {}
    evidence: dict[str, Any] = {}
    if dated:
        evidence["designation_dates"] = dated
    if undated:
        evidence["undated_listings"] = undated
    return dates_summary(dated, len(undated)), evidence


def enrich(signal: dict[str, Any], entity: dict[str, Any] | None) -> dict[str, Any]:
    """A copy of a ``SANCTIONED`` / ``RELATED_SANCTIONED`` signal dict with the
    record's designation dates added; the signal itself when it nests no
    designation."""
    sentence, extra = describe_entity(entity)
    if not extra:
        return signal
    evidence = {**(signal.get("evidence") or {}), **extra}
    summary = str(signal.get("summary") or "").rstrip()
    return {**signal, "summary": f"{summary} {sentence}".strip(), "evidence": evidence}


async def describe_sanction_signals(signals: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Add the designation dates to every name-matched sanctions signal.

    Reads each distinct OpenSanctions record once (cached ``fetch``), at most
    ``MAX_READS`` per call. A signal that already carries dates, or whose
    record cannot be read, is returned unchanged.
    """
    from .pep_merge import upstream_record_id

    out = list(signals)
    targets: dict[str, list[int]] = {}
    for i, sig in enumerate(out):
        if sig.get("code") not in SANCTION_CODES:
            continue
        ev = sig.get("evidence") or {}
        if ev.get("designation_dates") or ev.get("undated_listings"):
            continue
        uid = upstream_record_id(sig)
        if uid:
            targets.setdefault(uid, []).append(i)
    if not targets:
        return out

    ids = list(targets)[:MAX_READS]
    gate = asyncio.Semaphore(_READ_CONCURRENCY)

    async def read(uid: str) -> dict[str, Any] | None:
        async with gate:
            return await _read_record(uid, purpose="sanction_dates")

    records = await asyncio.gather(*(read(u) for u in ids))
    for uid, entity in zip(ids, records):
        if entity is None:
            continue
        for i in targets[uid]:
            out[i] = enrich(out[i], entity)
    return out


__all__ = [
    "COUNTER_DATASETS",
    "MAX_READS",
    "SANCTION_CODES",
    "authority_name",
    "dates_summary",
    "describe_entity",
    "describe_sanction_signals",
    "designation_dates",
    "enrich",
    "undated_listings",
]
