"""Recent changes of owner, as a register dates them — context, never a signal.

AMLA's draft Guidelines on risk factors (consultation of 18 Dec 2026) have no
factor for a recent change of ownership, but the ongoing monitoring
Guidelines of 2 Dec 2026 treat one as a trigger event (paras 34(a), 36(c)).
``subject_profile.recent_owner_changes`` lists the beneficial owners a
register says were notified or ceased in the year before the check.

**A rule per source, never a generic read of BODS dates** (the AMLA
owner-change ticket, 18 Dec 2026). The exploration found three traps:

- OpenCorporates officers arrive as ``otherInfluenceOrControl`` with
  ``opencheckOfficerPosition``, so a new company secretary read as an owner
  change; Ørsted's AGM board election did too.
- SEC 13D/13G entries are 5% holders' filings, often custodial, not
  beneficial owners.
- Companies House PSC interests carry no ``startDate``: ``notified_on`` is
  written as the relationship's ``statementDate``, which falls back to the
  retrieval date when the register gives none — so the BODS date alone
  cannot say "the register dated this".

So each source is read from its own payload, by its own field names. Only
Companies House is wired: the PSC register's ``notified_on`` and
``ceased_on`` (individual, corporate and legal-person PSCs; PSC *statements*
are not owners and are left out). Another register joins only with its own
rule and test.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any, Iterable

_ISO_DAY = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")

#: How far back counts as recent.
WINDOW_DAYS = 365

#: What each wired register calls the people it lists.
REGISTER_TERMS: dict[str, str] = {
    "companies_house": "person with significant control",
}


def _day(value: Any) -> date | None:
    m = _ISO_DAY.match(str(value or "").strip()[:10])
    if not m:
        return None
    try:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def _hit_fields(hit: Any) -> tuple[str, dict[str, Any], bool]:
    if isinstance(hit, dict):
        return str(hit.get("source_id") or ""), hit.get("raw") or {}, bool(hit.get("is_stub"))
    return str(getattr(hit, "source_id", "") or ""), getattr(hit, "raw", None) or {}, bool(getattr(hit, "is_stub", False))


def _companies_house(raw: dict[str, Any], as_of: date) -> list[dict[str, Any]]:
    items = (raw.get("pscs") or {}).get("items") or []
    start = as_of - timedelta(days=WINDOW_DAYS)
    out: list[dict[str, Any]] = []
    for psc in items:
        if not isinstance(psc, dict):
            continue
        kind = str(psc.get("kind") or "").lower()
        if "statement" in kind:
            continue  # a PSC statement says who is *not* identified
        protected = "super-secure" in kind
        name = None if protected else (str(psc.get("name") or "").strip() or None)
        ceased = _day(psc.get("ceased_on"))
        notified = _day(psc.get("notified_on"))
        if ceased is not None:
            if start < ceased <= as_of:
                out.append({"change": "ceased", "date": ceased.isoformat(), "name": name, "protected": protected})
            continue  # a ceased PSC's notification is history, not news
        if notified is not None and start < notified <= as_of:
            out.append({"change": "notified", "date": notified.isoformat(), "name": name, "protected": protected})
    return out


_RULES = {"companies_house": _companies_house}


def recent_owner_changes(hits: Iterable[Any], as_of: date | None = None) -> list[dict[str, Any]]:
    """``[{change, date, name, protected, source_id, term}]``, latest first.

    ``change`` is ``notified`` or ``ceased``; ``name`` is ``None`` for a PSC
    whose details the register protects. Empty when no wired register dates
    a change in the window — which is never "no owner changed".
    """
    as_of = as_of or date.today()
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for hit in hits:
        sid, raw, stub = _hit_fields(hit)
        rule = _RULES.get(sid)
        if rule is None or stub or sid in seen or raw.get("is_stub"):
            continue
        seen.add(sid)
        for row in rule(raw, as_of):
            out.append({**row, "source_id": sid, "term": REGISTER_TERMS[sid]})
    out.sort(key=lambda r: r["date"], reverse=True)
    return out


__all__ = ["REGISTER_TERMS", "WINDOW_DAYS", "recent_owner_changes"]
