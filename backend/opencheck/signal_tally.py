"""signal_tally — how many signals a lookup found, counted one way everywhere.

The risk layer emits one signal per upstream record, so one lookup can hold
ten signals that are two codes about three people. Until the "Risk-signal
counts differ" ticket (7 Dec 2026) every surface picked its own unit, and
Énergie Éolienne PPAW 2 Inc. (``254900MXXKFFFNQ1NE70``) — eight low,
name-only ``RELATED_PEP`` and two ``OFFSHORE_LEAKS`` on three people — read:

* verdict: "No risk signals surfaced … Possible name-only … matches on 3
  related parties are listed for review" (leads set apart, by party);
* page "What we found": "4 signals — 2 risk, 2 structural" (codes, leads
  counted as findings);
* share card: "2 risk signals" (codes, leads counted as findings);
* MCP ``counts.risk_signals``: 7 (rows merged on summary text, which
  differs per record);
* Markdown / PDF: ten risk items (every instance).

The one rule, which the verdict already applied:

* **Risk findings** are the distinct codes of ``kind: risk`` signals that
  are not name-only leads (``verdict.is_name_only_lead``).
* **Name-only leads** are counted by **related party**
  (``verdict.lead_party_keys``): one person against five records is one
  lead. They are listed for review, never counted as findings.
* **Structural context** is the distinct codes of ``kind: context`` signals.

A code with both a corroborated match and a name-only one is a finding, and
its name-only parties are still counted as leads. Every count of signals —
the page (``frontend/src/lib/signalTally.ts``, parity-tested on
``signalTallyCases.json``), the share card and its meta description, the MCP
``counts``, the batch row and CSV, the PDF and Markdown reports — reads
:func:`tally`. Do not count ``risk_signals`` any other way.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .verdict import is_name_only_lead, lead_party_keys


@dataclass(frozen=True)
class SignalTally:
    #: Distinct risk-finding codes, in pipeline order.
    risk_codes: list[str] = field(default_factory=list)
    #: Distinct codes that carry at least one name-only lead, in order.
    lead_codes: list[str] = field(default_factory=list)
    #: Distinct related parties with a name-only lead.
    lead_parties: int = 0
    #: Distinct structural-context codes, in pipeline order.
    context_codes: list[str] = field(default_factory=list)

    @property
    def risk(self) -> int:
        return len(self.risk_codes)

    @property
    def context(self) -> int:
        return len(self.context_codes)

    def as_dict(self) -> dict[str, Any]:
        return {
            "risk": self.risk,
            "risk_codes": list(self.risk_codes),
            "name_only_leads": self.lead_parties,
            "lead_codes": list(self.lead_codes),
            "context": self.context,
            "context_codes": list(self.context_codes),
        }


def _kind(signal: dict[str, Any]) -> str:
    return "context" if signal.get("kind") == "context" else "risk"


def tally(signals: list[dict[str, Any]] | None) -> SignalTally:
    """Count ``signals`` (``RiskSignal.to_dict`` dicts) by the one rule."""
    risk: dict[str, None] = {}
    lead_codes: dict[str, None] = {}
    leads: list[dict[str, Any]] = []
    context: dict[str, None] = {}
    for sig in signals or []:
        code = sig.get("code")
        if not code:
            continue
        code = str(code)
        if _kind(sig) == "context":
            context.setdefault(code)
        elif is_name_only_lead(sig):
            lead_codes.setdefault(code)
            leads.append(sig)
        else:
            risk.setdefault(code)
    return SignalTally(
        risk_codes=list(risk),
        lead_codes=list(lead_codes),
        lead_parties=len(set(lead_party_keys(leads))),
        context_codes=list(context),
    )


def split(
    signals: list[dict[str, Any]] | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """``(findings, leads, context)`` — the signal instances behind each count,
    in input order. A report lists findings under "Risk signals", leads under
    "Possible name-only matches to review" and context apart."""
    findings: list[dict[str, Any]] = []
    leads: list[dict[str, Any]] = []
    ctx: list[dict[str, Any]] = []
    for sig in signals or []:
        if _kind(sig) == "context":
            ctx.append(sig)
        elif is_name_only_lead(sig):
            leads.append(sig)
        else:
            findings.append(sig)
    return findings, leads, ctx


def lead_groups(leads: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Name-only leads folded to one row per (code, related party): James J.
    Murphy against five PEP records is one row saying five records. Order
    is first appearance."""
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for sig, party in zip(leads, lead_party_keys(leads), strict=True):
        key = (str(sig.get("code") or ""), party)
        row = groups.get(key)
        if row is None:
            evidence = sig.get("evidence") or {}
            row = {
                "code": key[0],
                "party": evidence.get("search_name") or "",
                "lead": sig,
                "records": 0,
                "sources": [],
            }
            groups[key] = row
        row["records"] += 1
        sid = sig.get("source_id")
        if sid and sid not in row["sources"]:
            row["sources"].append(sid)
    return list(groups.values())


def lead_phrase(parties: int) -> str:
    """"3 related parties with possible name-only matches" — the share card,
    the meta description and the reports say it in these words."""
    if parties == 1:
        return "1 related party with a possible name-only match"
    return f"{parties} related parties with possible name-only matches"
