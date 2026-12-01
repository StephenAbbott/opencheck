"""Who the report is about: an LEI, or a register number (Phase 290).

A register-anchored report (the no-LEI search ticket) carries ``scheme`` and
``id`` and no ``lei``. Until it did, both report builders read a missing LEI
as a name search and printed "Name match — unconfirmed" on a company the
register itself had named. These helpers are the one place the PDF, HTML and
Markdown reports decide what the subject is anchored on.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import urlencode


def register_anchor(report: dict[str, Any]) -> tuple[str, str] | None:
    """``(scheme, id)`` when the report is anchored on a register number."""
    if report.get("lei"):
        return None
    scheme, ident = report.get("scheme"), report.get("id")
    if isinstance(scheme, str) and isinstance(ident, str) and scheme and ident:
        return scheme, ident
    return None


def identity_line(report: dict[str, Any]) -> str:
    """The cover's identity clause."""
    if report.get("lei"):
        return "Identity confirmed by LEI"
    anchor = register_anchor(report)
    if anchor:
        return f"Anchored on register number {anchor[0]} {anchor[1]}; no LEI"
    return "Name match — unconfirmed"


def subject_id(report: dict[str, Any]) -> str | None:
    """The identifier the subject's own statement carries: the LEI, else the
    register number."""
    if report.get("lei"):
        return str(report["lei"])
    anchor = register_anchor(report)
    return anchor[1] if anchor else None


def live_query(report: dict[str, Any]) -> str | None:
    """The query string that re-runs this check on the site, or ``None``."""
    if report.get("lei"):
        return urlencode({"lei": report["lei"]})
    anchor = register_anchor(report)
    if anchor:
        return urlencode({"scheme": anchor[0], "id": anchor[1]})
    return None
