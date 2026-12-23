"""Dates in the reader's form — "16 Sept 2026", never "2026-09-16".

The one backend formatter for a date a reader sees: the saved-report share
card, the Markdown and PDF reports' "as of" lines, and the footers the
ownership modules write under their tables. Mirrors the frontend's own
format (``lib/savedReport.ts``). A value that is not a date comes back as
written, so a wrong input is visible rather than silently dropped.
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime

#: The one month style (the 21 Dec 2026 three-month-styles ticket): "Sept",
#: never "Sep" or "September"; "June" and "July" in full. Every date a
#: reader sees is written from this list — ``tests/test_one_date_style.py``
#: fails a month table, ``%b`` or ``%B`` anywhere else in the package.
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "June", "July", "Aug", "Sept", "Oct", "Nov", "Dec"]


def ui_day(d: date) -> str:
    """"16 Sept 2026" from a ``date`` (or ``datetime``, as it stands)."""
    return f"{d.day} {MONTHS[d.month - 1]} {d.year}"


def ui_month(year: int | str, month: int) -> str:
    """"Sept 2026" — a month at month precision."""
    return f"{MONTHS[month - 1]} {year}"


def _utc(text: str) -> datetime:
    """An ISO timestamp in UTC; one with no zone is UTC already (the GLEIF
    mirror's ``2026-09-16 00:00:00``), never the server's own zone."""
    d = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return d.replace(tzinfo=UTC) if d.tzinfo is None else d.astimezone(UTC)


def ui_date(iso: object) -> str:
    """"16 Sept 2026", in UTC, from an ISO date or timestamp; a year-month
    reads "Sept 2026" and a bare year stays as it is."""
    text = str(iso or "").strip()
    if not text:
        return ""
    if len(text) == 7 and text[4] == "-" and text[:4].isdigit() and text[5:].isdigit():
        month = int(text[5:])
        return ui_month(text[:4], month) if 1 <= month <= 12 else text
    try:
        if len(text) == 10:
            d = datetime.fromisoformat(text)
        else:
            d = _utc(text)
    except ValueError:
        return text[:10] if len(text) > 10 and text[4:5] == "-" else text
    return ui_day(d)


def ui_moment(iso: object) -> str:
    """"16 Sept 2026, 08:00 UTC", where the hour matters. A value with no time
    reads as ``ui_date``; anything else (an OpenSanctions version number)
    comes back as written. Mirrors ``readableMoment`` in ``readableDate.ts``."""
    text = str(iso or "").strip()
    if not re.match(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", text):
        return ui_date(text)
    try:
        d = _utc(text)
    except ValueError:
        return text
    return f"{ui_day(d)}, {d:%H:%M} UTC"


# Not inside an identifier: Prozorro's ``UA-2026-11-20-001568-a-c1`` or a
# file number built on a date keeps its digits.
_ISO_DAY_IN_TEXT = re.compile(
    r"(?<![\w/.-])\d{4}-\d{2}-\d{2}(?:T[\d:.]+(?:Z|[+-]\d{2}:?\d{2})?)?(?![\w/-])"
)


def ui_dates_in(text: object) -> str:
    """Every ISO day inside a sentence, in the reader's form.

    For text a register wrote and OpenCheck keeps as filed — a BODS
    interest's ``details`` ("Entry source: Electronic submission,
    2020-12-18") stays ISO in the export and reads "18 Dec 2020" where a
    reader sees it. Mirrors ``readableDatesIn`` in ``lib/readableDate.ts``
    (days only: a bare year-month inside free text is too easily something
    else). A day that is not a real date is left as written.
    """
    return _ISO_DAY_IN_TEXT.sub(lambda m: ui_date(m.group(0)), str(text or ""))
