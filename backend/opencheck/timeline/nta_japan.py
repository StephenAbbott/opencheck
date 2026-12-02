"""Japan change emitter — Time Machine events from the NTA's Web-API history.

The National Tax Agency's Corporate Number Web-API answers
``/4/num?history=1`` with every record it holds for one corporate number,
oldest first: one row per change, in the nationwide file's columns, each with
the process code (処理区分) that says what changed and the record as it stood
after the change. The History tab reads it through
``sources.nta_japan.history_records`` — on the tab only, never in a lookup
(Stephen, 2 Dec 2026, decision E on the ticket "Japan History tab from the
NTA Web-API").

Rows are read in sequence order and each is compared with the row before:

* ``11`` name changed → ``LEGAL_NAME_CHANGE``, from the old name to the new.
* ``12`` / ``13`` address in Japan / abroad changed → ``ADDRESS_CHANGE``,
  the head office's full address as filed (decision A).
* ``21`` registration record closed → ``STATUS_CHANGED`` in the register's
  words for the cause; closed by merger with a successor named →
  ``SUCCESSION``, the successor's corporate number as counterparty. Named,
  never related (the ClimateTRACE rule): no relationship is drawn.
* ``22`` restored, ``71`` absorbed a merger, ``72`` merger annulled, ``81``
  trade-name registration struck off → ``STATUS_CHANGED``, in English with
  the register's Japanese term.
* ``01`` number assigned → a Tier 3 row, "Corporate number assigned"
  (decision C). It is never a founding date: every body that existed on
  5 October 2015 was assigned its number that day.
* ``99`` number withdrawn (assigned twice, or an association withdrew its
  consent to publication) → Tier 2, dated by the NTA's update day, the only
  date such a row carries.

A corrected row (``correct`` = 1) whose process and change date repeat the
row before is the NTA correcting its copy — an English name, furigana, the
"excluded from search" flag — not a change, and makes no event. It still
becomes the row the next one is compared with.

Dates: for a body registered by incorporation (``REGISTERED_KINDS``)
``changeDate`` is the day the change was **registered**, so the basis is
``RECORDED`` and the tab says "as registered" (decision B); the day it took
effect is not published. For any other body ``changeDate`` is the day the
change happened (``EFFECTIVE``). The history begins on 5 October 2015, when
corporate numbers began; a change before then is not in it.
"""

from __future__ import annotations

from typing import Any

from .model import (
    ChangeEvent,
    ChangeType,
    DateBasis,
    DateConfidence,
    RecordType,
    Tier,
)

_SOURCE = "nta_japan"

#: 処理区分 → (English words, the register's Japanese term), for the status
#: rows. The English is OpenCheck's; the Japanese is the resource definition's.
STATUS_WORDS: dict[str, tuple[str, str]] = {
    "21": ("Registration record closed", "登記記録の閉鎖等"),
    "22": ("Registration record restored", "登記記録の復活等"),
    "71": ("Absorbed another company by merger", "吸収合併"),
    "72": ("Merger annulled by a court", "吸収合併無効"),
    "81": ("Trade-name registration struck off", "商号の登記の抹消"),
    "99": ("Corporate number withdrawn", "削除"),
}
ASSIGNED_WORDS = "Corporate number assigned"
NAME_WORDS = "Name changed (商号又は名称の変更)"
ADDRESS_WORDS: dict[str, str] = {
    "12": "Head office address in Japan changed (国内所在地の変更)",
    "13": "Head office address abroad changed (国外所在地の変更)",
}
WITHDRAWN_DETAIL = (
    "The National Tax Agency withdrew this corporate number (assigned twice, "
    "or the body withdrew its consent to publication)."
)


def _text(value: Any) -> str:
    return " ".join(str(value or "").split())


def full_address(row: dict[str, Any]) -> str | None:
    """The head office's address as filed: prefecture, city and street in
    Japan, or the address abroad. Never the post code alone."""
    domestic = "".join(
        _text(row.get(k)) for k in ("prefecture", "city", "street")
    )
    if domestic:
        return domestic
    return _text(row.get("address_outside")) or None


def _basis(kind: str | None) -> DateBasis:
    from ..sources.nta_japan import REGISTERED_KINDS

    return DateBasis.RECORDED if (kind or "") in REGISTERED_KINDS else DateBasis.EFFECTIVE


def _ordered(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rows in the NTA's sequence order; rows without one keep their place."""
    indexed = list(enumerate(r for r in rows if isinstance(r, dict)))
    indexed.sort(key=lambda p: (p[1].get("sequence") if isinstance(p[1].get("sequence"), int) else p[0], p[0]))
    return [r for _, r in indexed]


def _closed_words(row: dict[str, Any]) -> str:
    from ..sources.nta_japan import CLOSE_CAUSES

    english, japanese = STATUS_WORDS["21"]
    cause = CLOSE_CAUSES.get(_text(row.get("close_cause")))
    if cause:
        return f"{english}: {cause[1]} ({japanese}: {cause[0]})"
    return f"{english} ({japanese})"


def process_words(row: dict[str, Any]) -> tuple[str, str | None]:
    """A row's process as the History tab words it: the label, and the value
    the row records (the new name or address, the closing cause, the status
    in English with the register's term). The watchlist uses the same words
    (the Japan watchlist ticket), so the feed and the tab agree."""
    process = _text(row.get("process"))
    if process == "11":
        return NAME_WORDS, _text(row.get("name")) or None
    if process in ADDRESS_WORDS:
        return ADDRESS_WORDS[process], full_address(row)
    if process == "21":
        return STATUS_WORDS["21"][0], _closed_words(row)
    if process == "99":
        english, japanese = STATUS_WORDS["99"]
        return f"{english} ({japanese})", WITHDRAWN_DETAIL
    if process in STATUS_WORDS:
        english, japanese = STATUS_WORDS[process]
        return english, f"{english} ({japanese})"
    if process == "01":
        return ASSIGNED_WORDS, _text(row.get("name")) or None
    return f"Process {process or 'unknown'}", None


def nta_japan_change_events(
    number: str, rows: list[dict[str, Any]] | None
) -> list[ChangeEvent]:
    """Build Time Machine ChangeEvents from a Web-API ``history=1`` answer."""
    if not number or not rows:
        return []
    events: list[ChangeEvent] = []
    kind_now = next(
        (_text(r.get("kind")) for r in reversed(rows) if isinstance(r, dict) and r.get("kind")),
        "",
    )
    prev: dict[str, Any] | None = None
    for row in _ordered(rows):
        process = _text(row.get("process"))
        change_date = _text(row.get("change_date")) or None
        if (
            prev is not None
            and row.get("correct")
            and process == _text(prev.get("process"))
            and change_date == (_text(prev.get("change_date")) or None)
        ):
            prev = row
            continue
        kind = _text(row.get("kind")) or kind_now
        base: dict[str, Any] = {
            "source_id": _SOURCE,
            "subject_id": number,
            "record_type": RecordType.ENTITY,
            "raw_payload_ref": str(row["sequence"]) if row.get("sequence") is not None else None,
            "event_date": change_date,
            "date_basis": _basis(kind),
            "date_confidence": DateConfidence.HIGH,
        }
        if process == "01":
            events.append(
                ChangeEvent(
                    **{**base, "date_basis": DateBasis.EFFECTIVE},
                    raw_change_type=ASSIGNED_WORDS,
                    raw_field="process",
                    value_new=_text(row.get("name")) or None,
                    change_type=None,
                    tier=Tier.ADMIN_NOISE,
                )
            )
        elif process == "11":
            old = _text((prev or {}).get("name")) or None
            new = _text(row.get("name")) or None
            if new and new != old:
                events.append(
                    ChangeEvent(
                        **base,
                        raw_change_type=NAME_WORDS,
                        raw_field="name",
                        value_old=old,
                        value_new=new,
                        change_type=ChangeType.LEGAL_NAME_CHANGE,
                        tier=Tier.IDENTITY_STATUS,
                    )
                )
        elif process in ("12", "13"):
            old = full_address(prev or {}) if prev else None
            new = full_address(row)
            if new and new != old:
                events.append(
                    ChangeEvent(
                        **base,
                        raw_change_type=ADDRESS_WORDS[process],
                        raw_field="address",
                        value_old=old,
                        value_new=new,
                        change_type=ChangeType.ADDRESS_CHANGE,
                        tier=Tier.IDENTITY_STATUS,
                    )
                )
        elif process == "21":
            successor = _text(row.get("successor")) or None
            merged = _text(row.get("close_cause")) == "11"
            events.append(
                ChangeEvent(
                    **{**base, "event_date": _text(row.get("close_date")) or change_date},
                    raw_change_type=STATUS_WORDS["21"][0],
                    raw_field="close_cause",
                    value_new=_closed_words(row),
                    change_type=(
                        ChangeType.SUCCESSION if merged and successor else ChangeType.STATUS_CHANGED
                    ),
                    tier=Tier.IDENTITY_STATUS,
                    counterparty=successor,
                )
            )
        elif process in ("22", "71", "72", "81"):
            english, japanese = STATUS_WORDS[process]
            events.append(
                ChangeEvent(
                    **base,
                    raw_change_type=english,
                    raw_field="process",
                    value_new=f"{english} ({japanese})",
                    change_type=ChangeType.STATUS_CHANGED,
                    tier=Tier.IDENTITY_STATUS,
                )
            )
        elif process == "99":
            english, japanese = STATUS_WORDS["99"]
            events.append(
                ChangeEvent(
                    **{
                        **base,
                        "event_date": _text(row.get("update_date")) or change_date,
                        "date_basis": DateBasis.RECORDED,
                    },
                    raw_change_type=f"{english} ({japanese})",
                    raw_field="process",
                    value_new=WITHDRAWN_DETAIL,
                    change_type=ChangeType.STATUS_CHANGED,
                    tier=Tier.IDENTITY_STATUS,
                )
            )
            # A withdrawal row is blank but for its number: keep comparing
            # with the last row that said something.
            continue
        prev = row
    return events


__all__ = ["nta_japan_change_events", "full_address", "process_words", "STATUS_WORDS"]
