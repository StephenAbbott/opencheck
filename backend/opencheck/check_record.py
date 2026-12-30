"""What was asked, when, and what came back: the record of one check.

The Article 77 ticket (29 Dec 2026). A firm that keeps an OpenCheck report as
part of its due diligence file has to be able to say which sources were
asked, when, and where each answer can be looked up again. The run already
knew all of it (``run_completed_at``, ``source_liveness``, the coverage
counts); the downloads printed none of it, and the ZIP's manifest listed
every source OpenCheck reads instead of the ones asked.

One reading, two consumers: "About this check" in the PDF, HTML and Markdown
reports, and ``sources_consulted`` in the export manifest. Which sources
count as asked, and what each answered, is :mod:`opencheck.coverage`'s rule,
so the table and the coverage sentence cannot disagree.

Nothing here reads the clock, so a report rendered from a saved report says
the same on any day. Its expiry date is the one thing that can move, and only
when someone extends the saved report.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from .coverage import report_coverage
from .register_links import REGISTER_LINKS, record_url
from .ui_dates import ui_date, ui_moment

HEADING = "About this check"

CAPTION = (
    "Every source asked in this check. A source read from a copy shows when "
    "OpenCheck made the copy, and the date of the data where it is known. Where "
    "a source returned several records, the link opens one of them."
)

RESULT_WORDS = {
    "records": "Record found",
    "partial": "Record found, but not all of it could be read",
    "no_record": "No record",
    "no_answer": "Did not answer",
}

#: Said where the run holds no time for a source. Never filled in.
NOT_RECORDED = "Not recorded"


def _registry() -> Mapping[str, Any]:
    from .sources import REGISTRY  # lazy to avoid import cycles

    return REGISTRY


def _subject_ref(report: Mapping[str, Any]) -> str:
    if report.get("lei"):
        return str(report["lei"])
    scheme, ident = report.get("scheme"), report.get("id")
    return f"{scheme}:{ident}" if scheme and ident else ""


def _https(value: Any) -> str | None:
    text = str(value or "")
    return text if text.startswith("https://") else None


def _record_link(
    source_id: str,
    hits: Sequence[Mapping[str, Any]],
    own: Sequence[Mapping[str, Any]],
    derived: Mapping[str, Any],
) -> str | None:
    """The address of the subject's record at this source, or ``None``.

    The register's own page first, then the address on the source's statement
    about the subject. That address counts only when it names the record: some
    sources state their home page or a search form, which is no record link.
    """
    entry = REGISTER_LINKS.get(source_id)
    if entry is not None:
        numbers = [(h.get("identifiers") or {}).get(entry.identifier_key) for h in hits]
        for number in [*numbers, derived.get(entry.identifier_key)]:
            url = record_url(source_id, str(number)) if number else None
            if url:
                return url
    if source_id == "gleif" and derived.get("lei"):
        # A stored Open Ownership bundle carries no per-record address.
        return f"https://www.gleif.org/lei/{derived['lei']}"
    names = {str(h.get("hit_id") or "").lower() for h in hits}
    names |= {str(v).lower() for h in hits for v in (h.get("identifiers") or {}).values()}
    # The adapter's own address for the record, on the few cards that carry one.
    for h in hits:
        raw = h.get("raw") or {}
        for value in (raw.get("link"), raw.get("wikirate_url")):
            url = _https(value)
            if url and any(n and n in url.lower().split("/", 3)[-1] for n in names):
                return url
    for stmt in own:
        source = stmt.get("source") or {}
        if source.get("opencheckSourceId") != source_id:
            continue
        names |= {
            str(i.get("id") or "").lower()
            for i in (stmt.get("recordDetails") or {}).get("identifiers") or []
        }
        url = _https(source.get("url"))
        if url and any(len(n) >= 4 and n in url.lower() for n in names):
            return url
    return None


def source_rows(
    report: Mapping[str, Any],
    *,
    asked: Iterable[str] | None = None,
    saved: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """One row per source asked, in the order they were asked.

    ``report`` is a dumped lookup response. ``asked`` names the sources for a
    free-text export, whose response carries no ``sources_applicable``. With
    ``saved``, the licence of a source that returned data is the one assessed
    when the report was saved.
    """
    from .subject_profile import subject_statements

    if asked is not None:
        report = {**report, "sources_applicable": list(asked)}
    cov = report_coverage(report)
    registry = _registry()
    liveness = report.get("source_liveness") or {}
    own = subject_statements(_subject_ref(report), list(report.get("bods") or []))
    derived = {"lei": report.get("lei"), **(report.get("derived_identifiers") or {})}
    frozen = {
        s.get("source_id"): s.get("license")
        for s in ((saved or {}).get("licensing") or {}).get("per_source") or []
    }
    rows = []
    for sid in cov["applicable_ids"]:
        info = registry[sid].info if sid in registry else None
        hits = [
            h for h in report.get("hits") or []
            if h.get("source_id") == sid and not h.get("is_stub")
        ]
        if sid in cov["failed_ids"]:
            result = "no_answer"
        elif sid in cov["partial_ids"]:
            result = "partial"
        elif sid in cov["with_data_ids"]:
            result = "records"
        else:
            result = "no_record"
        live = liveness.get(sid) or {}
        times = [str(h["retrieved_at"]) for h in hits if h.get("retrieved_at")]
        rows.append({
            "id": sid,
            "name": info.name if info else sid,
            "license": frozen.get(sid) or (info.license if info else None),
            "homepage": info.homepage if info else None,
            "result": result,
            "record_count": len(hits) if result in ("records", "partial") else 0,
            # The run's own claim, else (a run from before it was kept) the
            # oldest of the cards' times. A failed read has no time to state.
            "retrieved_at": (
                None if result == "no_answer"
                else live.get("retrieved_at") or (min(times) if times else None)
            ),
            "data_as_of": None if result == "no_answer" else live.get("source_as_of"),
            "record_url": (
                _record_link(sid, hits, own, derived)
                if result in ("records", "partial") else None
            ),
        })
    return rows


def _moment(iso: Any) -> str:
    """A day alone where the time is only the start of that day: a file's
    date was stored as midnight, and "00:00 UTC" would claim an hour."""
    text = str(iso or "")
    return ui_date(text) if "T00:00:00" in text else ui_moment(text)


def row_words(row: Mapping[str, Any]) -> dict[str, str]:
    """A row as the reports print it."""
    result = RESULT_WORDS[row["result"]]
    if row["result"] == "records" and row["record_count"] > 1:
        result = f"{row['record_count']} records found"
    retrieved = _moment(row["retrieved_at"]) if row.get("retrieved_at") else NOT_RECORDED
    if row.get("data_as_of"):
        retrieved += f" (data as of {ui_date(row['data_as_of'])})"
    record = row.get("record_url")
    return {
        "name": str(row["name"]),
        "result": result,
        "retrieved": retrieved,
        "license": str(row.get("license") or "Not stated"),
        "link": str(record or _https(row.get("homepage")) or ""),
        "link_kind": "Record" if record else "Source website",
    }


def keep_line(saved: Mapping[str, Any] | None = None) -> str:
    """How to keep the report. The retention is the instance's own setting,
    and an instance that saves no reports says nothing about them."""
    from .config import get_settings
    from .instance import name

    keep = "Download and keep this file in your own records."
    if saved is not None:
        until = saved.get("expires_at")
        if not until:
            return keep
        return f"{keep} {name()} deletes this saved report after {ui_date(until)} unless it is extended."
    settings = get_settings()
    if not settings.saved_reports_db_file:
        return keep
    days = settings.saved_reports_retention_days
    return f"{keep} {name()} deletes saved reports after {days} days unless extended."


def facts(
    report: Mapping[str, Any], saved: Mapping[str, Any] | None = None
) -> list[tuple[str, str]]:
    """The label and value pairs above the table."""
    from . import __version__

    done = report.get("run_completed_at") or (saved or {}).get("run_completed_at")
    if report.get("lei"):
        searched = f"LEI {report['lei']}"
    elif report.get("scheme") and report.get("id"):
        searched = f"{report['scheme']} {report['id']}"
    else:
        searched = str(report.get("query") or NOT_RECORDED)
    version = (
        str(saved.get("generator_version") or NOT_RECORDED)
        if saved is not None else __version__
    )
    return [
        ("Check finished", ui_moment(done) if done else NOT_RECORDED),
        ("Identifier searched", searched),
        ("OpenCheck version", version),
    ]


def finished_line(report: Mapping[str, Any]) -> str:
    """The cover's line, or "" for a run that kept no time."""
    done = report.get("run_completed_at")
    return f"Check finished {ui_moment(done)}" if done else ""


def not_included(report: Mapping[str, Any]) -> list[str]:
    """Sentences for sources that apply and are not in the table: withheld
    from copies by their licence, or read only when someone asks."""
    from .proprietary import withheld_note

    out = []
    note = withheld_note(report.get("withheld_sources") or [])
    if note:
        out.append(note)
    names = [
        str(s.get("source_name") or s.get("source_id"))
        for s in report.get("on_demand_sources") or []
    ]
    if names:
        out.append(f"Not asked, because they are read only on request: {', '.join(names)}.")
    return out
