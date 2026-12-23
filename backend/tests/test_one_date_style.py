"""One month style for every date a reader sees — the 21 Dec 2026 explorer.

The weekly production explorer found three month styles on one page: "since
1 Sep 2025" (the knowability sentence, ``strftime('%b')``), "Dissolved on
2 December 2025" (the verdict and the finding sentences, a table of full
names) and "16 Sept 2026" (the shared helpers). There were more formatters
than that — about twenty, some with "Jun"/"Jul", some with "June"/"July" —
each written for one surface. Fixing the three strings would have left the
rest, so the guards here are whole-class, the PR 787 lesson:

- **one list.** ``ui_dates.MONTHS`` is the house month style, and the
  frontend's ``MONTHS`` (``lib/savedReport.ts``) and the release script's
  copy must equal it;
- **no other formatter.** No month-name table, ``%b`` or ``%B`` anywhere in
  the backend package but ``ui_dates.py``, and no month table or ``month:``
  option to ``toLocaleDateString`` in the frontend outside ``savedReport.ts``;
- **every formatter that is left says the house form** for all twelve months;
- **whole surfaces are scanned**: the entity page for every jurisdiction and
  every jurisdiction's knowability sentence carry no off-style date;
- **the golden expectations expect the house form.** The weekly findings
  regression compares their verdict patterns with production, so an
  off-style date there fails only after the merge (METASTAR, 21 Dec 2026).
"""

from __future__ import annotations

import ast
import json
import re
import sys
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from opencheck import blog, findings, form13f, identity_overdue, knowability, lei_registration
from opencheck import paid_sources, ui_dates, verdict, watchlist_review
from opencheck.bods import gleif_events, identity_verification, lifecycle
from opencheck.reporting import html_report
from opencheck.sources import chilecompra
from opencheck.timeline import joafe

BACKEND = Path(__file__).resolve().parents[1]
PACKAGE = BACKEND / "opencheck"
FRONTEND_SRC = BACKEND.parent / "frontend" / "src"

HOUSE = ["Jan", "Feb", "Mar", "Apr", "May", "June", "July", "Aug", "Sept", "Oct", "Nov", "Dec"]

_FULL = "January|February|March|April|August|September|October|November|December"
#: A day, month and year in any style but the house one: a full name (May,
#: June and July are full in the house style too), or "Sep" / "Jun" / "Jul".
OFF_STYLE_DAY = re.compile(rf"\b\d{{1,2}} (?:{_FULL}|Sep|Jun|Jul) \d{{4}}\b")

#: A quoted month name: the start of a month table.
_MONTH_LITERAL = re.compile(
    r"""["'](?:January|February|September|October|November|December|Sept?|Jun|Jul|Aug)["']"""
)
#: ``strftime("%B")``, ``f"{d:%b %Y}"`` — a month written by the C library.
_STRFTIME_MONTH = re.compile(r"""strftime\([^)]*%[bB]|\{[^}{]*:[^}{]*%[bB][^}{]*\}""")
#: ``toLocaleDateString("en-GB", { month: "short" })`` and the like.
_LOCALE_MONTH = re.compile(r"""\bmonth\s*:\s*["'](?:long|short|narrow)["']""")


def test_the_house_months() -> None:
    assert ui_dates.MONTHS == HOUSE


def test_the_frontend_and_the_release_script_use_the_same_list() -> None:
    ts = (FRONTEND_SRC / "lib" / "savedReport.ts").read_text(encoding="utf-8")
    m = re.search(r"export const MONTHS\s*=\s*\[(.*?)\]", ts, re.S)
    assert m, "savedReport.ts no longer exports MONTHS"
    assert re.findall(r'"([^"]+)"', m.group(1)) == HOUSE

    sys.path.insert(0, str(BACKEND / "scripts"))
    try:
        import release
    finally:
        sys.path.pop(0)
    assert release.MONTHS == HOUSE


def _py_offenders() -> list[str]:
    out = []
    for path in sorted(PACKAGE.rglob("*.py")):
        if path.name == "ui_dates.py":
            continue
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            code = line.split("#", 1)[0]
            if "strptime" in code:  # reading a register's date is not writing one
                continue
            if _MONTH_LITERAL.search(code) or _STRFTIME_MONTH.search(code):
                out.append(f"{path.relative_to(BACKEND)}:{n}: {line.strip()}")
    return out


def test_no_backend_formatter_writes_a_month_but_ui_dates() -> None:
    offenders = _py_offenders()
    assert not offenders, (
        "write dates with opencheck.ui_dates (ui_date, ui_day, ui_month, MONTHS):\n"
        + "\n".join(offenders)
    )


def _ts_offenders() -> list[str]:
    out = []
    for path in sorted(FRONTEND_SRC.rglob("*.ts*")):
        if path.suffix not in (".ts", ".tsx") or ".test." in path.name:
            continue
        if path.name == "savedReport.ts":
            continue
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            code = line.split("//", 1)[0]
            if _MONTH_LITERAL.search(code) or _LOCALE_MONTH.search(code):
                out.append(f"{path.relative_to(FRONTEND_SRC)}:{n}: {line.strip()}")
    return out


def test_no_frontend_formatter_writes_a_month_but_saved_report() -> None:
    offenders = _ts_offenders()
    assert not offenders, (
        "write dates with readableDate / utcDate (lib/readableDate.ts, lib/savedReport.ts):\n"
        + "\n".join(offenders)
    )


# Prose dates written into the code ("entries made since 1 January 2021",
# "applying from 29 January 2026") reach the screen as they are written.
# Docstrings and comments are not checked. Three source descriptions are left
# as written: each is under Stephen's OKF review (okf_reviews.json), which a
# changed description ends, so rewording them is his call.
_REVIEWED_DESCRIPTIONS = {
    ("opencheck/sources/bg_tr.py", "since 1 January 2021 — a field not changed since then is not "),
    ("opencheck/sources/borme.py", "1 January 2020: company formations, officers appointed and "),
    ("opencheck/meip.py", "31 December 2024"),
}


def _reviewed(rel: str, text: str) -> bool:
    return any(rel == f and piece in text for f, piece in _REVIEWED_DESCRIPTIONS)


def _docstrings(tree: ast.AST) -> set[int]:
    out = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            out.add(id(node.value))
    return out


def test_no_prose_date_in_the_backend_is_written_off_style() -> None:
    offenders = []
    for path in sorted(PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        docs = _docstrings(tree)
        rel = str(path.relative_to(BACKEND))
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Constant) and isinstance(node.value, str)) or id(node) in docs:
                continue
            m = OFF_STYLE_DAY.search(node.value)
            if m and not _reviewed(rel, node.value):
                offenders.append(f"{rel}:{node.lineno}: {m.group(0)}")
    assert not offenders, "write the house form, 16 Sept 2026:\n" + "\n".join(offenders)


def test_no_prose_date_in_the_frontend_is_written_off_style() -> None:
    offenders = []
    for path in sorted(FRONTEND_SRC.rglob("*.ts*")):
        if path.suffix not in (".ts", ".tsx") or ".test." in path.name:
            continue
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if line.lstrip().startswith(("//", "*", "/*")):
                continue
            m = OFF_STYLE_DAY.search(line.split(" // ", 1)[0])
            if m:
                offenders.append(f"{path.relative_to(FRONTEND_SRC)}:{n}: {m.group(0)}")
    assert not offenders, "write the house form, 16 Sept 2026:\n" + "\n".join(offenders)


def test_no_golden_verdict_pattern_expects_an_off_style_date() -> None:
    paths = sorted((BACKEND / "findings_golden").glob("*.json"))
    assert paths, "no golden files found"
    offenders = []
    for path in paths:
        expected = json.loads(path.read_text(encoding="utf-8")).get("verdict") or {}
        for pattern in [*expected.get("matches", []), *expected.get("not_matches", [])]:
            m = OFF_STYLE_DAY.search(pattern)
            if m:
                offenders.append(f"{path.name}: {m.group(0)}")
    assert not offenders, "the verdict writes the house form, 16 Sept 2026:\n" + "\n".join(offenders)


# ---------------------------------------------------------------------------
# Every formatter left, over all twelve months
# ---------------------------------------------------------------------------

_MONTH_DAYS = [date(2025, m, 2) for m in range(1, 13)]


def _house(d: date) -> str:
    return f"{d.day} {HOUSE[d.month - 1]} {d.year}"


_DAY_FORMATTERS = {
    "ui_dates.ui_date": lambda d: ui_dates.ui_date(d.isoformat()),
    "ui_dates.ui_dates_in": lambda d: ui_dates.ui_dates_in(d.isoformat()),
    "findings.human_date (verdict, findings)": lambda d: findings.human_date(d.isoformat()),
    "verdict._human_day": lambda d: verdict._human_day(d.isoformat()),
    "gleif_events.human_day": lambda d: gleif_events.human_day(d.isoformat()),
    "lei_registration.format_date": lambda d: lei_registration.format_date(d.isoformat()),
    "knowability._fmt_date": knowability._fmt_date,
    "blog.long_date": blog.long_date,
    "form13f._human_day": form13f._human_day,
    "identity_overdue._human": identity_overdue._human,
    "identity_verification._human_date": lambda d: identity_verification._human_date(d.isoformat()),
    "joafe._day_words": lambda d: joafe._day_words(d.isoformat()),
    "paid_sources._long_date": lambda d: paid_sources._long_date(datetime(d.year, d.month, d.day)),
    "watchlist_review._day": lambda d: watchlist_review._day(f"{d.isoformat()}T09:00:00Z"),
    "html_report._saved_when": lambda d: html_report._saved_when(f"{d.isoformat()}T09:00:00Z")[0],
    "lifecycle.ended_phrase": lambda d: lifecycle.ended_phrase(d.isoformat()).removeprefix("ended "),
}


@pytest.mark.parametrize("name", sorted(_DAY_FORMATTERS))
@pytest.mark.parametrize("day", _MONTH_DAYS, ids=lambda d: d.strftime("%m"))
def test_every_day_formatter_writes_the_house_form(name: str, day: date) -> None:
    assert _DAY_FORMATTERS[name](day) == _house(day)


@pytest.mark.parametrize("day", _MONTH_DAYS, ids=lambda d: d.strftime("%m"))
def test_month_formatters_write_the_house_form(day: date) -> None:
    month = f"{HOUSE[day.month - 1]} {day.year}"
    assert ui_dates.ui_month(day.year, day.month) == month
    assert ui_dates.ui_date(day.isoformat()[:7]) == month
    assert findings._month_year(day.isoformat()) == month
    assert chilecompra.window_label({"data_from": day.isoformat()[:7], "data_to": day.isoformat()[:7]}) == month
    if day.month != 12:
        assert findings._ruz_period_words("2025-01", day.isoformat()[:7]) == f"the year to {month}"


def test_a_moment_keeps_its_hour_and_a_stamp_with_no_zone_is_utc() -> None:
    assert ui_dates.ui_moment("2026-12-22 16:00:00") == "22 Dec 2026, 16:00 UTC"
    assert ui_dates.ui_moment("2026-10-19T23:30:00+02:00") == "19 Oct 2026, 21:30 UTC"
    assert ui_dates.ui_moment("2026-12-22") == "22 Dec 2026"
    assert ui_dates.ui_moment("20260916065435-fec") == "20260916065435-fec"
    assert ui_dates.ui_moment(None) == ""


# ---------------------------------------------------------------------------
# No raw date in the watchlist's and saved reports' own sentences
# ---------------------------------------------------------------------------

#: The modules whose f-strings are sentences a reader sees (the feed, the
#: review record, the saved-report messages). The frontend's twin is
#: ``src/lib/rawDatesOnScreen.test.ts``, over every page.
_SENTENCE_MODULES = ("routers/watch.py", "saved_reports.py", *sorted(p.name for p in PACKAGE.glob("watchlist*.py")))

_DATE_KEY = re.compile(
    r"(?:^|(?<!matched)_)(?:date|day|at|on|since|until|from|to|start|end|before|after|published|publish|effective|cut|watermark)$"
)


def _is_raw_date(e: ast.expr) -> bool:
    """A date key read as it came, or anything cut with ``[:10]`` / ``[:16]``."""
    if isinstance(e, ast.BoolOp):
        return any(_is_raw_date(v) for v in e.values)
    if isinstance(e, ast.IfExp):
        return _is_raw_date(e.body) or _is_raw_date(e.orelse)
    if isinstance(e, ast.Subscript):
        if isinstance(e.slice, ast.Slice):
            return isinstance(e.slice.upper, ast.Constant) and e.slice.upper.value in (10, 16)
        return isinstance(e.slice, ast.Constant) and bool(_DATE_KEY.search(str(e.slice.value)))
    if isinstance(e, ast.Call):
        if isinstance(e.func, ast.Name):
            return e.func.id == "str" and any(_is_raw_date(a) for a in e.args)
        if isinstance(e.func, ast.Attribute):
            if e.func.attr == "get" and e.args and isinstance(e.args[0], ast.Constant):
                return bool(_DATE_KEY.search(str(e.args[0].value)))
            return e.func.attr == "isoformat" or (e.func.attr == "replace" and _is_raw_date(e.func.value))
    return False


def _raw_dates(source: str) -> list[tuple[int, str]]:
    return [
        (v.lineno, ast.unparse(v.value))
        for n in ast.walk(ast.parse(source))
        if isinstance(n, ast.JoinedStr)
        for v in n.values
        if isinstance(v, ast.FormattedValue) and _is_raw_date(v.value)
    ]


def test_no_watchlist_or_saved_report_sentence_prints_a_raw_date() -> None:
    offenders = [
        f"{name}:{line}: {code}"
        for name in _SENTENCE_MODULES
        for line, code in _raw_dates((PACKAGE / name).read_text(encoding="utf-8"))
    ]
    assert not offenders, "write it with ui_dates.ui_date or ui_moment:\n" + "\n".join(offenders)


def test_the_raw_date_scan() -> None:
    assert _raw_dates("""f"after {trig.get('after')}" """)
    assert _raw_dates("""f"on {str(d.get('decided_at') or '')[:10]}" """)
    assert not _raw_dates("""f"after {ui_moment(trig.get('after'))}: {trig.get('code')}" """)


def test_the_report_footer_writes_today_in_the_house_form() -> None:
    line = html_report._generated_line(None)
    assert _house(datetime.now(UTC).date()) in line


# ---------------------------------------------------------------------------
# Whole surfaces
# ---------------------------------------------------------------------------


def test_the_off_style_pattern() -> None:
    for bad in ("1 Sep 2025", "2 December 2025", "21 Jul 2026", "9 March 2026"):
        assert OFF_STYLE_DAY.search(bad), bad
    for good in ("1 Sept 2025", "2 Dec 2025", "21 July 2026", "3 June 2026", "9 May 2026"):
        assert not OFF_STYLE_DAY.search(good), good


@pytest.mark.parametrize("code", sorted(knowability.JURISDICTIONS))
def test_no_off_style_date_in_any_knowability_sentence(code: str) -> None:
    st = knowability.statement_for(code, date(2026, 12, 21))
    text = " ".join([st.sentence, *st.sentences])
    assert not OFF_STYLE_DAY.search(text), OFF_STYLE_DAY.search(text).group(0)  # type: ignore[union-attr]
