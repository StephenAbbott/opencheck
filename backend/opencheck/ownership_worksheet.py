"""A worksheet for a firm that may have to report a beneficial ownership discrepancy.

Recommendation 9 of the Article 77 ticket (Stephen, 2 Jan 2027: "Yes. Add BO
discrepancy worksheet"). Article 24 of the AMLR asks an obliged entity that
finds a difference between a central beneficial ownership register and its own
due diligence to report it within 14 calendar days, with who it considers the
beneficial owners and any nominees to be, and why. OpenCheck can gather half
of that, the sources' side; the other half is the firm's.

Rules, none of which should be re-derived:

* **It is not the discrepancy note.** ``discrepancy_note`` compares a
  register's status and jurisdiction and says in its own words that it is not
  a beneficial ownership report (Stephen, 3 Nov 2026). This is a separate
  document with a separate route; neither borrows the other's title.
* **It never says there is a discrepancy.** Article 24 compares the register
  with what the *firm* collected from its customer, which OpenCheck has never
  seen. So the worksheet is there for any company, and lists, side by side,
  what was read.
* **The firm's half is blank**: who it considers the owners and nominees to
  be, why, and when it found the difference. No date is worked out either: the
  14 days run from a day only the firm knows.
* **Each source's own words.** No figure here is OpenCheck's arithmetic (an
  indirect share multiplied down a chain): a register can only be asked about
  what it holds.
* **Where the register is closed to OpenCheck it says so** and leaves room for
  the entry the firm reads under its own access.
* **The reporting route comes from the jurisdictions table**, synced from
  Notion, never typed here. None recorded: it says so.
* **One list of blocks, two renderers** (:func:`blocks`), so the PDF and the
  Markdown cannot say different things. A saved report's worksheet reads the
  frozen run only.
"""

from __future__ import annotations

import html
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from . import check_record, integrated_ownership, knowability
from . import disclosure as ds
from . import ownership_answer as oa
from .amlr_answer import _is_eu
from .bods.lifecycle import interest_ended, record_closed, today_iso
from .bods.statements import SOURCE_NAMES
from .instance import name as site_name
from .reporting.diagram import _row_interest
from .ui_dates import ui_date, ui_moment

TITLE = "Beneficial ownership discrepancy worksheet"

#: Owners listed for one source; the rest are counted.
OWNERS_MAX = 25

SCOPE = (
    "This is a worksheet, not a report to a register. It sets out what was read about who owns "
    "and controls this company, source by source. It does not say that there is a discrepancy, which "
    "source is right, or who the beneficial owners are. Those are for your firm to decide, and "
    "that part is blank."
)
ARTICLE_24 = (
    "From 10 July 2027, Article 24 of the EU AML Regulation, (EU) 2024/1624, asks obliged entities to "
    "report a discrepancy between a central register and their own due diligence without undue "
    "delay, and within 14 calendar days of detecting it. The report includes who the firm "
    "considers the beneficial owners to be, and any nominee shareholders and directors, and why. "
    "Until then, national rules apply."
)
ARTICLE_24_2 = (
    "Article 24(2) lets a firm ask the customer to correct the register within 14 calendar days "
    "instead, where the difference is a typing error, a transliteration or another minor "
    "inaccuracy, or comes from outdated data and the owners are known from another reliable "
    "source. It does not apply where enhanced due diligence does, and it has other conditions. "
    "If the customer does not correct the register in time, the firm reports the discrepancy."
)
NOT_EU = (
    "Article 24 of the EU AML Regulation, with its limit of 14 calendar days, is about the "
    "central registers of EU member states. This company is registered {where}, so the rules "
    "there apply."
)
NO_COUNTRY = (
    "No country of registration was read for this company, so check which country's rules apply. "
    "In the EU, Article 24 of the AML Regulation sets a limit of 14 calendar days from 10 July 2027."
)
NO_ROUTE = "No reporting route is recorded for this register. Look for one on the register's own site."
UNCHECKED_ROUTE = "These details are a draft that no one has checked yet, so confirm them on the register's own site first."
NOT_READ = (
    "OpenCheck does not read this register. If your firm has access, copy what it says below."
)
NOT_ASKED = "OpenCheck reads this register through {source}, which was not asked in this check."
READ_BUT_NOTHING = "It gave no current owner of this company in this check."
NOBODY = "No other source read in this check names a current owner of this company."

#: The jurisdictions table marks a route Claude drafted and Stephen has not
#: confirmed. A note about how our table was written is no use to a bank.
_DRAFT = re.compile(r"\s*Drafted by Claude \d{1,2} \w+ \d{4} from \S+, unverified\.")
_WIKIDATA_REFERENCE = re.compile(r"; source: https?://[^\s;]+")

FIRM_FACTS = (
    "Date the discrepancy was detected",
    "Last day to report it (14 calendar days later under Article 24)",
    "Customer asked to correct the register? If so, on what date",
    "Date reported, and the register's reference",
)
FIRM_FACTS_ELSEWHERE = (
    "Date the discrepancy was detected",
    "Last day to report it under the rules that apply",
    "Date reported, and the register's reference",
)
PREPARED_BY = ("Prepared by", "Organisation", "Contact", "Date")

FIXED_TEXT: tuple[str, ...] = (
    TITLE, SCOPE, ARTICLE_24, ARTICLE_24_2, NOT_EU, NO_COUNTRY, NO_ROUTE, UNCHECKED_ROUTE,
    NOT_READ, NOT_ASKED, READ_BUT_NOTHING, NOBODY, *FIRM_FACTS, *FIRM_FACTS_ELSEWHERE, *PREPARED_BY,
)

Block = tuple[str, Any]


# ---------------------------------------------------------------------------
# What was read
# ---------------------------------------------------------------------------


def _owners(report: Mapping[str, Any]) -> dict[str, list[dict[str, str]]]:
    """source id → its current owners of the subject, largest stated first."""
    integrated = report.get("integrated_ownership") or {}
    as_of = integrated.get("as_of") or str(report.get("run_completed_at") or today_iso())[:10]
    run = oa._Run(list(report.get("bods") or []), integrated.get("subject_ids") or [], as_of)
    out: dict[str, list[dict[str, str]]] = {}
    # No figures are passed: each row is then what the source filed, not a
    # share worked out along the chain.
    for sid, source in oa._rows_by_source(run, None).items():
        rows = sorted(
            source["rows"].values(),
            key=lambda r: (not r["declared"], -(r["shares"] or r["votes"] or (0.0, None))[0], r["name"].casefold()),
        )
        out[sid] = []
        for r in rows:
            says, since, dated, url = [], [], [], None
            for stmt in r["statements"]:
                closed = record_closed(stmt)
                current = [i for i in (stmt.get("recordDetails") or {}).get("interests") or []
                           if isinstance(i, dict) and not interest_ended(i, closed, run.as_of)]
                text = _WIKIDATA_REFERENCE.sub("", _row_interest(current))
                if text not in says:
                    says.append(text)
                since += [str(i["startDate"]) for i in current if i.get("startDate")]
                dated.append(str(stmt.get("statementDate") or ""))
                url = url or check_record._https((stmt.get("source") or {}).get("url"))
            about = ", ".join(t for t in (
                (oa._country(r["country"]) or "").removeprefix("the "),
                "marked as a nominee" if r["nominee"] == oa.NOMINEE_FILED_NOTE else "",
            ) if t)
            out[sid].append({
                "name": f"{r['shown']} ({about})" if about else r["shown"],
                "size": "; ".join(
                    f"{oa._text(r[k])} of {k}" for k in ("shares", "votes") if r[k]
                ) or "Not given",
                "says": "; ".join(says),
                "recorded_as": "Beneficial owner" if r["declared"] else "Owner, not marked as a beneficial owner",
                "since": ui_date(max(since)) if since else "Not given",
                "dated": ui_date(max(dated)) if any(dated) else "Not given",
                "url": url or "",
            })
    return out


def _source_blocks(
    rows: list[dict[str, str]], record: Mapping[str, Any] | None, statuses: list[str]
) -> list[Block]:
    """One source: when it was read and under what licence, then its owners."""
    out: list[Block] = []
    if record is not None:
        words = check_record.row_words(record)
        out.append(("p", f"{words['result']}. Read {words['retrieved']}. Licence: {words['license']}."
                    if record["result"] != "no_answer" else "It did not answer in this check."))
        if words["link"] and record["result"] != "no_answer":
            out.append(("link", (words["link_kind"], words["link"])))
    for text in statuses:
        out.append(("p", f"{text}."))
    if rows:
        out.append(("table", (
            ("Owner", "Shares and votes", "What the source says", "Recorded as", "Held since", "Statement dated"),
            [(r["name"], r["size"], r["says"], r["recorded_as"], r["since"], r["dated"]) for r in rows[:OWNERS_MAX]],
        )))
        more = len(rows) - OWNERS_MAX
        if more > 0:
            out.append(("p", f"{more} more {'owner is' if more == 1 else 'owners are'} not listed here."))
    return out


def _route_blocks(j: knowability.Jurisdiction | None) -> list[Block]:
    route = j.bo_register.discrepancy_route if j else None
    note = (j.bo_register.discrepancy_note if j else None) or ""
    out: list[Block] = []
    if route:
        out.append(("link", ("Reporting route", route)))
    words = _DRAFT.sub("", note).strip()
    if words:
        out.append(("p", words))
    if words != note.strip():
        out.append(("p", UNCHECKED_ROUTE))
    return out or [("p", NO_ROUTE)]


def blocks(
    report: Mapping[str, Any], *, saved: Mapping[str, Any] | None = None, now: datetime | None = None
) -> list[Block]:
    """The worksheet, top to bottom."""
    code = str(report.get("jurisdiction") or "").strip().upper()
    country = code.split("-")[0]
    j = knowability.get_jurisdiction(code) or knowability.get_jurisdiction(country)
    known = knowability.report_statements(dict(report))["subject"] or {}
    records = {r["id"]: r for r in check_record.source_rows(report, saved=saved)}
    owners = _owners(report)
    statuses = (report.get("disclosure_status") or {}).get("sources") or {}
    # Read off the run, not today's registry, so a saved report keeps its day.
    registers = [
        r["source_id"] for r in known.get("opencheck_reads") or [] if r.get("reads_beneficial_owners")
    ]

    def said(sid: str, covers: tuple[str, ...]) -> list[str]:
        """What a source says instead of naming an owner."""
        return [
            ds.entry_text(e) for e in (statuses.get(sid) or {}).get("entries") or []
            if e.get("covers") in covers and e.get("value") != "declared"
        ]

    facts = [("Company", str(report.get("legal_name") or "Name not read"))]
    if report.get("lei"):
        facts.append(("LEI", str(report["lei"])))
    record = report.get("register_record") or {}
    if record.get("identifier"):
        facts.append((str(record.get("register") or "Register number"), str(record["identifier"])))
    elif report.get("scheme") and report.get("id"):
        facts.append((str(report["scheme"]), str(report["id"])))
    if country:
        facts.append(("Registered in", knowability._country_name(country)))
    if report.get("run_completed_at"):
        facts.append(("Check finished", ui_moment(report["run_completed_at"])))

    eu = _is_eu(country)
    where = f"in {knowability.with_article(country, knowability._country_name(country))}"
    out: list[Block] = [
        ("h1", TITLE), ("p", SCOPE), ("h2", "The company"), ("facts", facts),
        ("h2", "The time limit"),
    ]
    if eu:
        out += [("p", ARTICLE_24), ("p", ARTICLE_24_2)]
    else:
        out.append(("p", NOT_EU.format(where=where) if country else NO_COUNTRY))

    out.append(("h2", "What the beneficial ownership register says"))
    register_name = (j.bo_register.name if j else None) or "The beneficial ownership register"
    out.append(("h3", register_name))
    if known.get("sentences"):
        # The last sentence is about what OpenCheck reads; the text below says it.
        out.append(("p", " ".join(str(s) for s in known["sentences"][:-1] or known["sentences"])))
    read = [sid for sid in registers if sid in records]
    for sid in read:
        rows = owners.get(sid) or []
        out += _source_blocks(rows, records[sid], said(sid, ("beneficial_owners",)))
        if not rows and records[sid]["result"] != "no_answer":
            out.append(("p", READ_BUT_NOTHING))
    if not read:
        source = ", ".join(SOURCE_NAMES.get(sid, sid) for sid in registers)
        out.append(("p", NOT_ASKED.format(source=source) if source else NOT_READ))
    out.append(("blanks", [
        ("Date your firm read the register", 9),
        ("The entry your firm read, where it is missing here or is different", 22),
    ]))

    out.append(("h2", "What other sources say"))
    others = [
        sid for sid in records
        if sid not in registers and sid not in integrated_ownership.EXCLUDED_SOURCES
        and (owners.get(sid) or said(sid, ("beneficial_owners", "shareholders")))
    ]
    others.sort(key=lambda sid: (not owners.get(sid), not oa._is_official(sid)))
    for sid in others:
        out.append(("h3", records[sid]["name"]))
        out += _source_blocks(
            owners.get(sid) or [], records[sid], said(sid, ("beneficial_owners", "shareholders")))
    if not any(owners.get(sid) for sid in others):
        out.append(("p", NOBODY))

    out += [
        ("h2", "For your firm to complete"),
        ("p", f"Nothing written below reaches {site_name()}."),
        ("blanks", [(label, 9) for label in (FIRM_FACTS if eu else FIRM_FACTS_ELSEWHERE)]),
        ("blanks", [("What is different, and the information that shows it", 30)]),
        ("grid", ("Who your firm considers the beneficial owners to be",
                  ("Name", "Nature and size of the interest", "Why, and the evidence"), 4)),
        ("grid", ("Nominee shareholders and nominee directors, if any",
                  ("Name", "Shareholder or director, and for whom", "Why, and the evidence"), 2)),
        ("h2", "Where to report it"), *_route_blocks(j),
        ("blanks", [(label, 9) for label in PREPARED_BY]),
    ]
    if saved:
        out.append(("small", f"Made from the saved report {saved.get('report_url')}. "
                    f"SHA-256 of the saved record: {saved.get('content_hash')}"))
    else:
        out.append(("small", f"Made by {site_name()} on {ui_moment((now or datetime.now(UTC)).isoformat())}. "
                    "Save the report to keep a fixed record of what was read."))
    return out


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

_LINE = "_" * 24


def _md(text: Any) -> str:
    return str(text).replace("|", "\\|").replace("\n", " ")


def _md_table(head: tuple[str, ...], rows: list[tuple[str, ...]]) -> str:
    lines = ["| " + " | ".join(head) + " |", "|" + " --- |" * len(head)]
    return "\n".join([*lines, *("| " + " | ".join(_md(c) for c in r) + " |" for r in rows)])


def render_markdown(items: list[Block]) -> str:
    out: list[str] = []
    for kind, value in items:
        if kind in ("h1", "h2", "h3"):
            out.append(f"{'#' * int(kind[1])} {value}")
        elif kind == "link":
            out.append(f"{value[0]}: <{value[1]}>")
        elif kind == "facts":
            out.append("\n".join(f"- **{label}:** {text}" for label, text in value))
        elif kind == "blanks":
            out.append("\n".join(f"- {label}: {_LINE}" for label, _ in value))
        elif kind == "table":
            out.append(_md_table(*value))
        elif kind == "grid":
            title, head, count = value
            out += [f"### {title}", _md_table(head, [("",) * len(head)] * count)]
        elif kind == "small":
            out += ["---", str(value)]
        else:
            out.append(str(value))
    return "\n\n".join(out) + "\n"


_CSS = """
@page { size: A4; margin: 18mm;
  @bottom-right { content: "Page " counter(page) " of " counter(pages); font: 8pt sans-serif; color:#595959; } }
body { font-family: "DejaVu Sans", sans-serif; font-size: 9.5pt; color: #1a1a1a; line-height: 1.45; margin: 0; }
h1 { font-size: 17pt; line-height: 1.2; margin: 0 0 3mm; }
h2 { font-size: 12pt; margin: 7mm 0 2mm; padding-bottom: 1mm; border-bottom: 1.5px solid #3d30d4; break-after: avoid; }
h3 { font-size: 10pt; margin: 4mm 0 1mm; break-after: avoid; }
p { margin: 0 0 2mm; }
a { color: #3d30d4; word-break: break-all; }
table { width: 100%; border-collapse: collapse; margin: 1mm 0 3mm; font-size: 8.5pt; }
tr { break-inside: avoid; }
caption { text-align: left; font-weight: bold; font-size: 10pt; margin: 3mm 0 1mm; break-after: avoid; }
th, td { text-align: left; vertical-align: top; padding: 1.5mm 2mm; border: 0.5px solid #b9b9c2; }
thead th { background: #f5f5f7; }
th[scope="row"] { font-weight: normal; }
.facts th, .blanks th { width: 36%; }
.grid { table-layout: fixed; }
.grid td { height: 14mm; }
.blanks, .grid { break-inside: avoid; }
.small { font-size: 8pt; color: #595959; margin-top: 5mm; word-break: break-all; }
"""


def _e(text: Any) -> str:
    return html.escape(str(text), quote=True)


def _html_table(cls: str, head: tuple[str, ...], rows: list[tuple[str, ...]], caption: str = "") -> str:
    cap = f"<caption>{_e(caption)}</caption>" if caption else ""
    top = "".join(f'<th scope="col">{_e(c)}</th>' for c in head)
    body = "".join("<tr>" + "".join(f"<td>{_e(c)}</td>" for c in r) + "</tr>" for r in rows)
    return f'<table class="{cls}">{cap}<thead><tr>{top}</tr></thead><tbody>{body}</tbody></table>'


def render_html(items: list[Block]) -> str:
    out: list[str] = []
    for kind, value in items:
        if kind in ("h1", "h2", "h3"):
            out.append(f"<{kind}>{_e(value)}</{kind}>")
        elif kind == "link":
            out.append(f'<p>{_e(value[0])}: <a href="{_e(value[1])}">{_e(value[1])}</a></p>')
        elif kind == "facts":
            out.append('<table class="facts"><tbody>' + "".join(
                f'<tr><th scope="row">{_e(label)}</th><td>{_e(text)}</td></tr>' for label, text in value
            ) + "</tbody></table>")
        elif kind == "blanks":
            out.append('<table class="blanks"><tbody>' + "".join(
                f'<tr><th scope="row">{_e(label)}</th><td style="height:{mm}mm"></td></tr>' for label, mm in value
            ) + "</tbody></table>")
        elif kind == "table":
            out.append(_html_table("owners", *value))
        elif kind == "grid":
            title, head, count = value
            out.append(_html_table("grid", head, [("",) * len(head)] * count, title))
        else:
            out.append(f'<p class="small">{_e(value)}</p>' if kind == "small" else f"<p>{_e(value)}</p>")
    return (
        f'<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>{_e(TITLE)}</title>'
        f"<style>{_CSS}</style></head><body>{''.join(out)}</body></html>"
    )


def build(
    report: Mapping[str, Any],
    *,
    fmt: str = "markdown",
    saved: Mapping[str, Any] | None = None,
    now: datetime | None = None,
) -> str | bytes:
    """The worksheet as Markdown, or as a PDF through the report toolchain."""
    items = blocks(report, saved=saved, now=now)
    if fmt == "pdf":
        from .reporting.pdf import render_html_to_pdf

        return render_html_to_pdf(render_html(items))
    return render_markdown(items)
