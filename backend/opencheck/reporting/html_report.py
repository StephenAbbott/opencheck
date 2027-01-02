"""Assemble the full report HTML from a lookup result.

Produces the semantic, accessible HTML that ``pdf.render`` converts to a tagged
PDF. Every section is built from the lookup result and attributed to its source;
the AI summary is only included when an already-generated narrative is passed in
(per the product decision — no model call on download).
"""

# This module is one big HTML/CSS template; wrapping the markup strings to
# 100 cols would hurt readability more than it helps.
# ruff: noqa: E501

from __future__ import annotations

import re
from datetime import datetime, timezone

# 3.10-compatible alias for datetime.UTC (identical object on 3.11+).
UTC = timezone.utc
from html import escape
from typing import Any

from .. import check_record, pep_wording, review_page
from ..bods.refs import statement_index
from ..identifier_labels import identifier_label, published_identifier_label
from ..knowability import (
    BY_COUNTRY_LEAD,
    BY_COUNTRY_LINK,
    CHAIN_HEADING,
    CHAIN_NOTE,
    CHAIN_ROW_LABEL,
    by_country_url,
    report_statements,
)
from ..coverage import coverage_sentence, report_coverage
from ..signal_tally import lead_groups, lead_phrase, split, tally
from ..latin_names import LatinNames, title_name
from ..lei_registration import report_value as lei_registration_value
from ..lei_successor import report_value as lei_successor_value
from ..listing import describe as listing_line
from ..ui_dates import ui_date, ui_dates_in, ui_day
from .diagram import source_diagram
from .subject import identity_line, live_query, register_anchor, subject_id

LIVE_BASE = "opencheck.world"

# ---- CSS (A4, tagged-PDF friendly; mirrors the approved template) -----------

_CSS = """
@page { size: A4; margin: 22mm;
  @bottom-left  { content: "OpenCheck \\00b7 opencheck.world"; font: 8pt sans-serif; color:#595959; }
  @bottom-center{ content: "Not legal or financial advice \\2014 verify against primary sources"; font: 7.5pt sans-serif; color:#767676; }
  @bottom-right { content: "Page " counter(page) " of " counter(pages); font: 8pt sans-serif; color:#595959; }
}
* { box-sizing: border-box; }
body { font-family: "DejaVu Sans", sans-serif; color:#1a1a1a; font-size:10pt; line-height:1.5; margin:0; }
.band { background:#191d23; color:#fff; padding:11mm 12mm 9mm; margin:0 0 8mm; border-radius:8px; }
.brand { display:flex; align-items:center; gap:8px; }
.brand svg { width:26px; height:26px; }
.brand .word { font-size:14pt; font-weight:bold; }
.brand .word .k { color:#93c5fd; }
.kicker { font-size:8.5pt; letter-spacing:1.2px; text-transform:uppercase; color:#c7c9d6; margin:9mm 0 0; }
h1 { font-size:21pt; line-height:1.15; margin:2mm 0 1mm; color:#fff; }
.band .meta { font-size:9pt; color:#cdd0dc; margin:0; }
h2 { font-size:12.5pt; color:#191d23; margin:7mm 0 2mm; padding-bottom:1.5mm; border-bottom:1.5px solid #3d30d4; }
h3 { font-size:10.5pt; color:#191d23; margin:4mm 0 1mm; break-after:avoid; }
p { margin:0 0 2mm; }
a { color:#3d30d4; }
table { width:100%; border-collapse:collapse; font-size:9pt; margin:1mm 0 3mm; }
/* break-after:avoid keeps the caption glued to the first row. Without it a
   table that splits right after its caption leaves the wrapper with no table
   box on the first page — WeasyPrint then raises "Table wrapper without a
   table". (Reproduced and regression-tested.) */
caption { text-align:left; font-size:8.5pt; color:#595959; margin-bottom:1mm; break-after:avoid; }
th, td { text-align:left; vertical-align:top; padding:2mm 3mm; border-bottom:0.5px solid #d9d9de; }
th[scope="row"] { width:38%; font-weight:normal; color:#595959; }
thead th { background:#f5f5f7; color:#191d23; border-bottom:1px solid #d9d9de; }
.check { font-size:8pt; }
.check tr { break-inside:avoid; }
.check th, .check td { padding:1.5mm; }
.check th[scope="row"] { width:22%; color:#191d23; }
.check .link { width:30%; word-break:break-all; }
.chain { font-size:8pt; }
.chain tr { break-inside:avoid; }
.chain th, .chain td { padding:1.5mm; }
.chain th[scope="row"] { width:auto; color:#191d23; }
.review { break-before:page; }
.review h2 { margin-top:0; }
.review th[scope="row"] { color:#191d23; }
.review th .hint { display:block; font-size:8pt; color:#595959; }
.review th, .review td { border:0.5px solid #b9b9c2; }
.mono { font-family:"DejaVu Sans Mono", monospace; font-size:8.5pt; }
.live { display:flex; gap:6mm; align-items:center; border:1px solid #3d30d4; background:#f3f1fb; border-radius:6px; padding:4mm 5mm; margin:3mm 0; }
.live .qr { width:26mm; height:26mm; flex:none; }
.live .qr svg { width:100%; height:100%; }
.live .url { font-family:"DejaVu Sans Mono", monospace; font-size:9pt; color:#3d30d4; word-break:break-all; }
.summary { background:#f5f5f7; border-radius:6px; padding:4mm 5mm; }
.summary .lead { font-size:10.5pt; line-height:1.6; }
.badge { display:inline-block; font-size:8pt; border:1px solid; border-radius:10px; padding:0.5mm 2.5mm; }
.b-green{ color:#1f7a44; border-color:#9bd3ae; background:#eef8f1; }
.b-amber{ color:#8a5a00; border-color:#e3c890; background:#fdf6e7; }
.cites { font-size:8pt; color:#595959; margin-top:2mm; }
.cite { display:inline-block; background:#eef1fb; color:#27348b; border:0.5px solid #cfd6f5; border-radius:8px; padding:0 2mm; margin:0 1mm 1mm 0; }
.disclaimer { font-size:7.5pt; color:#595959; margin-top:2mm; border-top:0.5px solid #d9d9de; padding-top:1.5mm; }
.claims { margin:2mm 0 0; padding-left:5mm; }
.claims li { margin:0 0 2mm; }
.disp { display:inline-block; font-size:8pt; font-weight:bold; border:1px solid; border-radius:10px; padding:0.5mm 2.5mm; margin-left:1.5mm; }
.disp.accepted { color:#1f7a44; border-color:#9bd3ae; background:#eef8f1; }
.disp.disputed { color:#9f1239; border-color:#e3a3b1; background:#fdf0f3; }
.disp.needs_review { color:#595959; border-color:#c9c9ce; background:#f5f5f7; }
.disp-comment { display:block; font-size:8.5pt; color:#595959; border-left:2px solid #d9d9de; padding-left:3mm; margin-top:1mm; }
.gaps { background:#fdf6e7; border:0.5px solid #e3c890; border-radius:6px; padding:3mm 4mm; margin:2mm 0; }
.gaps ul { margin:1mm 0 0; padding-left:5mm; }
.source { border:0.5px solid #d9d9de; border-radius:6px; padding:3mm 4mm; margin:2.5mm 0; break-inside:avoid; }
.source .head { display:flex; justify-content:space-between; align-items:baseline; gap:4mm; }
.source .name { font-weight:bold; color:#191d23; font-size:10pt; }
.lic { font-size:7.5pt; font-family:"DejaVu Sans Mono", monospace; border:0.5px solid; border-radius:4px; padding:0 1.5mm; }
.lic.ok { color:#1f7a44; border-color:#9bd3ae; background:#eef8f1; }
.lic.nc { color:#8a5a00; border-color:#e3c890; background:#fdf6e7; }
.source ul { margin:1.5mm 0 0; padding-left:5mm; }
figure { margin:2mm 0; padding:3mm; border:0.5px solid #d9d9de; border-radius:6px; break-inside:avoid; }
figure svg { width:100%; height:auto; }
figcaption { font-size:8pt; color:#595959; margin-top:1.5mm; }
.signal { border-left:3px solid #d9d9de; padding:1mm 0 1mm 4mm; margin:2mm 0; }
.signal.high { border-left-color:#9f1239; }
.signal.medium { border-left-color:#8a5a00; }
/* Context observations are not risk findings — whatever their confidence,
   they must never carry the risk ramp's rose/amber border (the Phase 105
   counter-sanction lesson, applied here). Slate, like the frontend. */
.signal.context { border-left-color:#94a3b8 !important; }
.signal .h { font-weight:bold; color:#191d23; }
.signal .src { font-size:8pt; color:#595959; }
.ctxnote { font-size:8.5pt; color:#595959; margin:0 0 2mm; }
"""

_LOGO = (
    '<svg viewBox="0 0 200 200" aria-hidden="true">'
    '<line x1="127" y1="127" x2="186" y2="186" stroke="#fff" stroke-width="14" stroke-linecap="round"/>'
    '<circle cx="80" cy="80" r="70" fill="none" stroke="#fff" stroke-width="13"/>'
    '<circle cx="48" cy="28" r="11" fill="#22c55e"/><circle cx="18" cy="76" r="11" fill="#3b82f6"/>'
    '<circle cx="48" cy="124" r="11" fill="#7c3aed"/>'
    '<line x1="48" y1="28" x2="18" y2="76" stroke="#93c5fd" stroke-width="4.5" stroke-linecap="round"/>'
    '<line x1="18" y1="76" x2="48" y2="124" stroke="#93c5fd" stroke-width="4.5" stroke-linecap="round"/>'
    '<line x1="48" y1="28" x2="48" y2="124" stroke="#93c5fd" stroke-width="4.5" stroke-linecap="round"/>'
    "</svg>"
)



def _registry():
    from ..sources import REGISTRY  # lazy to avoid import cycles

    return REGISTRY


def _qr_svg(url: str) -> str:
    try:
        import io

        import segno

        buf = io.BytesIO()
        segno.make(url, error="m").save(buf, kind="svg", xmldecl=False, svgns=True,
                                        omitsize=True, dark="#191d23", border=0)
        return buf.getvalue().decode("utf-8")
    except Exception:
        return ""  # QR is non-essential; degrade gracefully


# ---- section builders -------------------------------------------------------


def _subject_entity(bods: list[dict[str, Any]], lei: str | None) -> dict[str, Any] | None:
    for s in bods:
        if s.get("recordType") != "entity":
            continue
        idents = (s.get("recordDetails") or {}).get("identifiers") or []
        if lei and any(i.get("id") == lei for i in idents):
            return s
    return next((s for s in bods if s.get("recordType") == "entity"), None)


def _cover(report: dict[str, Any], subject: dict[str, Any] | None, saved: bool = False) -> str:
    name = title_name(report.get("legal_name"), subject) or "Unknown entity"
    jur = report.get("jurisdiction") or ""
    # A saved report's band gives the same time beside when it was saved.
    finished = "" if saved else check_record.finished_line(report)
    meta_bits = [b for b in [jur, identity_line(report), finished] if b]
    return (
        '<div class="band">'
        f'<div class="brand">{_LOGO}<span class="word">Open<span class="k">Check</span></span></div>'
        '<p class="kicker">Entity due-diligence report</p>'
        f"<h1>{escape(name)}</h1>"
        f'<p class="meta">{escape(" · ".join(meta_bits))}</p>'
        "</div>"
    )



#: Identifier-table rows whose value is a sentence, set in the body face
#: rather than the monospace one used for identifiers.
_PROSE_ROWS = frozenset({"LEI registration (GLEIF)", "Successor (GLEIF)"})
_MONO = ' class="mono"'


def _identifiers(report: dict[str, Any], subject: dict[str, Any] | None) -> str:
    rows: list[tuple[str, str]] = []
    if report.get("lei"):
        rows.append(("Legal Entity Identifier (LEI)", report["lei"]))
    anchor = register_anchor(report)
    if anchor:
        rows.append(("Register number (no LEI)", f"{anchor[0]} {anchor[1]}"))
    # Phase 242: the LEI record's own status, from the frozen profile.
    lei_reg = lei_registration_value(report)
    if lei_reg:
        rows.append(("LEI registration (GLEIF)", lei_reg))
    # Phase 307: the successor GLEIF names, from the same frozen profile.
    lei_succ = lei_successor_value(report)
    if lei_succ:
        rows.append(("Successor (GLEIF)", lei_succ))
    for k, v in (report.get("derived_identifiers") or {}).items():
        # The derived set carries the LEI too; it is already the first row.
        if not v or v == report.get("lei") or (anchor and v == anchor[1]):
            continue
        rows.append((identifier_label(k), v))
    # Any extra schemes the subject entity itself publishes.
    seen = {v for _, v in rows} | ({anchor[1]} if anchor else set())
    for i in ((subject or {}).get("recordDetails") or {}).get("identifiers") or []:
        val = i.get("id")
        if val and val not in seen:
            rows.append((published_identifier_label(i), val))
            seen.add(val)
    if report.get("jurisdiction"):
        rows.append(("Jurisdiction", report["jurisdiction"]))
    # Phase 236: the primary listing from PermID, from the frozen payload.
    listed = listing_line(report.get("listing"))
    if listed:
        rows.append(("Primary listing (LSEG PermID)", listed))
    body = "".join(
        f'<tr><th scope="row">{escape(label)}</th>'
        f'<td{"" if label in _PROSE_ROWS else _MONO}>{escape(str(val))}</td></tr>'
        for label, val in rows
    )
    return (
        '<section aria-labelledby="ids"><h2 id="ids">Identifiers</h2>'
        '<table><caption>Registered identifiers for this entity, each as published by the issuing register.</caption>'
        f"<tbody>{body}</tbody></table></section>"
    )


def _live_check(query: str | None, saved: dict[str, Any] | None = None) -> str:
    if not query:
        return ""
    url = f"{LIVE_BASE}/?{query}"
    qr = _qr_svg(f"https://{url}")
    qr_block = f'<div class="qr" aria-hidden="true">{qr}</div>' if qr else ""
    heading, body = _LIVE_CHECK_SAVED if saved else _LIVE_CHECK_LIVE
    return (
        '<section aria-labelledby="live"><h2 id="live">Run a live check</h2>'
        f'<div class="live">{qr_block}<div>'
        f"<h3>{escape(heading)}</h3>"
        f"<p>{escape(body)}</p>"
        f'<p class="url">{escape(url)}</p>'
        "</div></div></section>"
    )


_LIVE_CHECK_LIVE = (
    "This is a point-in-time snapshot",
    "Open the live, always-current profile — re-run every source, explore the interactive "
    "ownership graph and download the underlying BODS data:",
)
_LIVE_CHECK_SAVED = (
    "This is a saved report, not a live one",
    "Nothing in it has been re-checked since it was saved. Open the live profile to re-run "
    "every source as it stands today:",
)


# ---- saved reports (Phase 218) ------------------------------------------------
#
# A report rendered from a saved report (Phase 216) is a record, so it says so
# on its first page and on every page's footer, and prints the SHA-256 that
# lets a reader check it against the saved JSON. Nothing in it reads the clock:
# the dates are the saved report's own, so the same saved report renders the
# same report on any day, whatever the engine has done since.


def _saved_when(iso: str) -> tuple[str, str]:
    """("16 Sept 2026", "15:18 UTC") from an ISO timestamp."""
    try:
        d = datetime.fromisoformat(str(iso).replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return str(iso), ""
    return ui_day(d), d.strftime("%H:%M UTC")


def saved_report_lines(saved: dict[str, Any]) -> dict[str, str]:
    """The saved-report sentences, shared by the HTML/PDF and Markdown reports."""
    saved_day, saved_time = _saved_when(saved.get("saved_at", ""))
    run_day, run_time = _saved_when(saved.get("run_completed_at", ""))
    ran = run_time if run_day == saved_day else f"{run_day}, {run_time}"
    return {
        "clocks": (
            f"Saved {saved_day}, {saved_time}, from a check that finished at {ran}. "
            "Nothing in this report has been re-checked since it was saved."
        ),
        "report_id": str(saved.get("report_id", "")),
        "content_hash": str(saved.get("content_hash", "")),
        "report_url": str(saved.get("report_url", "")),
        "json_url": str(saved.get("json_url", "")),
        "kept_until": (
            f"{ui_date(saved['expires_at'])}, unless extended" if saved.get("expires_at") else ""
        ),
        "verify": (
            "To check this report against the record: download the saved JSON and run "
            "shasum -a 256 on it. The result must equal the SHA-256 above."
        ),
        "generated": (
            f"Rendered from saved report {saved.get('report_id', '')}, saved {saved_day}."
        ),
    }


def _saved_band(saved: dict[str, Any] | None) -> str:
    if not saved:
        return ""
    t = saved_report_lines(saved)
    return (
        '<section class="saved" aria-labelledby="saved"><h2 id="saved">Saved report</h2>'
        f"<p>{escape(t['clocks'])}</p>"
        "<table><caption>How to identify and verify this saved report.</caption><tbody>"
        f'<tr><th scope="row">Saved report</th><td class="mono">{escape(t["report_id"])}</td></tr>'
        f'<tr><th scope="row">SHA-256</th><td class="mono">{escape(t["content_hash"])}</td></tr>'
        f'<tr><th scope="row">Open it</th><td class="mono">{escape(t["report_url"])}</td></tr>'
        f'<tr><th scope="row">Saved JSON</th><td class="mono">{escape(t["json_url"])}</td></tr>'
        + (f'<tr><th scope="row">Kept until</th><td>{escape(t["kept_until"])}</td></tr>' if t["kept_until"] else "")
        + "</tbody></table>"
        f'<p class="cites">{escape(t["verify"])}</p>'
        "</section>"
    )


def _saved_page_css(saved: dict[str, Any] | None) -> str:
    """Every page's footer names the saved report and its hash. The id and hash
    are URL-safe base64 and hex, so they need no CSS-string escaping — checked
    here rather than trusted."""
    if not saved:
        return ""
    rid = str(saved.get("report_id", ""))
    digest = str(saved.get("content_hash", ""))
    if not re.fullmatch(r"[A-Za-z0-9_-]+", rid) or not re.fullmatch(r"[0-9a-f]+", digest):
        return ""
    return (
        "@page { "
        f'@bottom-left {{ content: "Saved report {rid}"; font: 7.5pt sans-serif; color:#595959; }} '
        f'@bottom-center {{ content: "SHA-256 {digest}"; font: 6pt "DejaVu Sans Mono", monospace; color:#767676; }} '
        "}"
        ".saved { background:#eef1fb; border:0.5px solid #cfd6f5; border-radius:6px; padding:3mm 5mm; margin:0 0 6mm; }"
        ".saved h2 { margin-top:0; }"
        ".saved .mono { font-family:\"DejaVu Sans Mono\", monospace; font-size:8pt; word-break:break-all; }"
    )


_DISPOSITION_LABELS = {
    "accepted": "Accepted",
    "disputed": "Disputed",
    "needs_review": "Needs review",
}


def _cite_labels(packet: dict[str, Any], ids: list[str]) -> list[str]:
    """Resolve claim citation ids (f/r/g) to short display labels."""
    facts = {f.get("id"): f for f in packet.get("facts") or []}
    risks = {r.get("id"): r for r in packet.get("risks") or []}
    gap_ids = {g.get("id") for g in packet.get("gaps") or []}
    labels: list[str] = []
    for i in ids:
        if i in facts:
            label = facts[i].get("source_name") or i
        elif i in risks:
            label = risks[i].get("label") or risks[i].get("source_name") or i
        elif i in gap_ids:
            label = "Limitation"
        else:
            label = i
        if label not in labels:
            labels.append(label)
    return labels


def _claims_block(narrative: dict[str, Any], dispositions: dict[str, Any] | None) -> str:
    """The per-claim record: claim text, citations, and the analyst's decision."""
    claims = narrative.get("claims") or []
    if not claims:
        return ""
    packet = narrative.get("packet") or {}
    disp_by_claim: dict[str, dict[str, Any]] = {}
    for d in (dispositions or {}).get("dispositions") or []:
        if d.get("claim_id"):
            disp_by_claim[d["claim_id"]] = d
    items = []
    for c in claims:
        cites = "".join(
            f'<span class="cite">{escape(label)}</span>'
            for label in _cite_labels(packet, list(c.get("fact_ids") or []))
        )
        disp = disp_by_claim.get(c.get("id", ""))
        disp_html = ""
        if disp:
            status = disp.get("status", "")
            label = _DISPOSITION_LABELS.get(status, status)
            decided = escape(str(disp.get("decided_at") or "")[:10])
            disp_html = (
                f'<span class="disp {escape(status)}">{escape(label)}</span>'
                + (f' <span class="cites">({decided})</span>' if decided else "")
            )
            if disp.get("comment"):
                disp_html += f'<span class="disp-comment">Analyst note: {escape(disp["comment"])}</span>'
        items.append(f"<li>{escape(c.get('text', ''))} {cites}{disp_html}</li>")
    tally = ""
    if disp_by_claim:
        counts: dict[str, int] = {}
        for d in disp_by_claim.values():
            counts[d.get("status", "")] = counts.get(d.get("status", ""), 0) + 1
        bits = [
            f"{counts[s]} {label.lower()}"
            for s, label in _DISPOSITION_LABELS.items()
            if counts.get(s)
        ]
        undecided = len(claims) - len(disp_by_claim)
        if undecided > 0:
            bits.append(f"{undecided} undecided")
        tally = f'<p class="cites"><strong>Analyst review:</strong> {escape(" · ".join(bits))}</p>'
    return (
        "<h3>Claims and analyst dispositions</h3>"
        + tally
        + f'<ul class="claims">{"".join(items)}</ul>'
    )


def _gaps_block(narrative: dict[str, Any]) -> str:
    """"Not verified in this check" — always rendered when the packet has gaps.

    Built from the evidence packet directly (not the model's prose), so a
    narrative that failed to mention a gap cannot hide it from the record.
    """
    gaps = (narrative.get("packet") or {}).get("gaps") or []
    if not gaps:
        return ""
    items = "".join(f"<li>{escape(g.get('statement', ''))}</li>" for g in gaps)
    return (
        '<div class="gaps"><h3>Not verified in this check</h3>'
        "<p>The following could not be verified from the sources consulted. A clean summary "
        "does not imply these are resolved.</p>"
        f"<ul>{items}</ul></div>"
    )


def _summary(
    narrative: dict[str, Any] | None,
    dispositions: dict[str, Any] | None = None,
) -> str:
    if not narrative or not narrative.get("summary"):
        return ""
    conf = narrative.get("overall_confidence", "low")
    badge_cls = {"high": "b-green", "medium": "b-amber"}.get(conf, "b-amber")
    cites = "".join(
        f'<span class="cite">{escape(c)}</span>'
        for c in _summary_sources(narrative)
    )
    model = escape(narrative.get("model", "Claude"))
    pv = escape(narrative.get("prompt_version", ""))
    run_id = escape(narrative.get("run_id", ""))
    generated_at = escape(str(narrative.get("generated_at", ""))[:19])
    updated_at = escape(str((dispositions or {}).get("updated_at") or "")[:19])
    # The analyst read the summary as a whole. Distinct from the per-claim
    # dispositions below it and never derived from them, so it is stated
    # separately here too — a review flag that never reaches the exported
    # record does not do the audit-trail job it exists for.
    reviewed_at = escape(str((dispositions or {}).get("reviewed_at") or "")[:19])
    reviewed = bool((dispositions or {}).get("reviewed"))
    reviewer = escape(" ".join(str((dispositions or {}).get("reviewer") or "").split()))
    run_bits = [b for b in [
        f"run {run_id}" if run_id else "",
        f"generated {generated_at}" if generated_at else "",
        # Self-declared: OpenCheck has no accounts, so the export says the
        # name was typed, not that anyone was identified.
        f"reviewer {reviewer} (self-declared)" if reviewer else "",
        f"dispositions updated {updated_at}" if updated_at else "",
        (
            f"marked reviewed {reviewed_at}" if reviewed and reviewed_at
            else "marked reviewed" if reviewed else ""
        ),
    ] if b]
    return (
        f'<section aria-labelledby="sum"><h2 id="sum">Summary '
        f'<span class="badge {badge_cls}">{escape(conf)} confidence</span></h2>'
        f'<div class="summary"><p class="lead">{escape(narrative["summary"])}</p>'
        + (f'<p class="cites"><strong>Evidence:</strong> {cites}</p>' if cites else "")
        + _claims_block(narrative, dispositions)
        + _gaps_block(narrative)
        + '<p class="disclaimer">AI-generated from OpenCheck’s data. Every statement is grounded in '
        f"the cited sources; nothing is added beyond what they state. Generated by {model} through Anthropic’s API"
        + (f" · prompt {pv}" if pv else "")
        + (f" · {' · '.join(run_bits)}" if run_bits else "")
        + ".</p></div></section>"
    )


def _summary_sources(narrative: dict[str, Any]) -> list[str]:
    packet = narrative.get("packet") or {}
    names: list[str] = []
    for f in packet.get("facts") or []:
        n = f.get("source_name")
        if n and n not in names:
            names.append(n)
    return names[:6]


def _degraded_block(report: dict[str, Any]) -> str:
    """"Screening limitations" — rendered whenever derived checks degraded.

    Independent of the narrative (unlike ``_gaps_block``): the limitation
    is a property of the lookup itself, so it must appear in the record
    even when no narrative was generated. Degradation records carry counts
    only; ``_not_screened`` names the parties from the run's own statements.
    """
    from ..risk import DEGRADATION_REASON_LABELS, degraded_source_name

    degraded = report.get("degraded_sources") or []
    if not degraded:
        return ""
    items = []
    for d in degraded:
        # Phase 332: "OpenCheck" / "ICIJ Offshore Leaks", never the raw id.
        name = degraded_source_name(d)
        reason = DEGRADATION_REASON_LABELS.get(
            d.get("reason", ""), d.get("reason") or "an unknown failure"
        )
        affected = ", ".join(
            _signal_label(c) for c in d.get("affected_signals") or []
        )
        affected_note = f" Signals affected: {escape(affected)}." if affected else ""
        items.append(
            f"<li><strong>{escape(name)}</strong> — {escape(d.get('detail') or '')} "
            f"Reason: {escape(reason)}.{affected_note}</li>"
        )
    return (
        '<div class="gaps"><h3>Screening limitations</h3>'
        "<p>The following checks did not fully run for this report. The absence of "
        "their signals is not evidence of absence — an unscreened name is not a "
        "screened-and-clear name.</p>"
        f"<ul>{''.join(items)}</ul>{_not_screened(report)}</div>"
    )


def _not_screened(report: dict[str, Any]) -> str:
    """The parties behind the numbers above, so they can be checked by hand."""
    from .. import unread_parties as up

    rows = up.report_section(report)
    if not rows:
        return ""
    return f"<h3>{escape(up.HEADING)}</h3>" + "".join(
        f"<p><strong>{escape(r['label'])}:</strong> {escape(r['text'])}.</p>" for r in rows
    )


def _signal_label(code: str, signal: dict[str, Any] | None = None) -> str:
    """Curated display label for a signal code, or for one signal of it.

    ``og_image.SIGNAL_STYLE`` is the backend's hand-maintained label map
    (kept in sync with ``RISK_PRESENTATION`` in the frontend's RiskChip),
    so the exported report shows the same names as every other surface —
    "Opaque ownership", "EU high-risk country" — instead of title-cased
    code churn ("Eu High Risk Third Country"). Unrecognised future codes
    fall back to title case so they still render.
    """
    from ..og_image import SIGNAL_STYLE  # lazy — Pillow import lives there

    own = pep_wording.label_for(code, [signal]) if signal else None
    if own:
        return own
    style = SIGNAL_STYLE.get(code)
    if style:
        return style[0]
    return _REPORT_ONLY_LABELS.get(code) or code.replace("_", " ").title()


#: Codes the share card never draws (so ``og_image.SIGNAL_STYLE`` has no row
#: for them) but the report lists, under the frontend chip's own label
#: (``RISK_PRESENTATION`` in RiskChip.tsx).
_REPORT_ONLY_LABELS = {
    "RECORD_CONSISTENCY": "Records compared",
}

#: Signal ``source_id`` values that name OpenCheck itself, not a source.
_ENGINE_SOURCE_IDS = frozenset({"", "opencheck"})
_ENGINE_NAME = "OpenCheck risk engine"
_SCREEN_NAMES = {"icij": "ICIJ Offshore Leaks Database"}


#: Named checks in the "returned clear" sentence. Kept as a constant so the
#: Markdown report states the identical list — and so the next signal-family
#: change has one string to update, not two.
_CHECKS_CLEAR = (
    "sanctions and PEP screening (including debarment, sanction-control, "
    "export-control and leak-archive matches), FATF-listed and EU high-risk "
    "third-country jurisdictions, jurisdictions on the EU tax list of "
    "non-cooperative jurisdictions, trust or nominee arrangements, opaque or "
    "withheld ownership, and complex ownership structures"
)

_CONTEXT_NOTE = (
    "Not risk findings — structural facts about the ownership chain, shown "
    "because they help read the structure. Jurisdiction risk is reported separately, from the FATF and EU lists."
)


def _signal_source_name(sig: dict[str, Any], reg: Any) -> str:
    """The source(s) a signal names, for the report line.

    A code collapsed across sources (NON_EU_JURISDICTION, Phase 259) lists
    them in ``evidence.reported_by``; otherwise the one ``source_id``.
    """
    reported_by = (sig.get("evidence") or {}).get("reported_by")
    ids = (
        [x for x in reported_by if isinstance(x, str) and x]
        if isinstance(reported_by, list) and reported_by
        else [sig.get("source_id") or ""]
    )
    names: list[str] = []
    for sid in ids:
        src = reg.get(sid) if sid else None
        if src:
            name = src.info.name
        elif sid in _ENGINE_SOURCE_IDS:
            name = _ENGINE_NAME
        else:
            from ..bods.statements import SOURCE_NAMES

            # ICIJ is a screen, not a registered source: name it, never "icij".
            name = SOURCE_NAMES.get(sid) or _SCREEN_NAMES.get(sid, sid)
        if name not in names:
            names.append(name)
    if len(names) <= 1:
        return names[0] if names else _ENGINE_NAME
    return ", ".join(names[:-1]) + " and " + names[-1]


def _signal_div(sig: dict[str, Any], reg: Any, *, extra_class: str = "") -> str:
    conf = sig.get("confidence", "medium")
    src_name = _signal_source_name(sig, reg)
    label = _signal_label(sig.get("code", ""), sig)
    return (
        f'<div class="signal {escape(conf)}{extra_class}"><span class="h">{escape(label)}</span> '
        f'<span class="badge">{escape(conf)}</span><br>'
        f'{escape(sig.get("summary") or "")} '
        f'<span class="src">— {escape(src_name)}</span></div>'
    )


#: Added to "returned clear" when name-only leads are listed below it.
_LEADS_AFTER_CLEAR = (
    " The possible name-only matches listed below are leads to review, not findings."
)

#: Under "Possible name-only matches to review" in both reports.
_LEADS_NOTE = (
    "A name matches a record, with nothing — a birth date, a nationality, an "
    "identifier, a country — to confirm it is the same person or organisation. "
    "Listed for review, one line per party, not counted as risk signals."
)


def tally_sentence(report: dict[str, Any]) -> str:
    """"Counted: 0 risk signals; 3 related parties with possible name-only
    matches to review; 2 structural observations." — the numbers the results
    page, the share card and the MCP ``counts`` give, by the one rule
    (``opencheck.signal_tally``)."""
    counted = tally(report.get("risk_signals"))
    clauses = [f"{counted.risk} risk signal{'s' if counted.risk != 1 else ''}"]
    if counted.lead_parties:
        clauses.append(f"{lead_phrase(counted)} to review")
    if counted.context:
        clauses.append(
            f"{counted.context} structural observation{'s' if counted.context != 1 else ''}"
        )
    return "Counted: " + "; ".join(clauses) + "."


def lead_line_parts(group: dict[str, Any], reg: Any) -> tuple[str, str, str]:
    """``(label, sentence, sources)`` for one folded name-only lead."""
    sig = group["lead"]
    label = _signal_label(group["code"], sig)
    n = group["records"]
    party = group["party"] or "A related party"
    records = "1 record shares this name" if n == 1 else f"{n} records share this name"
    same = "organisation" if (sig.get("evidence") or {}).get("kind") == "entity" else "person"
    sentence = f"{party}: {records}, none confirmed as the same {same}."
    names = [
        _signal_source_name({**sig, "source_id": sid, "evidence": {}}, reg)
        for sid in group["sources"]
    ]
    sources = ", ".join(dict.fromkeys(names)) or _signal_source_name(sig, reg)
    return label, sentence, sources


def _risk(report: dict[str, Any]) -> str:
    # The risk-signal counts ticket (7 Dec 2026): findings, name-only leads
    # and context are split by the one rule (``opencheck.signal_tally``), so
    # the report lists what the page and the verdict count.
    risk_sigs, lead_sigs, context_sigs = split(report.get("risk_signals"))
    degraded_block = _degraded_block(report)
    head = (
        '<section aria-labelledby="risk"><h2 id="risk">Risk signals</h2>'
        "<p>Risk signals are structural and jurisdictional indicators for further review, computed "
        "deterministically across the assembled statements. Structural signals follow the "
        "elements due-diligence standards use to judge ownership complexity — layering, "
        "arrangements, nominees, high-risk jurisdictions — without asserting that any "
        "regime's threshold is met. They are not determinations of wrongdoing.</p>"
    )
    reg = _registry()
    parts = [head, f"<p>{escape(tally_sentence(report))}</p>"]
    if not risk_sigs:
        if degraded_block:
            # A degraded screen must never be presented as "applied and
            # returned clear" — qualify the absence and point at the
            # limitations block.
            parts.append(
                "<p><strong>No risk signals were raised</strong> for this entity — "
                "but not every screening check fully ran, so this is not a "
                "complete clear. See the screening limitations below.</p>"
            )
        else:
            parts.append(
                "<p><strong>No risk signals were raised</strong> for this entity. The checks below "
                f"were applied and returned clear: {_CHECKS_CLEAR}.{_LEADS_AFTER_CLEAR if lead_sigs else ''}</p>"
            )
    else:
        parts.extend(_signal_div(s, reg) for s in risk_sigs)
    if lead_sigs:
        parts.append(
            '<h3 id="leads">Possible name-only matches to review</h3>'
            f'<p class="ctxnote">{_LEADS_NOTE}</p>'
        )
        for group in lead_groups(lead_sigs):
            label, sentence, sources = lead_line_parts(group, reg)
            conf = group["lead"].get("confidence", "low")
            parts.append(
                f'<div class="signal {escape(conf)}"><span class="h">{escape(label)}</span> '
                f'<span class="badge">{escape(conf)}</span><br>{escape(sentence)} '
                f'<span class="src">— {escape(sources)}</span></div>'
            )
    if context_sigs:
        parts.append(
            '<h3 id="ctx">Structural context</h3>'
            f'<p class="ctxnote">{_CONTEXT_NOTE}</p>'
        )
        parts.extend(_signal_div(s, reg, extra_class=" context") for s in context_sigs)
    parts.append(degraded_block)
    parts.append("</section>")
    return "".join(parts)


def _source_names(ids: list[str]) -> str:
    reg = _registry()
    return ", ".join(escape(reg[i].info.name if i in reg else i) for i in ids)


def _coverage_paras(report: dict[str, Any]) -> str:
    """Phase 241: the coverage figures and every applicable source named —
    the ones that answered with no record and the ones that did not answer
    are otherwise absent from the report, which reads as silence."""
    cov = report_coverage(report)
    if not cov["applicable"]:
        return ""
    paras = [f"<p>{escape(coverage_sentence(cov))}.</p>"]
    if cov["no_record_ids"]:
        paras.append(
            f"<p><strong>Answered with no record:</strong> {_source_names(cov['no_record_ids'])}.</p>"
        )
    if cov["failed_ids"]:
        paras.append(
            f"<p><strong>Did not answer:</strong> {_source_names(cov['failed_ids'])}.</p>"
        )
    return "".join(paras)


def _sources_found(report: dict[str, Any]) -> str:
    reg = _registry()
    by_src: dict[str, list[dict[str, Any]]] = {}
    for h in report.get("hits") or []:
        if h.get("is_stub"):
            continue
        by_src.setdefault(h.get("source_id", ""), []).append(h)
    coverage = _coverage_paras(report)
    if not by_src and not coverage:
        return ""
    blocks = []
    for sid, hits in by_src.items():
        adapter = reg.get(sid)
        if adapter is None:
            continue
        info = adapter.info
        lic = info.license
        lic_cls = "nc" if "nc" in lic.lower() else "ok"
        bullets = []
        for h in hits:
            summary = h.get("summary") or h.get("name") or ""
            bullets.append(f"<li>{escape(summary)}</li>")
        docs = [d for h in hits for d in h.get("documents") or [] if str(d.get("url") or "").startswith("https://")]
        doc_html = ""
        if docs:
            items = "".join(
                f'<li><a href="{escape(d["url"])}">{escape(ui_dates_in(d.get("title")) or "Document")}</a>'
                + (f" — {escape(ui_date(d['date']))}" if d.get("date") else "")
                + "</li>"
                for d in docs
            )
            doc_html = (
                "<p>The register’s own documents (linked, not read by OpenCheck):</p>"
                f"<ul>{items}</ul>"
            )
        blocks.append(
            '<div class="source"><div class="head">'
            f'<span class="name">{escape(info.name)}</span>'
            f'<span class="lic {lic_cls}">{escape(lic)}</span></div>'
            f"<ul>{''.join(bullets)}</ul>{doc_html}</div>"
        )
    return (
        '<section aria-labelledby="src"><h2 id="src">What each source found</h2>'
        + coverage
        + "".join(blocks)
        + "</section>"
    )


def _knowability(report: dict[str, Any]) -> str:
    """Phase 226: what can be known — the subject's jurisdiction, then every
    other jurisdiction on the ownership path. Read from the frozen payloads
    (``knowability`` / ``knowability_chain``), never re-rendered: a saved
    report says what was true on the day it ran. Empty for a payload recorded
    before the fields existed."""
    ks = report_statements(report)
    subject, chain = ks["subject"], ks["chain"]
    if subject is None and not chain:
        return ""
    paras = []
    for st in ([subject] if subject else []) + chain:
        badge = (
            f"checked {escape(ui_date(st['last_verified']))}" if st.get("last_verified")
            else ("no register notes held" if st.get("stated_absence") else "unverified draft")
        )
        paras.append(
            f'<p><strong>{escape(st.get("name") or st.get("code") or "")}</strong> '
            f'<span class="lic ok">{badge}</span><br/><strong>{escape(CHAIN_ROW_LABEL)}</strong> '
            f'{escape(st.get("sentence") or "")}</p>'
        )
    code = (subject or {}).get("code") or (chain[0].get("code") if chain else None)
    url = by_country_url(code)
    note = (
        f"{escape(CHAIN_NOTE)}. They are the facts OpenCheck held"
        + (f" as of {escape(ui_date(ks['as_of']))}" if ks.get("as_of") else "")
        + ". An owner absent from this report is read against them. "
        + f'{escape(BY_COUNTRY_LEAD)} <a href="{escape(url)}">{escape(BY_COUNTRY_LINK)}</a>.'
    )
    return (
        f'<section aria-labelledby="know"><h2 id="know">{escape(CHAIN_HEADING)}</h2>'
        + "".join(paras)
        + f'<p style="font-size:8pt;color:#595959">{note}</p></section>'
    )


def _ownership_answer(report: dict[str, Any]) -> str:
    """"Who owns and controls it?", first after the cover, as on the page: the
    run's own sentence, holders, source and notes. Empty without a payload."""
    from .. import ownership_answer as oa

    section = oa.report_section(report.get("ownership_answer"))
    if section is None:
        return ""
    small = '<p style="font-size:8pt;color:#595959">'
    table = ""
    if section["rows"]:
        head = "".join(f'<th scope="col">{escape(c)}</th>' for c in oa.REPORT_COLUMNS)
        body = "".join(
            f'<tr><th scope="row">{escape(row[0])}</th>'
            + "".join(f"<td>{escape(c)}</td>" for c in row[1:]) + "</tr>"
            for row in section["rows"]
        )
        table = f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"
    return (
        f'<section aria-labelledby="owns"><h2 id="owns">{escape(oa.REPORT_HEADING)}</h2>'
        f"<p><strong>{escape(section['sentence'])}</strong></p>{table}"
        + (f"{small}{escape(section['source'])}</p>" if section["source"] else "")
        + "".join(f"<p>{escape(n)}</p>" for n in section["notes"])
        + (f"<p>{escape(section['reach'])}</p>" if section["reach"] else "")
        + "</section>"
    )


def _amlr_answer(report: dict[str, Any]) -> str:
    """What the EU AML Regulation's tests find, for a company in the EU, and
    what Article 67 will ask of one outside it that wins EU contracts. Empty
    for a run recorded before either existed."""
    from .. import amlr_answer as aa

    small = '<p style="font-size:8pt;color:#595959">'
    note = aa.contract_note(report)
    section = aa.report_section(report.get("ownership_answer"))
    if section is None:
        return (
            f'<section aria-labelledby="eucon"><h2 id="eucon">{escape(aa.CONTRACT_HEADING)}</h2>'
            f"<p>{escape(note)}</p></section>" if note else ""
        )
    groups = "".join(
        f"<h3>{escape(g['title'])}</h3>"
        + (f"<ul>{''.join(f'<li>{escape(r)}</li>' for r in g['rows'])}</ul>" if g["rows"] else "")
        + (f"{small}{escape(g['note'])}</p>" if g["note"] else "")
        for g in section["groups"]
    )
    return (
        f'<section aria-labelledby="amlr"><h2 id="amlr">{escape(section["heading"])}</h2>'
        f"<p><strong>{escape(section['sentence'])}</strong></p>{groups}{small}{escape(section['note'])}</p></section>"
    )


def _owner_comparison(report: dict[str, Any]) -> str:
    """What each source says about the owners, side by side, and the record
    behind each figure. Empty when fewer than two sources name owners."""
    from .. import owner_comparison as oc

    section = oc.report_section((report.get("ownership_answer") or {}).get("comparison"))
    if section is None:
        return ""

    def table(caption: str, columns: tuple[str, ...], rows: str) -> str:
        head = "".join(f'<th scope="col">{escape(c)}</th>' for c in columns)
        return (
            f'<table class="check"><caption>{escape(caption)}</caption>'
            f"<thead><tr>{head}</tr></thead><tbody>{rows}</tbody></table>"
        )

    owners = "".join(
        f'<tr><th scope="row">{escape(r[0])}</th>' + "".join(f"<td>{escape(c)}</td>" for c in r[1:]) + "</tr>"
        for r in section["rows"]
    )
    records = "".join(
        "<tr><td>" + (f'<a href="{escape(r["url"], quote=True)}">{escape(r["source"])}</a>' if r["url"] else escape(r["source"]))
        + "</td>" + "".join(f"<td>{escape(r[k])}</td>" for k in ("says", "since", "dated")) + "</tr>"
        for r in section["records"]
    )
    return (
        f'<section aria-labelledby="bysrc"><h2 id="bysrc">{escape(oc.REPORT_HEADING)}</h2>'
        + table(oc.REPORT_TABLE_CAPTION, section["columns"], owners)
        + "".join(f'<p style="font-size:8pt;color:#595959">{escape(n)}</p>' for n in section["notes"])
        + (table(oc.REPORT_RECORDS_CAPTION, oc.REPORT_RECORD_COLUMNS, records) if records else "")
        + "</section>"
    )


def _ownership_paths(report: dict[str, Any]) -> str:
    """The path to the top, as FullCheck lists it: one route per last known
    owner, that owner first. Empty for a report saved before it existed."""
    from .. import ownership_paths as op

    section = op.report_section((report.get("ownership_answer") or {}).get("paths"))
    if section is None:
        return ""
    small = '<p style="font-size:8pt;color:#595959">'
    paths = "".join(
        f'<h3>{escape(p["top"])}</h3><ol style="list-style:none;padding-left:0">'
        + "".join(f"<li>{escape(line)}</li>" for line in p["lines"]) + "</ol>"
        + "".join(f"{small}{escape(n)}</p>" for n in p["notes"])
        for p in section["paths"]
    )
    return (
        f'<section aria-labelledby="topath"><h2 id="topath">{escape(op.HEADING)}</h2>'
        f"<p>{escape(section['heading'])}.</p>{paths}"
        + "".join(f"{small}{escape(n)}</p>" for n in section["notes"]) + "</section>"
    )


def _integrated_ownership(report: dict[str, Any]) -> str:
    """Phase 339: integrated ownership of each party above the subject, per
    source, from the frozen ``integrated_ownership`` payload — context, never
    a finding. Empty when the run carried no payload or no holder."""
    from .. import integrated_ownership as io

    raw = report.get("integrated_ownership")
    rows = io.report_rows(
        raw if isinstance(raw, dict) else None, LatinNames.for_run(report.get("bods") or []).show
    )
    if not rows:
        return ""
    head = "".join(f'<th scope="col">{escape(c)}</th>' for c in io.REPORT_COLUMNS)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(c)}</td>" for c in row) + "</tr>" for row in rows
    )
    notes = "".join(
        f'<p style="font-size:8pt;color:#595959">{escape(t)}</p>' for t in io.report_footer(raw)
    )
    return (
        f'<section aria-labelledby="iown"><h2 id="iown">{escape(io.REPORT_HEADING)}</h2>'
        f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>{notes}</section>"
    )


def _chain_entities(report: dict[str, Any]) -> str:
    """The T-Rank AMLR ticket: each entity above the subject, with what the
    sources publish about it and what it holds. Read from the frozen BODS;
    empty when the run carried no subject ids or nothing is above it."""
    from .. import chain_entities as ce

    rows = ce.for_report(report)
    if not rows:
        return ""
    head = "".join(f'<th scope="col">{escape(c)}</th>' for c in ce.REPORT_COLUMNS)
    # Percent of the page, in ``REPORT_COLUMNS`` order.
    cols = "".join(f'<col style="width:{w}%">' for w in (22, 13, 12, 23, 8, 8, 14))
    body = []
    for (entity, *facts), holdings in ce.report_groups(rows):
        span = f' rowspan="{len(holdings)}"' if len(holdings) > 1 else ""
        name, *lines = entity.split("\n")
        first = f'<th scope="row"{span}><strong>{escape(name)}</strong>' + "".join(
            f"<br>{escape(line)}" for line in lines
        ) + "</th>" + "".join(f"<td{span}>{escape(f)}</td>" for f in facts)
        for i, cells in enumerate(holdings):
            body.append(
                "<tr>" + (first if i == 0 else "")
                + "".join(f"<td>{escape(c)}</td>" for c in cells) + "</tr>"
            )
    as_of = (report.get("integrated_ownership") or {}).get("as_of")
    notes = "".join(
        f'<p style="font-size:8pt;color:#595959">{escape(t)}</p>'
        for t in ce.report_footer(rows, as_of)
    )
    return (
        f'<section aria-labelledby="chain"><h2 id="chain">{escape(ce.REPORT_HEADING)}</h2>'
        f'<table class="chain"><colgroup>{cols}</colgroup><thead><tr>{head}</tr></thead>'
        f'<tbody>{"".join(body)}</tbody></table>{notes}</section>'
    )


def _disclosure(report: dict[str, Any]) -> str:
    """What each source says about the subject's owners, from the frozen
    ``disclosure_status`` payload. Describes; empty for an older run."""
    from .. import disclosure as ds

    raw = report.get("disclosure_status")
    payload = raw if isinstance(raw, dict) else None
    rows = ds.report_table(payload)
    if not rows:
        return ""
    head = "".join(f'<th scope="col">{escape(c)}</th>' for c in ds.REPORT_COLUMNS)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(c)}</td>" for c in row) + "</tr>" for row in rows
    )
    notes = "".join(
        f'<p style="font-size:8pt;color:#595959">{escape(t)}</p>' for t in ds.report_footer(payload)
    )
    return (
        f'<section aria-labelledby="discl"><h2 id="discl">{escape(ds.REPORT_HEADING)}</h2>'
        f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>{notes}</section>"
    )


def _sanctions_ownership(report: dict[str, Any]) -> str:
    """Phase 342: the sanctions 50% rule per regime and source, from the run's
    frozen ``SANCTIONS_OWNERSHIP_TEST`` / ``_POSSIBLE`` signal. Empty when the
    run carried neither."""
    from .. import sanctions_ownership as so

    sig = so.signal_of(report.get("risk_signals"))
    rows = so.report_rows(sig)
    if not rows:
        return ""
    head = "".join(f'<th scope="col">{escape(c)}</th>' for c in so.REPORT_COLUMNS)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(c)}</td>" for c in row) + "</tr>" for row in rows
    )
    notes = "".join(
        f'<p style="font-size:8pt;color:#595959">{escape(t)}</p>' for t in so.report_footer(sig)
    )
    return (
        f'<section aria-labelledby="sown"><h2 id="sown">{escape(so.REPORT_HEADING)}</h2>'
        f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>{notes}</section>"
    )


def _form13f(report: dict[str, Any]) -> str:
    """Phase 334: institutional shareholders from SEC Form 13F, from the
    frozen ``form13f`` payload — its own section, after what can be known and
    before the ownership diagrams, because it is not ownership. Empty when the
    run carried no payload."""
    from .. import form13f as f13

    raw = report.get("form13f")
    if not isinstance(raw, dict):
        return ""
    parts = [f'<section aria-labelledby="f13"><h2 id="f13">{escape(f13.REPORT_HEADING)}</h2>']
    parts.append(f"<p>{escape(raw.get('disclaimer') or f13.DISCLAIMER)}</p>")
    if raw.get("line"):
        parts.append(f"<p>{escape(raw['line'])}</p>")
    for sec in raw.get("securities") or []:
        head = "".join(f'<th scope="col">{escape(c)}</th>' for c in f13.REPORT_COLUMNS)
        body = "".join(
            "<tr>" + "".join(f"<td>{escape(c)}</td>" for c in row) + "</tr>"
            for row in f13.report_rows(sec)
        )
        parts.append(
            f"<table><caption>{escape(f13.security_heading(sec))}</caption>"
            f"<thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"
        )
        parts += [f'<p style="font-size:8pt;color:#595959">{escape(t)}</p>' for t in f13.security_footer(sec)]
    notes = [raw.get("not_listed_note"), *(raw.get("notes") or []),
             f"{raw.get('attribution') or f13.ATTRIBUTION} {raw.get('caveat') or f13.CAVEAT}"]
    parts += [f'<p style="font-size:8pt;color:#595959">{escape(n)}</p>' for n in notes if n]
    parts.append("</section>")
    return "".join(parts)


def _diagrams(report: dict[str, Any]) -> str:
    bods = report.get("bods") or []
    # Keyed by statementId *and* recordId — a v0.4 relationship references the
    # latter, and a publisher's own statements (MEIP) do not share the two.
    by_id = {
        **{s.get("statementId"): s for s in bods if s.get("statementId")},
        **statement_index(bods),
    }
    # Ordered unique source names that produced statements.
    order: list[str] = []
    for s in bods:
        name = (s.get("source") or {}).get("description") or "OpenCheck source"
        if name not in order:
            order.append(name)
    if not order:
        return ""
    fig_no = 0
    blocks = []
    for name in order:
        rels = [
            s for s in bods
            if s.get("recordType") == "relationship"
            and ((s.get("source") or {}).get("description") or "OpenCheck source") == name
        ]
        # Only render sources that have an entity or relationships for this name.
        has_entity = any(
            s.get("recordType") == "entity"
            and ((s.get("source") or {}).get("description") or "OpenCheck source") == name
            for s in bods
        )
        if not rels and not has_entity:
            continue
        diagram = source_diagram(rels, by_id, source_name=name)
        fig_no += 1
        table = _diagram_table(diagram.rows, fig_no)
        cap = f"Figure {fig_no}. Ownership and control as found by {escape(name)}."
        if diagram.omitted:
            cap += (
                f" The diagram shows the first {diagram.shown} of {len(diagram.rows)} "
                "relationships for readability; all are listed in the table below."
            )
        blocks.append(
            f"<h3>{escape(name)}</h3>"
            f"<figure>{diagram.svg}<figcaption>{cap}</figcaption></figure>{table}"
        )
    return (
        '<section aria-labelledby="viz"><h2 id="viz">Ownership &amp; control structure</h2>'
        "<p>Each source’s findings are shown as a separate ownership-and-control diagram in the "
        "OpenCheck (BOVS) visual style — person and entity icons, interest kind by edge colour and line style (as on screen), "
        "and the interest described on each edge. A text-equivalent table follows every diagram.</p>"
        + "".join(blocks)
        + "</section>"
    )


def _diagram_table(rows: list[tuple[str, str, str]], fig_no: int) -> str:
    if not rows:
        body = '<tr><td colspan="3">No ownership or control relationships reported; entity record only.</td></tr>'
    else:
        body = "".join(
            f"<tr><td>{escape(p)}</td><td>{escape(i)}</td><td>{escape(s)}</td></tr>"
            for p, i, s in rows
        )
    return (
        f"<table><caption>Relationships in Figure {fig_no}, as a table for non-visual access.</caption>"
        '<thead><tr><th scope="col">Interested party</th><th scope="col">Interest</th>'
        '<th scope="col">Subject</th></tr></thead>'
        f"<tbody>{body}</tbody></table>"
    )


def _assessment(report: dict[str, Any], saved: dict[str, Any] | None) -> tuple[list[str], str, str]:
    """(contributing source ids, headline, colour). A saved report carries the
    assessment made when it was saved — a source's terms can change later, and
    the record is what applied then."""
    from ..licensing import assess as assess_licensing
    from ..licensing import answer_source_ids

    contributing = answer_source_ids(
        (h.get("source_id") for h in (report.get("hits") or []) if not h.get("is_stub")),
        report.get("risk_signals"),
    )
    frozen = (saved or {}).get("licensing")
    if isinstance(frozen, dict) and frozen.get("headline"):
        return contributing, str(frozen["headline"]), str(frozen.get("color", "amber"))
    assessment = assess_licensing(contributing)
    return contributing, assessment.headline, assessment.color


def _licensing(report: dict[str, Any], saved: dict[str, Any] | None = None) -> str:
    reg = _registry()
    contributing, headline, color = _assessment(report, saved)
    colour = {"green": "b-green", "amber": "b-amber", "red": "b-amber"}.get(color, "b-amber")
    rows = []
    for sid in contributing:
        adapter = reg.get(sid)
        if adapter is None:
            continue
        info = adapter.info
        rows.append(
            f"<tr><td>{escape(info.name)}</td><td>{escape(info.license)}</td>"
            f"<td>{escape(info.attribution)}</td></tr>"
        )
    notices = "".join(
        f"<li>{escape(n.get('notice', ''))}</li>" for n in (report.get("license_notices") or [])
    )
    notice_block = f"<ul>{notices}</ul>" if notices else ""
    return (
        '<section aria-labelledby="lic"><h2 id="lic">Licensing &amp; attribution</h2>'
        f'<p>This report is assembled from open data. Combined commercial-use assessment: '
        f'<span class="badge {colour}">{escape(headline)}</span>'
        + (" (as assessed when the report was saved)" if saved else "")
        + "</p>"
        + notice_block
        + "<table><caption>Licence and required attribution for each contributing source.</caption>"
        '<thead><tr><th scope="col">Source</th><th scope="col">Licence</th>'
        '<th scope="col">Attribution</th></tr></thead>'
        f"<tbody>{''.join(rows)}</tbody></table>"
        '<p class="cites">Ownership data structured to the '
        '<a href="https://standard.openownership.org/en/0.4.0/">Beneficial Ownership Data Standard '
        "(BODS) v0.4</a>. " + escape(_generated_line(saved)) + "</p></section>"
    )


def _about_check(report: dict[str, Any], saved: dict[str, Any] | None = None) -> str:
    """The Article 77 ticket: when the check ran, what was searched and one
    row per source asked (``opencheck.check_record``)."""
    rows = [check_record.row_words(r) for r in check_record.source_rows(report, saved=saved)]
    facts = "".join(
        f'<tr><th scope="row">{escape(label)}</th><td>{escape(value)}</td></tr>'
        for label, value in check_record.facts(report, saved)
    )
    body = "".join(
        f'<tr><th scope="row">{escape(r["name"])}</th><td>{escape(r["result"])}</td>'
        f'<td>{escape(r["retrieved"])}</td><td class="link">'
        + (f'{r["link_kind"]}: <a href="{escape(r["link"])}">{escape(r["link"])}</a>' if r["link"] else "None held")
        + f'</td><td>{escape(r["license"])}</td></tr>'
        for r in rows
    )
    table = (
        f'<table class="check"><caption>{escape(check_record.CAPTION)}</caption>'
        '<thead><tr><th scope="col">Source</th><th scope="col">Result</th>'
        '<th scope="col">Time retrieved</th><th scope="col">Link</th>'
        f'<th scope="col">Licence</th></tr></thead><tbody>{body}</tbody></table>'
        if rows else ""
    )
    notes = "".join(f"<p>{escape(s)}</p>" for s in check_record.not_included(report))
    return (
        f'<section aria-labelledby="about"><h2 id="about">{check_record.HEADING}</h2>'
        "<table><caption>When this check ran and what it searched for.</caption>"
        f"<tbody>{facts}</tbody></table>{table}{notes}"
        f"<p>{escape(check_record.keep_line(saved))}</p></section>"
    )


def _review_page(narrative: dict[str, Any] | None, saved: dict[str, Any] | None) -> str:
    """The blank page a firm fills in (``opencheck.review_page``), asked for
    with ``review_page`` and always last."""
    rows = "".join(
        f'<tr><th scope="row">{escape(label)}'
        + (f'<span class="hint">{escape(hint)}</span>' if hint else "")
        + f'</th><td style="height:{mm}mm"></td></tr>'
        for label, hint, mm in review_page.FIELDS
    )
    words = "".join(f"<p>{escape(t)}</p>" for t in review_page.sentences(narrative=narrative, saved=saved))
    return (
        f'<section class="review" aria-labelledby="review"><h2 id="review">{escape(review_page.HEADING)}</h2>'
        f"{words}<table><tbody>{rows}</tbody></table></section>"
    )


def _generated_line(saved: dict[str, Any] | None = None) -> str:
    if saved:
        return saved_report_lines(saved)["generated"]
    from .. import __version__

    stamp = ui_day(datetime.now(UTC))
    return f"Report generated by OpenCheck v{__version__} on {stamp}."


def build_report_html(
    report: dict[str, Any],
    *,
    narrative: dict[str, Any] | None = None,
    dispositions: dict[str, Any] | None = None,
    saved: dict[str, Any] | None = None,
    review: bool = False,
) -> str:
    """Assemble the full, accessible report HTML for a lookup result.

    ``saved`` (Phase 218) marks a report rendered from a saved report:
    ``{report_id, content_hash, saved_at, run_completed_at, report_url,
    json_url, licensing, expires_at, generator_version}``. ``review`` adds the blank review page.
    """
    bods = report.get("bods") or []
    subject = _subject_entity(bods, subject_id(report))
    name = title_name(report.get("legal_name"), subject) or "Unknown entity"
    from ..instance import name as instance_name

    site = instance_name()
    title = f"{site} due-diligence report — {name}"
    if saved:
        title = f"{site} saved report — {name}"
    return (
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\"/>"
        f"<title>{escape(title)}</title><style>{_CSS}{_saved_page_css(saved)}</style></head><body>"
        + _cover(report, subject, saved=bool(saved))
        + _saved_band(saved)
        + _ownership_answer(report)
        + _owner_comparison(report)
        + _amlr_answer(report)
        + _ownership_paths(report)
        + _identifiers(report, subject)
        + _live_check(live_query(report), saved)
        + _summary(narrative, dispositions)
        + _risk(report)
        + _sources_found(report)
        + _disclosure(report)
        + _knowability(report)
        + _chain_entities(report)
        + _integrated_ownership(report)
        + _sanctions_ownership(report)
        + _form13f(report)
        + _diagrams(report)
        + _about_check(report, saved)
        + _licensing(report, saved)
        + "<footer><p style=\"font-size:8pt;color:#595959\">OpenCheck aggregates open corporate and "
        "beneficial ownership data and maps it to BODS v0.4. It is an information tool, not a substitute "
        "for regulated due diligence. Always confirm findings against the primary registers before "
        "relying on them.</p></footer>"
        + (_review_page(narrative, saved) if review else "")
        +        "</body></html>"
    )
