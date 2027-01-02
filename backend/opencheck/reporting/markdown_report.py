"""Assemble the due-diligence report as portable Markdown.

Mirrors ``html_report.build_report_html`` section by section, over the same
lookup-result dict and the same optional already-generated narrative — but
renders plain CommonMark instead of print HTML. Two deliberate divergences
from the PDF pipeline:

- **Diagrams** are replaced by their text-equivalent relationship tables
  (the same rows ``diagram.source_diagram`` computes for the PDF) — Markdown
  consumers (wikis, git, LLM pipelines) get more value from the table than an
  embedded image.
- **The QR code** is replaced by the plain canonical live-check URL.

No WeasyPrint dependency: this renderer is always available and doubles as
the report fallback when the PDF toolchain is not installed.
"""

from __future__ import annotations

from typing import Any

from .. import check_record, review_page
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
from ..signal_tally import lead_groups, split
from ..latin_names import LatinNames, title_name
from ..lei_registration import report_value as lei_registration_value
from ..lei_successor import report_value as lei_successor_value
from ..listing import describe as listing_line
from ..ui_dates import ui_date, ui_dates_in
from .diagram import source_diagram
from .subject import identity_line, live_query, register_anchor, subject_id
from .html_report import (
    _signal_source_name,
    _CHECKS_CLEAR,
    _CONTEXT_NOTE,
    _LEADS_AFTER_CLEAR,
    _LEADS_NOTE,
    lead_line_parts,
    tally_sentence,
    _DISPOSITION_LABELS,
    LIVE_BASE,
    _cite_labels,
    _assessment,
    _generated_line,
    _registry,
    _signal_label,
    _subject_entity,
    _summary_sources,
    saved_report_lines,
)

# ---- helpers ----------------------------------------------------------------


def _cell(value: Any) -> str:
    """Make a value safe inside a Markdown table cell."""
    text = str(value if value is not None else "")
    return text.replace("|", "\\|").replace("\n", " ").strip()


def _table(headers: list[str], rows: list[list[str]]) -> list[str]:
    """A CommonMark pipe table (with the leading blank line CommonMark wants)."""
    lines = [""]
    lines.append("| " + " | ".join(_cell(h) for h in headers) + " |")
    lines.append("|" + "|".join(" --- " for _ in headers) + "|")
    for row in rows:
        lines.append("| " + " | ".join(_cell(c) for c in row) + " |")
    lines.append("")
    return lines


# ---- section builders -------------------------------------------------------


def _cover(report: dict[str, Any], subject: dict[str, Any] | None, saved: bool = False) -> list[str]:
    name = title_name(report.get("legal_name"), subject) or "Unknown entity"
    jur = report.get("jurisdiction") or ""
    identity = identity_line(report)
    finished = "" if saved else check_record.finished_line(report)
    meta = " · ".join(b for b in [jur, identity, finished] if b)
    return [
        f"# {_site_name()} {'saved report' if saved else 'due-diligence report'} — {name}",
        "",
        "*Entity due-diligence report*" + (f" — {meta}" if meta else ""),
        "",
    ]


def _identifiers(report: dict[str, Any], subject: dict[str, Any] | None) -> list[str]:
    rows: list[list[str]] = []
    if report.get("lei"):
        rows.append(["Legal Entity Identifier (LEI)", f"`{report['lei']}`"])
    anchor = register_anchor(report)
    if anchor:
        rows.append(["Register number (no LEI)", f"`{anchor[0]} {anchor[1]}`"])
    # Phase 242: the LEI record's own status, from the frozen profile.
    lei_reg = lei_registration_value(report)
    if lei_reg:
        rows.append(["LEI registration (GLEIF)", lei_reg])
    # Phase 307: the successor GLEIF names, from the same frozen profile.
    lei_succ = lei_successor_value(report)
    if lei_succ:
        rows.append(["Successor (GLEIF)", lei_succ])
    for k, v in (report.get("derived_identifiers") or {}).items():
        # The derived set carries the LEI too; it is already the first row.
        if not v or v == report.get("lei") or (anchor and v == anchor[1]):
            continue
        rows.append([identifier_label(k), f"`{v}`"])
    seen = {r[1] for r in rows} | ({f"`{anchor[1]}`"} if anchor else set())
    for i in ((subject or {}).get("recordDetails") or {}).get("identifiers") or []:
        val = i.get("id")
        if val and f"`{val}`" not in seen:
            rows.append([published_identifier_label(i), f"`{val}`"])
            seen.add(f"`{val}`")
    if report.get("jurisdiction"):
        rows.append(["Jurisdiction", report["jurisdiction"]])
    # Phase 236: the primary listing from PermID, from the frozen payload.
    listed = listing_line(report.get("listing"))
    if listed:
        rows.append(["Primary listing (LSEG PermID)", listed])
    return [
        "## Identifiers",
        "",
        "Registered identifiers for this entity, each as published by the issuing register.",
        *_table(["Identifier", "Value"], rows),
    ]


def _live_check(query: str | None, saved: dict[str, Any] | None = None) -> list[str]:
    if not query:
        return []
    url = f"https://{LIVE_BASE}/?{query}"
    if saved:
        return [
            "## Run a live check",
            "",
            "This is a saved report, not a live one: nothing in it has been re-checked since "
            f"it was saved. Open the live profile to re-run every source as it stands today: <{url}>",
            "",
        ]
    return [
        "## Run a live check",
        "",
        "This is a point-in-time snapshot. Open the live, always-current profile — re-run "
        "every source, explore the interactive ownership graph and download the underlying "
        f"BODS data: <{url}>",
        "",
    ]


def _saved_block(saved: dict[str, Any] | None) -> list[str]:
    """Phase 218: a report rendered from a saved report says so first."""
    if not saved:
        return []
    t = saved_report_lines(saved)
    return [
        "## Saved report",
        "",
        t["clocks"],
        "",
        *_table(
            ["", ""],
            [
                ["Saved report", f"`{t['report_id']}`"],
                ["SHA-256", f"`{t['content_hash']}`"],
                ["Open it", f"<{t['report_url']}>"],
                ["Saved JSON", f"<{t['json_url']}>"],
                *([["Kept until", t["kept_until"]]] if t["kept_until"] else []),
            ],
        ),
        t["verify"],
        "",
    ]


def _claims_block(narrative: dict[str, Any], dispositions: dict[str, Any] | None) -> list[str]:
    """The per-claim record: claim text, citations, and the analyst's decision."""
    claims = narrative.get("claims") or []
    if not claims:
        return []
    packet = narrative.get("packet") or {}
    disp_by_claim: dict[str, dict[str, Any]] = {}
    for d in (dispositions or {}).get("dispositions") or []:
        if d.get("claim_id"):
            disp_by_claim[d["claim_id"]] = d

    lines: list[str] = ["### Claims and analyst dispositions", ""]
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
        lines += [f"**Analyst review:** {' · '.join(bits)}", ""]

    for c in claims:
        cites = _cite_labels(packet, list(c.get("fact_ids") or []))
        cite_txt = f" — *{', '.join(cites)}*" if cites else ""
        disp = disp_by_claim.get(c.get("id", ""))
        disp_txt = ""
        if disp:
            status = disp.get("status", "")
            label = _DISPOSITION_LABELS.get(status, status)
            decided = str(disp.get("decided_at") or "")[:10]
            disp_txt = f" **[{label}{f' · {decided}' if decided else ''}]**"
            if disp.get("comment"):
                disp_txt += f" — Analyst note: {disp['comment']}"
        lines.append(f"- {c.get('text', '')}{cite_txt}{disp_txt}")
    lines.append("")
    return lines


def _gaps_block(narrative: dict[str, Any]) -> list[str]:
    """"Not verified in this check" — always rendered when the packet has gaps.

    Built from the evidence packet directly (not the model's prose), so a
    narrative that failed to mention a gap cannot hide it from the record.
    """
    gaps = (narrative.get("packet") or {}).get("gaps") or []
    if not gaps:
        return []
    lines = [
        "### Not verified in this check",
        "",
        "The following could not be verified from the sources consulted. A clean summary "
        "does not imply these are resolved.",
        "",
    ]
    lines += [f"- {g.get('statement', '')}" for g in gaps]
    lines.append("")
    return lines


def _summary(
    narrative: dict[str, Any] | None,
    dispositions: dict[str, Any] | None = None,
) -> list[str]:
    if not narrative or not narrative.get("summary"):
        return []
    conf = narrative.get("overall_confidence", "low")
    cites = _summary_sources(narrative)
    model = narrative.get("model", "Claude")
    pv = narrative.get("prompt_version", "")
    run_id = narrative.get("run_id", "")
    generated_at = str(narrative.get("generated_at", ""))[:19]
    updated_at = str((dispositions or {}).get("updated_at") or "")[:19]
    # See html_report._summary: stated separately from the per-claim
    # dispositions because it is a weaker claim than accepting each of them.
    reviewed_at = str((dispositions or {}).get("reviewed_at") or "")[:19]
    reviewed = bool((dispositions or {}).get("reviewed"))
    # One line, so a stray newline in an old sheet cannot break the quote block.
    reviewer = " ".join(str((dispositions or {}).get("reviewer") or "").split())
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
    lines = [
        f"## Summary ({conf} confidence)",
        "",
        narrative["summary"],
        "",
    ]
    if cites:
        lines += [f"**Evidence:** {', '.join(cites)}", ""]
    lines += _claims_block(narrative, dispositions)
    lines += _gaps_block(narrative)
    lines += [
        "> AI-generated from OpenCheck’s data. Every statement is grounded in the cited "
        f"sources; nothing is added beyond what they state. Generated by {model} through Anthropic’s API"
        + (f" · prompt {pv}" if pv else "")
        + (f" · {' · '.join(run_bits)}" if run_bits else "")
        + ".",
        "",
    ]
    return lines


def _degraded_lines(report: dict[str, Any]) -> list[str]:
    """"Screening limitations" — mirrors the HTML report's block.

    Independent of the narrative: the limitation belongs to the lookup
    itself. ``_not_screened`` names the parties behind its counts.
    """
    from ..risk import DEGRADATION_REASON_LABELS, degraded_source_name

    degraded = report.get("degraded_sources") or []
    if not degraded:
        return []
    lines = [
        "### Screening limitations",
        "",
        "The following checks did not fully run for this report. The absence of "
        "their signals is not evidence of absence — an unscreened name is not a "
        "screened-and-clear name.",
        "",
    ]
    for d in degraded:
        # Phase 332: "OpenCheck" / "ICIJ Offshore Leaks", never the raw id.
        name = degraded_source_name(d)
        reason = DEGRADATION_REASON_LABELS.get(
            d.get("reason", ""), d.get("reason") or "an unknown failure"
        )
        affected = ", ".join(
            _signal_label(c) for c in d.get("affected_signals") or []
        )
        affected_note = f" Signals affected: {affected}." if affected else ""
        lines.append(
            f"- **{name}** — {d.get('detail') or ''} Reason: {reason}.{affected_note}"
        )
    lines.append("")
    return lines + _not_screened(report)


def _not_screened(report: dict[str, Any]) -> list[str]:
    """The text twin of ``html_report._not_screened``."""
    from .. import unread_parties as up

    rows = up.report_section(report)
    if not rows:
        return []
    out = [f"#### {up.HEADING}", ""]
    for r in rows:
        out += [f"**{r['label']}:** {_cell(r['text'])}.", ""]
    return out


def _signal_line(sig: dict[str, Any], reg: Any) -> str:
    conf = sig.get("confidence", "medium")
    src_name = _signal_source_name(sig, reg)
    label = _signal_label(sig.get("code", ""), sig)
    return f"- **{label}** ({conf}) — {sig.get('summary') or ''} — *{src_name}*"


def _risk(report: dict[str, Any]) -> list[str]:
    # Findings, name-only leads and context split by the one rule
    # (``opencheck.signal_tally``) — the counts the page and verdict give.
    risk_sigs, lead_sigs, context_sigs = split(report.get("risk_signals"))
    degraded_lines = _degraded_lines(report)
    lines = [
        "## Risk signals",
        "",
        "Risk signals are structural and jurisdictional indicators for further review, computed "
        "deterministically across the assembled statements. Structural signals follow the "
        "elements due-diligence standards use to judge ownership complexity — layering, "
        "arrangements, nominees, high-risk jurisdictions — without asserting that any "
        "regime's threshold is met. They are not determinations of wrongdoing.",
        "",
        tally_sentence(report),
        "",
    ]
    reg = _registry()
    if not risk_sigs:
        if degraded_lines:
            # A degraded screen must never read as "applied and returned
            # clear" — qualify the absence and append the limitations.
            lines += [
                "**No risk signals were raised** for this entity — but not every "
                "screening check fully ran, so this is not a complete clear. See "
                "the screening limitations below.",
                "",
            ]
        else:
            lines += [
                "**No risk signals were raised** for this entity. The checks below were applied "
                f"and returned clear: {_CHECKS_CLEAR}.{_LEADS_AFTER_CLEAR if lead_sigs else ''}",
                "",
            ]
    else:
        for sig in risk_sigs:
            lines.append(_signal_line(sig, reg))
        lines.append("")
    if lead_sigs:
        # One line per related party and code: five records sharing James J.
        # Murphy's name are one lead, as the verdict counts them.
        lines += ["### Possible name-only matches to review", "", _LEADS_NOTE, ""]
        for group in lead_groups(lead_sigs):
            label, sentence, sources = lead_line_parts(group, reg)
            conf = group["lead"].get("confidence", "low")
            lines.append(f"- **{label}** ({conf}) — {sentence} — *{sources}*")
        lines.append("")
    if context_sigs:
        # Context observations are not risk findings — mirror the results
        # page's separate "Structural context" section rather than letting
        # them read as adverse findings in the analyst's record.
        lines += ["### Structural context", "", _CONTEXT_NOTE, ""]
        for sig in context_sigs:
            lines.append(_signal_line(sig, reg))
        lines.append("")
    return lines + degraded_lines


def _sources_found(report: dict[str, Any]) -> list[str]:
    reg = _registry()
    by_src: dict[str, list[dict[str, Any]]] = {}
    for h in report.get("hits") or []:
        if h.get("is_stub"):
            continue
        by_src.setdefault(h.get("source_id", ""), []).append(h)
    cov = report_coverage(report)
    if not by_src and not cov["applicable"]:
        return []
    lines = ["## What each source found", ""]
    # Phase 241 — the text twin of ``html_report._coverage_paras``.
    if cov["applicable"]:
        def names(ids: list[str]) -> str:
            return ", ".join(reg[i].info.name if i in reg else i for i in ids)

        lines += [f"{coverage_sentence(cov)}.", ""]
        if cov["no_record_ids"]:
            lines += [f"**Answered with no record:** {names(cov['no_record_ids'])}.", ""]
        if cov["failed_ids"]:
            lines += [f"**Did not answer:** {names(cov['failed_ids'])}.", ""]
    for sid, hits in by_src.items():
        adapter = reg.get(sid)
        if adapter is None:
            continue
        info = adapter.info
        lines += [f"### {info.name} ({info.license})", ""]
        lines += [f"- {h.get('summary') or h.get('name') or ''}" for h in hits]
        docs = [d for h in hits for d in h.get("documents") or [] if d.get("url")]
        if docs:
            lines += ["", "The register's own documents (linked, not read by OpenCheck):", ""]
            lines += [
                f"- [{ui_dates_in(d.get('title')) or 'Document'}]({d['url']})"
                + (f" — {ui_date(d['date'])}" if d.get("date") else "")
                for d in docs
            ]
        lines.append("")
    return lines


def _knowability(report: dict[str, Any]) -> list[str]:
    """Phase 226 — the text twin of ``html_report._knowability``: read from the
    frozen payloads, never re-rendered, empty for older payloads."""
    ks = report_statements(report)
    subject, chain = ks["subject"], ks["chain"]
    if subject is None and not chain:
        return []
    lines = [f"## {CHAIN_HEADING}", ""]
    for st in ([subject] if subject else []) + chain:
        badge = (
            f"checked {ui_date(st['last_verified'])}" if st.get("last_verified")
            else ("no register notes held" if st.get("stated_absence") else "unverified draft")
        )
        lines += [
            f"**{st.get('name') or st.get('code') or ''}** ({badge}) — "
            f"{CHAIN_ROW_LABEL} {st.get('sentence') or ''}",
            "",
        ]
    as_of = f" as of {ui_date(ks['as_of'])}" if ks.get("as_of") else ""
    code = (subject or {}).get("code") or (chain[0].get("code") if chain else None)
    lines += [
        f"_{CHAIN_NOTE}. They are the facts OpenCheck held{as_of}. An owner absent from this "
        f"report is read against them. {BY_COUNTRY_LEAD} "
        f"[{BY_COUNTRY_LINK}]({by_country_url(code)})._",
        "",
    ]
    return lines


def _ownership_answer(report: dict[str, Any]) -> list[str]:
    """The text twin of ``html_report._ownership_answer``."""
    from .. import ownership_answer as oa

    section = oa.report_section(report.get("ownership_answer"))
    if section is None:
        return []
    out = [f"## {oa.REPORT_HEADING}", "", f"**{_cell(section['sentence'])}**", ""]
    if section["rows"]:
        out.append("| " + " | ".join(oa.REPORT_COLUMNS) + " |")
        out.append("|" + " --- |" * len(oa.REPORT_COLUMNS))
        out += ["| " + " | ".join(_cell(c) for c in row) + " |" for row in section["rows"]]
        out.append("")
    for text in (section["source"], *section["notes"], section["reach"]):
        if text:
            out += [_cell(text), ""]
    return out


def _amlr_answer(report: dict[str, Any]) -> list[str]:
    """The text twin of ``html_report._amlr_answer``."""
    from .. import amlr_answer as aa

    note = aa.contract_note(report)
    section = aa.report_section(report.get("ownership_answer"))
    if section is None:
        return [f"## {aa.CONTRACT_HEADING}", "", _cell(note), ""] if note else []
    out = [f"## {section['heading']}", "", f"**{_cell(section['sentence'])}**", ""]
    for g in section["groups"]:
        out += [f"### {_cell(g['title'])}", ""]
        if g["rows"]:
            out += [*(f"- {_cell(r)}" for r in g["rows"]), ""]
        if g["note"]:
            out += [_cell(g["note"]), ""]
    return [*out, _cell(section["note"]), ""]


def _owner_comparison(report: dict[str, Any]) -> list[str]:
    """The text twin of ``html_report._owner_comparison``."""
    from .. import owner_comparison as oc

    section = oc.report_section((report.get("ownership_answer") or {}).get("comparison"))
    if section is None:
        return []

    out = [f"## {oc.REPORT_HEADING}", "", oc.REPORT_TABLE_CAPTION]
    out += _table(list(section["columns"]), [list(r) for r in section["rows"]])
    for text in section["notes"]:
        out += [_cell(text), ""]
    if section["records"]:
        out += [oc.REPORT_RECORDS_CAPTION, *_table(list(oc.REPORT_RECORD_COLUMNS), [
            [f"[{r['source']}]({r['url']})" if r["url"] else r["source"], r["says"], r["since"], r["dated"]]
            for r in section["records"]
        ])]
    return out


def _ownership_paths(report: dict[str, Any]) -> list[str]:
    """The text twin of ``html_report._ownership_paths``."""
    from .. import ownership_paths as op

    section = op.report_section((report.get("ownership_answer") or {}).get("paths"))
    if section is None:
        return []
    out = [f"## {op.HEADING}", "", _cell(section["heading"]) + ".", ""]
    for path in section["paths"]:
        out += [f"### {_cell(path['top'])}", ""]
        out += [f"{n}. {_cell(line)}" for n, line in enumerate(path["lines"], start=1)]
        out.append("")
        for text in path["notes"]:
            out += [_cell(text), ""]
    for text in section["notes"]:
        out += [_cell(text), ""]
    return out


def _integrated_ownership(report: dict[str, Any]) -> list[str]:
    """Phase 339 — the text twin of ``html_report._integrated_ownership``."""
    from .. import integrated_ownership as io

    raw = report.get("integrated_ownership")
    rows = io.report_rows(
        raw if isinstance(raw, dict) else None, LatinNames.for_run(report.get("bods") or []).show
    )
    if not rows:
        return []
    lines = [f"## {io.REPORT_HEADING}", ""]
    lines.append("| " + " | ".join(io.REPORT_COLUMNS) + " |")
    lines.append("|" + "---|" * len(io.REPORT_COLUMNS))
    # The undated mark is an asterisk: escaped, so no reader takes it for
    # emphasis or, opening the note, for a list bullet.
    star = io.UNDATED_MARK
    escaped = "\\" + star
    lines += [
        "| " + " | ".join(_cell(c).replace(star, escaped) for c in row) + " |"
        for row in rows
    ]
    lines.append("")
    for t in io.report_footer(raw):
        lines += ["_" + t.replace(star, escaped) + "_", ""]
    return lines


def _chain_entities(report: dict[str, Any]) -> list[str]:
    """The text twin of ``html_report._chain_entities``: one row per holding,
    the entity's own cells repeated, since a Markdown table has no spans."""
    from .. import chain_entities as ce

    rows = ce.for_report(report)
    if not rows:
        return []
    table = [
        [entity.replace("\n", "; "), *facts, *cells]
        for (entity, *facts), holdings in ce.report_groups(rows)
        for cells in holdings
    ]
    lines = [f"## {ce.REPORT_HEADING}", "", *_table(list(ce.REPORT_COLUMNS), table)]
    if lines[-1]:
        lines.append("")
    as_of = (report.get("integrated_ownership") or {}).get("as_of")
    for t in ce.report_footer(rows, as_of):
        lines += [f"_{t}_", ""]
    return lines


def _disclosure(report: dict[str, Any]) -> list[str]:
    """The text twin of ``html_report._disclosure``."""
    from .. import disclosure as ds

    raw = report.get("disclosure_status")
    payload = raw if isinstance(raw, dict) else None
    rows = ds.report_table(payload)
    if not rows:
        return []
    lines = [f"## {ds.REPORT_HEADING}", ""]
    lines.append("| " + " | ".join(ds.REPORT_COLUMNS) + " |")
    lines.append("|" + "---|" * len(ds.REPORT_COLUMNS))
    lines += ["| " + " | ".join(_cell(c) for c in row) + " |" for row in rows]
    lines.append("")
    for t in ds.report_footer(payload):
        lines += [f"_{t}_", ""]
    return lines


def _sanctions_ownership(report: dict[str, Any]) -> list[str]:
    """Phase 342 — the text twin of ``html_report._sanctions_ownership``."""
    from .. import sanctions_ownership as so

    sig = so.signal_of(report.get("risk_signals"))
    rows = so.report_rows(sig)
    if not rows:
        return []
    lines = [f"## {so.REPORT_HEADING}", ""]
    lines.append("| " + " | ".join(so.REPORT_COLUMNS) + " |")
    lines.append("|" + "---|" * len(so.REPORT_COLUMNS))
    lines += ["| " + " | ".join(_cell(c) for c in row) + " |" for row in rows]
    lines.append("")
    for t in so.report_footer(sig):
        lines += [f"_{t}_", ""]
    return lines


def _form13f(report: dict[str, Any]) -> list[str]:
    """Phase 334 — the text twin of ``html_report._form13f``: institutional
    shareholders from Form 13F, from the frozen payload; not ownership."""
    from .. import form13f as f13

    raw = report.get("form13f")
    if not isinstance(raw, dict):
        return []
    lines = [f"## {f13.REPORT_HEADING}", "", raw.get("disclaimer") or f13.DISCLAIMER, ""]
    if raw.get("line"):
        lines += [raw["line"], ""]
    for sec in raw.get("securities") or []:
        lines += [f"**{f13.security_heading(sec)}**"]
        lines += _table(list(f13.REPORT_COLUMNS), [list(r) for r in f13.report_rows(sec)])
        lines += [f"_{t}_" for t in f13.security_footer(sec)] + [""]
    notes = [raw.get("not_listed_note"), *(raw.get("notes") or []),
             f"{raw.get('attribution') or f13.ATTRIBUTION} {raw.get('caveat') or f13.CAVEAT}"]
    lines += [f"_{n}_" for n in notes if n] + [""]
    return lines


def _relationships(report: dict[str, Any]) -> list[str]:
    """Per-source relationship tables — the text equivalent of the PDF diagrams."""
    bods = report.get("bods") or []
    # Keyed by statementId *and* recordId — a v0.4 relationship references the
    # latter, and a publisher's own statements (MEIP) do not share the two.
    by_id = {
        **{s.get("statementId"): s for s in bods if s.get("statementId")},
        **statement_index(bods),
    }
    order: list[str] = []
    for s in bods:
        name = (s.get("source") or {}).get("description") or "OpenCheck source"
        if name not in order:
            order.append(name)
    if not order:
        return []
    lines = [
        "## Ownership & control structure",
        "",
        "Each source’s findings are listed as an ownership-and-control table — the interested "
        "party, the interest they hold, and the subject it is held in.",
        "",
    ]
    rendered = 0
    for name in order:
        rels = [
            s for s in bods
            if s.get("recordType") == "relationship"
            and ((s.get("source") or {}).get("description") or "OpenCheck source") == name
        ]
        has_entity = any(
            s.get("recordType") == "entity"
            and ((s.get("source") or {}).get("description") or "OpenCheck source") == name
            for s in bods
        )
        if not rels and not has_entity:
            continue
        diagram = source_diagram(rels, by_id, source_name=name)
        rendered += 1
        lines += [f"### {name}", ""]
        if diagram.rows:
            lines += _table(
                ["Interested party", "Interest", "Subject"],
                [[p, i, s] for p, i, s in diagram.rows],
            )
        else:
            lines += ["No ownership or control relationships reported; entity record only.", ""]
    return lines if rendered else []


def _licensing(report: dict[str, Any], saved: dict[str, Any] | None = None) -> list[str]:
    reg = _registry()
    contributing, headline, _color = _assessment(report, saved)
    rows = []
    for sid in contributing:
        adapter = reg.get(sid)
        if adapter is None:
            continue
        info = adapter.info
        rows.append([info.name, info.license, info.attribution])
    lines = [
        "## Licensing & attribution",
        "",
        "This report is assembled from open data. Combined commercial-use assessment: "
        f"**{headline}**" + (" (as assessed when the report was saved)" if saved else ""),
        "",
    ]
    notices = [n.get("notice", "") for n in (report.get("license_notices") or []) if n.get("notice")]
    if notices:
        lines += [f"- {n}" for n in notices]
        lines.append("")
    lines += _table(["Source", "Licence", "Attribution"], rows)
    lines += [
        "Ownership data structured to the "
        "[Beneficial Ownership Data Standard (BODS) v0.4]"
        "(https://standard.openownership.org/en/0.4.0/). "
        + _generated_line(saved),
        "",
    ]
    return lines


def _about_check(report: dict[str, Any], saved: dict[str, Any] | None = None) -> list[str]:
    """The text twin of ``html_report._about_check``."""
    rows = [check_record.row_words(r) for r in check_record.source_rows(report, saved=saved)]
    lines = [
        f"## {check_record.HEADING}",
        "",
        *[f"- **{label}:** {value}" for label, value in check_record.facts(report, saved)],
        "",
    ]
    if rows:
        lines += [
            check_record.CAPTION,
            *_table(
                ["Source", "Result", "Time retrieved", "Link", "Licence"],
                [
                    [
                        r["name"], r["result"], r["retrieved"],
                        f"{r['link_kind']}: <{r['link']}>" if r["link"] else "None held",
                        r["license"],
                    ]
                    for r in rows
                ],
            ),
        ]
    for sentence in check_record.not_included(report):
        lines += [sentence, ""]
    return [*lines, check_record.keep_line(saved), ""]


def _review_page(narrative: dict[str, Any] | None, saved: dict[str, Any] | None) -> list[str]:
    """The text twin of ``html_report._review_page``."""
    lines = [f"## {review_page.HEADING}", ""]
    for text in review_page.sentences(narrative=narrative, saved=saved):
        lines += [text, ""]
    for label, hint, _ in review_page.FIELDS:
        lines += [f"**{label}**", *([hint] if hint else []), "", "_" * 24, ""]
    return lines


# ---- assembly ---------------------------------------------------------------


def build_report_markdown(
    report: dict[str, Any],
    *,
    narrative: dict[str, Any] | None = None,
    dispositions: dict[str, Any] | None = None,
    saved: dict[str, Any] | None = None,
    review: bool = False,
) -> str:
    """Assemble the full report as portable Markdown for a lookup result.
    ``saved`` as in ``build_report_html`` (Phase 218)."""
    bods = report.get("bods") or []
    subject = _subject_entity(bods, subject_id(report))
    sections: list[str] = []
    sections += _cover(report, subject, saved=bool(saved))
    sections += _saved_block(saved)
    sections += _ownership_answer(report)
    sections += _owner_comparison(report)
    sections += _amlr_answer(report)
    sections += _ownership_paths(report)
    sections += _identifiers(report, subject)
    sections += _live_check(live_query(report), saved)
    sections += _summary(narrative, dispositions)
    sections += _risk(report)
    sections += _sources_found(report)
    sections += _disclosure(report)
    sections += _knowability(report)
    sections += _chain_entities(report)
    sections += _integrated_ownership(report)
    sections += _sanctions_ownership(report)
    sections += _form13f(report)
    sections += _relationships(report)
    sections += _about_check(report, saved)
    sections += _licensing(report, saved)
    sections += [
        "---",
        "",
        "OpenCheck aggregates open corporate and beneficial ownership data and maps it to "
        "BODS v0.4. It is an information tool, not a substitute for regulated due diligence. "
        "Always confirm findings against the primary registers before relying on them. "
        "Not legal or financial advice — verify against primary sources.",
        "",
    ]
    if review:
        sections += _review_page(narrative, saved)
    return "\n".join(sections)


def _site_name() -> str:
    from ..instance import name

    return name()
