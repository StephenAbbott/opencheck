#!/usr/bin/env python3
"""Build the illustrations on the /features page.

These are **not screenshots**. Each one is a cropped mock of the real
component, drawn here from the shipped design tokens (the same values as
``frontend/tailwind.config.js``) and rendered HTML -> PNG. Two reasons:

* the page and its pictures cannot end up in two different colour systems,
  which is what happens when marketing art is captured once and the component
  is restyled afterwards; and
* a component redesign does not silently date the page — it dates this file,
  which is a diff someone can see.

**The artwork states per-lookup facts only, never a registry total.** The
first cut said "38 / 40 sources answered" and "2 of 40 sources could not be
reached", and was wrong within two days when ``eiti_assessment`` took the
registry to 41 — the same drift ``lib/features.ts`` avoids by taking the count
from ``/sources``, except a picture has no prop to take it from. So: "38
sources answered", "2 sources could not be reached", and no denominator
anywhere. See the ``opencheck-source-count-refs`` rule: prefer reading the
count to stating it, and where you cannot read it, do not state it.

Usage (needs ``playwright`` and ``pillow``, and a network path to Google
Fonts for Bitter / DM Sans / DM Mono)::

    python3 backend/scripts/build_feature_images.py --out frontend/public/features

Output: 1,648px wide PNGs, quantised to 200 colours, 54-123 KB each
(the range grew with the taller two-band vignettes: subsidiaries, history).
"""

import argparse
import pathlib
import tempfile


OUT = pathlib.Path(__file__).resolve().parents[2] / "frontend" / "public" / "features"
W, H = 1030, 560

NAVY="#191d23"; BLUE="#3d30d4"; MUTED="#696969"; RULE="#e5e5e5"; BG="#f3f3f5"
SOFT="#eef1fb"; SOFTB="#cfd6f5"; MARKNAVY="#0d1b3e"; LINE="#93c5fd"
OKBG="#ecfdf5"; OKBD="#a7f3d0"; OKTX="#047857"
WARNBG="#fffbeb"; WARNBD="#fcd34d"; WARNTX="#92400e"
INFOBG="#f0f9ff"; INFOBD="#bae6fd"; INFOTX="#0369a1"
GO="#3b82f6"; GOT="#1d4ed8"; GOTINT="#eff6ff"; GOTB="#bfdbfe"
GC="#e65100"; GCT="#9a3412"; GR="#7c3aed"; GRT="#6d28d9"; GRTINT="#f5f3ff"
HEAD="Bitter, Georgia, serif"; BODY="'DM Sans', system-ui, sans-serif"
MONO="'DM Mono', ui-monospace, monospace"
FONTS=('<link rel="stylesheet" href="https://fonts.googleapis.com/css2?'
       'family=Bitter:wght@400;700&family=DM+Sans:wght@400;500;700&'
       'family=DM+Mono:wght@400;500&display=swap">')

def chip(text, bg, bd, tx, glyph=""):
    g = (f'<span style="font-size:11px;line-height:1">{glyph}</span>' if glyph else "")
    return (f'<span style="display:inline-flex;align-items:center;gap:5px;background:{bg};'
            f'border:1px solid {bd};color:{tx};border-radius:999px;padding:3px 10px;'
            f'font-family:{BODY};font-size:11.5px;font-weight:500;white-space:nowrap">{g}{text}</span>')

def label(t, mb=10):
    return (f'<p style="font-family:{BODY};font-size:10.5px;font-weight:700;text-transform:uppercase;'
            f'letter-spacing:0.12em;color:{MUTED};margin:0 0 {mb}px">{t}</p>')

def card(inner, pad=18, extra=""):
    return (f'<div style="background:#fff;border:1px solid {RULE};border-radius:10px;'
            f'padding:{pad}px;{extra}">{inner}</div>')

def page(inner, pad=28, bg=BG):
    return f"""<!doctype html><html><head><meta charset="utf-8">{FONTS}
<style>*{{box-sizing:border-box}}body{{margin:0;background:{bg};width:{W}px}}</style>
</head><body><div style="padding:{pad}px">{inner}</div></body></html>"""

TICK = ('<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="#047857" stroke-width="3" '
        'stroke-linecap="round" stroke-linejoin="round"><path d="M20 6 9 17l-5-5"/></svg>')

# ------------------------------------------------------------------ 1 QuickCheck
def quickcheck():
    subject = card(
        f'<div style="display:flex;justify-content:space-between;align-items:flex-start;gap:20px">'
        f'<div><h2 style="font-family:{HEAD};font-weight:700;font-size:24px;color:{NAVY};margin:0 0 6px">BP P.L.C.</h2>'
        f'<div style="display:flex;align-items:center;gap:10px">'
        f'<span style="font-family:{MONO};font-size:12px;color:{MUTED}">213800LH1BZH3DI6G760</span>'
        f'{chip("United Kingdom", "#fff", RULE, MUTED)}{chip("Active on the register", OKBG, OKBD, OKTX, "●")}'
        f'</div></div>'
        f'<div style="text-align:right;flex:0 0 auto">'
        f'<div style="font-family:{HEAD};font-weight:700;font-size:26px;color:{NAVY};line-height:1">38</div>'
        f'<div style="font-family:{BODY};font-size:11px;color:{MUTED};margin-top:2px">sources answered</div>'
        f'</div></div>', 20)
    verdict = (f'<div style="background:{GOTINT};border:1px solid {GOTB};border-radius:10px;padding:14px 18px;'
               f'font-family:{BODY};font-size:14px;line-height:1.6;color:{NAVY}">'
               f'One risk finding and one piece of structural context. '
               f'<span style="color:{MUTED}">2 sources could not be reached, so this is not a complete screen.</span></div>')
    chips = (f'<div style="display:flex;gap:8px;flex-wrap:wrap">'
             + chip("Offshore leaks ◐", "#fef3c7", "#fde68a", "#92400e")
             + chip("Non-EU jurisdiction ●", "#fff7ed", "#fed7aa", "#c2410c")
             + chip("Trust or arrangement ○", "#eef2ff", "#c7d2fe", "#4338ca") + '</div>')
    def src(name, meta, state):
        if state == "run":
            right = (f'<span style="display:inline-flex;align-items:center;gap:6px;font-family:{BODY};'
                     f'font-size:11.5px;color:{BLUE}">'
                     f'<span style="width:9px;height:9px;border-radius:50%;border:2px solid {SOFTB};'
                     f'border-top-color:{BLUE};display:inline-block"></span>Checking…</span>')
        else:
            right = TICK
        return card(f'<div style="display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:6px">'
                    f'<span style="font-family:{BODY};font-size:13.5px;font-weight:700;color:{NAVY}">{name}</span>{right}</div>'
                    f'<p style="font-family:{BODY};font-size:12px;line-height:1.55;color:{MUTED};margin:0">{meta}</p>', 14)
    grid = (f'<div style="display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px">'
            + src("GLEIF", "Registered in GB as 00102498, consolidated by no parent — a reporting exception is filed.", "ok")
            + src("OpenSanctions", "Not listed on any of the sanctions and PEP datasets checked.", "ok")
            + src("Companies House", "Reading officers and persons with significant control…", "run") + '</div>')
    return page(f'{subject}<div style="height:12px"></div>{verdict}<div style="height:14px"></div>'
                f'{label("Risk signals")}{chips}<div style="height:16px"></div>'
                f'{label("Sources")}{grid}')

# ------------------------------------------------------------------ 2 FullCheck
def node(x, y, r, fill, stroke, glyph="", flag=None, badge=None, badge_col=None):
    s = (f'<circle cx="{x}" cy="{y}" r="{r}" fill="{fill}" stroke="{stroke}" stroke-width="2.5"/>')
    if glyph:
        s += (f'<g transform="translate({x} {y}) scale({r/17}) translate(-12 -12)" fill="none" '
              f'stroke="{stroke}" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round">{glyph}</g>')
    if flag:
        fx, fy = x + r*0.707, y - r*0.707
        s += (f'<rect x="{fx-11}" y="{fy-7}" width="22" height="14" rx="2.5" fill="#fff" stroke="{RULE}"/>'
              f'<text x="{fx}" y="{fy+4}" text-anchor="middle" font-family="{BODY}" font-size="9" '
              f'font-weight="700" fill="{MUTED}">{flag}</text>')
    if badge:
        bx, by = x - r*0.707, y - r*0.707
        wpx = 7.2*len(badge) + 18
        s += (f'<rect x="{bx-wpx}" y="{by-11}" width="{wpx}" height="21" rx="10.5" fill="{badge_col[0]}" '
              f'stroke="{badge_col[1]}"/>'
              f'<text x="{bx-wpx/2}" y="{by+3.5}" text-anchor="middle" font-family="{BODY}" font-size="10.5" '
              f'font-weight="700" fill="{badge_col[2]}">{badge}</text>')
    return s

ORG = '<path d="M5 21V5h9v16M14 10h5v11M8 9h3M8 13h3M8 17h3M17 14h0M17 18h0"/>'
PER = '<circle cx="12" cy="8" r="3.4"/><path d="M5 20c.8-3.5 3.6-5.5 7-5.5s6.2 2 7 5.5"/>'

def edge(x1,y1,x2,y2,col,dash=None,lab=None,labcol=None):
    d = f' stroke-dasharray="{dash}"' if dash else ""
    s = f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{col}" stroke-width="2.2"{d} marker-end="url(#ar)"/>'
    if lab:
        mx,my=(x1+x2)/2,(y1+y2)/2
        w=6.6*len(lab)+14
        s += (f'<rect x="{mx-w/2}" y="{my-10}" width="{w}" height="19" rx="4" fill="#fff" stroke="{RULE}"/>'
              f'<text x="{mx}" y="{my+3.5}" text-anchor="middle" font-family="{BODY}" font-size="10.5" '
              f'font-weight="500" fill="{labcol}">{lab}</text>')
    return s

def chipsvg(x, y, lab, col):
    w = 6.6 * len(lab) + 16
    return (f'<rect x="{x - w / 2}" y="{y - 10}" width="{w}" height="19" rx="4" fill="#fff" stroke="{RULE}"/>'
            f'<text x="{x}" y="{y + 3.5}" text-anchor="middle" font-family="{BODY}" font-size="10.5" '
            f'font-weight="500" fill="{col}">{lab}</text>')

STATE = '<path d="M4 20h16M6 20V9l6-4 6 4v11M10 20v-5h4v5"/>'

def txt(x, y, t, size=11.5, col=MUTED, anchor="middle", weight="400", fam=None):
    return (f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-family="{fam or BODY}" '
            f'font-size="{size}" font-weight="{weight}" fill="{col}">{t}</text>')

def fullcheck():
    E = lambda *a, **k: edge(*a, **k)
    svg = (f'<svg width="100%" height="414" viewBox="0 0 966 414">'
           f'<defs><marker id="ar" viewBox="0 0 10 10" refX="9" refY="5" markerUnits="strokeWidth" '
           f'markerWidth="7" markerHeight="5" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" fill="#666"/></marker></defs>'
           + E(250, 84, 250, 174, GO, None, "owns 100%", GOT)
           + E(250, 222, 250, 308, GO, None, "owns 63%", GOT)
           + E(676, 76, 286, 318, GC, "6 4", None, None)
           + E(678, 208, 284, 332, GR, "2 4", None, None)
           + chipsvg(537, 162, "controls", GCT) + chipsvg(538, 252, "director", GRT)
           + node(250, 58, 24, "#fff", GO, ORG, "AE", "Sanctions control", ("#ffe4e6", "#fda4af", "#9f1239"))
           + node(250, 198, 24, "#fff", GO, ORG, "NL")
           + node(250, 336, 28, GOTINT, BLUE, ORG, "GB")
           + node(700, 58, 24, "#fff", GC, ORG, "KY")
           + node(700, 198, 22, "#fff", GR, PER, None, "PEP", ("#f5f3ff", "#ddd6fe", "#6d28d9"))
           + txt(288, 54, "Abu Dhabi National Energy Co.", 12, NAVY, "start", "500")
           + txt(288, 70, "the ultimate parent", 10.5, MUTED, "start")
           + txt(288, 194, "TAQA Bratani Holdings B.V.", 12, NAVY, "start", "500")
           + txt(288, 210, "intermediate holding company", 10.5, MUTED, "start")
           + txt(738, 54, "Intermediate holding co.", 12, NAVY, "start", "500")
           + txt(738, 70, "Cayman Islands", 10.5, MUTED, "start")
           + txt(730, 194, "Named director", 12, NAVY, "start", "500")
           + txt(730, 210, "a natural person", 10.5, MUTED, "start")
           + txt(250, 384, "TAQA BRATANI LIMITED", 12.5, NAVY, "middle", "700")
           + txt(250, 401, "the subject", 10.5, MUTED, "middle", "400", MONO)
           + '</svg>')
    def _leg(t, c, d):
        da = ' stroke-dasharray="' + d + '"' if d else ""
        return (f'<span style="display:inline-flex;align-items:center;gap:7px;font-family:{BODY};'
                f'font-size:11.5px;color:{MUTED}">'
                f'<svg width="26" height="8"><line x1="0" y1="4" x2="26" y2="4" stroke="{c}" '
                f'stroke-width="2.4"{da}/></svg>{t}</span>')
    leg = "".join(_leg(t, c, d) for t, c, d in
                  [("Ownership", GO, None), ("Control", GC, "6 4"), ("Role", GR, "2 4")])
    return page(card(f'<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:2px">'
                     f'{label("Ownership and control network", 0)}'
                     f'<div style="display:flex;gap:16px">{leg}</div></div>{svg}', 18))

# ------------------------------------------------------------------ 3 BackgroundCheck
def backgroundcheck():
    def person(name, role, conf, conf_lab, signals, note):
        cc = {"high": ("#ecfdf5", "#a7f3d0", "#047857"), "med": ("#fffbeb", WARNBD, WARNTX),
              "none": ("#f3f3f5", RULE, MUTED)}[conf]
        sig = "".join(signals)
        return (f'<div style="display:flex;align-items:flex-start;gap:14px;padding:14px 0;'
                f'border-bottom:1px solid {RULE}">'
                f'<div style="width:36px;height:36px;border-radius:50%;background:{GRTINT};border:1.5px solid {GR};'
                f'display:flex;align-items:center;justify-content:center;flex:0 0 auto">'
                f'<svg width="19" height="19" viewBox="0 0 24 24" fill="none" stroke="{GRT}" stroke-width="1.9" '
                f'stroke-linecap="round"><circle cx="12" cy="8" r="3.4"/>'
                f'<path d="M5 20c.8-3.5 3.6-5.5 7-5.5s6.2 2 7 5.5"/></svg></div>'
                f'<div style="flex:1 1 0;min-width:0">'
                f'<div style="display:flex;align-items:center;gap:9px;flex-wrap:wrap;margin-bottom:4px">'
                f'<span style="font-family:{BODY};font-size:14px;font-weight:700;color:{NAVY}">{name}</span>'
                f'{chip(conf_lab, cc[0], cc[1], cc[2])}{sig}</div>'
                f'<p style="font-family:{BODY};font-size:12px;line-height:1.55;color:{MUTED};margin:0">'
                f'{role} · {note}</p></div></div>')
    rows = (person("Mads Nipper", "Director, appointed 2021", "med",
                   "Possible match · 0.91", [chip("Politically exposed ◐", "#f5f3ff", "#ddd6fe", "#6d28d9")],
                   "matched on name and birth year in OpenSanctions")
            + person("Henriette Hallberg Thygesen", "Director, appointed 2023", "high",
                     "No match · checked", [], "checked against OpenSanctions, ICIJ and OpenAleph — nothing returned")
            + person("Lene Skole-Sørensen", "Person with significant control", "none",
                     "Not screened", [chip("1 source unavailable", WARNBG, WARNBD, WARNTX, "⚠")],
                     "OpenSanctions could not be reached, so this person has not been screened"))
    return page(f'{label("People named in the records")}'
                + card(rows + f'<p style="font-family:{BODY};font-size:12px;line-height:1.6;color:{MUTED};'
                       f'margin:14px 0 0">A name match is not an identity claim. Every row says which sources '
                       f'answered, and a person no source could answer for is reported as unscreened — never as clear.</p>', 20))

# ------------------------------------------------------------------ 4 Batch
def batch():
    paste = card(
        f'{label("Paste LEIs")}'
        f'<div style="border:1px solid {SOFTB};border-radius:10px;background:{BG};padding:12px 14px;'
        f'font-family:{MONO};font-size:12px;line-height:1.9;color:{NAVY}">'
        f'213800LH1BZH3DI6G760<br>529900RWC8ZYB066JF16<br>335800TYLGG93MM7PR89<br>'
        f'<span style="color:{MUTED}">W9NG6WMZIYEU8VEDOG48</span></div>'
        f'<p style="font-family:{BODY};font-size:11.5px;color:{MUTED};margin:9px 0 0;line-height:1.6">'
        f'4 valid LEIs · 1 duplicate removed · up to 20 per batch<br>About 3 minutes — OpenCheck queues behind '
        f'GLEIF rather than tripping its rate limit.</p>'
        f'<div style="margin-top:12px;display:flex;gap:8px">'
        f'<span style="display:inline-flex;align-items:center;background:{BLUE};color:#fff;border-radius:10px;'
        f'padding:0 16px;height:40px;font-family:{BODY};font-size:13px;font-weight:700">Screen 4 companies</span>'
        f'<span style="display:inline-flex;align-items:center;background:#fff;border:1px solid {SOFTB};color:{BLUE};'
        f'border-radius:10px;padding:0 14px;height:40px;font-family:{BODY};font-size:13px;font-weight:500">Download CSV</span>'
        f'</div>', 18)
    def row(nm, lei, status, sbg, sbd, stx, verdict, risk, tint=False):
        return (f'<tr style="background:{WARNBG if tint else "#fff"}">'
                f'<td style="padding:10px 12px;border-bottom:1px solid {RULE};font-family:{BODY};font-size:12.5px;'
                f'font-weight:700;color:{NAVY};white-space:nowrap">{nm}<br>'
                f'<span style="font-family:{MONO};font-size:10px;font-weight:400;color:{MUTED}">{lei}</span></td>'
                f'<td style="padding:10px 12px;border-bottom:1px solid {RULE}">{chip(status, sbg, sbd, stx)}</td>'
                f'<td style="padding:10px 12px;border-bottom:1px solid {RULE};font-family:{BODY};font-size:12px;'
                f'color:{MUTED};line-height:1.5">{verdict}</td>'
                f'<td style="padding:10px 12px;border-bottom:1px solid {RULE};text-align:right">{risk}</td></tr>')
    table = card(
        f'<table style="width:100%;border-collapse:collapse">'
        f'<tr>' + "".join(
            f'<th style="text-align:{a};padding:0 12px 9px;font-family:{BODY};font-size:10px;font-weight:700;'
            f'text-transform:uppercase;letter-spacing:0.1em;color:{MUTED};border-bottom:1px solid {RULE}">{t}</th>'
            for t, a in [("Company", "left"), ("Register", "left"), ("Verdict", "left"), ("Findings", "right")]) + '</tr>'
        + row("TAQA BRATANI LIMITED", "213800E11LI1SCET…", "Not fully checked", WARNBG, WARNBD, WARNTX,
              "3 sources unavailable — sorted first, never rendered as clean.",
              chip("2 risk", "#ffe4e6", "#fda4af", "#9f1239"), tint=True)
        + row("BP P.L.C.", "213800LH1BZH3DI…", "Active", OKBG, OKBD, OKTX,
              "One risk finding, one piece of structural context.", chip("1 risk", "#fef3c7", "#fde68a", "#92400e"))
        + row("ØRSTED A/S", "W9NG6WMZIYEU8VE…", "Active", OKBG, OKBD, OKTX,
              "No risk findings from the 38 sources that answered.", chip("None", "#f3f3f5", RULE, MUTED))
        + '</table>', 16)
    return page(f'<div style="display:grid;grid-template-columns:352px 1fr;gap:16px;align-items:start">'
                f'{paste}{table}</div>')

# ------------------------------------------------------------------ 5 Time Machine
def history():
    """The History tab (Phase 190): the coverage sentence over every register
    that keeps a change log, then the merged timeline itself.

    Every number and value here is GSK PLC's real answer from `/history` —
    10 notable changes across two registers, 3 of them recorded by both, and
    1,121 administrative filings underneath. The four rows are chosen to show
    the three states the tab distinguishes: two changes both registers
    recorded, one only GLEIF did (a case-only rename it noticed rather than a
    filing, dated `as recorded` for exactly that reason), and one only
    Companies House filed.
    """
    AMBER = "#b45309"  # oo.graph.same — the History accent
    TEAL = "#0d9488"
    def ev(col, date, basis, title, detail, src, last=False):
        rail = ("" if last else
                f'<div style="position:absolute;left:5.5px;top:17px;bottom:-18px;width:1.5px;background:{RULE}"></div>')
        det = (f'<p style="font-family:{MONO};font-size:11.5px;line-height:1.5;color:{MUTED};margin:0 0 6px">{detail}</p>'
               if detail else '<div style="height:4px"></div>')
        return (f'<div style="display:flex;gap:16px;padding-bottom:18px;position:relative">'
                f'<div style="flex:0 0 92px;text-align:right;padding-top:1px">'
                f'<div style="font-family:{MONO};font-size:12px;color:{NAVY};font-weight:500">{date}</div>'
                f'<div style="font-family:{BODY};font-size:10px;color:{MUTED}">{basis}</div></div>'
                f'<div style="flex:0 0 14px;position:relative">'
                f'<div style="width:12px;height:12px;border-radius:50%;background:{col};margin-top:3px"></div>'
                f'{rail}</div>'
                f'<div style="flex:1 1 0;min-width:0">'
                f'<div style="font-family:{HEAD};font-size:13.5px;font-weight:700;color:{NAVY};margin-bottom:3px">{title}</div>'
                f'{det}{src}</div></div>')

    ch = chip("Companies House \u2197", "#fff", RULE, MUTED)
    gl = chip("GLEIF \u2197", GOTINT, GOTB, GOT)

    sentence = (f'<p style="font-family:{BODY};font-size:14px;line-height:1.6;color:{NAVY};margin:0;max-width:82ch">'
                f'Two registers publish a change log for <b>GSK PLC</b> \u2014 10 notable changes between 2009 '
                f'and 2024. 3 of them are recorded by more than one register, which is how a filing date and '
                f'the day a register noticed can be told apart.</p>'
                f'<p style="font-family:{BODY};font-size:12px;line-height:1.6;color:{MUTED};margin:6px 0 0;max-width:82ch">'
                f'Most registers publish no history at all, and those that do keep changes of name, address and '
                f'status far better than changes of ownership. What is missing here is usually a register that '
                f'keeps no record, not a change that did not happen.</p>')
    def pill(name, n):
        return (f'<span style="display:inline-flex;gap:6px;align-items:baseline;background:{BG};border:1px solid {RULE};'
                f'border-radius:10px;padding:6px 10px;font-family:{BODY};font-size:12px;color:{NAVY}">'
                f'<b>{name}</b><span style="color:{MUTED}">\u00b7 {n} notable</span></span>')
    pills = ('<div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:12px">'
             + pill("GLEIF", "7") + pill("Companies House", "6") + '</div>')
    cover = card(label("What the registers keep", 8) + sentence + pills, 18)

    body = (ev(GO, "2024-07-18", "as filed", "Address changed", "", ch + " " + gl)
            + ev(GO, "2022-05-16", "as filed", "Legal name changed", "", ch + " " + gl)
            + ev(GO, "2019-08-02", "as recorded by GLEIF", "Legal name changed",
                 "GlaxoSmithKline PLC \u2192 GLAXOSMITHKLINE PLC", gl)
            + ev(GO, "2012-03-16", "as filed", "Legal name changed", "", ch, last=True))
    controls = (f'<div style="display:flex;gap:10px;align-items:center;margin-top:2px">'
                f'<span style="display:inline-flex;align-items:center;height:36px;padding:0 16px;'
                f'border:1px solid {SOFTB};border-radius:8px;background:#fff;font-family:{BODY};'
                f'font-size:12.5px;font-weight:500;color:{BLUE}">Show all 10 rows</span>'
                f'<span style="font-family:{BODY};font-size:12px;color:{MUTED}">'
                f'Add the 1,121 administrative changes</span></div>')
    band = card(f'<div style="display:flex;justify-content:space-between;align-items:baseline;gap:12px;margin-bottom:10px">'
                f'<span style="font-family:{HEAD};font-weight:700;font-size:15px;color:{NAVY}">Changes over time</span>'
                f'<span style="font-family:{BODY};font-size:11px;color:{MUTED};white-space:nowrap">'
                f'most recent first \u00b7 one axis across every register</span></div>'
                f'{body}{controls}', 18)
    return page(f'{cover}<div style="height:14px"></div>{band}')

# ------------------------------------------------------------------ 6 Network
def network():
    O = "\u00d8"
    DOWN, DOT = "\u25be", "\u00b7"
    svg = (f'<svg width="100%" height="318" viewBox="0 0 478 318">'
           f'<defs><marker id="ar2" viewBox="0 0 10 10" refX="9" refY="5" markerUnits="strokeWidth" '
           f'markerWidth="7" markerHeight="5" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" fill="#666"/></marker></defs>'
           + edge(150, 74, 150, 128, GC, "6 4", None, None).replace("ar)", "ar2)")
           + edge(135, 184, 98, 242, GO, None, None, None).replace("ar)", "ar2)")
           + edge(167, 184, 238, 242, GO, None, None, None).replace("ar)", "ar2)")
           + edge(370, 160, 184, 160, GR, "2 4", None, None).replace("ar)", "ar2)")
           + node(150, 50, 22, "#fff", GC, STATE, "DK")
           + node(150, 158, 26, GOTINT, BLUE, ORG, "DK")
           + node(84, 264, 20, "#fff", GO, ORG, "DK")
           + node(252, 264, 20, "#fff", GO, ORG, "GB")
           + node(392, 158, 20, "#fff", GR, PER, None, "PEP", ("#f5f3ff", "#ddd6fe", "#6d28d9"))
           + txt(150, 22, "Danish State", 11, MUTED)
           + txt(118, 155, "\u00d8RSTED A/S", 11.5, NAVY, "end", "700")
           + txt(118, 170, "the subject", 10, MUTED, "end")
           + txt(84, 300, "\u00d8rsted Wind Power", 10.5, MUTED)
           + txt(252, 300, "UK subsidiary", 10.5, MUTED)
           + txt(392, 124, "Named director", 10.5, MUTED)
           + '</svg>')

    def trow(indent, glyph, name, meta, sig=""):
        return (f'<div style="display:flex;align-items:center;gap:9px;padding:8px 0 8px {indent}px;'
                f'border-bottom:1px solid {RULE}">'
                f'<span style="font-family:{MONO};font-size:11px;color:{MUTED};flex:0 0 auto">{glyph}</span>'
                f'<span style="font-family:{BODY};font-size:12px;font-weight:500;color:{NAVY};flex:1 1 0;'
                f'overflow:hidden;text-overflow:ellipsis;white-space:nowrap">{name}</span>'
                f'{sig}<span style="font-family:{BODY};font-size:10.5px;color:{MUTED};flex:0 0 auto">{meta}</span></div>')
    tree = (trow(0, DOWN, "Danish State", "controls")
            + trow(14, DOWN, O + "rsted A/S", "subject")
            + trow(28, DOT, O + "rsted Wind Power A/S", "owns 100%")
            + trow(28, DOT, "UK subsidiary", "owns 100%")
            + trow(28, DOT, "Named director", "director",
                   chip("PEP", "#f5f3ff", "#ddd6fe", "#6d28d9") + "&nbsp;"))
    return page(f'<div style="display:grid;grid-template-columns:1fr 356px;gap:16px;align-items:start">'
                + card(label("Ownership graph " + DOT + " BOVS", 4) + svg, 16)
                + card(f'{label("Read as text", 8)}{tree}'
                       f'<p style="font-family:{BODY};font-size:11.5px;line-height:1.6;color:{MUTED};margin:12px 0 0">'
                       f'Every graph carries the same statements as a list underneath, so the picture is never '
                       f'the only way to get the information.</p>', 16) + '</div>')

# ------------------------------------------------------------------ 7 Subsidiaries
def subsidiaries():
    """The Subsidiaries tab (Phase 185): the coverage sentence, the list pills
    and two of the per-source lists, with the three row states the tab
    distinguishes — linked to its own report, a name match, no LEI at all."""
    GC_BG, GC_BD = "#fdf0e8", "#fdba74"
    sentence = (f'<p style="font-family:{BODY};font-size:14px;line-height:1.6;color:{NAVY};margin:0;max-width:82ch">'
                f'Four sources list what <b>Shell plc</b> owns — 2,160 distinct names across 2,331 rows, '
                f'and only 121 names appear in more than one of them. '
                f'<span style="color:{MUTED}">That is not because any list is wrong: each measures something '
                f'different, and no public source publishes the whole picture.</span></p>')
    def pill(name, n, o):
        return (f'<span style="display:inline-flex;gap:6px;align-items:baseline;background:{BG};border:1px solid {RULE};'
                f'border-radius:10px;padding:6px 10px;font-family:{BODY};font-size:12px;color:{NAVY}">'
                f'<b>{name}</b><span style="color:{MUTED}">· {n} · {o} can be opened</span></span>')
    pills = ('<div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:12px">'
             + pill("GLEIF Level 2", "291", "291") + pill("OECD-UNSD MEIP", "294", "294")
             + pill("EITI", "144", "31") + pill("Global Energy Monitor", "12", "9") + '</div>')
    cover = card(label("What the sources say", 8) + sentence + pills, 18)

    def row(name, country, extra, right, link=True):
        nm = (f'<span style="font-family:{BODY};font-size:13px;color:{NAVY};white-space:nowrap;'
              f'{"text-decoration:underline;text-decoration-color:" + SOFTB + ";text-underline-offset:3px" if link else ""}">{name}</span>')
        return (f'<div style="display:flex;align-items:center;gap:8px;padding:8px 12px;border-bottom:1px solid {RULE};'
                f'flex-wrap:wrap;row-gap:5px">{nm}{chip(country, "#fff", RULE, MUTED)}{extra}'
                f'<span style="margin-left:auto;font-family:{MONO};font-size:11px;color:{MUTED};white-space:nowrap">{right}</span></div>')
    also = lambda t: chip("Also in " + t, OKBG, OKBD, OKTX)
    match = chip("Low · name match", "#fff", RULE, MUTED, "○")
    pct = lambda p: f'<span style="font-family:{MONO};font-size:11px;color:{MUTED}">{p}</span>'
    # Real rows from the committed MEIP and EITI data for Shell plc.
    eiti = (f'<div style="border:1px solid {RULE};border-radius:10px;background:#fff;overflow:hidden">'
            + row("A/S Norske Shell", "NOR", also("GLEIF Level 2 · OECD-UNSD MEIP") + match, "213800F4ETX85XLF5K47")
            + row("PT. Shell Indonesia", "IDN", also("OECD-UNSD MEIP") + match, "549300XSPZ26RK6HXZ74")
            + row("Atlantic 1 Holdings LLC", "TTO", "", "no LEI published", link=False)
            + row("Shell Kazakhstan Development", "KAZ", "", "no LEI published", link=False)
            + '</div>')
    gem = (f'<div style="border:1px solid {RULE};border-radius:10px;background:#fff;overflow:hidden">'
           + row("Shell Energy North America", "USA", chip("Direct", INFOBG, INFOBD, INFOTX) + pct("100%"),
                 "5493001KJTIIGC8Y1R12")
           + row("Shell Nederland Raffinaderij", "NLD", chip("Direct", INFOBG, INFOBD, INFOTX)
                 + also("GLEIF Level 2") + pct("100%"), "724500PMK2A2M1SQQ228")
           + row("Pennsylvania Chemicals", "USA", chip("Direct", INFOBG, INFOBD, INFOTX) + pct("50%"),
                 "no LEI published", link=False)
           + '</div>')
    def band(title, aside, body, note):
        return card(f'<div style="display:flex;justify-content:space-between;align-items:baseline;gap:12px;margin-bottom:8px">'
                    f'<span style="font-family:{HEAD};font-weight:700;font-size:15px;color:{NAVY}">{title}</span>'
                    f'<span style="font-family:{BODY};font-size:11px;color:{MUTED};white-space:nowrap">{aside}</span></div>'
                    f'<p style="font-family:{BODY};font-size:11.5px;line-height:1.55;color:{MUTED};margin:0 0 10px">{note}</p>{body}', 16)
    lists = (f'<div style="display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:14px;align-items:start">'
             + band("EITI · declared controlled subsidiaries", "144 listed · 31 can be opened", eiti,
                    "Names and countries only, no identifiers. A name in another list is offered as a name match, not as proof.")
             + band("Global Energy Monitor · directly owned entities", "12 listed · 9 can be opened", gem,
                    "Asset ownership in the energy sector, with a percentage where GEM has one.") + '</div>')
    return page(f'{cover}<div style="height:14px"></div>{lists}')

# ------------------------------------------------------------------ 8 Watchlist
def watchlist():
    """The /watchlist page (Phase 215): the watched companies with the feed
    address, and the change log. The log's top entry is a real GLEIF fact —
    BIRTLEY INVESTMENT LIMITED's LEI lapsed in the 15 September 2026 delta —
    and the second is what a hand re-check of an unchanged company looks
    like, because an illustration must not invent a finding against a real
    company. No source-count denominator anywhere (the /features rule).
    """
    FUCHSIA = "#e879f9"; FTINT = "#fdf4ff"; FBD = "#f0abfc"; FTX = "#86198f"
    def watched(nm, lei, status, sbg, sbd, stx, signal, since, checked):
        sig = chip(signal, "#fef3c7", "#fde68a", "#92400e") if signal else chip("No risk findings", "#f3f3f5", RULE, MUTED)
        return (f'<div style="display:flex;justify-content:space-between;gap:12px;padding:12px 0;border-bottom:1px solid {RULE}">'
                f'<div style="min-width:0"><div style="font-family:{HEAD};font-size:14px;font-weight:700;color:{NAVY}">{nm}</div>'
                f'<div style="font-family:{MONO};font-size:10.5px;color:{MUTED};margin:2px 0 7px">GB \u00b7 LEI {lei}</div>'
                f'<div style="display:flex;gap:6px;flex-wrap:wrap">{chip(status, sbg, sbd, stx)}{sig}</div>'
                f'<div style="font-family:{BODY};font-size:11px;color:{MUTED};margin-top:7px">Watching since {since} \u00b7 last checked {checked}</div></div>'
                f'<div style="display:flex;flex-direction:column;gap:6px;align-items:flex-end;flex:0 0 auto">'
                f'<span style="display:inline-flex;align-items:center;background:#fff;border:1px solid {WARNBD};color:{WARNTX};'
                f'border-radius:10px;padding:0 12px;height:32px;font-family:{BODY};font-size:12px;font-weight:500">Re-check now</span>'
                f'<span style="font-family:{BODY};font-size:11.5px;color:{MUTED}">Stop watching</span></div></div>')
    left = card(
        f'{label("Watchlist", 6)}'
        f'<p style="font-family:{BODY};font-size:12px;line-height:1.55;color:{MUTED};margin:0 0 10px">Re-checked only when '
        f'GLEIF or OpenSanctions publish a change to the record. No account, no email.</p>'
        f'<div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:6px">'
        f'<span style="font-family:{MONO};font-size:10.5px;color:{NAVY};background:{BG};border:1px solid {RULE};'
        f'border-radius:6px;padding:5px 8px">api.opencheck.world/watch/\u2026a9Qk.atom</span>'
        f'<span style="display:inline-flex;align-items:center;background:#fff;border:1px solid {SOFTB};color:{BLUE};'
        f'border-radius:10px;padding:0 12px;height:32px;font-family:{BODY};font-size:12px;font-weight:500">Copy feed address</span></div>'
        f'{label("Watched companies", 0)}'
        + watched("BIRTLEY INVESTMENT LIMITED", "254900RT9QQBQZVH8O89", "LEI lapsed", WARNBG, WARNBD, WARNTX, "", "2026-09-10", "2026-09-16")
        + watched("BP P.L.C.", "213800LH1BZH3DI6G760", "Active", OKBG, OKBD, OKTX, "Offshore leaks \u25d0", "2026-09-10", "2026-09-16")
        + f'<p style="font-family:{BODY};font-size:11px;line-height:1.55;color:{MUTED};margin:12px 0 0">'
        f'GLEIF: OpenCheck holds 3,424,074 LEI records as of 2026-09-16 00:00 UTC; the last delta changed 3,903 of them, '
        f'and only a watched LEI in that delta is re-run. National registers are never polled.</p>', 18)
    def entry(head, tier, tbg, tbd, ttx, when, trigger, lines, checked, warn=None):
        li = "".join(f'<div style="display:flex;gap:8px;font-family:{BODY};font-size:12.5px;line-height:1.5;color:{NAVY}">'
                     f'<span style="color:{MUTED}">\u2013</span><span>{l}</span></div>' for l in lines)
        w = (f'<div style="font-family:{BODY};font-size:11px;color:{WARNTX};margin-top:2px">{warn}</div>' if warn else "")
        return (f'<div style="border:1px solid {RULE};border-radius:10px;padding:14px 16px;margin-bottom:10px">'
                f'<div style="display:flex;justify-content:space-between;align-items:baseline;gap:10px">'
                f'<span style="font-family:{HEAD};font-size:14px;font-weight:700;color:{NAVY}">{head}</span>'
                f'<span style="font-family:{BODY};font-size:11px;color:{MUTED};white-space:nowrap">{chip(tier, tbg, tbd, ttx)} {when}</span></div>'
                f'<p style="font-family:{BODY};font-size:12.5px;line-height:1.5;color:{NAVY};margin:8px 0 6px">{trigger}</p>'
                f'{li}<div style="font-family:{BODY};font-size:11px;color:{MUTED};margin-top:8px">{checked}</div>{w}</div>')
    right = card(
        f'{label("What changed", 12)}'
        + entry("BIRTLEY INVESTMENT LIMITED: GLEIF record changed", "GLEIF delta", FTINT, FBD, FTX, "2026-09-16 01:05 UTC",
                "GLEIF published a change to this record in its 2026-09-15 16:00:00 delta (LEI registration status).",
                ["GLEIF LEI registration status: ISSUED \u2192 LAPSED."],
                "9 sources checked as a result on 2026-09-16.")
        + entry("BP P.L.C.: re-run found no difference", "By hand", "#f3f3f5", RULE, MUTED, "2026-09-16 09:40 UTC",
                "Re-checked by hand.", [],
                "38 sources checked as a result on 2026-09-16.",
                warn="Could not check: KvK \u2014 the absence of a finding there is not a clean result."), 18)
    return page(f'<div style="display:grid;grid-template-columns:400px 1fr;gap:16px;align-items:start">{left}{right}</div>')

def institutional():
    """The Institutional shareholders section (Phase 336), for Moody's as the
    30 June 2026 Form 13F index gives it — real reported positions, never an
    invented one. Collapsed, as the page first shows it: the disclaimer, the
    largest manager with its basis sentence, and the next nineteen behind a
    control. Nothing is totalled and nothing is called an owner.
    """
    GREY = "#888888"
    def row(name, shares, value, pct):
        return (f'<tr><td style="padding:9px 0;border-top:1px solid {RULE};font-family:{BODY};font-size:13px;color:{NAVY}">{name}</td>'
                f'<td style="padding:9px 0;border-top:1px solid {RULE};font-family:{MONO};font-size:12.5px;color:{NAVY};text-align:right">{shares}</td>'
                f'<td style="padding:9px 0;border-top:1px solid {RULE};font-family:{BODY};font-size:12.5px;color:{MUTED};text-align:right">{value}</td>'
                f'<td style="padding:9px 0;border-top:1px solid {RULE};font-family:{MONO};font-size:12.5px;color:{NAVY};text-align:right">{pct}</td></tr>')
    th = (f'font-family:{BODY};font-size:11.5px;font-weight:500;color:{MUTED};padding:4px 0;')
    body = card(
        f'<div style="display:flex;justify-content:space-between;align-items:baseline;gap:16px;margin-bottom:10px">'
        f'<h2 style="font-family:{HEAD};font-weight:700;font-size:17px;color:{NAVY};margin:0">Institutional shareholders</h2>'
        f'<span style="font-family:{BODY};font-size:12px;color:{MUTED}">Form 13F \u00b7 not in the graph</span></div>'
        f'<p style="font-family:{BODY};font-size:13px;line-height:1.55;color:{NAVY};margin:0">Form 13F lists the positions '
        f'institutional investment managers have discretion over for funds and clients. It is not a record of beneficial '
        f'ownership: it never enters the ownership graph and no risk signal reads it.</p>'
        f'<p style="font-family:{BODY};font-size:11.5px;color:{MUTED};margin:4px 0 14px">Positions as at 30 June 2026, from reports filed up to 31 Aug 2026.</p>'
        f'<div style="display:flex;align-items:center;gap:10px;margin-bottom:6px">'
        f'<span style="font-family:{BODY};font-size:13px;font-weight:700;color:{NAVY}">MOODYS CORP \u00b7 COM</span>'
        f'<span style="font-family:{MONO};font-size:11.5px;color:{MUTED}">CUSIP 615369105</span></div>'
        f'<table style="width:100%;border-collapse:collapse">'
        f'<tr><th style="{th}text-align:left">Manager</th><th style="{th}text-align:right;width:150px">Shares</th>'
        f'<th style="{th}text-align:right;width:110px">Value</th><th style="{th}text-align:right;width:80px">%</th></tr>'
        + row("Berkshire Hathaway Inc", "24,669,778", "$11.2B", "14.24%")
        + f'</table>'
        f'<p style="font-family:{BODY};font-size:11.5px;color:{MUTED};margin:6px 0 14px">Of 173.2 million shares outstanding on '
        f'Moody\u2019s Corporation\'s 10-Q/10-K cover, 30 June 2026 \u2014 computed by OpenCheck.</p>'
        f'<span style="display:inline-flex;align-items:center;background:#fff;border:1px solid {SOFTB};color:{BLUE};'
        f'border-radius:10px;padding:7px 12px;font-family:{BODY};font-size:12.5px;font-weight:500">Show the next 19</span>'
        f'<p style="font-family:{BODY};font-size:11.5px;line-height:1.5;color:{MUTED};margin:14px 0 0">Reported by the filers and '
        f'not verified by the SEC; no substitute for the filings themselves. <span style="color:{BLUE};text-decoration:underline">'
        f'Contains data from the SEC\'s Form 13F data sets (U.S. Securities and Exchange Commission), public domain.</span></p>',
        22, f"border-top:3px solid {GREY}")
    return page(body)

# ------------------------------------------------------------------ 10 Downloadable reports
def reports():
    """The Export menu's Report group beside the two things it hands over:
    the first page of the PDF report and a one-page discrepancy note.

    **No company is named and no value is shown.** On 4 Nov 2026 no lookup
    on production produced a shown disagreement (the discrepancy-report
    ticket's post-deploy check), so a note carrying a real company's name
    would be an invented finding against it — the rule the watchlist
    vignette states. Values are drawn as grey bars; the words are the
    note's and the report's own fixed headings and sentences
    (``discrepancy_note.TITLE`` / ``SCOPE_SENTENCE`` / ``REPORTER_FIELDS``,
    ``html_report``'s section headings), so the picture changes only when
    they do.
    """
    CB = "#2563eb"  # oo.mark.checkBlue — the feature's accent
    def bar(w, h=7, col="#e5e7eb", mb=6):
        return f'<div style="width:{w};height:{h}px;background:{col};border-radius:3px;margin-bottom:{mb}px"></div>'
    def gh(t):
        return (f'<div style="font-family:{BODY};font-size:10px;font-weight:700;text-transform:uppercase;'
                f'letter-spacing:0.12em;color:{MUTED};padding:8px 14px 4px">{t}</div>')
    def item(glyph, t, desc=None, col=BLUE):
        d = (f'<div style="font-family:{BODY};font-size:11.5px;color:{MUTED};margin-top:2px">{desc}</div>' if desc else "")
        return (f'<div style="display:flex;gap:9px;padding:7px 14px;font-family:{BODY};font-size:13px;color:{NAVY}">'
                f'<span style="color:{col};width:12px">{glyph}</span><div>{t}{d}</div></div>')
    rule = f'<div style="border-top:1px solid {RULE};margin:5px 0"></div>'
    menu = (
        f'<div style="display:flex;justify-content:flex-end;margin-bottom:8px">'
        f'<span style="display:inline-flex;align-items:center;gap:6px;background:#fff;border:1px solid {SOFTB};color:{BLUE};'
        f'border-radius:10px;padding:0 14px;height:36px;font-family:{BODY};font-size:13px;font-weight:500">Export ▾</span></div>'
        f'<div style="background:#fff;border:1px solid {RULE};border-radius:10px;padding:6px 0;'
        f'box-shadow:0 10px 30px rgba(61,48,212,0.14)">'
        + gh("Share") + item("↗", "Copy share link", "Its preview shows a live summary card for this entity")
        + rule + gh("Keep") + item("⧉", "Save this report", "A fixed record of these findings, with a link, kept for 90 days")
        + rule + gh("Report")
        + f'<div style="background:{SOFT};border-left:3px solid {CB}">' + item("↓", "Report as PDF") + '</div>'
        + item("↓", "Report as Markdown")
        + f'<div style="background:{SOFT};border-left:3px solid {CB}">'
        + item("↓", "Discrepancy note", "One page per register whose record differs, with where to send it") + '</div>'
        + rule + gh("Data") + item("↓", "Download data", "Jump to the data section")
        + '</div>')
    def sheet(inner, tag):
        return (f'<div style="position:relative;background:#fff;border:1px solid {RULE};border-radius:4px;'
                f'padding:22px 22px 18px;box-shadow:0 6px 18px rgba(25,29,35,0.10);aspect-ratio:210/297">'
                f'<span style="position:absolute;top:-11px;right:14px;background:{CB};color:#fff;border-radius:999px;'
                f'padding:3px 10px;font-family:{BODY};font-size:10.5px;font-weight:700;letter-spacing:0.04em">{tag}</span>'
                f'{inner}</div>')
    def h2(t):
        return (f'<div style="font-family:{BODY};font-size:11px;font-weight:700;color:{NAVY};border-bottom:1px solid {SOFTB};'
                f'padding-bottom:3px;margin:12px 0 7px">{t}</div>')
    nodes = (
        f'<svg width="100%" height="74" viewBox="0 0 200 74">'
        f'<line x1="100" y1="18" x2="100" y2="56" stroke="{GO}" stroke-width="1.6"/>'
        f'<line x1="45" y1="18" x2="92" y2="54" stroke="{GC}" stroke-width="1.6" stroke-dasharray="2 3"/>'
        f'<line x1="155" y1="18" x2="108" y2="54" stroke="{GO}" stroke-width="1.6"/>'
        f'<circle cx="45" cy="14" r="9" fill="#fff" stroke="{GC}" stroke-width="1.6"/>'
        f'<circle cx="100" cy="14" r="9" fill="#fff" stroke="{GO}" stroke-width="1.6"/>'
        f'<circle cx="155" cy="14" r="9" fill="#fff" stroke="{GO}" stroke-width="1.6"/>'
        f'<circle cx="100" cy="60" r="11" fill="{GOTINT}" stroke="{GO}" stroke-width="1.8"/></svg>')
    pdf = sheet(
        f'<div style="font-family:{BODY};font-size:9.5px;color:{MUTED};margin-bottom:4px">OpenCheck · due diligence report</div>'
        + bar("70%", 13, NAVY, 5) + bar("45%", 6, "#d1d5db", 4)
        + h2("Summary") + bar("100%") + bar("92%") + bar("60%")
        + h2("Risk signals")
        + f'<div style="display:flex;gap:5px;margin-bottom:6px">{bar("60px", 14, "#fef3c7", 0)}{bar("74px", 14, INFOBG, 0)}</div>'
        + bar("88%")
        + h2("What each source found") + bar("100%") + bar("78%")
        + h2("Ownership &amp; control structure") + nodes
        + h2("Licensing &amp; attribution") + bar("94%") + bar("50%"),
        "PDF · tagged, accessible")
    def side(label, src):
        return (f'<div style="font-family:{BODY};font-size:10px;line-height:1.5;color:{NAVY};margin-bottom:6px">'
                f'<b>{label}:</b> {src} records <span style="display:inline-block;width:52px;height:8px;background:#e5e7eb;'
                f'border-radius:2px;vertical-align:middle"></span><br>'
                f'<span style="color:{MUTED}">Stated …; retrieved by OpenCheck …; licence …</span></div>')
    reporter = "".join(
        f'<div style="font-family:{BODY};font-size:10px;color:{NAVY};margin-bottom:5px">{f}: '
        f'<span style="display:inline-block;width:70px;border-bottom:1px solid {MUTED}"></span></div>'
        for f in ("Reported by", "Organisation", "Contact", "Date sent"))
    note = sheet(
        f'<div style="font-family:{HEAD};font-size:15px;font-weight:700;color:{NAVY};margin-bottom:6px">Register record discrepancy note</div>'
        f'<div style="font-family:{BODY};font-size:11px;color:{NAVY};margin-bottom:6px"><b>To:</b> the register that holds the record</div>'
        f'<div style="font-family:{BODY};font-size:9.5px;line-height:1.5;color:{MUTED}">This note describes a difference between '
        f'two published records of the same company. It is not a beneficial ownership discrepancy report under the EU AMLR '
        f'or the UK PSC regulations.</div>'
        + h2("Subject") + bar("62%") + bar("48%")
        + h2("Discrepancies")
        + f'<div style="font-family:{BODY};font-size:10.5px;font-weight:700;color:{NAVY};margin-bottom:5px">1. Register status</div>'
        + side("This register", "the register") + side("Conflicting record", "another register")
        + h2("Where to send this")
        + f'<div style="font-family:{BODY};font-size:10px;color:{BLUE};text-decoration:underline;margin-bottom:2px">The register’s reporting route</div>'
        + h2("Reported by") + reporter,
        "Discrepancy note")
    return page(
        f'<div style="display:grid;grid-template-columns:300px 1fr 1fr;gap:24px;align-items:start">'
        f'<div>{menu}</div><div style="padding-top:16px">{pdf}</div><div style="padding-top:16px">{note}</div></div>', 30)

# ------------------------------------------------------------------ 11 Climate & ESG
def climate_esg():
    """The Climate & ESG tab: the tiles, one per source that published
    something, then the energy projects behind the first of them and the two
    cards that link out.

    Every figure is Equinor ASA's own answer from production on 22 Dec 2026.
    EITI's payments and NRGI's transfers sit side by side with their years and
    are not added: the tab says the same.
    """
    EBG, ETINT, EBD, EAC, ETX, EST = (
        "#f0fdfa", "#ccfbf1", "#99f6e4", "#0d9488", "#115e59", "#134e4a")  # oo.esg.*

    def eyebrow(t):
        return (f'<div style="font-family:{BODY};font-size:10px;font-weight:700;letter-spacing:0.1em;'
                f'text-transform:uppercase;color:{ETX};margin-bottom:7px;white-space:nowrap">{t}</div>')

    def tile(org, stat, unit, sub, on=False):
        return (f'<div style="background:{ETINT if on else EBG};border:1px solid {EAC if on else EBD};'
                f'border-radius:10px;padding:12px 15px">{eyebrow(org)}'
                f'<div style="display:flex;align-items:baseline;gap:8px;white-space:nowrap">'
                f'<span style="font-family:{HEAD};font-weight:700;font-size:26px;line-height:1;color:{ETX}">{stat}</span>'
                f'<span style="font-family:{BODY};font-size:12px;font-weight:600;color:{ETX}">{unit}</span></div>'
                f'<div style="font-family:{BODY};font-size:11.5px;color:{ETX};margin-top:6px">{sub}</div></div>')

    note = (f'<div style="background:{EBG};border:1px solid {EBD};border-radius:10px;padding:10px 14px;'
            f'font-family:{BODY};font-size:13px;line-height:1.55;color:{ETX};margin-bottom:12px">'
            f'<b>ESG context only.</b> Emissions are satellite-derived estimates; payments to governments are '
            f'disclosures under the EITI Standard; NRGI\u2019s figures are its own compilation. '
            f'Not a beneficial ownership or sanctions check.</div>')
    tiles = ('<div style="display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px">'
             + tile("Climate TRACE \u00b7 GEM", "29.1", "Mt CO\u2082e", "2024 estimate \u00b7 43 live projects", True)
             + tile("EITI", "$30.0B", "to governments", "USD disclosed \u00b7 2012\u20132015")
             + tile("NRGI \u00b7 National oil companies", "$27.9B", "to government", "2024 \u00b7 as NRGI publishes it")
             + tile("EITI \u00b7 Company Assessment", "17", "declared subsidiaries", "Assessment 2025")
             + tile("Wikirate", "800", "ESG data points", "community-researched metrics")
             + '</div>')
    top = card(label("What was published", 10) + note + tiles, 18)

    # GEM's trackers for the company: live, operating, held at 50% or more.
    trackers = [("Gas pipelines", 15, 12, 8), ("Oil &amp; NGL pipelines", 9, 9, 1),
                ("Oil &amp; gas plants", 8, 7, 5), ("Bioenergy plants", 5, 5, 0),
                ("Chemicals plants", 4, 1, 0), ("LNG terminals", 2, 1, 0)]
    num = f'font-family:{MONO};font-size:12px;text-align:right;color:{EST};padding:5px 0 5px 16px'
    th = (f'font-family:{BODY};font-size:10px;font-weight:700;letter-spacing:0.08em;text-transform:uppercase;'
          f'color:{ETX};text-align:right;padding:0 0 4px 16px')
    rows = "".join(
        f'<tr><td style="width:100%;padding:5px 0"><div style="font-family:{BODY};font-size:12.5px;'
        f'font-weight:500;color:{EST};margin-bottom:3px">{n}</div>'
        f'<div style="height:5px;border-radius:9px;background:{ETINT}"><div style="height:5px;border-radius:9px;'
        f'background:{EAC};width:{live / 15 * 100:.0f}%"></div></div></td>'
        f'<td style="{num}">{live}</td><td style="{num}">{op}</td><td style="{num}">{ctl}</td></tr>'
        for n, live, op, ctl in trackers)
    projects = card(
        f'{label("Energy projects \u00b7 Global Energy Monitor", 8)}'
        f'<table style="width:100%;border-collapse:collapse"><tr><th></th><th style="{th}">Live</th>'
        f'<th style="{th}">Operating</th><th style="{th}">\u226550%</th></tr>{rows}</table>', 18)

    def link_card(title, body, link):
        return card(f'<div style="font-family:{HEAD};font-weight:700;font-size:15px;color:{NAVY};margin-bottom:6px">{title}</div>'
                    f'<p style="font-family:{BODY};font-size:12.5px;line-height:1.55;color:{MUTED};margin:0 0 8px">{body}</p>'
                    f'{link}', 18)
    a = lambda t, fam=BODY: (f'<span style="font-family:{fam};font-size:12px;color:{BLUE};text-decoration:underline;'
                             f'text-underline-offset:3px;margin-right:12px">{t}</span>')
    side = (link_card("Production locations",
                      "Open Supply Hub links 3 production locations to this LEI: 1 as the location\u2019s own legal "
                      "entity, 2 where the company is named as the parent company.",
                      a("NO2025351DX9GP8", MONO) + a("NO2025342NC0PCJ", MONO))
            + '<div style="height:14px"></div>'
            + link_card("Country-by-country tax reports",
                        "Taxplorer has a page on the public tax report of EQUINOR. The match is by name and country, "
                        "and no figure is copied here.",
                        chip("Medium \u00b7 name match", "#fff", RULE, MUTED)))
    return page(f'{top}<div style="height:14px"></div>'
                f'<div style="display:grid;grid-template-columns:minmax(0,1fr) 400px;gap:14px;align-items:start">'
                f'{projects}<div>{side}</div></div>')

# ------------------------------------------------------------------ 12 Daily changes
def daily_changes():
    """The /changes page for 21 Dec 2026: two of the day's rows and the
    download box. Both rows are GLEIF's (CC0) and the counts are the day's own.
    An OpenSanctions row is not pictured: its data is CC BY-NC 4.0.
    """
    def row(tag, name, what, before, now, where, lei, first=False):
        change = f'<span style="color:{MUTED}">Before</span> {before} &nbsp;\u00b7&nbsp; <span style="color:{MUTED}">Now</span> {now}'
        return (f'<div style="padding:14px 0;border-top:{"0" if first else "1px solid " + RULE}">'
                f'<div style="display:flex;align-items:center;gap:10px;margin-bottom:6px">'
                f'{chip(tag, INFOBG, INFOBD, INFOTX)}'
                f'<span style="font-family:{MONO};font-size:11.5px;color:{MUTED}">GLEIF</span></div>'
                f'<div style="font-family:{HEAD};font-weight:700;font-size:15.5px;color:{NAVY};margin-bottom:4px">{name}</div>'
                f'<div style="font-family:{BODY};font-size:13px;font-weight:600;color:{NAVY}">{what}</div>'
                f'<div style="font-family:{MONO};font-size:12px;color:{NAVY};margin:2px 0 8px">{change}</div>'
                f'<div style="display:flex;align-items:center;gap:12px;font-family:{MONO};font-size:11.5px;color:{MUTED}">'
                f'{where} \u00b7 LEI {lei}{button("Run a check")}</div></div>')

    def button(t, solid=False):
        return (f'<span style="display:inline-block;text-align:center;font-family:{BODY};font-size:12.5px;font-weight:500;'
                f'border-radius:8px;padding:6px 12px;border:1px solid {BLUE if solid else SOFTB};'
                f'background:{BLUE if solid else "#fff"};color:{"#fff" if solid else BLUE}">{t}</span>')

    def band(t, n):
        return card(f'<div style="font-family:{HEAD};font-weight:700;font-size:14px;color:{NAVY}">'
                    f'\u25b8&nbsp; {t} \u00b7 {n}</div>', 12, "margin-top:10px")
    main = (card(f'<div style="font-family:{HEAD};font-weight:700;font-size:16px;color:{NAVY};margin-bottom:2px">'
                 f'Ownership and sanctions \u00b7 84</div>'
                 + row("Parent changed", "EP CTA GmbH", "Direct parent", "31570057DWBI3XH9SZ23",
                       "31570010000000090208", "DE", "315700S4G35LJ3B2JV11", True)
                 + row("Merger recorded", "RESILIENCE AG", "Entity status", "ACTIVE", "INACTIVE", "CH",
                       "2549005T0HBU2YCKBR08"), 18)
            + band("Ceased", "33") + band("Record changes", "208"))
    side = card(f'<div style="font-family:{HEAD};font-weight:700;font-size:15px;color:{NAVY};margin-bottom:4px">Download this day</div>'
                f'<p style="font-family:{BODY};font-size:12.5px;line-height:1.5;color:{MUTED};margin:0 0 12px">One file per day, kept for thirty days.</p>'
                f'<div style="display:grid;gap:8px">{button("BODS v0.4, JSON Lines", True)}{button("List as CSV")}{button("List as JSON")}</div>'
                f'<p style="font-family:{MONO};font-size:11.5px;color:{MUTED};margin:10px 0 0">15,011 statements</p>'
                f'<p style="font-family:{BODY};font-size:12px;line-height:1.55;color:{MUTED};margin:14px 0 0">GLEIF data is CC0 and free to reuse. '
                f'OpenSanctions is not in the BODS file.</p>', 18)
    head = (f'<h2 style="font-family:{HEAD};font-weight:700;font-size:22px;color:{NAVY};margin:0 0 6px">What changed on 21 December 2026</h2>'
            f'<p style="font-family:{BODY};font-size:13.5px;line-height:1.55;color:{MUTED};margin:0 0 16px">Each row says what the source changed. '
            f'OpenCheck has not run a check on any of them.</p>')
    return page(head + f'<div style="display:grid;grid-template-columns:minmax(0,1fr) 290px;gap:16px;align-items:start">'
                       f'<div>{main}</div>{side}</div>')

# ------------------------------------------------------------------ 13 AI assistants
def ai_assistants():
    """A question to an AI assistant and the map the MCP server drew for it.

    The four links are `opencheck_ownership_map`'s own answer for Jaguar Land
    Rover Limited on 22 Dec 2026, with each source's words kept: GLEIF
    consolidates accounts, Companies House states ownership and control.
    """
    TEAL = "#0f766e"

    def lines(x, y, parts, col):
        w = max(len(p) for p in parts) * 6 + 14
        h = 15 * len(parts) + 6
        return (f'<rect x="{x - w / 2}" y="{y - h / 2}" width="{w}" height="{h}" rx="4" fill="#fff"/>'
                + "".join(txt(x, y - h / 2 + 15 + 15 * i, p, 11, col) for i, p in enumerate(parts)))

    def path(d, col, dash):
        return (f'<path d="{d}" fill="none" stroke="{col}" stroke-width="2.2" stroke-dasharray="{dash}" '
                f'marker-end="url(#ar3)"/>')

    def name(x, y, parts):
        return "".join(txt(x, y + 14 * i, p, 11.5, NAVY, weight="700") for i, p in enumerate(parts))
    svg = (f'<svg width="100%" viewBox="0 0 1000 330"><defs><marker id="ar3" viewBox="0 0 10 10" refX="9" refY="5" '
           f'markerUnits="userSpaceOnUse" markerWidth="11" markerHeight="11" orient="auto">'
           f'<path d="M 0 0 L 10 5 L 0 10 z" fill="#666"/></marker></defs>'
           + path("M 104 170 C 230 170 250 292 420 292 S 740 292 815 176", TEAL, "9 5")
           + path("M 344 130 C 470 130 480 196 600 196 S 740 170 800 158", TEAL, "9 5")
           + path("M 344 112 L 564 62", GC, "2 5") + path("M 614 66 L 803 134", GO, "0")
           + lines(300, 262, ["Consolidates (accounting)", "ultimate parent \u00b7 GLEIF"], TEAL)
           + lines(560, 196, ["Consolidates (accounting)", "direct parent \u00b7 GLEIF"], TEAL)
           + lines(452, 88, ["Controls", "UK Companies House"], GCT)
           + lines(724, 98, ["Owns 75\u2013100%", "UK Companies House"], GOT)
           + node(80, 170, 24, "#fff", MARKNAVY, ORG, "IN") + node(320, 120, 24, "#fff", MARKNAVY, ORG, "GB")
           + node(590, 56, 24, "#fff", MARKNAVY, ORG, "GB") + node(828, 148, 26, GOTINT, BLUE, ORG, "GB")
           + name(80, 212, ["TATA MOTORS", "PASSENGER VEHICLES", "LIMITED"])
           + name(290, 166, ["JAGUAR LAND ROVER", "AUTOMOTIVE PLC"])
           + name(590, 100, ["Jaguar Land Rover", "Holdings Limited"])
           + txt(864, 146, "JAGUAR LAND ROVER", 11.5, NAVY, "start", "700")
           + txt(864, 160, "LIMITED", 11.5, NAVY, "start", "700") + '</svg>')
    ask = (f'<div style="display:flex;justify-content:flex-end"><div style="background:{SOFT};border:1px solid {SOFTB};'
           f'border-radius:14px 14px 3px 14px;padding:11px 16px;font-family:{BODY};font-size:14.5px;color:{NAVY}">'
           f'Who owns Jaguar Land Rover Limited?</div></div>')
    call = (f'<div style="display:flex;align-items:center;gap:8px;font-family:{MONO};font-size:12px;color:{MUTED};margin:14px 0 10px">'
            f'{TICK} opencheck_ownership_map</div>')
    answer = (f'<p style="font-family:{BODY};font-size:14px;line-height:1.6;color:{NAVY};margin:12px 0 0">'
              f'Companies House names Jaguar Land Rover Holdings Limited, with 75\u2013100% of the shares. GLEIF says who '
              f'consolidates its accounts, up to Tata Motors Passenger Vehicles Limited, which is not a statement of ownership.</p>')
    return page(card(ask + call
                     + f'<div style="border:1px solid {RULE};border-radius:10px;padding:12px 16px">{svg}</div>' + answer, 22))

# ------------------------------------------------------------------ 14 Public contracts and grants
def public_contracts():
    """CAE Inc.'s two funding cards from production on 22 Dec 2026: contracts
    in Qu\u00e9bec's SEAO and federal grants and contributions, each with its own
    total. The two are never added. Titles are as published, shortened at the
    dash.
    """
    def item(title, meta, tag):
        return (f'<div style="padding:11px 0;border-top:1px solid {RULE}">'
                f'<div style="font-family:{BODY};font-size:13px;line-height:1.45;color:{BLUE};margin-bottom:4px">{title}</div>'
                f'<div style="font-family:{BODY};font-size:12px;line-height:1.5;color:{MUTED};margin-bottom:6px">{meta}</div>'
                f'{chip(tag, OKBG, OKBD, OKTX)}</div>')

    def source(name, finding, items, more, foot):
        return card(f'<div style="font-family:{HEAD};font-weight:700;font-size:15.5px;color:{NAVY};margin-bottom:6px">{name}</div>'
                    f'<p style="font-family:{BODY};font-size:13px;line-height:1.55;color:{NAVY};margin:0 0 12px">{finding}</p>'
                    f'{items}<div style="font-family:{BODY};font-size:12.5px;font-weight:500;color:{BLUE};padding:10px 0 8px;'
                    f'border-top:1px solid {RULE}">{more}</div>'
                    f'<p style="font-family:{BODY};font-size:11.5px;line-height:1.5;color:{MUTED};margin:0">{foot}</p>', 18)
    mtq = "Minist\u00e8re des Transports et de la Mobilit\u00e9 durable"
    ised = "Innovation, Science and Economic Development Canada"
    left = source("Qu\u00e9bec public contracts (SEAO)",
                  "13 awards from 9 public bodies, 2014\u20132026. Published values total CAD 6,846,827.",
                  item("Formation pour la maintenance des Challenger", f"{mtq} \u00b7 CAD 872,648 \u00b7 awarded 29 May 2026", "award")
                  + item("Service de formation sur simulateur pour avions Challenger CL-650",
                         f"{mtq} \u00b7 CAD 4,977,218 \u00b7 awarded 30 July 2025", "award"),
                  "Show more awards", "These are award values, not money paid.")
    right = source("Federal grants and contributions",
                   "5 agreements with 1 department, 2005\u20132021. Published values total CAD 1,012,013,000.",
                   item("Project Resilience", f"{ised} \u00b7 CAD 173,013,000 \u00b7 from 17 Sept 2021", "other transfer payment")
                   + item("SIF Stream 1- R&amp;D", f"{ised} \u00b7 CAD 150,000,000 \u00b7 from 16 July 2018", "other transfer payment"),
                   "Show more agreements", "Matched on the company\u2019s Business Number.")
    head = (f'<div style="display:flex;align-items:baseline;gap:12px;margin-bottom:14px">'
            f'<span style="font-family:{HEAD};font-weight:700;font-size:20px;color:{NAVY}">CAE INC.</span>'
            f'<span style="font-family:{MONO};font-size:12px;color:{MUTED}">549300FFM2BEH2GF1E44</span></div>')
    return page(head + '<div style="display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px;align-items:stretch">'
                f'{left}{right}</div>')

# ------------------------------------------------------------------ 15 Sanctions 50% test
def sanctions_50():
    """SANCTIONS_OWNERSHIP_TEST for Persia International Bank PLC from
    production on 22 Dec 2026: one row per regime, on Companies House's figure,
    with the caveat the signal itself carries.
    """
    RBG, RBD, RTX = "#ffe4e6", "#fb7185", "#9f1239"  # oo.risk.*
    rules = [("OFAC (US)", "50% or more, blocked persons\u2019 holdings added together"),
             ("EU", "50% or more, designated persons\u2019 holdings added together"),
             ("UK", "More than 50%, held by one designated person"),
             ("Canada", "50% or more of the shares or of the voting rights, listed persons together")]
    th = (f'font-family:{BODY};font-size:10.5px;font-weight:700;letter-spacing:0.08em;text-transform:uppercase;'
          f'color:{MUTED};text-align:left;padding:0 14px 8px 0')
    td = f'font-family:{BODY};font-size:13px;line-height:1.45;color:{NAVY};padding:11px 14px 11px 0;border-top:1px solid {RULE}'
    rows = "".join(f'<tr><td style="{td};font-weight:700;white-space:nowrap">{r}</td><td style="{td}">{t}</td>'
                   f'<td style="{td};white-space:nowrap">more than 50% up to 75%</td>'
                   f'<td style="{td};padding-right:0">{chip("Meets the test", RBG, RBD, RTX)}</td></tr>' for r, t in rules)
    return page(card(
        f'<div style="display:flex;align-items:center;gap:12px;margin-bottom:8px">'
        f'<span style="font-family:{HEAD};font-weight:700;font-size:20px;color:{NAVY}">Persia International Bank PLC</span>'
        f'{chip("Sanctions ownership test \u25cf", RBG, RBD, RTX)}</div>'
        f'<p style="font-family:{BODY};font-size:13.5px;line-height:1.6;color:{NAVY};margin:0 0 16px">Bank Mellat, designated under all '
        f'four regimes, holds more than 50% and up to 75% of the shares, according to UK Companies House.</p>'
        f'<table style="width:100%;border-collapse:collapse"><tr><th style="{th}">Regime</th><th style="{th}">Its ownership test</th>'
        f'<th style="{th}">Stated holding</th><th style="{th}">Result</th></tr>{rows}</table>'
        f'<p style="font-family:{BODY};font-size:12px;line-height:1.55;color:{MUTED};margin:14px 0 0;padding-top:12px;border-top:1px solid {RULE}">'
        f'Computed by OpenCheck from stated holdings, one source at a time. Not a determination that the company is '
        f'sanctioned or blocked.</p>', 22))

VIGS = {"quickcheck": quickcheck, "fullcheck": fullcheck, "backgroundcheck": backgroundcheck,
        "batch": batch, "history": history, "network": network,
        "subsidiaries": subsidiaries, "watchlist": watchlist,
        "institutional-shareholders": institutional,
        "downloadable-reports": reports,
        "climate-esg": climate_esg, "daily-changes": daily_changes,
        "ai-assistants": ai_assistants, "public-contracts": public_contracts,
        "sanctions-ownership-test": sanctions_50}


WIDTH = 1648
"""Rendered width. ~1.6x the 1,030px the page gives an image at its widest,
which is enough for a 2x display without doubling the byte size."""


def render(out_dir: pathlib.Path, only: list[str] | None = None) -> None:
    """Render every vignette (or just ``only``) to ``out_dir`` as an optimised PNG."""
    from PIL import Image
    from playwright.sync_api import sync_playwright

    names = [n for n in VIGS if not only or n in only]
    out_dir.mkdir(parents=True, exist_ok=True)
    # Scratch HTML goes to a temp dir, never into the published directory:
    # `frontend/public/` is served verbatim, so a stray .html would ship.
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="feature-images-"))
    for name in names:
        (tmp / f"{name}.html").write_text(VIGS[name](), encoding="utf-8")

    with sync_playwright() as p:
        browser = p.chromium.launch()
        for name in names:
            # A short viewport plus full_page crops each image to its own
            # content height, so the page gets six tight illustrations rather
            # than six letterboxed ones.
            page = browser.new_page(viewport={"width": W, "height": 80}, device_scale_factor=2)
            page.goto((tmp / f"{name}.html").as_uri())
            page.wait_for_timeout(1500)  # webfonts
            page.screenshot(path=str(tmp / f"{name}@2x.png"), full_page=True)
            page.close()
        browser.close()

    for name in names:
        im = Image.open(tmp / f"{name}@2x.png").convert("RGB")
        height = round(im.height * WIDTH / im.width)
        im = im.resize((WIDTH, height), Image.LANCZOS)
        im.quantize(colors=200, dither=Image.NONE).save(out_dir / f"{name}.png", optimize=True)
        size_kb = (out_dir / f"{name}.png").stat().st_size // 1024
        print(f"{name}.png  {WIDTH}x{height}  {size_kb} KB")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=pathlib.Path, default=OUT,
                        help="directory to write the PNGs into")
    parser.add_argument("--only", nargs="*", choices=sorted(VIGS),
                        help="render only these vignettes (default: all)")
    args = parser.parse_args()
    render(args.out, args.only)
