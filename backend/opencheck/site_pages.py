"""The SPA's own pages, as search engines and link previews read them.

The React app is one ``index.html`` shell for every client-routed view, so
until this module every one of them reached a crawler as the homepage: title
"OpenCheck", the homepage's description and ``<link rel="canonical"
href="https://opencheck.world/">``. Google folded /features, /about, /api,
/sources and /changelog into ``/``, and no sitemap robots.txt names listed
them.

``render_shell`` rewrites the shell's ``<head>`` for a known path (title,
description, canonical, Open Graph and Twitter tags); the browser still runs
the same app, which sets ``document.title`` itself. ``PAGES`` is also the
site sitemap (``/sitemap.xml``) and the page list in ``/llms.txt``.

The titles are the frontend's ``VIEW_DOCUMENT_TITLES`` (``lib/views.ts``);
``tests/test_site_pages.py`` parses that file and fails if they drift.
"""

from __future__ import annotations

import html
import re
from dataclasses import dataclass


@dataclass(frozen=True)
class SitePage:
    path: str
    title: str
    description: str


#: Every client-routed page a crawler should find on its own. A report
#: (``?lei=``, ``/report/{id}``) is not a page here: it runs live lookups.
PAGES: tuple[SitePage, ...] = (
    SitePage(
        "/features",
        "Features — OpenCheck",
        "What OpenCheck can do: ownership and control checks, risk signals, "
        "people screening, subsidiaries, company history, list screening and a "
        "watchlist, all from open registers and datasets.",
    ),
    SitePage(
        "/sources",
        "Sources — OpenCheck",
        "The open registers and datasets OpenCheck reads, with each source's "
        "licence, coverage and latest health check.",
    ),
    SitePage(
        "/knowability",
        "What can be known, by country — OpenCheck",
        "For each country: who can see its register of beneficial owners, which "
        "register it is, what OpenCheck reads there, and when that was last checked.",
    ),
    SitePage(
        "/api",
        "API — OpenCheck",
        "The OpenCheck API and MCP server: check who owns and controls a "
        "company by LEI or register number, and export the result as BODS v0.4.",
    ),
    SitePage(
        "/about",
        "About — OpenCheck",
        "How OpenCheck works: the open data it reads, the Beneficial Ownership "
        "Data Standard, LEI anchoring, and how every result is dated and "
        "attributed.",
    ),
    SitePage(
        "/changelog",
        "Changelog — OpenCheck",
        "OpenCheck's development history, phase by phase.",
    ),
    SitePage(
        "/batch",
        "Screen a list — OpenCheck",
        "Screen a list of companies by LEI with OpenCheck and download the "
        "results as CSV.",
    ),
    SitePage(
        "/watchlist",
        "Watchlist — OpenCheck",
        "Watch companies with OpenCheck and see when their GLEIF record, "
        "sanctions listings or register entries change.",
    ),
    SitePage(
        "/changes",
        "Daily changes — OpenCheck",
        "What GLEIF and OpenSanctions changed today for companies with a "
        "Legal Entity Identifier, with a daily BODS file to download.",
    ),
    SitePage(
        "/analyse",
        "Analyse the data — OpenCheck",
        "Which tools read each OpenCheck export (Neo4j, FalkorDB, Memgraph, "
        "SPARQL stores, DuckDB, Senzing, FollowTheMoney, BigQuery Graph) and "
        "how far each has been tested.",
    ),
    SitePage(
        "/glossary",
        "Glossary — OpenCheck",
        "What OpenCheck's words mean: risk and context signals, degraded "
        "sources, possible name matches, integrated ownership, disclosure "
        "status, every signal code and the general terms of beneficial "
        "ownership.",
    ),
)

_BY_PATH = {p.path: p for p in PAGES}


def page_for(path: str) -> SitePage | None:
    """The page served at ``path`` (``/features`` or ``features``), if any."""
    norm = "/" + path.strip("/")
    return _BY_PATH.get(norm) or _country_page_for(norm)


def _country_page_for(norm: str) -> SitePage | None:
    """One country of the Knowability pages. Not in ``PAGES``: the list page
    links them all, and /llms.txt names the list."""
    from . import knowability_pages

    path = knowability_pages.canonical_path(norm)
    country = knowability_pages.country_page(path.rsplit("/", 1)[1]) if path else None
    if path is None or country is None:
        return None
    return SitePage(path, f"What can be known: {country.name} — OpenCheck", country.summary)


def _sub(pattern: str, value: str, text: str) -> str:
    """Replace group 2 of ``pattern`` (the attribute value) with ``value``."""
    return re.sub(pattern, lambda m: m.group(1) + value + m.group(3), text, count=1)


#: (regex, field) — each regex captures the text before the value, the
#: value, and the text after it. A tag the shell does not carry is skipped.
_HEAD_TAGS: tuple[tuple[str, str], ...] = (
    (r"(<title>)([^<]*)(</title>)", "title"),
    (r'(<meta name="description" content=")([^"]*)(")', "description"),
    (r'(<link rel="canonical" href=")([^"]*)(")', "url"),
    (r'(<meta property="og:url" content=")([^"]*)(")', "url"),
    (r'(<meta property="og:title" content=")([^"]*)(")', "title"),
    (r'(<meta property="og:description" content=")([^"]*)(")', "description"),
    (r'(<meta name="twitter:title" content=")([^"]*)(")', "title"),
    (r'(<meta name="twitter:description" content=")([^"]*)(")', "description"),
)


#: The empty mount point the built shell carries; the page's own text goes
#: inside it for readers that run no JavaScript (React's createRoot replaces it).
ROOT_DIV = '<div id="root"></div>'

#: How long a browser that runs JavaScript keeps the page's text hidden while
#: waiting for the app to mount. Past it the app has most likely failed to
#: load, and the text is better than a blank page.
STATIC_REVEAL_AFTER_MS = 10000

#: Hides the page's text from a browser that runs JavaScript, before the body
#: is parsed, so a person never sees it flash before the app replaces it (the
#: homepage-refresh flash, 9 Dec 2026). A reader that runs no JavaScript (an
#: agent's fetcher, a crawler reading the HTML) never runs it, so the text is
#: still the page to them; Googlebot runs it and indexes the app, which says
#: the same. If the app has not mounted in ``STATIC_REVEAL_AFTER_MS`` the text
#: is shown after all.
_STATIC_HIDE_SCRIPT = (
    "<script>(function(d){d.classList.add('oc-js');setTimeout(function(){"
    "if(document.querySelector('#root>.oc-static'))d.classList.remove('oc-js')}"
    f",{STATIC_REVEAL_AFTER_MS})}})(document.documentElement)</script>"
)

#: Plain styling for that text, for a reader that sees it (no JavaScript, or
#: an app that failed to load). Scoped to the one class.
_STATIC_STYLE = (
    "<style>.oc-js .oc-static{display:none}"
    ".oc-static{max-width:48rem;margin:2rem auto;padding:0 1rem;"
    "font-family:system-ui,sans-serif;line-height:1.55;color:#1c2333}"
    ".oc-static table{border-collapse:collapse;font-size:.9rem}"
    ".oc-static td,.oc-static th{border-top:1px solid #e3e6ee;padding:.25rem .5rem;text-align:left}</style>"
)


def render_shell(
    index_html: str, path: str, frontend: str, api: str = "https://api.opencheck.world"
) -> str | None:
    """The SPA shell for a site page, or None for any other path.

    A page in ``PAGES`` gets its own head (title, description, canonical,
    Open Graph, Twitter). The homepage keeps the shell's head. Both get the
    agent-readable parts from ``site_markdown``: a ``rel="alternate"``
    Markdown link, the page's schema.org JSON-LD, and the page's text inside
    ``<div id="root">``.
    """
    from . import site_markdown

    norm = "/" + path.strip("/")
    page = page_for(path)
    if page is None and norm != "/":
        return None
    out = index_html
    if page is not None:
        values = {
            "title": html.escape(page.title, quote=True),
            "description": html.escape(page.description, quote=True),
            "url": html.escape(frontend.rstrip("/") + page.path, quote=True),
        }
        for pattern, field in _HEAD_TAGS:
            out = _sub(pattern, values[field], out)
    md_href = html.escape(frontend.rstrip("/") + site_markdown.markdown_path(norm), quote=True)
    head_extra = (
        f'<link rel="alternate" type="text/markdown" href="{md_href}" />'
        + site_markdown.json_ld_script(norm, frontend, api)
        + _STATIC_STYLE
        + _STATIC_HIDE_SCRIPT
    )
    from .knowability_pages import is_unrecorded

    if is_unrecorded(norm):
        head_extra += '<meta name="robots" content="noindex" />'
    out = out.replace("</head>", head_extra + "</head>", 1)
    body = site_markdown.page_html(norm, frontend, api) or ""
    if ROOT_DIV in out:
        out = out.replace(ROOT_DIV, f'<div id="root"><div class="oc-static">{body}</div></div>', 1)
    return out


def sitemap_xml(frontend: str) -> str:
    """The homepage, every page in ``PAGES`` and each country with an access
    status recorded, as one urlset."""
    base = frontend.rstrip("/")
    from .instance import blog_enabled
    from .knowability_pages import recorded_paths

    urls = [f"{base}/"] + [base + p.path for p in PAGES] + [base + p for p in recorded_paths()]
    if blog_enabled():
        urls.append(f"{base}/blog")
    body = "".join(f"<url><loc>{html.escape(u)}</loc></url>" for u in urls)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"{body}</urlset>"
    )


def llms_txt(frontend: str, api: str) -> str:
    """``/llms.txt``: what OpenCheck is and where an agent should look.

    States no counts (they go stale) and makes no claim about any company.
    """
    base = frontend.rstrip("/")
    api = api.rstrip("/")
    from .instance import powered_by

    lines = [
        f"# {powered_by() or 'OpenCheck'}",
        "",
        "> OpenCheck is a free, open-source tool that shows who owns and "
        "controls a company, and the risk signals around it, by bringing "
        "together open registers and datasets through its Legal Entity "
        "Identifier (LEI). Results are mapped to the Beneficial Ownership Data "
        "Standard (BODS) v0.4, and every statement names its source, licence "
        "and date.",
        "",
        "A check runs live against the upstream sources, so please use the API "
        "or the MCP server rather than crawling report pages. The live lookup "
        "paths are disallowed in robots.txt and rate-limited per address.",
        "",
        "## Pages",
        "",
        f"- [Home]({base}/): search a company by name, LEI or registration number",
    ]
    lines += [f"- [{p.title.removesuffix(' — OpenCheck')}]({base}{p.path}): {p.description}" for p in PAGES]
    from .instance import blog_enabled

    if blog_enabled():
        lines.append(f"- [Blog]({base}/blog): articles on beneficial ownership data and OpenCheck")
    lines += [
        "",
        "## For agents and developers",
        "",
        f"- [MCP server]({api}/mcp): streamable HTTP; server card at {api}/mcp/server-card, "
        f"descriptor at {api}/.well-known/mcp.json",
        f"- [API reference]({api}/docs): OpenAPI at {api}/openapi.json",
        f"- [Sample /lookup answer]({base}/api-samples/lookup-taqa-bratani.json): "
        "a recorded response, restricted sources' records removed; limits and errors at "
        f"{base}/api#limits",
        f"- [Company reference pages]({base}/browse): one page per LEI, from the GLEIF Golden Copy",
        "- [Source code](https://github.com/StephenAbbott/opencheck)",
        "- [Knowledge bundle](https://github.com/StephenAbbott/opencheck/tree/main/okf): "
        "Open Knowledge Format (OKF) v0.2, one Markdown concept per data source, API "
        "endpoint and standard, each with its sources, licence and last change",
        f"- Every page above as Markdown: add `.md` to its address ({base}/about.md, "
        f"{base}/index.md for the home page), or send `Accept: text/markdown`; "
        f"all of them in one file at {base}/llms-full.txt",
        "",
        "## Reading results honestly",
        "",
    ]
    # The glossary's own sentences (``opencheck.glossary``), the ones the MCP
    # server's instructions give: one wording, wherever an agent meets it.
    from . import glossary

    lines += [f"- {rule}" for rule in glossary.reading_rules()]
    lines += [
        "- Some sources are licensed CC BY-NC; pass on the licence notices.",
        f"- Every term is defined in the [glossary]({base}{glossary.SITE_PATH}), "
        f"each with its own anchor ({base}{glossary.SITE_PATH}#degraded-source).",
        "",
    ]
    return "\n".join(lines)
