"""The site's pages as agents read them: Markdown, JSON-LD and a server card.

From the "Make OpenCheck website findable and usable by AI agents" ticket
(4 Dec 2026). The React app is one ``index.html`` shell whose ``<div
id="root">`` is empty until JavaScript runs, and most agent fetchers
(ChatGPT-User, Claude-User, Perplexity, a coding agent's web fetch) run none:
every SPA page read as a title and nothing else. This module writes each
page once, as Markdown, and the rest is derived from it:

- ``/<page>.md`` (``/index.md`` for the homepage) and ``Accept:
  text/markdown`` on the page itself answer the Markdown (``Vary: Accept``);
- ``site_pages.render_shell`` puts the same text, rendered to HTML, inside
  ``<div id="root">`` so a reader that runs no JavaScript sees the page (React's
  ``createRoot`` replaces it on mount), with a ``rel="alternate"
  type="text/markdown"`` link and the page's schema.org JSON-LD;
- ``/llms-full.txt`` is ``/llms.txt`` followed by every page's Markdown.

Rules: the text states no count that can go stale except where it is read
from the registry at request time, makes no claim about any company, and
describes what a page is for — the page itself stays the authority.

``server_card()`` is the MCP Server Card (SEP-2127, the experimental
``ext-server-card`` extension) served at ``GET /mcp/server-card``.
"""

from __future__ import annotations

import json
from functools import lru_cache
from typing import Any

from markdown_it import MarkdownIt

from . import knowability_pages, site_pages

REPOSITORY = "https://github.com/StephenAbbott/opencheck"

#: The MCP Registry name (GitHub namespace, published by
#: .github/workflows/publish-mcp-registry.yml). The server card uses it too.
MCP_NAME = "io.github.StephenAbbott/opencheck"

#: Under 100 characters: the server card and server.json both cap it.
MCP_DESCRIPTION = "Who owns and controls a company, from open registers, by LEI or register number, as BODS v0.4."

SERVER_CARD_SCHEMA = "https://static.modelcontextprotocol.io/schemas/v1/server-card.schema.json"

_MD = MarkdownIt("commonmark", {"html": False, "linkify": False, "typographer": False})


def _strip(base: str) -> str:
    return base.rstrip("/")


def _home(f: str, api: str) -> str:
    return f"""# OpenCheck

OpenCheck is a free, open-source tool that shows who owns and controls a company, and the risk signals around it. It brings together open company registers, beneficial ownership registers and open datasets through the company's Legal Entity Identifier (LEI), or its register number when it has no LEI, and maps every result to the Beneficial Ownership Data Standard (BODS) v0.4. Every statement names its source, its licence and its date.

## What you can do here

- **Search** a company by name, LEI or national registration number, then run a check.
- **QuickCheck**: identity, owners, controllers and risk signals (sanctions, politically exposed persons, debarment, offshore leaks, jurisdiction lists, structure).
- **FullCheck**: the ownership network, grown one layer at a time, with integrated ownership figures per source.
- **BackgroundCheck**: the people around a company, screened.
- **Subsidiaries**, **History** and **Climate & ESG** tabs for what a company consolidates, how its records changed, and its extractives and emissions data.
- **Export** a check as BODS v0.4 JSON, CSV, RDF, graph formats, PDF or Markdown, or keep it as a saved report with a SHA-256.

## For agents and developers

- MCP server (streamable HTTP): {api}/mcp — server card at {api}/mcp/server-card
- REST API: {api}/docs (OpenAPI at {api}/openapi.json)
- Every page of this site as Markdown: [/llms.txt]({f}/llms.txt), [/llms-full.txt]({f}/llms-full.txt)
- Company reference pages, one per LEI: [{f}/browse]({f}/browse)
- Knowledge bundle in the Open Knowledge Format (OKF) v0.2, to load OpenCheck's sources, licences and API into a catalogue or an agent: {REPOSITORY}/tree/main/okf

A check runs live against the upstream sources, so use the API or the MCP server rather than crawling report pages.

## Read more

- [Features]({f}/features) · [Sources]({f}/sources) · [What can be known, by country]({f}/knowability) · [API]({f}/api) · [About]({f}/about) · [Glossary]({f}/glossary) · [Changelog]({f}/changelog) · [Blog]({f}/blog)
- Source code: {REPOSITORY} (MIT licence)
"""


def _features(f: str, api: str) -> str:
    return f"""# What OpenCheck can do

OpenCheck answers one question — who owns and controls this company, and is anything around it a risk — from open registers and datasets, and says how sure it is.

## Checks

- **QuickCheck** — the company's identity, its owners and controllers from every source that answered, and risk signals. Each signal is either a *risk* finding or structural *context*, with a confidence and the evidence behind it.
- **FullCheck** — the ownership network above and below the company, grown one layer at a time across registers, with integrated ownership along each path (calculated per source, never added across sources).
- **BackgroundCheck** — the people named on the company, screened for sanctions and political exposure. A possible name match is shown as evidence to weigh, never as an identity.
- **Subsidiaries** — what the company consolidates, from GLEIF Level 2 and the other published lists, kept apart per source.
- **History** — how the company's records changed, merged across the registers that keep a change log.
- **Climate & ESG** — emissions estimates, energy projects, payments to governments, national oil company finances, production locations and links to public country-by-country tax reports, where open data covers the company. Context, not an ownership or sanctions check.
- **Public contracts and grants** — contracts won, from procurement registers such as TED, Find a Tender and those of Québec, Australia, Chile and Ukraine, and Canadian federal grants and contributions. Totals from different registers are never added together.
- **Sanctions 50% test** — whether sanctioned owners' stated shareholdings meet the OFAC, EU, UK or Canadian ownership test, each by its own rule. Arithmetic on public records, not a legal determination.

## Beyond one company

- **[Screen a list]({f}/batch)** — up to twenty LEIs at a time, one row each, downloadable as CSV.
- **[Watchlist]({f}/watchlist)** — re-runs a check only when GLEIF, OpenSanctions or a register's daily data says something changed.
- **[Daily changes]({f}/changes)** — what GLEIF and OpenSanctions changed today, with a daily BODS file.
- **Saved reports** — a link to exactly what a check found, with a SHA-256 a reader can verify.
- **Exports** — BODS v0.4 JSON and JSON-Lines, CSV, RDF, Neo4j, Senzing, FollowTheMoney, PDF and Markdown, each carrying its sources' licence notices. [Analyse the data]({f}/analyse) says which tools read each file.

## How results are read

- A source that did not answer is listed as degraded: the check is incomplete, not clean.
- Each source's figures are its own; OpenCheck never adds one source's ownership to another's.
- Absence is stated: what a jurisdiction's registers publish is said beside every check.

Agents can use all of this through the [MCP server]({api}/mcp) or the [API]({f}/api).
"""


def _sources(f: str, api: str) -> str:
    from .sources import REGISTRY

    rows = []
    for adapter in REGISTRY.values():
        info = adapter.info
        country = info.country or "International"
        desc = " ".join((info.description or "").split())
        rows.append((country, info.name, info.homepage, info.license, desc))
    rows.sort(key=lambda r: (r[0] == "International", r[0], r[1].lower()))
    lines = [
        "# Sources",
        "",
        "OpenCheck reads open company registers, beneficial ownership registers and open datasets. "
        "Every statement it publishes names the source it came from, that source's licence and the date it was read. "
        f"This list is generated from the sources OpenCheck runs today ({len(rows)}); "
        f"each source's latest health check is on [{f}/sources]({f}/sources), "
        f"and the same inventory as JSON is at {api}/sources.",
        "",
        "Some sources are licensed for non-commercial use only (CC BY-NC); OpenCheck passes their licence notices on with every result and export.",
        "",
        "| Country | Source | Licence | What it is |",
        "| --- | --- | --- | --- |",
    ]
    for country, name, homepage, licence, desc in rows:
        cell = desc.replace("|", "\\|")
        lines.append(f"| {country} | [{name}]({homepage}) | {licence} | {cell} |")
    lines.append("")
    return "\n".join(lines)


@lru_cache(maxsize=1)
def _tool_lines() -> tuple[str, ...]:
    """Each MCP tool's name and the first sentence of its description."""
    try:
        from .mcp.server import mcp
    except Exception:  # pragma: no cover - the MCP extra is installed in CI
        return ()
    out = []
    for tool in mcp._tool_manager.list_tools():
        first = (tool.description or "").strip().split("\n\n")[0]
        first = " ".join(first.split())
        if ". " in first:
            first = first.split(". ")[0] + "."
        out.append(f"- `{tool.name}` — {first}")
    return tuple(out)


def _api(f: str, api: str) -> str:
    tools = "\n".join(_tool_lines()) or "- See the server's tools/list."
    return f"""# OpenCheck API and MCP server

OpenCheck's checks are open to programs and agents, free and without a key. Every answer is BODS v0.4 where it carries statements, and names each source's licence.

## MCP server

- Endpoint (streamable HTTP): `{api}/mcp`
- Server card: {api}/mcp/server-card · descriptor: {api}/.well-known/mcp.json
- Claude: from Claude Code, `claude mcp add --web opencheck {api}/mcp` adds it to your claude.ai account as a connector, for claude.ai and Claude Code alike
- Skills for clients that read them: `opencheck-due-diligence`, `reading-opencheck-results`, `opencheck-ownership-questions`
- Agent Plugin (agent-plugins.org): the MCP address and the three skills in one folder, https://github.com/StephenAbbott/opencheck/tree/main/plugins/opencheck
- Gemini Enterprise: add it as a Custom MCP Server data store with "No authentication" and the endpoint above; steps at {f}/api#gemini-enterprise

Tools:

{tools}

## REST API

- Reference: {api}/docs · OpenAPI: {api}/openapi.json
- `GET {api}/search?q=` — find a company and its LEI
- `GET {api}/lookup?lei=` — one check: owners, controllers, risk signals, verdict
- `GET {api}/lookup-register?scheme=&id=` — the same for a company with no LEI, by its register number
- `GET {api}/export?lei=&format=json|jsonl|zip` — the check as BODS v0.4
- `GET {api}/sources` — every source with its licence and status
- A recorded answer to look at first: {f}/api-samples/lookup-taqa-bratani.json

## Limits

A fresh check calls the upstream sources live, so each address has a budget of fresh checks a minute; a repeat of the same check within fifteen minutes is free. A refused call answers HTTP 429 with `Retry-After` and `retry_after_s`: wait that long, then retry. Responses carry `X-RateLimit-Limit` and `X-RateLimit-Remaining`. Details: {f}/api#limits

## Reading results honestly

- `degraded_sources` names sources that did not answer: the check is incomplete, never clean.
- A risk signal has a `kind`: `risk` or `context`. Context is never a finding.
- A possible name match is evidence to weigh, not an identity.
- Integrated ownership figures are per source and are never added across sources.
"""


def _about(f: str, api: str) -> str:
    return f"""# About OpenCheck

OpenCheck is an open-source customer due diligence tool built on open data and open standards. The code is MIT-licensed at {REPOSITORY}.

## How a check works

1. **Anchor on an identifier.** A check starts from the company's Legal Entity Identifier (LEI), resolved through GLEIF, or from its number on a national register when it has no LEI.
2. **Ask every source that can answer.** National company and beneficial ownership registers, GLEIF, sanctions and PEP datasets (OpenSanctions), leaks and archives (ICIJ, OpenAleph), extractives and emissions data, and others — each only where it covers the company.
3. **Map to BODS v0.4.** Every answer is mapped to the Beneficial Ownership Data Standard, so a company, a person and the relationship between them mean the same thing whichever source said so.
4. **Assess risk, and say how sure.** Risk signals carry a kind (risk or context), a confidence and their evidence. A source that did not answer is named; the check then reads incomplete, not clean.

## Dates and attribution

Every statement carries the source it came from, the source's licence, the date OpenCheck read it and, where the source states one, the source's own date. Where a jurisdiction publishes nothing about beneficial owners, or restricts who may see it, the check says so beside the result.

## Standards

- Beneficial Ownership Data Standard (BODS) v0.4, by Open Ownership
- Legal Entity Identifier (ISO 17442) and GLEIF's open data
- ISO 3166 country codes, ISO 20275 legal forms and ISO 5009 official roles where a source supports them

## Links

- [Sources]({f}/sources) · [API]({f}/api) · [Changelog]({f}/changelog) · [Blog]({f}/blog)
- Dates in OpenCheck's data: {REPOSITORY}/blob/main/docs/dates.md
"""


def _changelog(f: str, api: str) -> str:
    return f"""# Changelog

OpenCheck is developed in numbered phases; each phase is one change that shipped, with the commit that made it. The full history is at [{f}/changelog]({f}/changelog) and, as a Markdown table, at {REPOSITORY}/blob/main/docs/status.md.
"""


def _batch(f: str, api: str) -> str:
    return f"""# Screen a list

Paste or upload up to twenty LEIs and OpenCheck runs a check on each, one row per company: name, coverage, risk signals, what each source says about owners, and the LEI's own registration status. Download the rows as CSV.

Agents: use the MCP tool `opencheck_batch_lookup`. For hundreds of companies, use the published bulk datasets at {REPOSITORY}/releases rather than looping over live checks.
"""


def _watchlist(f: str, api: str) -> str:
    return f"""# Watchlist

Watch a company and OpenCheck re-runs its check only when the data says something changed: a material change to its GLEIF record, a change to its OpenSanctions entity, or — for registers that publish one — a change in the register's daily data. Each re-run is compared with the last, and the difference is written to the list's feed. A watchlist is private to whoever holds its link.
"""


def _changes(f: str, api: str) -> str:
    return f"""# Daily changes

Every day OpenCheck reads GLEIF's and OpenSanctions' published changes for companies with a Legal Entity Identifier and lists them, graded from ownership and sanctions changes down to notes. No check is run. The GLEIF changes are also published as a daily BODS v0.4 file: `{f}/changes/latest.jsonl.gz` (and `.csv`). The list as JSON is at {api}/daily-changes.
"""


def _analyse(f: str, api: str) -> str:
    return f"""# Analyse the data

OpenCheck answers one company at a time. To ask a question across a network or a whole register, download a check's data (`{api}/export?lei=…&format=…`) and open it in a tool built for that question. The BODS v0.4 statements are the record; every other format is derived from them. The tools are for you, not dependencies of OpenCheck.

- **Cypher** (`format=cypher`): Neo4j 5 (tested on 5.26 without APOC), FalkorDB (tested 18 Nov 2026), Memgraph, Relate, and graph IDEs such as gdotv (not yet tested).
- **RDF** (`format=rdf`): any triple store that reads TriG; a release's `.rete` file runs SPARQL with no server.
- **CSV and Excel** (`format=csv`, `xlsx`): spreadsheets, DuckDB, Open Ownership's bodsdata.
- **BigQuery GQL** (`format=gql`): BigQuery Graph in your own Google Cloud project.
- **Senzing**, **FollowTheMoney** and **Google AML AI** (`senzing`, `ftm`, `amlai`).
- **Whole registers**: the dataset releases at {REPOSITORY}/releases, with Parquet for network measures.

Licences travel with the data: results from OpenSanctions and EveryPolitician are non-commercial. Never add shares across sources; GLEIF Level 2 is accounting consolidation, not ownership. The full guide: {REPOSITORY}/blob/main/docs/analysing-opencheck-data.md
"""


def _glossary(f: str, api: str) -> str:
    from . import glossary

    return (
        f"# {glossary.TITLE}\n\n{glossary.DESCRIPTION}\n\n"
        f"{glossary.LEAD} A term's address is `{f}{glossary.SITE_PATH}#<id>`, for example "
        f"{f}{glossary.SITE_PATH}#integrated-ownership. The same definitions are in the "
        f"knowledge bundle: {REPOSITORY}/blob/main/okf/glossary.md\n\n"
        + glossary.render_plain_markdown(base=f"{f}{glossary.SITE_PATH}")
    )


def _knowability(f: str, api: str) -> str:
    return (
        knowability_pages.list_markdown(f)
        + f"\nThe same list as data: [JSON]({api}/jurisdictions) · [CSV]({api}/jurisdictions?format=csv)\n"
    )


_WRITERS = {
    "/": _home,
    "/features": _features,
    "/sources": _sources,
    "/knowability": _knowability,
    "/api": _api,
    "/about": _about,
    "/changelog": _changelog,
    "/batch": _batch,
    "/watchlist": _watchlist,
    "/changes": _changes,
    "/analyse": _analyse,
    "/glossary": _glossary,
}


def known_paths() -> tuple[str, ...]:
    """The homepage and every ``site_pages.PAGES`` path."""
    return ("/",) + tuple(p.path for p in site_pages.PAGES)


def markdown_path(path: str) -> str:
    """The ``.md`` address of a page: ``/about`` → ``/about.md``, ``/`` → ``/index.md``."""
    norm = "/" + path.strip("/")
    return "/index.md" if norm == "/" else norm + ".md"


def page_from_markdown_name(name: str) -> str | None:
    """``about`` → ``/about``, ``index`` → ``/``; None for anything else."""
    path = "/" if name == "index" else "/" + name
    return path if path in _WRITERS else knowability_pages.canonical_path(path)


def page_markdown(path: str, frontend: str, api: str) -> str | None:
    """The page at ``path`` as Markdown, or None when it is not a site page."""
    norm = "/" + path.strip("/")
    f = _strip(frontend)
    country = knowability_pages.canonical_path(norm)
    if country is not None:
        return knowability_pages.country_markdown(country.rsplit("/", 1)[1], f)
    writer = _WRITERS.get(norm)
    if writer is None:
        return None
    md = writer(f, _strip(api))
    from .instance import blog_enabled

    if not blog_enabled():
        md = md.replace(f" · [Blog]({f}/blog)", "")
    return md


def page_html(path: str, frontend: str, api: str) -> str | None:
    """The page's Markdown rendered to HTML (raw HTML in it is escaped)."""
    md = page_markdown(path, frontend, api)
    return None if md is None else _MD.render(md)


def llms_full_txt(frontend: str, api: str) -> str:
    """``/llms.txt`` followed by every page in full."""
    parts = [site_pages.llms_txt(frontend, api).rstrip(), ""]
    for path in known_paths():
        md = page_markdown(path, frontend, api) or ""
        parts += ["---", "", f"Source: {_strip(frontend)}{'' if path == '/' else path}", "", md.rstrip(), ""]
    return "\n".join(parts) + "\n"


def json_ld(path: str, frontend: str, api: str) -> list[dict[str, Any]]:
    """schema.org JSON-LD for a site page (empty for any other path)."""
    f, a = _strip(frontend), _strip(api)
    norm = "/" + path.strip("/")
    if norm not in _WRITERS and site_pages.page_for(norm) is None:
        return []
    org = {
        "@type": "Organization",
        "@id": f"{f}/#organization",
        "name": "OpenCheck",
        "url": f"{f}/",
        "logo": f"{f}/logo.svg",
        "sameAs": [REPOSITORY],
    }
    site = {
        "@type": "WebSite",
        "@id": f"{f}/#website",
        "name": "OpenCheck",
        "url": f"{f}/",
        "publisher": {"@id": f"{f}/#organization"},
        "inLanguage": "en",
    }
    if norm == "/":
        app = {
            "@type": "WebApplication",
            "@id": f"{f}/#app",
            "name": "OpenCheck",
            "url": f"{f}/",
            "description": (
                "Free, open-source customer due diligence: who owns and controls a "
                "company, and the risk signals around it, from open registers and "
                "datasets, mapped to the Beneficial Ownership Data Standard v0.4."
            ),
            "applicationCategory": "BusinessApplication",
            "operatingSystem": "Any (web browser)",
            "isAccessibleForFree": True,
            "offers": {"@type": "Offer", "price": "0", "priceCurrency": "USD"},
            "license": "https://opensource.org/licenses/MIT",
            "codeRepository": REPOSITORY,
            "publisher": {"@id": f"{f}/#organization"},
        }
        return [{"@context": "https://schema.org", "@graph": [org, site, app]}]
    page = site_pages.page_for(norm)
    assert page is not None  # every writer but "/" is a PAGES entry; a country has its own
    web_page: dict[str, Any] = {
        "@type": "WebPage",
        "@id": f"{f}{norm}",
        "url": f"{f}{norm}",
        "name": page.title,
        "description": page.description,
        "isPartOf": {"@id": f"{f}/#website"},
    }
    graph: list[dict[str, Any]] = [org, site, web_page]
    if norm == "/api":
        graph.append(
            {
                "@type": "WebAPI",
                "@id": f"{f}/api#webapi",
                "name": "OpenCheck API",
                "description": page.description,
                "url": f"{a}/",
                "documentation": f"{a}/openapi.json",
                "termsOfService": f"{f}/api#limits",
                "provider": {"@id": f"{f}/#organization"},
                "isAccessibleForFree": True,
            }
        )
    if norm == "/glossary":
        from . import glossary

        graph.append(
            {
                "@type": "DefinedTermSet",
                "@id": f"{f}/glossary#terms",
                "name": glossary.TITLE,
                "url": f"{f}/glossary",
                "hasDefinedTerm": [
                    {
                        "@type": "DefinedTerm",
                        "@id": f"{f}/glossary#{t.id}",
                        "name": t.term,
                        "description": t.definition,
                        "url": f"{f}/glossary#{t.id}",
                    }
                    for t in glossary.TERMS
                ],
            }
        )
    return [{"@context": "https://schema.org", "@graph": graph}]


def json_ld_script(path: str, frontend: str, api: str) -> str:
    """The JSON-LD as one ``<script>`` element, safe to put in HTML."""
    docs = json_ld(path, frontend, api)
    if not docs:
        return ""
    body = json.dumps(docs[0], ensure_ascii=False, separators=(",", ":"))
    body = body.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    return f'<script type="application/ld+json">{body}</script>'


def server_card(api: str, version: str, protocol_versions: list[str]) -> dict[str, Any]:
    """The MCP Server Card (SEP-2127) for ``GET <api>/mcp/server-card``."""
    a = _strip(api)
    return {
        "$schema": SERVER_CARD_SCHEMA,
        "name": MCP_NAME,
        "title": "OpenCheck",
        "description": MCP_DESCRIPTION,
        "version": version,
        "websiteUrl": "https://opencheck.world/api#mcp",
        "repository": {"url": REPOSITORY, "source": "github"},
        "icons": [{"src": "https://opencheck.world/favicon.svg", "mimeType": "image/svg+xml"}],
        "remotes": [
            {
                "type": "streamable-http",
                "url": f"{a}/mcp",
                "supportedProtocolVersions": list(protocol_versions),
            }
        ],
    }


def accepts_markdown(accept: str) -> bool:
    """Whether an ``Accept`` header prefers ``text/markdown`` to HTML.

    A reader that lists only Markdown, or rates it at least as high as
    ``text/html``, gets Markdown; a browser (``text/html`` first, Markdown
    absent) never does. ``*/*`` alone is not a request for Markdown.
    """

    def _q(mime: str) -> float | None:
        best: float | None = None
        for part in accept.split(","):
            bits = [b.strip() for b in part.split(";")]
            if bits[0].lower() != mime:
                continue
            q = 1.0
            for b in bits[1:]:
                if b.lower().startswith("q="):
                    try:
                        q = float(b[2:])
                    except ValueError:
                        q = 0.0
            best = q if best is None else max(best, q)
        return best

    md = _q("text/markdown")
    if not md:
        return False
    html = _q("text/html")
    return html is None or md >= html
