"""OpenCheck MCP server.

Exposes OpenCheck's LEI-driven due-diligence pipeline as Model Context Protocol
tools so AI agents can invoke it directly (the most agent-native counterpart to
the OpenAPI surface advertised via ARD / ai-catalog).

The tools call the *same* in-process pipeline functions the REST routes use —
``routers.lookup.lookup``, ``routers.search.search``, etc. — so the MCP path
shares the 15-minute replay cache and the startup cache warm-up, and can never
diverge from the REST path. Responses are flattened by ``shaping`` into compact,
agent-readable structures; licence notices are preserved end to end.

Transport is streamable HTTP (``stateless_http=True``, set on the ASGI factory
in ``__init__``) so the server mounts onto the existing FastAPI app and is
reachable remotely at ``/mcp``. SDK v2 speaks spec 2026-07-28 to clients that
ask for it and still serves 2025-11-25 clients through the old handshake.
"""

from __future__ import annotations

import functools
import json
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from fastapi import HTTPException
from mcp.server.caching import CacheHint
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations

from .. import __version__
from .. import glossary as _glossary
from .. import lookup_budget
from . import shaping
from .events import Events
from .skills import Skills
from .tasks import Tasks

# The handshake text every client receives at ``initialize``. It says the
# order of calls and how to read the answers, because a model left to itself
# reaches straight for the expensive tool (the MCP handshake-instructions
# ticket, 4 Nov 2026): find, set expectations cheaply, check, read honestly,
# keep, many. ``test_mcp.py`` pins that every tool in ``TOOL_NAMES`` is named
# here and that it stays under ``_INSTRUCTIONS_MAX_WORDS``, so a new tool
# cannot be left out and the text cannot grow into something clients drop.
_INSTRUCTIONS = """\
OpenCheck checks who owns and controls a legal entity, keyed on the Legal \
Entity Identifier (LEI), from open registers and datasets. Call the tools in \
this order.

1. Find. opencheck_search turns a name into candidates with LEIs, a \
jurisdiction and register identifiers[]; opencheck_resolve_national_id turns \
a registration number into LEIs. A company with no LEI (most UK LLPs, most \
small companies anywhere) is checked by its register number: pass a \
candidate's identifiers[].scheme and id (e.g. GB-COH, OC346224) to \
opencheck_register_lookup.

2. Set expectations, cheaply. opencheck_knowability(jurisdictions) says what \
each country's registers publish about owners, who may see it and which \
OpenCheck sources read it. Call it with the candidate's jurisdiction before a \
lookup, so a thin answer (Cyprus publishes officers, not beneficial owners) is \
framed as the register's limit, not a finding. opencheck_list_sources lists \
every source with its licence and live status.

3. Check. opencheck_lookup(lei) gives identity, owners, controllers and risk \
signals. Then, as needed: opencheck_owners (who holds above a threshold, per \
source), opencheck_ownership_map (the structure as rows and an SVG), \
opencheck_export_bods (the full BODS v0.4 graph) and opencheck_subsidiaries \
(what the company consolidates: GLEIF Level 2 is accounting consolidation, \
not ownership). opencheck_person_check screens one person; \
opencheck_person_positions lists a person's positions by a register's own key.

4. Read it honestly. @@READING_RULES@@ Say what was read and what was not. \
Pass on the license_notices: some sources are CC-BY-NC.

5. Keep or hand on. opencheck_save_report keeps a check as a link with a \
SHA-256 the reader can verify. opencheck_discrepancy_note drafts the note to \
send a register when its record disagrees with another.

6. Many companies. opencheck_batch_lookup takes up to 20 LEIs. To explore \
hundreds, use the published bulk datasets (Estonia, the Azerbaijani \
Laundromat: https://github.com/StephenAbbott/opencheck/releases) rather than \
looping over live lookups.

Cost. opencheck_lookup, opencheck_register_lookup, opencheck_export_bods, \
opencheck_owners, opencheck_ownership_map, opencheck_batch_lookup, \
opencheck_save_report and opencheck_discrepancy_note each spend the shared \
per-address lookup budget (ten fresh checks a minute; a repeat within 15 \
minutes is free). The other tools do not. Their answers carry budget: \
fresh_checks_left and next_check_frees_in_s, so pace a list by it rather than \
running into the limit. A 429 with retry_after_s means wait that long and then \
retry, never at once.

Skills. A client that reads MCP skills can load opencheck-due-diligence, \
reading-opencheck-results and opencheck-ownership-questions for the longer \
rules on reading and reporting a result.
""".replace("@@READING_RULES@@", " ".join(_glossary.reading_rules()))
# Step 4's rules are the glossary's, word for word (``opencheck.glossary``):
# the same sentences are in ``/llms.txt`` and the results-reading skill.

#: ``test_mcp.py`` fails the build when the handshake grows past this.
_INSTRUCTIONS_MAX_WORDS = 450

# DNS-rebinding protection guards localhost-bound dev servers from malicious
# browser pages; OpenCheck's MCP runs as a public, read-only API behind a reverse
# proxy with its own CORS, where the Host/Origin allowlist isn't known ahead of
# time — so disable it rather than hard-code hosts that would 421 in production.
_TRANSPORT_SECURITY = TransportSecuritySettings(enable_dns_rebinding_protection=False)

# The route is published at ``/mcp`` and registered directly on the FastAPI app
# (see app.py) rather than mounted under a prefix — a ``Mount`` at ``/mcp`` would
# 307-redirect a bare ``POST /mcp`` to ``/mcp/``, and many MCP clients don't
# replay the POST across that redirect, so the connector silently fails.
#
# SDK v2 moved the transport settings off the constructor onto
# ``streamable_http_app()`` (see ``asgi_app()`` in ``__init__``). The cache hint
# (SEP-2549) lets a 2026-07-28 client keep ``tools/list`` for an hour and share
# it across users: the inventory only changes on deploy, and an hour keeps a
# new tool from staying invisible for a day.
_SKILLS_EXTENSION = Skills()
#: The skills served over MCP, read once at import.
SKILLS = _SKILLS_EXTENSION.skills

mcp = MCPServer(
    "opencheck",
    instructions=_INSTRUCTIONS,
    version=__version__,
    website_url="https://opencheck.world",
    cache_hints={"tools/list": CacheHint(ttl_ms=60 * 60 * 1000, scope="public")},
    # The skills extension (SEP-2640, ``mcp/skills``): ``skills/list`` and
    # ``skills/get`` on 2026-07-28, every file a ``skill://`` resource.
    # The events extension (SEP-3415): ``watchlist.changed`` by poll, for a
    # client holding a watchlist token (``mcp/events.py``).
    extensions=[_SKILLS_EXTENSION, Tasks(), Events()],
)


# Tool annotations (the readOnlyHint ticket). Hints for a client deciding
# whether to ask the user before a call; never a security boundary. Every
# tool but opencheck_save_report only reads: a lookup spends the shared lookup
# budget and may fill the replay cache, but changes nothing a caller can see
# (a repeat within 15 minutes returns the same run). opencheck_discrepancy_note
# drafts a note and sends nothing. opencheck_save_report stores a new report
# on each call — additive, never destructive, not idempotent (each call mints
# a new report id and manage token). openWorldHint is False only for the two
# tools that read OpenCheck's own tables and call no source.
_READS = ToolAnnotations(read_only_hint=True, open_world_hint=True)
_READS_LOCAL = ToolAnnotations(read_only_hint=True, open_world_hint=False)
_SAVES = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, idempotent_hint=False, open_world_hint=True
)


# The budget block (the "Unhobbling agent harnesses" ticket, 10 Dec 2026). A
# tool that can start a fresh lookup says, in every answer, what is left of
# the caller's lookup budget: fresh checks left in the window, seconds until
# the next one frees, and how long a repeat is free. Before, an agent met the
# limit only as a 429 and had to guess how to pace a list of companies. Left
# out when nothing is charged (no client, or limiting off), so it never states
# a limit that does not apply.
_F = TypeVar("_F", bound=Callable[..., Awaitable[Any]])


def _add_budget(result: Any) -> Any:
    block = lookup_budget.status()
    if block is None:
        return result
    if isinstance(result, dict):
        result.setdefault("budget", block)
    elif isinstance(result, list) and result and getattr(result[0], "type", None) == "text":
        # opencheck_ownership_map answers in content blocks; the JSON one is first.
        try:
            obj = json.loads(result[0].text)
        except (TypeError, ValueError):
            return result
        if isinstance(obj, dict):
            obj.setdefault("budget", block)
            result[0] = result[0].model_copy(
                update={"text": json.dumps(obj, ensure_ascii=False)}
            )
    return result


def _with_budget(fn: _F) -> _F:
    @functools.wraps(fn)
    async def wrapper(*args: Any, **kwargs: Any) -> Any:
        return _add_budget(await fn(*args, **kwargs))

    return wrapper  # type: ignore[return-value]


def _err(exc: HTTPException) -> dict[str, Any]:
    return {"error": exc.detail, "status": exc.status_code}


@mcp.tool(annotations=_READS)
async def opencheck_search(
    query: str,
    kind: str = "entity",
    limit: int = 15,
    jurisdiction: str | None = None,
    legal_form: str | None = None,
    entity_status: str | None = None,
    registration_status: str | None = None,
    category: str | None = None,
    nationality: str | None = None,
    birth_year: int | None = None,
) -> dict[str, Any]:
    """Find a company's Legal Entity Identifier (LEI) from a name or free text.

    Args:
        query: Company name or free-text query (e.g. "Rosneft").
        kind: "entity" (default) or "person".
        limit: How many ranked candidates to return (default 15, max 50).
        jurisdiction: Entity filter — ISO 3166 code of the jurisdiction of
            formation ("GB", "DE", "US", "US-DE"). Exact: "DE" never returns
            Delaware companies.
        legal_form: Entity filter — an ISO 20275 ELF code ("2HBR"), several
            comma-separated, "no-elf-code", or an abbreviation or name
            ("GmbH", "Aktiengesellschaft") resolved within ``jurisdiction``.
            An ambiguous one returns the candidate codes to choose from.
        entity_status: Entity filter — "ACTIVE" or "INACTIVE", as GLEIF records it.
        registration_status: Entity filter — the LEI record's status ("ISSUED",
            "LAPSED", "RETIRED"…; comma-separated for several). Not the
            company's status.
        category: Entity filter — "GENERAL", "BRANCH", "FUND", "SOLE_PROPRIETOR",
            "RESIDENT_GOVERNMENT_ENTITY" or "INTERNATIONAL_ORGANIZATION".
        nationality: Person filter — ISO 3166-1 alpha-2 nationality or citizenship.
        birth_year: Person filter — year of birth. A record with no birth date
            is not a match.

    Returns candidate matches ranked best-first across every source — exact
    name matches first, each tagged with ``match`` — with ``total`` and
    ``truncated`` saying whether more were found. Feed a candidate's ``lei`` to
    ``opencheck_lookup``. A candidate with ``lei: null`` and an entry in
    ``identifiers`` (a register scheme and number, e.g. GB-COH OC346224) is
    looked up with ``opencheck_register_lookup`` instead; ``lei_checked:
    false`` on it means GLEIF was not asked, not that it has no LEI. With a
    filter set, only sources that can apply it are searched:
    ``filters.applied_by`` names them and ``filters.left_out`` those that
    could hold a match but were not searched — read it before concluding a
    company does not exist. Registers of other jurisdictions and sources with
    no name search are only counted, in ``filters.left_out_counts``.
    """
    from .. import search_filters as sf
    from ..sources import SearchKind
    from ..routers.search import _search_impl as _search

    try:
        k = SearchKind(kind)
    except ValueError:
        return {"error": f"kind must be 'entity' or 'person', got {kind!r}"}
    form_codes: list[str] | None = None
    if legal_form:
        form_codes, candidates = sf.resolve_legal_form(legal_form, jurisdiction)
        if not form_codes:
            return {
                "error": (
                    f"legal_form {legal_form!r} matches "
                    + (f"{len(candidates)} legal forms" if candidates else "no legal form")
                    + (f" in {jurisdiction}" if jurisdiction else "")
                    + "; pass one ELF code"
                    + ("" if jurisdiction else " or a jurisdiction")
                ),
                "candidates": candidates[:25],
            }
    try:
        filters = sf.parse_filters(
            jurisdiction=jurisdiction,
            legal_form=form_codes,
            entity_status=entity_status,
            registration_status=registration_status,
            category=category,
            nationality=nationality,
            birth_year=birth_year,
        )
    except sf.FilterError as exc:
        return {"error": str(exc)}
    resp = await _search(q=query, kind=k, filters=filters or None)
    return shaping.shape_search(resp, limit=limit)


@mcp.tool(annotations=_READS)
async def opencheck_resolve_national_id(
    number: str, country: str = "", ra_code: str = ""
) -> dict[str, Any]:
    """Resolve a national company-registration number to its LEI(s).

    Use when you have a local registry number but not the LEI. No match means no
    LEI is filed with the number, not that the company does not exist: check it
    with opencheck_register_lookup.

    Args:
        number: National registration number (e.g. UK Companies House "00102498";
            leading zeros can be left out). number_searched says what was asked.
        country: ISO 3166-1 alpha-2 code (e.g. "GB"), resolved to a GLEIF RA code.
        ra_code: GLEIF Registration Authority code (e.g. "RA000585"); overrides country.
    """
    from ..routers.lookup import _resolve_national_id_impl as _resolve

    try:
        resp = await _resolve(number=number, country=country, ra_code=ra_code)
    except HTTPException as exc:
        return _err(exc)
    return resp.model_dump()


@mcp.tool(annotations=_READS)
@_with_budget
async def opencheck_lookup(lei: str, deepen_top: int = 5) -> dict[str, Any]:
    """Run customer due diligence on a legal entity by its LEI.

    Returns the entity's identity, cross-reference identifiers, risk signals
    (sanctions / PEP / debarment / FATF / complex structure), and what each
    applicable source said — with a record, with no record, or no answer. Call opencheck_export_bods for the full ownership graph, and
    opencheck_save_report to keep this check as a shareable, verifiable record.
    A name filed in another script has its reading beside it (``legal_name_latin``,
    ``name_latin``, each with a ``_basis``): give both.

    Args:
        lei: ISO 17442 Legal Entity Identifier (20 chars).
        deepen_top: How many top sources to deepen (0-10, default 5).
    """
    from ..routers.lookup import _lookup_impl as _lookup

    try:
        resp = await _lookup(lei=lei, deepen_top=deepen_top)
    except HTTPException as exc:
        return _err(exc)
    return shaping.shape_lookup(resp)


@mcp.tool(annotations=_READS)
@_with_budget
async def opencheck_register_lookup(
    scheme: str, id: str, deepen_top: int = 5, name: str = ""
) -> dict[str, Any]:
    """Run due diligence on a company that has no LEI, by its register number.

    The register that owns the scheme (UK Companies House for GB-COH, the
    Dutch KvK for NL-KVK, …) is read for the company's record, officers and
    beneficial owners / PSCs; that bundle is then screened and assessed as
    opencheck_lookup's is — sanctions / PEP / debarment / offshore-leaks
    signals, the verdict, the register profile and what is knowable in the
    jurisdiction. There is no GLEIF anchor: ``lei`` is null, no listing line,
    and the company's own name is screened by name rather than through an
    LEI-keyed record. Same rate limits and lookup budget as opencheck_lookup.

    Args:
        scheme: Register identifier scheme, as a search candidate's
            ``identifiers[].scheme`` gives it (e.g. "GB-COH", "NL-KVK",
            "REG-GB"); the full list is GET /expand-schemes.
        id: The company's number on that register (e.g. "OC346224").
        deepen_top: How many top sources to deepen (0-10, default 5).
        name: The company's name as you know it (a search candidate's name),
            optional. Some registers search by name behind the number, and
            the Dutch KvK open data publishes no names at all — pass it when
            you have it.
    """
    from ..routers.lookup import _register_lookup_impl as _lookup

    try:
        resp = await _lookup(scheme=scheme, ident=id, deepen_top=deepen_top, name=name)
    except HTTPException as exc:
        return _err(exc)
    return shaping.shape_register_lookup(resp)


@mcp.tool(annotations=_READS)
@_with_budget
async def opencheck_batch_lookup(leis: list[str], deepen_top: int = 5) -> dict[str, Any]:
    """Screen a list of companies by LEI — one compact row per company.

    Portfolio / counterparty screening for agents (Phase 164). Each row is
    exactly what opencheck_lookup would return for that LEI, reduced to
    the table a list reader scans: name, jurisdiction, register status,
    the one-sentence verdict, risk and structural-context counts, coverage
    (how many of OpenCheck's sources apply and how many answered) and a
    ``degraded`` flag. Rows run two at a time against the shared upstream
    budgets, so twenty companies not seen recently take about two minutes.

    Args:
        leis: ISO 17442 Legal Entity Identifiers. At most 20 are screened;
            duplicates and malformed values are returned in ``rejected``,
            valid ones beyond the cap are counted in ``overflow``.
        deepen_top: How many top sources to deepen per company (0-10, default 5).

    A ``failed`` row (unknown LEI, upstream rate-limited) means that company
    was NOT screened — never read the batch as clean while ``failed`` or a
    row's ``degraded`` flag is non-empty. Rows are never ranked by
    severity: OpenCheck does not grade companies.
    """
    from .. import batch as _batch

    parsed = _batch.parse_lei_list("\n".join(str(v) for v in (leis or [])))
    rows: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    totals: dict[str, Any] = {}
    if parsed.leis:
        async for event, payload in _batch.run_batch(parsed.leis, deepen_top=deepen_top):
            if event == "row_done":
                rows.append(payload)
            elif event == "row_failed":
                failed.append(payload)
            else:
                totals = payload
    # Paste order, so the caller can line rows up with its own list.
    order = {lei: i for i, lei in enumerate(parsed.leis)}
    rows.sort(key=lambda r: order.get(r["lei"], len(order)))
    failed.sort(key=lambda r: order.get(r["lei"], len(order)))
    return {
        "cap": parsed.cap,
        "accepted": parsed.leis,
        "rejected": [r.to_dict() for r in parsed.rejected],
        "overflow": parsed.overflow,
        "rows": rows,
        "failed": failed,
        "counts": {
            "requested": totals.get("requested", len(parsed.leis)),
            "done": totals.get("done", len(rows)),
            "failed": totals.get("failed", len(failed)),
            "degraded": sum(1 for r in rows if r.get("degraded")) + len(failed),
        },
        "hint": (
            "Each row's risk_count counts findings (kind='risk'); context_count "
            "is structural context, not a finding. A failed row or degraded=true "
            "means that company was not fully screened. Call opencheck_lookup "
            "with a row's lei for the full report."
        ),
    }


_EXPORT_FORMATS = ("json", "jsonl", "senzing", "ftm")
_EXPORT_DELIVERIES = ("link", "inline")
_RECORD_TYPES = ("entity", "person", "relationship")
#: The most statements (or records) an inline answer carries unless the
#: caller asks for more. A large group's graph runs to thousands of
#: statements — tens of thousands of tokens — and an agent asking one
#: question of it should filter a downloaded file, not read it whole.
INLINE_DEFAULT_MAX = 200
INLINE_HARD_MAX = 5000


@mcp.tool(annotations=_READS)
@_with_budget
async def opencheck_export_bods(
    lei: str,
    format: str = "json",
    deepen_top: int = 5,
    include_subsidiaries: bool = False,
    delivery: str = "link",
    record_types: list[str] | None = None,
    max_statements: int = INLINE_DEFAULT_MAX,
) -> dict[str, Any]:
    """Export an entity's beneficial ownership graph as BODS v0.4 statements.

    By default (``delivery="link"``) the answer is small: counts by record
    type, the integrated-ownership and disclosure-status blocks, the licence
    notices and a ``download_url`` to the file itself. Fetch and filter that
    file in code when you can run code; it serves exactly the run this call
    made, for as long as the server holds it (``link_expires_at``, about 15
    minutes), costs no lookup, and answers 409 once the run has aged out.

    Args:
        lei: ISO 17442 Legal Entity Identifier (20 chars).
        format: "json" (list of BODS statement objects), "jsonl" (newline-delimited
            BODS string), "senzing" (Senzing JSON entity records, ready to load
            into Senzing for entity resolution), or "ftm" (FollowTheMoney
            entities, ready for OpenSanctions / OpenAleph / ftm-CLI workflows).
        deepen_top: How many top sources to deepen (0-10, default 5 — the same
            as opencheck_lookup, so an export after a lookup reuses its run).
        include_subsidiaries: Also fold in the GLEIF subsidiary network (direct
            and ultimate children, accounting consolidation) — the same merge as
            ``GET /export?subsidiaries=true``. Off by default: a large group adds
            hundreds of statements.
        delivery: "link" (default: counts plus ``download_url``) or "inline"
            (the statements or records in the answer itself).
        record_types: Inline only — keep these BODS record types ("entity",
            "person", "relationship"). Default: all.
        max_statements: Inline only — the most statements (or records) to
            return, default 200, at most 5000. ``total`` and ``truncated`` say
            what was left out; the cut is never silent.

    The result also carries ``integrated_ownership`` for ``json`` / ``jsonl``:
    each party above the subject with how much of it that party holds,
    directly and through companies it holds, one figure per source and never
    added across sources (T-Rank's integrated-ownership method). Context, not
    a risk finding — no threshold is applied.
    """
    from ..bods import map_to_ftm, map_to_senzing, unique_statements
    from ..gleif_throttle import discretionary as gleif_discretionary
    from ..routers.export import _merge_subsidiaries
    from ..routers.lookup import _lookup_impl as _lookup

    if format not in _EXPORT_FORMATS:
        return {
            "error": f"format must be 'json', 'jsonl', 'senzing' or 'ftm', got {format!r}"
        }
    if delivery not in _EXPORT_DELIVERIES:
        return {"error": f"delivery must be 'link' or 'inline', got {delivery!r}"}
    if record_types is not None:
        unknown = [t for t in record_types if t not in _RECORD_TYPES]
        if unknown:
            return {
                "error": f"record_types must be drawn from {list(_RECORD_TYPES)}, got {unknown!r}"
            }
    if not isinstance(max_statements, int) or not 1 <= max_statements <= INLINE_HARD_MAX:
        return {"error": f"max_statements must be 1-{INLINE_HARD_MAX}", "status": 400}
    try:
        resp = await _lookup(lei=lei, deepen_top=deepen_top)
    except HTTPException as exc:
        return _err(exc)

    subsidiary_statements = 0
    if include_subsidiaries:
        # Phase 255: the REST export's merge, deduplicated by statementId.
        with gleif_discretionary():
            resp, subsidiary_statements = await _merge_subsidiaries(resp)

    # One statement per record, in both deliveries: the file GET /export
    # serves is deduplicated this way, so the inline answer must be too, or the
    # two report different counts and inline hands over two readings of one
    # record (SHELL PLC's GLEIF statement, from the lookup and again from the
    # subsidiaries merge).
    unique = unique_statements(list(resp.bods or []))
    base: dict[str, Any] = {"lei": resp.lei, "format": format, "delivery": delivery}

    if delivery == "link":
        counts: dict[str, int] = {t: 0 for t in _RECORD_TYPES}
        for st in unique:
            rt = st.get("recordType")
            if rt in counts:
                counts[rt] += 1
        out: dict[str, Any] = {
            **base,
            "statement_count": len(unique),
            "statement_counts": counts,
            "subsidiary_statement_count": subsidiary_statements,
        }
        if format in ("senzing", "ftm"):
            out["record_count"] = len(
                (map_to_senzing if format == "senzing" else map_to_ftm)(unique)
            )
        else:
            out["integrated_ownership"] = _integrated_ownership_block(resp)
            out["disclosure_status"] = _disclosure_status_block(resp)
        out.update(_export_link(resp.lei or lei, format, deepen_top, include_subsidiaries))
        out["bods_issues"] = resp.bods_issues
        out["license_notices"] = resp.license_notices
        return out

    if format in ("senzing", "ftm"):
        records = (map_to_senzing if format == "senzing" else map_to_ftm)(unique)
        return {
            **base,
            "record_count": len(records),
            "records": records[:max_statements],
            "total": len(records),
            "truncated": len(records) > max_statements,
            "bods_issues": resp.bods_issues,
            "license_notices": resp.license_notices,
        }

    kept = [s for s in unique if record_types is None or s.get("recordType") in record_types]
    shown = kept[:max_statements]
    statements: Any = shown
    if format == "jsonl":
        statements = "\n".join(json.dumps(s) for s in shown)
    return {
        **base,
        "statement_count": len(unique),
        "subsidiary_statement_count": subsidiary_statements,
        "statements": statements,
        "total": len(kept),
        "truncated": len(kept) > len(shown),
        # Phase 339: each party above the subject with its integrated
        # ownership, per source — context, never a signal. The same figures
        # ride in the statements as a ``commenting`` annotation on the subject.
        "integrated_ownership": _integrated_ownership_block(resp),
        # What each source says about the owners — the same block
        # opencheck_lookup returns. It also rides in the statements as a
        # ``commenting`` annotation on the subject.
        "disclosure_status": _disclosure_status_block(resp),
        "bods_issues": resp.bods_issues,
        "license_notices": resp.license_notices,
    }


def _export_link(
    lei: str, format: str, deepen_top: int, include_subsidiaries: bool
) -> dict[str, Any]:
    """The ``download_url`` for the held run this export read, or the reason
    there is none. The URL names the run (``run=``), so ``GET /export`` serves
    that run or answers 409 — never a different check, never a fresh charge."""
    import time
    from datetime import UTC, datetime, timedelta
    from urllib.parse import urlencode

    from ..lookup_replay import _REPLAY_TTL_SECONDS, clamp_deepen_top, replay_entry
    from ..routers.saved_reports import _api_base

    dt = clamp_deepen_top(deepen_top)
    entry = replay_entry(lei, dt)
    if entry is None:
        return {
            "download_url": None,
            "download_unavailable": (
                "The server holds no completed run to link to. Call again with "
                "delivery='inline' for the statements in the answer."
            ),
        }
    params = {"lei": lei, "format": format, "deepen_top": dt, "run": entry.fetched_at}
    if include_subsidiaries:
        params["subsidiaries"] = "true"
    remaining = max(0.0, _REPLAY_TTL_SECONDS - (time.monotonic() - entry.stored))
    expires = datetime.now(UTC) + timedelta(seconds=remaining)
    return {
        "download_url": f"{_api_base()}/export?{urlencode(params)}",
        "run_completed_at": entry.fetched_at,
        "link_expires_at": expires.isoformat(timespec="seconds"),
        "download_note": (
            "GET this URL from code and filter the file there rather than "
            "reading it whole. It serves this run until link_expires_at and "
            "answers 409 after; it spends no lookup budget."
            + (
                " The subsidiary network is merged again when the file is served."
                if include_subsidiaries
                else ""
            )
        ),
    }


def _disclosure_status_block(resp: Any) -> dict[str, Any] | None:
    from .shaping import _disclosure_status

    return _disclosure_status(resp)


def _integrated_ownership_block(resp: Any) -> dict[str, Any] | None:
    from .shaping import _integrated_ownership

    return _integrated_ownership(resp)


async def _owners_network(
    lei: str, depth: int, deepen_top: int, threshold: float | None, rule_name: str | None
) -> tuple[Any, Any, Any]:
    """Phase 340: the lookup, the rule for its jurisdiction, then (``depth`` > 1)
    FullCheck's owner-ward hop on each corporate owner at or above the
    threshold. Raises HTTPException (lookup) or ValueError (rule)."""
    from .. import integrated_ownership as _io
    from .. import owners as _owners
    from ..cross_check import screened_statement_ids as _screened
    from ..routers.expand import _expand_one_layer
    from ..routers.lookup import _lookup_impl as _lookup
    from ..subject_profile import subject_statements

    resp = await _lookup(lei=lei, deepen_top=deepen_top)
    rule = _owners.resolve_rule(resp.jurisdiction, threshold, rule_name)
    bods = list(resp.bods or [])
    subject_ids = [
        s["statementId"] for s in subject_statements(resp.lei or lei, bods)
        if isinstance(s.get("statementId"), str)
    ]
    payload = getattr(resp, "integrated_ownership", None)
    as_of = (payload or {}).get("as_of") or _owners.default_as_of()
    if payload is None or payload.get("subject_ids") != subject_ids:
        payload = _io.listed(bods, subject_ids, as_of)

    hop_degraded: list[dict[str, Any]] = []

    async def hop(owner_lei: str, anchor: str) -> list[dict[str, Any]]:
        layer, _signals, degraded = await _expand_one_layer(owner_lei, anchor)
        hop_degraded.extend({**d, "lei": owner_lei} for d in degraded)
        return layer

    net = await _owners.grow(
        bods, subject_ids, payload, rule, depth, hop, as_of, subject_lei=resp.lei
    )
    net.degraded = [*(getattr(resp, "degraded_sources", None) or []), *hop_degraded]
    net.screened = _screened(bods, resp.lei)
    return resp, net, rule


def _depth_error(depth: int) -> dict[str, Any] | None:
    from .. import owners as _owners

    if not isinstance(depth, int) or not 1 <= depth <= _owners.MAX_DEPTH:
        return {"error": f"depth must be 1, 2 or {_owners.MAX_DEPTH}", "status": 400}
    return None


@mcp.tool(annotations=_READS)
@_with_budget
async def opencheck_owners(
    lei: str,
    threshold: float | None = None,
    rule: str | None = None,
    depth: int = 1,
    deepen_top: int = 5,
) -> dict[str, Any]:
    """Who owns this company above a threshold — calculated and declared.

    Returns four lists:
    - ``calculated_owners``: every person or company whose integrated ownership
      of the company (shares multiplied along each path, added across paths)
      meets the threshold, one figure per source — never added across sources.
      ``position`` is "above", or "may_be_above" when a band straddles the
      threshold or a share on the path is not stated (read that as unknown).
      ``matched_by`` "name" marks a row joining two sources' records of one
      name, with no shared identifier: one owner, a figure from each source.
      There a figure may also be "below", beside another source's above it.
      ``undated`` marks a figure resting on a holding no source dates (read
      as current, may have ended); ``undated_note`` then says so.
    - ``declared_beneficial_owners``: the people the registers themselves flag
      as beneficial owners of the company, with the nature of their interest.
    - ``registered_controllers``: legal entities a beneficial ownership
      register names as controlling the company where its chain stops at a
      company or public body (a UK relevant legal entity, say) — not natural
      persons, so never in the beneficial-owner list.
    - ``in_both``: the parties in a calculated list and a register list
      (same record or register identifier, never a name alone).
    Under the EU AML Regulation's own 25% rule, ``owners_through_control``
    adds the people it reaches through control although their multiplied share
    is lower (Articles 53 and 54: 60% of a company that holds 30%). ``result``
    is "meets", or "may_meet" when a band or unstated share leaves it open;
    ``routes`` says how, per source. ``applied`` is false under any other rule.
    ``owners_through_rights`` (same rule) lists parties whose voting rights,
    or rights to profits or surplus assets, come to 25% or more and who are
    not already listed for shares or control (Article 52(1)). ``right`` says
    which; report it as that right, never as a share, and never add the two.
    ``entity_rule`` is set when the entity is a foundation, trust, association
    or fund: the 25% test is for companies, and ``article`` and ``counts`` say
    whom the Regulation counts instead. For a foundation or trust, ``people``
    lists who the sources record in those positions and ``roles_not_given``
    the positions no source gives: say both, and never "no beneficial owner".
    A founder or settlor whose role has ``ended`` was removed from the record
    on that date: say so, and count them apart.
    ``owners_through_arrangements`` lists the same people for a foundation or
    trust in the company's chain (Article 55). ``senior_managers`` is set only
    when no person is found to own a company: name them as senior managers,
    never as beneficial owners, and say when ``executive`` is null that the
    register does not say who is executive.
    Plus ``rule`` (the threshold applied, and why), ``chain_stops`` (companies
    above the threshold whose own owners were not reached),
    ``listed_without_a_figure`` (voting rights only, or formerly),
    ``largest_below_threshold`` (up to five named holders under it) and
    ``unnamed_holdings`` (a share whose holders the source does not name, such
    as small shareholders, or the company's own treasury shares: not a
    shareholder, and never counted as one).
    ``by_source`` is the table the report shows: one row per direct owner, one
    cell per source, with ``differs`` where two sources give figures that
    cannot both be right, ``matched_by`` "name" where the records share no
    identifier, and ``others`` for a source that names nobody. Report a
    difference; never average the figures or pick one.
    A name filed in another script keeps its script in ``name``; ``name_latin``
    is how to read it, so give both. ``name_latin_basis`` says who spelled it
    so: ``source_name``, ``gleif_name``, or ``transliteration`` (OpenCheck's
    own spelling, not a name the party is known to use).
    ``degraded_sources`` lists the checks that did not fully run, as on
    opencheck_lookup: with any, the screening is incomplete. Calculated
    figures are arithmetic on filings, never a determination that anyone is a
    beneficial owner; nothing here is a risk signal. The one finding is
    ``sanctions_ownership_test``: the lookup's own computed sanctions 50%
    rule for OFAC, the EU, the UK and Canada, side by side — from parties
    designated under each regime and matched on an identifier or with
    corroboration. OFAC is ownership only. For the EU and the UK, voting
    rights or board power make it "may meet" only (``test: control``), as
    context; Canada counts voting rights (``limb: votes``) and reads board
    power as "may meet" only (``limb: board``). Never a determination
    that the company is sanctioned. ``status`` is meets, may_meet, not_met or
    no_designated_holder; ``not_counted`` lists name-only matches left out;
    ``subject_designated`` names the regimes the company itself is listed
    under; ``holders_screened`` says whether every named holder was screened
    (``all`` true, false, or null when that cannot be said).

    Args:
        lei: ISO 17442 Legal Entity Identifier (20 chars).
        threshold: Percentage (0-100), reported as your own (``rule.basis``
            "caller"), never as the law's. Default: the company's national rule
            (e.g. Estonia more than 25%, Ukraine 25% or more), or 25% or more
            where OpenCheck records none.
        rule: "national" (the jurisdiction's "more than" / "or more" reading)
            or "amlr" (25% or more, EU AML Regulation 2024/1624). Optional.
        depth: 1 (default, the lookup's own reach — same cost as
            opencheck_lookup), 2 or 3: also look up each corporate owner at or
            above the threshold, up to 10 extra lookups per call.
        deepen_top: How many top sources to deepen (0-10, default 5).
    """
    from .. import identifiers
    from .. import owners as _owners

    bad = _depth_error(depth)
    if bad:
        return bad
    norm = (lei or "").strip().upper()
    if not identifiers.LEI_PATH_SHAPE.match(norm):
        return {"error": f"{norm!r} is not a valid LEI (20-character alphanumeric).", "status": 400}
    try:
        resp, net, the_rule = await _owners_network(norm, depth, deepen_top, threshold, rule)
    except HTTPException as exc:
        return _err(exc)
    except ValueError as exc:
        return {"error": str(exc), "status": 400}
    return _owners.owners_answer(
        lei=resp.lei,
        legal_name=resp.legal_name,
        jurisdiction=resp.jurisdiction,
        net=net,
        rule=the_rule,
        depth=depth,
        as_of=net.payload.get("as_of") or _owners.default_as_of(),
        license_notices=list(resp.license_notices or []),
        risk_signals=list(getattr(resp, "risk_signals", None) or []),
        disclosure=_disclosure_status_block(resp),
        comparison=(getattr(resp, "ownership_answer", None) or {}).get("comparison"),
    )


# Phase 341: ``structured_output=False``. With a ``list[...]`` return type
# the SDK builds an output schema and serialises the result as structured
# content, which cannot hold an ``Image`` — every call failed in production
# with "Unable to serialize unknown type". Unstructured, the list is returned
# as the content blocks themselves: the JSON text and the SVG image.
@mcp.tool(structured_output=False, annotations=_READS)
@_with_budget
async def opencheck_ownership_map(
    lei: str, source: str | None = None, depth: int = 1, deepen_top: int = 5
) -> list[Any]:
    """Map who owns a company: one SVG image plus a text table of every edge.

    Draws the company and every party above it — ownership and control edges
    from every source, each edge labelled with its source (officers and board
    roles, company secretaries included, are left out). Each holder shows its
    integrated ownership figure, one per source, never added. The JSON part
    opens with a one-sentence ``summary``, carries the same edges as rows
    (owner, interest, owned, source, current/ended), lists GLEIF reporting
    exceptions under ``reporting_exceptions`` (a filing that names no parent,
    so never drawn as one) and a parent GLEIF records as withheld under
    ``undisclosed_parents`` (drawn once, whatever levels it is filed at), and
    links to the interactive FullCheck view; the
    image draws at most 16 edges.

    ``paths_to_the_top`` is the same map as text: one route per last known
    owner, that owner first and this company last, with why each path ends.

    ``chain_entities`` describes each company above this one, nearest first:
    LEI, register numbers, legal form, jurisdiction, and its current holdings
    (shares, votes, other interests, since when, by which source). A null is a
    field the source did not publish: say so, never "none". Use it when the
    question is what the companies between this one and its owners are.

    A name filed in another script has its reading beside it: ``owner_latin``,
    ``owned_latin`` and ``name_latin``, each with a ``_basis``, as on
    opencheck_owners.

    Args:
        lei: ISO 17442 Legal Entity Identifier (20 chars).
        source: Optional — draw one source only (its id, e.g. "companies_house",
            or its name).
        depth: 1 (default), 2 or 3 — as opencheck_owners: also look up each
            corporate owner at or above the company's national threshold.
        deepen_top: How many top sources to deepen (0-10, default 5).
    """
    from mcp.server.mcpserver import Image
    from mcp.types import TextContent

    from .. import identifiers
    from .. import owners as _owners

    def _text(obj: dict[str, Any]) -> TextContent:
        return TextContent(type="text", text=json.dumps(obj, ensure_ascii=False))

    bad = _depth_error(depth)
    if bad:
        return [_text(bad)]
    norm = (lei or "").strip().upper()
    if not identifiers.LEI_PATH_SHAPE.match(norm):
        return [_text({"error": f"{norm!r} is not a valid LEI (20-character alphanumeric).", "status": 400})]
    try:
        resp, net, _rule = await _owners_network(norm, depth, deepen_top, None, None)
    except HTTPException as exc:
        return [_text(_err(exc))]
    answer, svg = _owners.ownership_map(
        lei=resp.lei, legal_name=resp.legal_name, net=net, source=source,
        as_of=net.payload.get("as_of") or _owners.default_as_of(),
    )
    answer["license_notices"] = list(resp.license_notices or [])
    out: list[Any] = [_text(answer)]
    if svg:
        out.append(Image(data=svg.encode("utf-8"), format="svg+xml"))
    return out


@mcp.tool(annotations=_READS)
async def opencheck_person_check(
    name: str, birth_year: int | None = None
) -> dict[str, Any]:
    """Screen one person for PEP / sanctions / offshore-leaks signals.

    BackgroundCheck for agents: fans the name out across every
    person-capable source (Companies House officers, OpenSanctions,
    EveryPolitician, Wikidata, OpenAleph), scores each hit against the
    queried name, and derives risk signals from matches that pass the
    name bar. A match is strong only when a birth year agrees too; the
    rest are listed as name-only matches, which may be different people.

    Args:
        name: Person name to screen (e.g. an officer or beneficial owner
            from an opencheck_lookup result).
        birth_year: Known birth year — corroborates name matches where
            the source record carries a date of birth.

    Screening is name-based: results are potential matches with their
    evidence, never confirmed identities, and a non-hit is not proof of
    absence. Heed the caveats in the response.
    """
    from ..routers.person_check import _person_check_impl as _check

    if len(name.strip()) < 2:
        return {"error": "name must be at least 2 characters"}
    if birth_year is not None and not 1900 <= birth_year <= 2026:
        return {"error": "birth_year must be between 1900 and 2026"}
    resp = await _check(name=name.strip(), birth_year=birth_year)
    return shaping.shape_person_check(resp)


@mcp.tool(annotations=_READS)
async def opencheck_person_positions(scheme: str, id: str, country: str | None = None) -> dict[str, Any]:
    """List one person's positions across companies, keyed by a register's
    own person key — never by name.

    Two keys are accepted:
      - ``EE-ARIREGISTER-HASH``: the Estonian e-Business Register's
        pseudonymous person key (a UUID). It appears in an Estonian
        company's BODS person statement as an ``identifying`` annotation
        ("Identifier <uuid> (scheme EE-ARIREGISTER-HASH; ...)") from
        opencheck_lookup / opencheck_export_bods. Answers from the daily
        index: every company whose current lists name the person, with the
        list, role, since-date and share.
      - ``GB-COH-OFFICER``: a Companies House officer id (from a
        Companies House hit in opencheck_person_check). Answers with the
        officer's appointments.

    The key is the register's assertion that the rows are one person, but
    neither register guarantees one key per person; read ``caveat``. The
    Estonian files hold current rows only, so ended roles and deleted
    companies are not listed.

    For a **legal person** (a company) on the Estonian register, two more
    keys list every company it has held a role in — shareholder, founder,
    partner, pledgee — current and ended, **deleted companies included**,
    read from the register's REST service (one call, cached a day):
      - ``EE-ARIREGISTER``: an Estonian registry code (8 digits).
      - ``EE-ARIREGISTER-FOREIGN``: a foreign company's code as the Estonian
        register records it, with ``country`` (ISO alpha-3, e.g. ``LVA``).
    The answer has ``status`` (``ok`` / ``not_configured`` / ``unavailable``
    — an unread list is never "no companies") and ``companies[]`` with
    ``relations[]``. A role is the register's record, not a
    beneficial ownership finding.

    Args:
        scheme: ``EE-ARIREGISTER-HASH``, ``GB-COH-OFFICER``,
            ``EE-ARIREGISTER`` or ``EE-ARIREGISTER-FOREIGN``.
        id: The key.
        country: With ``EE-ARIREGISTER-FOREIGN``: the code's ISO alpha-3 country.
    """
    from fastapi import HTTPException

    from ..routers.person_check import (
        EE_PERSON_SCHEME,
        _ee_person_appointments,
        _person_appointments_impl,
    )

    scheme = (scheme or "").strip().upper()
    if scheme in ("EE-ARIREGISTER", "EE-ARIREGISTER-FOREIGN"):
        from ..routers.person_check import ee_legal_person_relations

        if scheme == "EE-ARIREGISTER-FOREIGN" and not (country or "").strip():
            return {"error": "EE-ARIREGISTER-FOREIGN needs country (ISO alpha-3, e.g. LVA)"}
        try:
            rel = await ee_legal_person_relations(
                id, "EST" if scheme == "EE-ARIREGISTER" else country,
            )
        except HTTPException as exc:
            return {"error": str(exc.detail)}
        result = rel.model_dump(exclude_none=True)
        if len(result.get("companies") or []) > MCP_RELATIONS_SHOWN:
            result["companies"] = result["companies"][:MCP_RELATIONS_SHOWN]
            result["truncated"] = True
        return result
    try:
        if scheme == EE_PERSON_SCHEME:
            resp = _ee_person_appointments(id)
        elif scheme == "GB-COH-OFFICER":
            if len((id or "").strip()) < 8:
                return {"error": "a Companies House officer id is at least 8 characters"}
            resp = await _person_appointments_impl(id.strip())
        else:
            return {
                "error": f"scheme must be {EE_PERSON_SCHEME}, GB-COH-OFFICER, "
                "EE-ARIREGISTER or EE-ARIREGISTER-FOREIGN",
            }
    except HTTPException as exc:
        return {"error": str(exc.detail)}
    out = resp.model_dump(exclude={"bods"}, exclude_none=True)
    shown = out.get("appointments") or []
    if len(shown) > MCP_POSITIONS_SHOWN:
        out["appointments"] = shown[:MCP_POSITIONS_SHOWN]
        out["truncated"] = True
    return out


#: Positions one opencheck_person_positions answer carries; ``total_results``
#: still counts all of them.
MCP_POSITIONS_SHOWN = 100
#: Companies one legal-person answer carries; ``total`` still counts all.
MCP_RELATIONS_SHOWN = 100


@mcp.tool(annotations=_SAVES)
@_with_budget
async def opencheck_save_report(lei: str, deepen_top: int = 5) -> dict[str, Any]:
    """Keep a check of an LEI as a saved report: a link to exactly what
    OpenCheck found, on this date, that does not change afterwards.

    Runs (or reuses, if it finished in the last 15 minutes) the same check as
    opencheck_lookup, then saves the server's own copy of that run. Returns the
    report ``url``, the ``content_hash`` (SHA-256 of the saved JSON at
    ``json_url``), ``saved_at`` / ``expires_at`` and a ``manage_token`` — the
    only way to extend or delete the report; keep it private, it is not shown
    again. The saved report holds QuickCheck and FullCheck findings only
    (no summary, Background check, Subsidiaries, History or ESG).

    Args:
        lei: ISO 17442 Legal Entity Identifier (20 chars).
        deepen_top: How many top sources to deepen (0-10, default 5).

    Tell the reader the report is a record from ``saved_at`` and is not
    re-checked. Some sources are CC-BY-NC: see ``licensing``.
    """
    import asyncio

    from .. import saved_reports as _sr
    from ..licensing import assess as _assess
    from ..routers.lookup import _lookup_impl as _lookup
    from ..routers.saved_reports import _api_base, _with_url

    store = _sr.get_store()
    if store is None:
        return {"error": "Saved reports are not enabled on this instance.", "status": 503}
    try:
        # Phase 234: the same per-address save quota as POST /saved-reports,
        # checked before the lookup so a refused save runs nothing.
        _sr.check_client_quota()
    except _sr.SavedReportError as exc:
        return {"error": str(exc), "status": exc.status, "code": exc.code}
    try:
        resp = await _lookup(lei=lei, deepen_top=deepen_top)
    except HTTPException as exc:
        return _err(exc)
    if not resp.run_completed_at:
        return {"error": "The check did not finish, so there is nothing to save. Run it again.", "status": 409}
    try:
        out = await asyncio.to_thread(
            _sr.save_from_replay,
            store,
            lei=resp.lei or lei,
            run_completed_at=resp.run_completed_at,
            deepen_top=deepen_top,
        )
    except _sr.SavedReportError as exc:
        return {"error": str(exc), "status": exc.status, "code": exc.code}
    _sr.spend_client_quota()
    meta = _with_url(out)
    return {
        "report_id": meta["report_id"],
        "url": meta["url"],
        "json_url": f"{_api_base()}/saved-reports/{meta['report_id']}.json",
        "content_hash": meta["content_hash"],
        "lei": meta["lei"],
        "legal_name": meta.get("legal_name"),
        "run_completed_at": resp.run_completed_at,
        "saved_at": meta["saved_at"],
        "expires_at": meta["expires_at"],
        "manage_token": meta["manage_token"],
        "verdict": resp.verdict,
        "licensing": _assess(_sr._contributing_ids(resp)).headline,
        "note": (
            "A record of this check as it stood when saved; nothing in it is re-checked. "
            "Verify with: curl -s <json_url> | shasum -a 256"
        ),
    }


@mcp.tool(annotations=_READS)
async def opencheck_subsidiaries(
    lei: str, format: str = "summary", include_declared: bool = False
) -> dict[str, Any]:
    """What a legal entity consolidates: its GLEIF subsidiary network.

    GLEIF Level 2 direct and ultimate children (accounting consolidation — a
    consolidating parent need not be a shareholder, and GLEIF publishes no
    percentages). Returns counts, per-jurisdiction and per-country breakdowns
    and one row per child; ``format="bods"`` adds the network as BODS v0.4
    statements (one relationship per parent–child pair, dated from GLEIF's
    relationship records, with the direct parent drawn where GLEIF names one).

    Args:
        lei: ISO 17442 Legal Entity Identifier (20 chars).
        format: "summary" (default) or "bods" (adds ``bods``: the statements).
        include_declared: Also return the subsidiary lists OpenCheck holds from
            other sources — the OECD-UNSD MEIP register, EITI and Global Energy
            Monitor — kept apart per source. These are rows, not BODS, and they
            measure different things from GLEIF and from each other.
    """
    from .. import identifiers
    from ..gleif_throttle import discretionary as gleif_discretionary
    from ..sources import REGISTRY
    from ..subsidiaries import assemble_subsidiaries
    from ..subsidiaries_declared import assemble_declared

    if format not in ("summary", "bods"):
        return {"error": f"format must be 'summary' or 'bods', got {format!r}"}
    norm = (lei or "").strip().upper()
    if not identifiers.LEI_PATH_SHAPE.match(norm):
        return {"error": f"{norm!r} is not a valid LEI (20-character alphanumeric).", "status": 400}
    check_digit_error = identifiers.lei_check_digit_error(norm)
    if check_digit_error:
        return {"error": check_digit_error, "status": 400}

    with gleif_discretionary():
        network = await assemble_subsidiaries(norm, include_bods=(format == "bods"))
    out: dict[str, Any] = {**network}
    if format != "bods":
        out.pop("bods", None)
    else:
        out["statement_count"] = len(network.get("bods") or [])
    out["measures"] = (
        "GLEIF Level 2 accounting consolidation: entities that hold an LEI and "
        "report this entity as their direct or ultimate consolidating parent. "
        "Subsidiaries without an LEI, or that report no parent, are not here."
    )
    notices = [_license_notice(REGISTRY.get("gleif"))]
    if include_declared:
        declared = await assemble_declared(norm)
        out["declared"] = declared
        for src in declared.get("sources") or []:
            if src.get("covered"):
                notices.append(_license_notice(REGISTRY.get(src.get("id"))))
    out["license_notices"] = [n for n in notices if n]
    return out


def _license_notice(adapter: Any) -> dict[str, str] | None:
    if adapter is None:
        return None
    info = adapter.info
    return {
        "source_id": info.id,
        "license": info.license,
        "attribution": info.attribution,
    }


@mcp.tool(annotations=_READS)
@_with_budget
async def opencheck_discrepancy_note(
    lei: str | None = None, scheme: str | None = None, id: str | None = None, deepen_top: int = 5
) -> dict[str, Any]:
    """A discrepancy note to hand a register-record disagreement back to the
    register that holds it — one note per register, as Markdown.

    Runs (or reuses) the same check as opencheck_lookup / opencheck_register_lookup
    and reads its "Records compared" finding: where two published records of the
    company disagree on register status or jurisdiction, each register holding a
    disputed value (GLEIF included) gets a note stating the field, its own value,
    the conflicting value and source with its licence, the dates each was stated
    and retrieved, and where that register takes discrepancy reports. It describes
    and never alleges which record is right, and it is not a beneficial ownership
    discrepancy report under the AMLR or the UK PSC rules — the note says so.

    Args:
        lei: ISO 17442 Legal Entity Identifier (20 chars), or
        scheme + id: a register scheme and number (e.g. GB-COH, OC346224) for a
            company with no LEI.
        deepen_top: How many top sources to deepen (0-10, default 5).

    Returns ``markdown`` (the notes, separated by a rule), ``notes`` (who each is
    addressed to, the fields, the reporting route) and ``saved_report`` null —
    save the report with opencheck_save_report first and use the REST route with
    saved_report_id to get a verifiable link and SHA-256 in the footer. With no
    qualifying disagreement the result says so (``status`` 404) and carries no
    note.
    """
    from ..discrepancy_note import build_notes, render_markdown, summary
    from ..routers.lookup import _lookup_impl as _lookup
    from ..routers.lookup import _register_lookup_impl as _register_lookup

    try:
        if lei:
            resp = await _lookup(lei=lei, deepen_top=deepen_top)
        elif scheme and id:
            resp = await _register_lookup(scheme, id, deepen_top=deepen_top)
        else:
            return {"error": "Give an LEI, or a register scheme and id.", "status": 400}
    except HTTPException as exc:
        return _err(exc)
    notes = build_notes(resp.model_dump())
    if not notes:
        return {
            "error": "This run found no disagreement between register records, so there is no discrepancy note.",
            "status": 404,
            "subject": resp.lei or f"{scheme}:{id}",
        }
    out = summary(notes)
    out["subject"] = resp.lei or f"{scheme}:{id}"
    out["markdown"] = render_markdown(notes)
    out["saved_report"] = None
    return out


#: The same cap ``GET /knowability`` applies.
_KNOWABILITY_MAX_CODES = 40


@mcp.tool(annotations=_READS_LOCAL)
async def opencheck_knowability(jurisdictions: list[str]) -> dict[str, Any]:
    """What can be known about a company's owners in each jurisdiction —
    before a lookup, without spending one.

    One dated statement per ISO 3166-1 alpha-2 code (``US-DE`` style
    subdivisions accepted): what the beneficial ownership register publishes,
    who may see it (``access``: public · public_with_registration_or_justification
    · legitimate_interest · restricted_no_lia_route_yet ·
    authorities_and_obliged_entities_only · authorities_only · no_register ·
    in_progress), when
    that changed or will change, the sources behind the row, and which
    OpenCheck sources read the country (``opencheck_reads``, with whether each
    reads beneficial owners or only officers and shareholders). The sentence
    is rendered verbatim on the results page; ``as_of`` dates it.
    ``field_sources`` says, per code, which OpenCheck source supplies each
    field (identity, status, officers, shareholders, beneficial owners,
    parent, history), with its tier and licence; ``everywhere`` lists the
    sources that supply a field in every country.

    Call it with a search candidate's ``jurisdiction`` before
    opencheck_lookup / opencheck_register_lookup, to set expectations — a
    Cypriot company's check can list officers but no beneficial owners because
    Cyprus publishes none — and afterwards, to explain a thin result as the
    register's limit rather than a finding. A code OpenCheck holds no notes for
    is answered with ``stated_absence: true``, never an error; ``known_codes``
    lists the codes the table holds. Reads a synced table and the adapter
    registry only: no source is called and no lookup budget is spent.

    Args:
        jurisdictions: Country codes, subject first — e.g. ``["CY"]`` or
            ``["GB", "KY", "US-DE"]``. At most 40.
    """
    from datetime import date

    from ..knowability import GENERATED_AT, JURISDICTIONS, statements_for
    from .. import field_sources as _fs

    codes = [c.strip().upper() for c in jurisdictions or [] if isinstance(c, str) and c.strip()]
    if not codes:
        return {"error": "Give at least one ISO 3166-1 alpha-2 country code.", "status": 400}
    bad = [c for c in codes if not (2 <= len(c) <= 6 and c[:2].isalpha())]
    if bad:
        return {"error": f"Not a country code: {', '.join(bad)}", "status": 400}
    codes = codes[:_KNOWABILITY_MAX_CODES]
    today = date.today()
    return shaping.shape_knowability(
        statements_for(codes, today),
        sorted(JURISDICTIONS),
        GENERATED_AT,
        today.isoformat(),
        shaping.shape_field_sources(
            [_fs.field_sources(c) for c in dict.fromkeys(codes)], _fs.everywhere()
        ),
    )


@mcp.tool(annotations=_READS_LOCAL)
async def opencheck_list_sources() -> dict[str, Any]:
    """List the data sources OpenCheck consults, with licence and live status."""
    from ..routers.health import sources as _sources

    resp = await _sources()
    return shaping.shape_sources(resp)


# Tool names in declaration order — reused by the /.well-known/mcp.json descriptor.
TOOL_NAMES = [
    "opencheck_search",
    "opencheck_resolve_national_id",
    "opencheck_lookup",
    "opencheck_register_lookup",
    "opencheck_batch_lookup",
    "opencheck_export_bods",
    "opencheck_subsidiaries",
    "opencheck_owners",
    "opencheck_ownership_map",
    "opencheck_person_check",
    "opencheck_person_positions",
    "opencheck_save_report",
    "opencheck_discrepancy_note",
    "opencheck_knowability",
    "opencheck_list_sources",
]
