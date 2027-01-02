"""Response-shaping for the MCP tools.

MCP tools must return compact, agent-readable structured content — not the full
``LookupResponse`` blob the REST API serves to the rich web UI. These helpers
flatten the pipeline output into the minimum an agent needs to reason about an
entity, while preserving licence notices (several sources are CC-BY-NC) so an
agent never redistributes restricted data unknowingly. The full machine-readable
ownership graph is available on demand via the ``opencheck_export_bods`` tool.
"""

from __future__ import annotations

from typing import Any

from .. import lei_registration as _lei_reg
from .. import lei_successor as _lei_succ
from ..coverage import coverage_sentence, is_gleif_anchored, source_coverage
from ..latin_names import LatinNames
from ..risk import degraded_caution
from ..signal_tally import lead_phrase, tally
from ..sources import REGISTRY
from ..verdict import is_name_only_lead, lead_party_keys


def _subject_identifiers(bods: list[dict[str, Any]], lei: str) -> list[dict[str, str]]:
    """Pull the cross-reference identifiers off the subject's GLEIF entity statement.

    The GLEIF entity statement for the queried LEI carries the richest identifier
    set (LEI, BIC, MIC, ISIN, OpenCorporates, S&P CIQ, QCC, national register id)
    — the "LEI as a connector" payload. Find that statement by matching an
    ``XI-LEI`` identifier equal to ``lei``; fall back to any entity statement
    that contains the LEI. ``lei`` may also be a ``SCHEME:id`` register
    reference (Phase 290), matched through ``subject_profile.is_subject``.
    """
    from ..subject_profile import is_subject

    for stmt in bods:
        if stmt.get("recordType") != "entity":
            continue
        idents = (stmt.get("recordDetails") or {}).get("identifiers") or []
        if is_subject(stmt, lei):
            return [
                {
                    k: v
                    for k, v in (
                        ("scheme", i.get("scheme")),
                        ("schemeName", i.get("schemeName")),
                        ("id", i.get("id")),
                        ("uri", i.get("uri")),
                    )
                    if v
                }
                for i in idents
            ]
    return []


def _sources_summary(
    hits: list[Any],
    errors: dict[str, str],
    applicable: list[str] | None = None,
) -> list[dict[str, Any]]:
    """One row per applicable source: did it return data, under what licence.

    Phase 241: every applicable source has a row, including one that
    answered with no record — before, only sources with a result or an
    error appeared, so "found" could only ever be counted against itself.
    ``answered`` is false only for a source that errored and returned
    nothing; ``no_record`` marks one that answered and holds nothing here.
    """
    by_source: dict[str, dict[str, Any]] = {}
    for sid in applicable or []:
        by_source.setdefault(sid, {"id": sid, "found": False})
    for h in hits:
        row = by_source.setdefault(h.source_id, {"id": h.source_id, "found": False})
        raw = h.raw if isinstance(h.raw, dict) else {}
        if raw.get("not_found"):
            # A coverage-note card (INPI with no RNE record): the source
            # answered, and the answer is that it holds nothing.
            if raw.get("coverage_note"):
                row["note"] = raw["coverage_note"]
            continue
        if not h.is_stub:
            row["found"] = True
        # Links to the register's own documents (filed accounts, a gazette's
        # act, a filing), newest first. OpenCheck has not read them; only a
        # source that lists some carries the key.
        docs = [d.model_dump() if hasattr(d, "model_dump") else d for d in getattr(h, "documents", None) or []]
        if docs:
            row.setdefault("documents", []).extend(docs)
            row["documents_total"] = row.get("documents_total", 0) + (
                getattr(h, "documents_total", 0) or len(docs)
            )
    for sid, msg in (errors or {}).items():
        by_source.setdefault(sid, {"id": sid, "found": False})["error"] = msg

    for sid, row in by_source.items():
        row["answered"] = row["found"] or "error" not in row
        row["no_record"] = not row["found"] and "error" not in row
        adapter = REGISTRY.get(sid)
        if adapter is not None:
            row["name"] = adapter.info.name
            row["license"] = adapter.info.license
    return sorted(by_source.values(), key=lambda r: (not r["found"], r["id"]))


#: A signal without a ``kind`` is a risk finding — the same default
#: ``lib/signalKind.ts`` applies on the web, so the two surfaces cannot split
#: the same list differently.
_DEFAULT_KIND = "risk"


def _shape_risk(signals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The signal list as an agent should read it.

    Phase 153. Two things the first version dropped, and both mattered:

    * **``kind``.** Phases 111/116 split every signal into a *risk finding*
      and a *structural context* observation, and the results page, the PDF
      and the share card all render the two apart. The MCP row carried
      ``code``/``severity``/``confidence``/``summary`` and nothing else, so
      an agent reading ``"Risk signals: GLEIF_REPORTING_EXCEPTION,
      NON_EU_JURISDICTION, ..."`` on Shell plc reported four risk signals,
      two of which the product itself says are not findings — the Phase 111
      failure, on the surface most likely to be quoted verbatim.
    * **Merging.** Per-bundle context signals (``NON_EU_JURISDICTION`` fires
      once per source that deepened) crossed the wire as four identical rows.
      Rows that say the same thing collapse into one, and the sources that
      said it ride along as ``sources`` — so "N sources report X" is still
      answerable without four copies of X.
    """
    merged: dict[tuple[str, str, str], dict[str, Any]] = {}
    leads = [s for s in signals or [] if is_name_only_lead(s)]
    party_of = {id(s): key for s, key in zip(leads, lead_party_keys(leads), strict=True)}
    for s in signals or []:
        code = s.get("code")
        if not code:
            continue
        kind = s.get("kind") or _DEFAULT_KIND
        summary = s.get("summary") or ""
        # The risk-signal counts ticket (7 Dec 2026): a name-only lead is
        # folded per related party — five records sharing James J. Murphy's
        # name are one row with ``records: 5``, as the verdict counts them,
        # not five rows (each record's summary differs, so merging on the
        # summary kept them apart and ``counts.risk_signals`` read 7).
        lead = is_name_only_lead(s)
        key = (
            (str(code), str(kind), "lead:" + party_of[id(s)])
            if lead
            else (str(code), str(kind), str(summary))
        )
        row = merged.get(key)
        if row is None:
            row = {
                k: s.get(k)
                for k in ("code", "severity", "confidence", "summary")
                if s.get(k) is not None
            }
            row["kind"] = kind
            if lead:
                row["name_only_lead"] = True
                row["records"] = 0
            row["sources"] = []
            merged[key] = row
        if lead:
            row["records"] += 1
        # A code collapsed across sources upstream (NON_EU_JURISDICTION,
        # Phase 259) names every contributing source in
        # ``evidence.reported_by``; ``source_id`` alone is only the first.
        reported_by = (s.get("evidence") or {}).get("reported_by")
        sids = (
            [x for x in reported_by if isinstance(x, str) and x]
            if isinstance(reported_by, list) and reported_by
            else [s.get("source_id")]
        )
        for sid in sids:
            if sid and sid not in row["sources"]:
                row["sources"].append(sid)
    return list(merged.values())


def _codes_by_kind(risk: list[dict[str, Any]], kind: str) -> str:
    return ", ".join(dict.fromkeys(r["code"] for r in risk if r.get("kind") == kind))


def _leads_note(counted: Any) -> str:
    """The summary's clause for name-only leads, in the verdict's terms."""
    if not counted.lead_parties:
        return ""
    return (
        f" Possible name-only matches to review, not findings: "
        f"{lead_phrase(counted)} ({', '.join(counted.lead_codes)})."
    )


def _licensing(
    sources: list[dict[str, Any]], signals: list[dict[str, Any]] | None
) -> dict[str, Any] | None:
    """The composite licence verdict over the sources that contributed: the
    ones that returned a record and the ones only the risk signals quote
    (``licensing.answer_source_ids``).

    ``license_notices`` carries only the per-bundle notices adapters attach
    themselves, which is usually nothing — a Shell plc lookup holding
    CC-BY-NC OpenSanctions and share-alike OpenCorporates statements shipped
    ``license_notices: []`` to agents while the web Download panel said
    "NOT for commercial use". The same ``licensing.assess`` the panel calls
    (via ``/license-matrix?sources=``) answers here, over the same
    sources, so the two surfaces cannot disagree.
    """
    from ..licensing import answer_source_ids, assess

    ids = answer_source_ids((s["id"] for s in sources if s.get("found")), signals)
    if not ids:
        return None
    a = assess(ids)
    return {
        "commercial_use": a.commercial_use,
        "attribution_required": a.attribution_required,
        "share_alike": a.share_alike,
        "headline": a.headline,
        "warnings": list(a.warnings),
    }


def _compact_statement(st: dict[str, Any]) -> dict[str, Any]:
    """The agent-facing slice of a knowability statement: the sentence and
    the provenance a reader needs to weigh it, not the full field list."""
    return {
        "code": st.get("code"),
        "name": st.get("name"),
        "sentence": st.get("sentence"),
        "access": st.get("access"),
        "stated_absence": bool(st.get("stated_absence")),
        "review_status": st.get("review_status"),
        "last_verified": st.get("last_verified"),
        "opencheck_reads": [r.get("source_id") for r in st.get("opencheck_reads") or []],
    }


def _latin_names(payload: Any) -> LatinNames:
    return LatinNames.for_run(getattr(payload, "bods", None) or [])


#: How many holders the MCP block lists; the rest are counted.
_INTEGRATED_LIMIT = 25


def _integrated_ownership(payload: Any) -> dict[str, Any] | None:
    """Phase 339 — ``integrated_ownership`` from the frozen field: each party
    above the subject with its figure per source, never added across
    sources. Context, not a finding: no threshold, never a risk signal. None
    for a payload recorded before the field existed."""
    from ..integrated_ownership import route_words

    latin = _latin_names(payload)
    io = getattr(payload, "integrated_ownership", None)
    if not isinstance(io, dict):
        return None
    holders = [h for h in io.get("holders") or [] if isinstance(h, dict)]
    rows = []
    for h in holders[:_INTEGRATED_LIMIT]:
        row: dict[str, Any] = {
            **latin.fields(h.get("name"), "name", h.get("party")),
            "kind": h.get("kind"),
            "status": h.get("status"),
            "figures": [
                {
                    "source": f.get("source"),
                    "text": f.get("text"),
                    "minimum": f.get("minimum"),
                    "maximum": f.get("maximum"),
                    "incomplete": bool(f.get("incomplete")),
                    "route": route_words(f, latin.show) or None,
                    # The undated-relationships ticket: the figure rests on a
                    # holding no source dates — read as current, may have ended.
                    "undated": bool(f.get("undated")),
                }
                for f in h.get("figures") or []
            ],
        }
        if h.get("note"):
            row["note"] = h["note"]
            row["sources"] = list(h.get("sources") or [])
        if h.get("matched_by"):
            row["matched_by"] = h["matched_by"]
        rows.append(row)
    return {
        "method": "Integrated ownership",
        "description": io.get("description"),
        "credit": io.get("credit"),
        "as_of": io.get("as_of"),
        "holders": rows,
        "holders_total": len(holders),
        "undated_note": io.get("undated_note"),
        "hint": (
            "Context, not a risk finding: no threshold is applied and none of "
            "these figures feeds the risk signals or the verdict. Each source "
            "is computed on its own; two figures for one party are two "
            "publishers' readings, never to be added."
        ),
    }


def _disclosure_status(payload: Any) -> dict[str, Any] | None:
    """``disclosure_status`` from the frozen field: what each source says
    about the subject's owners, one normalised value per source. Describes,
    never a finding. None for a payload recorded before the field existed."""
    from ..bods.statements import SOURCE_NAMES
    from ..disclosure import source_line

    ds = getattr(payload, "disclosure_status", None)
    if not isinstance(ds, dict):
        return None
    rows = []
    for sid, s in (ds.get("sources") or {}).items():
        if not isinstance(s, dict) or s.get("values") == ["not_covered"]:
            continue
        entries = [e for e in s.get("entries") or [] if isinstance(e, dict)]
        rows.append({
            "source": sid,
            "source_name": SOURCE_NAMES.get(sid, sid),
            "values": list(s.get("values") or []),
            "line": source_line(entries),
            "entries": entries,
        })
    return {
        "as_of": ds.get("as_of"),
        "by_source": rows,
        "not_covered": list(ds.get("not_covered") or []),
        "hint": (
            "What each source says about the company's owners, for what it "
            "covers (beneficial owners, shareholders or the consolidating "
            "parent). Absence from a source is not an exemption: none_filed "
            "means the record carries no owner and no reason. Describes only; "
            "no value here feeds the risk signals or the verdict."
        ),
    }


def _disclosure_row_tokens(status: Any) -> dict[str, list[str]] | None:
    from ..disclosure import row_tokens

    return row_tokens(status) if isinstance(status, dict) else None


def _knowability(payload: Any) -> dict[str, Any] | None:
    """``knowability: {subject, chain[], as_of, hint}`` from the frozen
    ``knowability`` / ``knowability_chain`` fields, or None for an older
    payload. ``chain`` is every other jurisdiction on the upward ownership
    path, in path order — the run's own depth."""
    from ..knowability import CHAIN_HEADING, CHAIN_NOTE, by_country_url, report_statements

    report = {
        "knowability": getattr(payload, "knowability", None),
        "knowability_chain": getattr(payload, "knowability_chain", None),
    }
    ks = report_statements(report)
    if ks["subject"] is None and not ks["chain"]:
        return None
    return {
        "subject": _compact_statement(ks["subject"]) if ks["subject"] else None,
        "chain": [_compact_statement(st) for st in ks["chain"]],
        "as_of": ks["as_of"],
        "heading": CHAIN_HEADING,
        "by_country_url": by_country_url(
            (ks["subject"] or {}).get("code") or (ks["chain"][0].get("code") if ks["chain"] else None)
        ),
        "hint": (
            f"{CHAIN_NOTE}: who may see beneficial owners there and what OpenCheck reads "
            "of it. Describes, never judges: an absent owner is read against these, and none "
            "of them is a risk signal. Every other source OpenCheck reads in a country is at "
            "by_country_url."
        ),
    }


def _listing(payload: Any) -> dict[str, Any] | None:
    """``listing`` (Phase 236): the subject's primary stock-exchange listing
    from LSEG PermID, from the frozen ``listing`` field — or None when no key
    is configured or the payload predates the field — never "not listed".
    ``status`` is "listed", "not_listed" (PermID records no primary quote) or
    "unavailable" (PermID did not answer; ``reason`` says why)."""
    raw = getattr(payload, "listing", None)
    if not isinstance(raw, dict):
        return None
    from ..listing import describe

    q = raw.get("quote") or {}
    return {
        "status": raw.get("status"),
        "reason": raw.get("reason"),
        "line": describe(raw),
        "exchange": (raw.get("exchange") or {}).get("name"),
        "exchange_country": (raw.get("exchange") or {}).get("country"),
        "mic": q.get("mic"),
        "ticker": q.get("ticker"),
        "ric": q.get("ric"),
        "security_name": q.get("name"),
        "url": (raw.get("link") or {}).get("url"),
        "url_kind": (raw.get("link") or {}).get("kind"),
        "permid_url": q.get("url") or (raw.get("organisation") or {}).get("url"),
        "as_of": raw.get("as_of"),
        "attribution": raw.get("attribution"),
        "hint": (
            "The primary listing according to PermID: one main quote. Other listings "
            "of the same company are not shown. A venue URL is a listing or search "
            "page, not a filings page."
        ),
    }


#: How many OS IDs the MCP answer lists; the rest are counted.
PRODUCTION_LOCATIONS_SHOWN = 25


def _production_locations(payload: Any) -> dict[str, Any] | None:
    """``production_locations`` (the Open Supply Hub ticket): the OS IDs
    GLEIF and Open Supply Hub pair with the LEI, from the frozen field — the
    first twenty-five — or None when the file names none. Never ownership,
    never a signal; null says nothing about the company's locations."""
    from .. import production_locations as pl

    raw = getattr(payload, "production_locations", None)
    if not isinstance(raw, dict) or not raw.get("locations"):
        return None
    locations = raw.get("locations") or []
    return {
        "summary": raw.get("summary") or pl.summary(raw),
        "total": raw.get("total"),
        "site": raw.get("site"),
        "parent": raw.get("parent"),
        "locations": [
            {"os_id": loc.get("os_id"), "level": loc.get("level"), "url": loc.get("url")}
            for loc in locations[:PRODUCTION_LOCATIONS_SHOWN]
        ],
        "locations_not_shown": max(len(locations) - PRODUCTION_LOCATIONS_SHOWN, 0),
        "as_of": raw.get("as_of"),
        "note": pl.NOTE,
        "attribution": pl.ATTRIBUTION,
    }


def _tax_reports(payload: Any) -> dict[str, Any] | None:
    """``tax_reports`` (the Taxplorer ticket): links to the group's public
    country-by-country tax reports on Taxplorer, from the frozen field, or
    None when no match names the LEI. A name and country match made by
    OpenCheck; no figure is carried and null says nothing about the group."""
    from .. import tax_reports as tr

    raw = getattr(payload, "tax_reports", None)
    if not isinstance(raw, dict) or not raw.get("reports"):
        return None
    return {
        "summary": raw.get("summary") or tr.summary(raw),
        "reports": [
            {"group": r.get("group"), "parent": r.get("parent"), "url": r.get("url")}
            for r in raw["reports"]
        ],
        "match_basis": raw.get("match_basis"),
        "matched_on": raw.get("matched_on"),
        "note": tr.NOTE,
        "attribution": tr.ATTRIBUTION,
    }


def _form13f(payload: Any) -> dict[str, Any] | None:
    """``institutional_shareholders`` (Phase 334): the positions investment
    managers reported on Form 13F in the company's securities, from the
    frozen ``form13f`` field — top ten per security here — or None when there
    is no index or no security of the company's in it. **Not beneficial
    ownership**: it never reaches ``risk_signals``, ``verdict`` or the
    summary, and its figures are never added together."""
    from .. import form13f as f13

    raw = getattr(payload, "form13f", None)
    if not isinstance(raw, dict):
        return None
    securities = []
    for sec in raw.get("securities") or []:
        positions = sec.get("positions") or []
        securities.append({
            "cusip": sec.get("cusip"),
            "issuer_name": sec.get("issuer_name"),
            "title_of_class": sec.get("title_of_class"),
            "is_adr": sec.get("is_adr"),
            "managers_reported": sec.get("managers_reported"),
            "shares_outstanding": sec.get("shares_outstanding"),
            # Why no percentage was computed, when none was: a code and its
            # sentence (``form13f.PERCENT_UNAVAILABLE``); None on a payload
            # frozen before the reason existed.
            "percent_unavailable_reason": sec.get("percent_unavailable_reason"),
            "percent_unavailable_note": f13.percent_unavailable_note(sec),
            "positions": [
                {
                    "manager": p.get("manager"),
                    "shares": p.get("shares"),
                    "value_usd": p.get("value"),
                    "value_note": p.get("value_note"),
                    "percent_computed": p.get("percent"),
                }
                for p in positions[:10]
            ],
            "managers_not_shown": max((sec.get("managers_reported") or 0) - min(len(positions), 10), 0),
        })
    return {
        "status": raw.get("status"),
        "period": raw.get("period"),
        "line": raw.get("line"),
        "securities": securities,
        "securities_not_listed": raw.get("securities_not_listed"),
        "disclaimer": raw.get("disclaimer"),
        "notes": raw.get("notes"),
        "attribution": raw.get("attribution"),
        "caveat": raw.get("caveat"),
        "hint": (
            "Positions investment managers reported having discretion over on Form 13F, "
            "as at the quarter end. Not beneficial ownership and not a risk signal; "
            "never add the figures together, because positions overlap. "
            "percent_computed is OpenCheck's arithmetic, given only with its basis."
        ),
    }


def _coverage(payload: Any) -> dict[str, Any]:
    """``coverage.source_coverage`` for a ``LookupResponse`` — anchored when
    GLEIF resolved the LEI, which it has whenever there is a legal name."""
    return source_coverage(
        payload.hits,
        payload.errors,
        getattr(payload, "sources_applicable", None) or [],
        anchored=is_gleif_anchored(
            lei=getattr(payload, "lei", None),
            scheme=getattr(payload, "scheme", None),
            legal_name=payload.legal_name,
            hits=payload.hits or [],
        ),
    )


def _lei_registration(payload: Any) -> dict[str, Any] | None:
    """The profile's ``lei_registration`` plus its row ``line``, or ``None``.

    Read from the frozen ``subject_profile`` (Phase 242), never re-fetched, so
    a saved report says what GLEIF recorded on the day of the run.
    """
    profile = getattr(payload, "subject_profile", None) or {}
    reg = profile.get("lei_registration") if isinstance(profile, dict) else None
    if not isinstance(reg, dict) or not reg.get("status"):
        return None
    return {**reg, "line": _lei_reg.short_line(reg)}


def _lei_successor(payload: Any) -> dict[str, Any] | None:
    """The profile's ``lei_successor`` (Phase 307) plus ``follow_forward`` —
    the record a reader should open next — or ``None`` when GLEIF names no
    successor. Read from the frozen ``subject_profile``, never re-fetched.
    """
    profile = getattr(payload, "subject_profile", None) or {}
    succ = profile.get("lei_successor") if isinstance(profile, dict) else None
    if not isinstance(succ, dict) or not succ.get("relation"):
        return None
    return {**succ, "follow_forward": _lei_succ.final(succ)}


def shape_lookup(payload: Any) -> dict[str, Any]:
    """Flatten a ``LookupResponse`` into a compact MCP tool result."""
    bods = payload.bods or []
    relationships = sum(1 for s in bods if s.get("recordType") == "relationship")
    risk = _shape_risk(payload.risk_signals)
    counted = tally(payload.risk_signals)
    risk_codes = ", ".join(counted.risk_codes) or "none"
    context_codes = ", ".join(counted.context_codes)
    coverage = _coverage(payload)
    sources = _sources_summary(payload.hits, payload.errors, coverage["applicable_ids"])
    degraded = getattr(payload, "degraded_sources", None) or []
    licensing = _licensing(sources, payload.risk_signals)

    # An AI consumer must never read "Risk signals: none" as a clean screen
    # when a screening check didn't fully run — say so in the summary line
    # it is most likely to quote.
    caution = degraded_caution(degraded)
    degraded_note = f" {caution}" if caution else ""
    # Structural context is named in the same sentence, in its own clause,
    # and labelled for what it is — never folded into the risk list.
    context_note = (
        f" Structural context (not risk findings): {context_codes}."
        if context_codes
        else ""
    )
    licence_note = (
        f" Licensing: {licensing['headline']}" if licensing else ""
    )
    # Phase 226: what the subject's jurisdiction publishes, and who may see
    # it — so "no beneficial owner found" for a Cayman entity is read as an
    # artefact of the register, not as a finding. Read from the payload's
    # frozen fields, never re-rendered.
    knowability = _knowability(payload)
    knowability_note = (
        f" Beneficial ownership register ({knowability['subject']['code']}): {knowability['subject']['sentence']}"
        if knowability and knowability.get("subject")
        else ""
    )
    listing = _listing(payload)
    listing_note = (
        f" Primary listing (PermID): {listing['line']}."
        if listing and listing.get("line")
        else ""
    )
    # Phase 242: the LEI record's own status, said up front when it is not
    # ISSUED — a lapsed LEI is the first thing a reader of the identifier
    # needs, and it is not a finding, so it never joins the risk codes.
    lei_reg = _lei_registration(payload)
    lei_reg_note = (
        f"LEI registration (GLEIF): {lei_reg['line']} — the status of the LEI "
        "record, not of the company. "
        if lei_reg and lei_reg.get("flag") and lei_reg.get("line")
        else ""
    )
    # Phase 291: when GLEIF's ACTIVE is the only status and no issuer
    # re-checks it, say so beside the lapse — an AI reader of the profile
    # would otherwise quote "ACTIVE" as the company's current status.
    profile = getattr(payload, "subject_profile", None) or {}
    status = profile.get("register_status") if isinstance(profile, dict) else None
    declared_note = (
        f"Register status: {status['sentence']} "
        if isinstance(status, dict) and status.get("liveness") == "declared" and status.get("sentence")
        else ""
    )
    # A terminal process under way (a liquidation, a strike-off letter) is
    # said in the line an agent quotes, in English where OpenCheck has it:
    # the Cyprus reminder-letter ticket found it read as plain "active".
    if isinstance(status, dict) and status.get("liveness") == "pending":
        words = status.get("label") or status.get("raw") or "a terminal process under way"
        dated = f" since {status['since']}" if status.get("since") else ""
        declared_note += (
            f"Register status: {words}{dated} ({status.get('source_id')}); "
            "a terminal process is under way, not complete. "
        )
    # Phase 307: the successor GLEIF names, said beside the registration
    # status — an AI reader of a retired LEI needs the record to open next
    # before anything else. GLEIF's assertion, never a finding.
    lei_succ = _lei_successor(payload)
    successor_note = f"{lei_succ['sentence']} " if lei_succ and lei_succ.get("sentence") else ""
    # Step 6 of the "OpenCheck Out" ticket (``paid_sources``): a source this
    # instance asks only on request was not asked, which is neither "no
    # record" nor "did not answer". Said in the line an agent quotes.
    on_demand = list(getattr(payload, "on_demand_sources", None) or [])
    on_demand_note = (
        " Not asked (fetched only on request on this instance): "
        + ", ".join(str(s.get("source_name") or s.get("source_id")) for s in on_demand)
        + "."
        if on_demand
        else ""
    )
    latin = _latin_names(payload)
    summary = (
        f"{latin.show(payload.legal_name or 'Entity')} (LEI {payload.lei}"
        f"{', ' + payload.jurisdiction if payload.jurisdiction else ''}). "
        f"{lei_reg_note}{successor_note}{declared_note}"
        f"Risk signals: {risk_codes}.{_leads_note(counted)}{context_note} "
        f"{coverage_sentence(coverage)}; "
        f"{len(bods)} BODS statements ({relationships} ownership/control relationships)."
        f"{degraded_note}{on_demand_note}{licence_note}{knowability_note}{listing_note}"
    )

    return {
        "lei": payload.lei,
        **latin.fields(payload.legal_name, "legal_name"),
        "jurisdiction": payload.jurisdiction,
        "summary": summary,
        # The same one-line sentence the results page opens with
        # (``opencheck.verdict``) — deterministic, already split on kind.
        "verdict": getattr(payload, "verdict", None),
        # What the registers say the company is — legal form, register
        # status, founding date, registered address — with the sources that
        # state each (Phase 154). Facts, never findings.
        "profile": getattr(payload, "subject_profile", None),
        # Phase 307: the successor GLEIF names on this LEI record, followed
        # through the Golden Copy mirror, with ``follow_forward`` — the LEI
        # to look up next — or null when GLEIF names none (the ordinary
        # dissolved company). GLEIF's assertion; a ``duplicate`` relation is
        # the same entity under another LEI, not a merger.
        "lei_successor": lei_succ,
        # What is knowable in the subject's jurisdiction and along the
        # ownership path (Phase 226): dated register facts, never findings.
        # Null on a payload recorded before the fields existed.
        "knowability": knowability,
        # Phase 339: integrated ownership of each party above the subject,
        # per source (T-Rank's method). Context only, never a signal. Null on
        # a payload recorded before the field existed.
        "integrated_ownership": _integrated_ownership(payload),
        # What each source says about the owners: one normalised value per
        # source, for what it covers. Describes; never a signal.
        "disclosure_status": _disclosure_status(payload),
        # The primary stock-exchange listing from LSEG PermID (Phase 236).
        # Null when not checked — never read null as "not listed".
        "listing": listing,
        # Institutional shareholders from SEC Form 13F (Phase 334): positions
        # managers reported, kept apart from ownership. Null when not held.
        "institutional_shareholders": _form13f(payload),
        # Production locations on Open Supply Hub, from GLEIF's OS ID to LEI
        # file. Context, never ownership; null says nothing about locations.
        "production_locations": _production_locations(payload),
        # Links to country-by-country tax reports on Taxplorer, matched by
        # name and country. No figures; null says nothing about the group.
        "tax_reports": _tax_reports(payload),
        "identifiers": _subject_identifiers(bods, payload.lei),
        "derived_identifiers": payload.derived_identifiers or {},
        "risk_signals": risk,
        "degraded_sources": degraded,
        # Applicable sources this instance asks only when a reader presses
        # Fetch (``paid_sources``): not asked, so neither clean nor failed.
        "on_demand_sources": on_demand,
        "sources": sources,
        "coverage": {
            k: coverage[k]
            for k in ("applicable_ids", "with_data_ids", "no_record_ids", "failed_ids")
        },
        "counts": {
            "bods_statements": len(bods),
            "relationships": relationships,
            "sources_with_data": coverage["with_data"],
            # Phase 241: the denominator the summary line and the web report
            # use — every applicable source, GLEIF anchor included.
            "sources_applicable": coverage["applicable"],
            "sources_answered": coverage["answered"],
            # The one counting rule (``opencheck.signal_tally``): distinct
            # finding codes, related parties with name-only leads, distinct
            # context codes — the numbers the page and share card show.
            "risk_signals": counted.risk,
            "name_only_leads": counted.lead_parties,
            "context_signals": counted.context,
        },
        "licensing": licensing,
        "license_notices": payload.license_notices or [],
        "hint": (
            "risk_signals rows carry kind='risk' (a finding) or kind='context' "
            "(how the company is put together, not a finding against it) — "
            "never report a context row as a risk. A row with "
            "name_only_lead=true is a match where nothing but the name agrees, "
            "whatever its confidence, folded over its records: a lead to review, not a finding, "
            "and not counted in counts.risk_signals. Call opencheck_export_bods "
            "for the full machine-readable ownership graph."
        ),
    }


def shape_register_lookup(payload: Any) -> dict[str, Any]:
    """Flatten a ``RegisterLookupResponse`` (Phase 290) — ``shape_lookup``
    with the anchor said as the register number it is, and the two things a
    GLEIF anchor would have added named as absent rather than left to be
    inferred: no LEI, and the company's own name screened by name."""
    from ..routers.lookup import register_subject

    subject = register_subject(payload.scheme, payload.id)
    shaped = shape_lookup(payload)
    header = f"{_latin_names(payload).show(payload.legal_name or 'Entity')} ({payload.scheme} {payload.id}"
    shaped["summary"] = (
        f"{header}{', ' + payload.jurisdiction if payload.jurisdiction else ''}; "
        "no LEI — anchored on the register, the company itself screened by "
        "name). " + shaped["summary"].split("). ", 1)[-1]
    )
    shaped.update(
        {
            "lei": None,
            "scheme": payload.scheme,
            "id": payload.id,
            "identifiers": _subject_identifiers(payload.bods or [], subject),
            "hint": (
                shaped["hint"]
                + " This company has no LEI: there is no GLEIF record, no "
                "listing line and no LEI-keyed sanctions record — its own "
                "name was screened by name (signals carry evidence.subject). "
                "Call opencheck_search again if you need its LEI confirmed."
            ),
        }
    )
    return shaped


def shape_batch_row(payload: Any) -> dict[str, Any]:
    """One table row for the batch screen (Phase 164) from a ``LookupResponse``.

    The row is the single-lookup result reduced to what a list reader
    scans: who, where, is it still there, the verdict sentence, how many
    findings and how much of the registry applied. Every figure comes
    from the same helpers the single report uses — ``_shape_risk`` for
    the kind split, ``subject_profile`` for register status (Phase 154),
    ``verdict`` as built by ``opencheck.verdict`` — so a batch row for LEI
    X and the report for LEI X can never disagree. Nothing here ranks:
    OpenCheck does not grade companies (Phase 132).
    """
    counted = tally(payload.risk_signals)
    coverage = _coverage(payload)
    sources = _sources_summary(payload.hits, payload.errors, coverage["applicable_ids"])
    degraded = getattr(payload, "degraded_sources", None) or []
    profile = getattr(payload, "subject_profile", None) or {}
    status = profile.get("register_status") or None
    licensing = _licensing(sources, payload.risk_signals)
    latin = _latin_names(payload)
    return {
        "lei": payload.lei,
        **latin.fields(payload.legal_name, "legal_name"),
        "jurisdiction": payload.jurisdiction,
        "register_status": (
            {
                k: status.get(k)
                for k in ("liveness", "since", "raw", "label", "source_id", "sentence")
                if status.get(k) is not None
            }
            if status
            else None
        ),
        "verdict": getattr(payload, "verdict", None),
        # Phase 242: the LEI record's status and, for a lapse, its date —
        # {"status": "LAPSED", "since": "2017-10-19"} — or null when the
        # anchor carried none. Never read null as ISSUED.
        "lei_registration": (
            {k: lei_reg[k] for k in ("status", "since") if lei_reg.get(k) is not None}
            if (lei_reg := _lei_registration(payload))
            else None
        ),
        # Phase 236: "London Stock Exchange · SHEL" from PermID, or null when
        # not checked — never "not listed".
        "primary_listing": (_listing(payload) or {}).get("line"),
        # The one counting rule (``opencheck.signal_tally``): the same
        # numbers as the report's "What we found" and the share card.
        "risk_count": counted.risk,
        "context_count": counted.context,
        "risk_codes": counted.risk_codes,
        "context_codes": counted.context_codes,
        # Related parties with a possible name-only match: leads to review,
        # never findings, never in ``risk_count``.
        "name_only_leads": counted.lead_parties,
        "lead_codes": counted.lead_codes,
        # Phase 241: ``answered`` counts every applicable source that replied
        # — with a record or with none — and ``with_data`` the ones that
        # returned a record (what ``answered`` meant from Phase 164 to 240).
        # The same figures as the web report's Coverage column.
        "coverage": {
            k: coverage[k]
            for k in (
                "applicable",
                "answered",
                "with_data",
                "applicable_ids",
                "answered_ids",
                "with_data_ids",
                "no_record_ids",
                "failed_ids",
            )
        },
        "degraded": bool(degraded),
        # Ids, once each: both capped screens are "opencheck", and a row
        # read "opencheck opencheck" (Phase 332). Readers name them with
        # the frontend's ``sourceList``.
        "degraded_sources": list(
            dict.fromkeys(d.get("source_id") for d in degraded if d.get("source_id"))
        ),
        "licensing": licensing,
        # What each source says about the owners, per source: "covers=value"
        # tokens, ownership sources only. Null on a run recorded before the
        # field existed. Describes; never a signal.
        "disclosure": (
            _disclosure_row_tokens(getattr(payload, "disclosure_status", None))
        ),
        "replayed": bool(getattr(payload, "replayed", False)),
        "report_url": f"/?lei={payload.lei}",
    }


def _candidate_identifiers(hit: Any) -> list[dict[str, str]]:
    """The structured identifiers a search candidate carries that an agent can
    chain on (Phase 290): the LEI as ``XI-LEI``, and every register number
    ``opencheck_register_lookup`` can look up, under its scheme. A key that
    no tool can act on is left out, so every row here is a next step."""
    from ..register_hops import hop_schemes

    by_key = {
        hop.derived_key: hop.scheme
        for scheme, hop in hop_schemes().items()
        if hop.derived_key and not scheme.startswith("REG-")
    }
    out: list[dict[str, str]] = []
    lei = hit.identifiers.get("lei") or (hit.hit_id if hit.source_id == "gleif" else None)
    if lei:
        out.append({"scheme": "XI-LEI", "id": str(lei)})
    for key, value in hit.identifiers.items():
        scheme = by_key.get(key)
        if scheme and value:
            out.append({"scheme": scheme, "id": str(value)})
    return out


#: Phase 292: how many ranked candidates ``opencheck_search`` returns by
#: default, and the most a caller may ask for. The REST ``/search`` response
#: is not capped.
SEARCH_DEFAULT_LIMIT = 15
SEARCH_MAX_LIMIT = 50


def shape_search(payload: Any, *, limit: int = SEARCH_DEFAULT_LIMIT) -> dict[str, Any]:
    """Flatten a ``SearchResponse`` into a ranked candidate list with LEIs.

    ``payload.hits`` arrives ranked best-first across sources
    (``opencheck.search_rank``, Phase 292); each candidate says which rung
    of that ladder it reached as ``match``. The list is cut at ``limit`` and
    the cut is stated — ``total``, ``truncated`` — never silent.
    """
    from ..search_filters import compact_filters
    from ..search_rank import MATCH_TIERS, best_match, former_names_of_hit
    from ..sources import SearchKind

    person = getattr(payload, "kind", None) == SearchKind.PERSON
    limit = max(1, min(int(limit), SEARCH_MAX_LIMIT))
    by_number = {
        (row["source_id"], row["hit_id"]): row
        for row in getattr(payload, "register_leis", None) or []
    }
    candidates: list[dict[str, Any]] = []
    for h in payload.hits:
        if h.is_stub:
            continue
        tier, matched_former = best_match(payload.query, h, person=person)
        candidate: dict[str, Any] = {
            "name": h.name,
            "lei": h.identifiers.get("lei") or (h.hit_id if h.source_id == "gleif" else None),
            "identifiers": _candidate_identifiers(h),
            "match": MATCH_TIERS[tier],
            "source": h.source_id,
            "summary": h.summary,
        }
        # A register does not publish the LEI, so one read from GLEIF by the
        # register number says where it came from; a null one says whether
        # the number was checked.
        if not person and candidate["lei"] is None:
            row = by_number.get((h.source_id, h.hit_id))
            candidate["lei_checked"] = row is not None
            if row and row["lei"]:
                candidate["lei"] = row["lei"]
                candidate["lei_source"] = "gleif"
                candidate["lei_registration_status"] = row.get("lei_registration_status")
                del candidate["lei_checked"]
            elif row and row.get("lei_candidates"):
                candidate["lei_candidates"] = row["lei_candidates"]
        # Phase 309: the names the source says the company had, and which
        # of them the query matched when the current name did not — so a
        # renamed company is found under its old name and the row says why.
        former = former_names_of_hit(h)
        if former:
            candidate["former_names"] = former
        if matched_former:
            candidate["matched_former_name"] = matched_former
        candidates.append(candidate)
    total = len(candidates)
    shown = candidates[:limit]
    hint = (
        "Candidates are ranked best-first across sources; match says how "
        "closely the name matches the query (exact, same_name, all_tokens, "
        "distinctive_tokens, fuzzy) — measured against the current name or, "
        "where a candidate carries matched_former_name, against that former "
        "legal name the source files. Pass a candidate's lei to "
        "opencheck_lookup to run due diligence. A candidate with lei null "
        "and an identifiers entry (e.g. scheme GB-COH) is looked up with "
        "opencheck_register_lookup(scheme, id)."
    )
    if any(c.get("lei_source") for c in shown):
        hint += (
            " lei_source gleif means the LEI was found in GLEIF by the "
            "candidate's register number."
        )
    if any(c.get("lei_candidates") for c in shown):
        hint += (
            " lei_candidates lists the LEIs GLEIF files under one register "
            "number; compare them before choosing."
        )
    if any(c.get("lei_checked") is False for c in shown):
        hint += (
            " lei_checked false means GLEIF was not asked about that candidate, "
            "so it may have an LEI: try opencheck_resolve_national_id."
        )
    if total > len(shown):
        hint += (
            f" Showing the top {len(shown)} of {total}; call again with a "
            f"higher limit (up to {SEARCH_MAX_LIMIT}) or a more specific query."
        )
    out = {
        "query": payload.query,
        "kind": payload.kind.value if hasattr(payload.kind, "value") else str(payload.kind),
        "count": len(shown),
        "total": total,
        "truncated": total > len(shown),
        "candidates": shown,
        "hint": hint,
    }
    filters = getattr(payload, "filters", None)
    if filters:
        # The advanced-search-filters ticket: which sources applied the
        # filters, and which were left out rather than shown unfiltered.
        out["filters"] = compact_filters(filters)
        if out["filters"]["left_out"]:
            out["hint"] += (
                " The sources in filters.left_out could hold a match but were not "
                "searched: they cannot apply these filters, or have no name search."
            )
    return out


def shape_sources(payload: Any) -> dict[str, Any]:
    """Flatten a ``SourcesResponse`` into an adapter inventory."""
    rows = [
        {
            "id": s.id,
            "name": s.name,
            "license": s.license,
            "live_available": s.live_available,
            "homepage": s.homepage,
            # Which sources this one republishes — an agent counting "N
            # sources agree" needs it for the same reason the UI does.
            "derived_from": list(s.derived_from),
        }
        for s in payload.sources
    ]
    return {"count": len(rows), "sources": rows}


def _knowability_statement(st: Any) -> dict[str, Any]:
    """The agent-facing slice of one jurisdiction's statement, for the
    pre-flight tool: the sentences, who may see the register, the register
    itself, the sources behind the row and the OpenCheck sources that read the
    country. The rest of the jurisdiction table (threshold wording, reporting
    basis, BORIS, FATF dates, pending changes, notes) is Stephen's working
    tracker and stays out, as it does on the results page."""
    d = st.model_dump() if hasattr(st, "model_dump") else dict(st)
    fields = d.get("fields") or {}
    row: dict[str, Any] = {
        "code": d.get("code"),
        "name": d.get("name"),
        "sentence": d.get("sentence"),
        "sentences": list(d.get("sentences") or []),
        "stated_absence": bool(d.get("stated_absence")),
        "review_status": d.get("review_status"),
        "last_verified": d.get("last_verified"),
        "access": d.get("access"),
        "access_since": d.get("access_since"),
        "next_change_expected": d.get("next_change_expected"),
        "register": None,
        "amld6_legitimate_interest_access": None,
        "opencheck_reads": [
            {
                "source_id": r.get("source_id"),
                "name": r.get("name"),
                "requires_api_key": bool(r.get("requires_api_key")),
                "reads_beneficial_owners": bool(r.get("reads_beneficial_owners")),
            }
            for r in d.get("opencheck_reads") or []
        ],
        "sources": [
            {"url": src.get("url"), "title": src.get("title")} for src in d.get("sources") or []
        ],
    }
    if row["stated_absence"]:
        return row
    if fields.get("register") or fields.get("register_url"):
        row["register"] = {"name": fields.get("register"), "url": fields.get("register_url")}
    if fields.get("eu_eea") is True:
        # Yes / No only — "Not applicable" says nothing inside the EU/EEA.
        lia = fields.get("amld6_lia")
        row["amld6_legitimate_interest_access"] = lia if lia in ("Yes", "No") else None
    return row


def _field_source_row(row: Any) -> dict[str, Any]:
    return {
        "field": row.field,
        "label": row.label,
        "sources": [
            {
                "source_id": s.source_id,
                "name": s.name,
                "tiers": list(s.tiers),
                "licence": s.licence,
                "commercial_use": s.commercial_use,
            }
            for s in row.sources
        ],
    }


def shape_field_sources(tables: list[Any], everywhere: list[Any]) -> dict[str, Any]:
    """Which source supplies which field, per code asked for (the
    field-sources ticket): a row per field with the sources in it, an empty
    list where no OpenCheck source supplies the field."""
    return {
        "by_jurisdiction": [
            {
                "code": t.code,
                "rows": [_field_source_row(r) for r in t.rows],
                "subdivisions": list(t.subdivisions),
                "no_country_source": t.no_country_source,
            }
            for t in tables
        ],
        "everywhere": [_field_source_row(r) for r in everywhere if r.sources],
    }


def shape_knowability(
    statements: list[Any],
    known_codes: list[str],
    generated_at: str | None,
    as_of: str,
    field_sources: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """``opencheck_knowability``'s answer: one statement per code asked for,
    the codes the table holds, when the table was synced and, per code, which
    OpenCheck source supplies which field."""
    return {
        "statements": [_knowability_statement(st) for st in statements],
        "known_codes": list(known_codes),
        "generated_at": generated_at,
        "as_of": as_of,
        "field_sources": field_sources,
        "hint": (
            "Dated facts about each jurisdiction's registers — what they publish about "
            "beneficial owners, who may see it, and which OpenCheck sources read the country; "
            "field_sources says which source supplies identity, status, officers, shareholders, "
            "beneficial owners, parent and history there (an empty list: no OpenCheck source). "
            "Read a lookup's result against these: an owner missing where the register "
            "publishes none is the register's limit, not a finding. stated_absence means "
            "OpenCheck holds no notes for the code, which says nothing about what it "
            "publishes. Describes, never judges; nothing here is a risk signal."
        ),
    }


def shape_person_check(payload: Any) -> dict[str, Any]:
    """Flatten a ``PersonCheckResponse`` into an agent-friendly report.

    Raw hit payloads are dropped (they can be large and carry
    licence-suppressed content); everything a consumer needs to act —
    scores, signals with their match evidence, per-source outcomes,
    identifier bridges and the caveats — is kept.
    """

    def _match(m: Any) -> dict[str, Any]:
        return {
            "source": m.hit.source_id,
            "hit_id": m.hit.hit_id,
            "name": m.hit.name,
            "summary": m.hit.summary,
            "identifiers": m.hit.identifiers,
            "matched_name": m.matched_name,
            "name_score": m.name_score,
            "match_level": m.match_level,
            "birth_year_checked": m.birth_year_checked,
            "birth_year_compatible": m.birth_year_compatible,
            "is_stub": m.hit.is_stub,
        }

    strong = [_match(m) for m in payload.matches if m.strong]
    name_only = [
        _match(m) for m in payload.matches if m.match_level in ("same_name", "similar_name")
    ]
    return {
        "query": payload.query,
        "birth_year": payload.birth_year,
        "risk_signals": payload.risk_signals,
        "strong_matches": strong,
        "name_only_matches": name_only,
        "weak_match_count": payload.weak_match_count,
        "cross_source_links": payload.cross_source_links,
        "sources_checked": [
            {
                "id": s.source_id,
                "name": s.name,
                "license": s.license,
                "live": s.live,
                "hit_count": s.hit_count,
                "error": s.error,
            }
            for s in payload.sources
        ],
        "caveats": payload.caveats,
        "hint": (
            "A strong match agrees on the name and on something else, a birth "
            "year; a name_only match (same_name or similar_name) agrees on the "
            "name alone and may be a different person. Risk signals derive from "
            "both, never from weak matches, and each carries its match evidence. "
            "birth_year_compatible is null when no two years were compared: that "
            "is not agreement. Pass birth_year where it is known. A failed source means that person was NOT screened "
            "there — never treat this as a clean screen."
        ),
    }
