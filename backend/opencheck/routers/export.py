"""Export endpoint — /export."""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import json
import re
import zipfile
from datetime import datetime, timezone

# 3.10-compatible alias for datetime.UTC (identical object on 3.11+).
UTC = timezone.utc
from typing import Any, Literal

from bods_xml.canonical import convert as _bods_xml_convert
from bods_xml.canonical import to_string as _bods_xml_str
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, ConfigDict, Field

from .. import __version__
from .. import check_record as _check_record
from .. import consistency as _consistency
from .. import data_dictionary as _data_dictionary
from ..bods import (
    aml_ai_counts,
    build_aml_ai_files,
    build_gql_files,
    gql_counts,
    map_to_ftm,
    map_to_senzing,
    to_cypher,
    to_ftm_jsonl,
    to_rdf,
    to_senzing_jsonl,
    unique_statements,
    validate_shape,
)
from ..bods.source_ids import contributing_source_ids, record_unresolved
from ..dispositions import load_dispositions
from ..instance import name as instance_name
from ..licensing import LicenseAssessment
from ..licensing import assess as assess_licensing
from ..licensing import answer_source_ids, full_matrix
from ..ratelimit import default_tier, heavy_tier, limiter, lookup_tier
from ..reporting import PdfUnavailable, build_report_markdown, build_report_pdf
from ..sources import REGISTRY, SearchKind
from ..ui_dates import ui_moment
from .. import proprietary as _proprietary
from .lookup import ReportResponse, _build_report, _lookup_impl
from .saved_reports import SavedForExport, open_for_export

router = APIRouter()

_EXPORT_FORMATS = {
    "json", "jsonl", "zip", "xml", "senzing", "ftm", "gql", "amlai", "rdf",
    # Both already existed elsewhere — cypher on POST /export-network and
    # inside the FullCheck network zip, csv inside the BigQuery zip. Serving
    # them here reuses those writers rather than adding new ones, and stops
    # the download picker offering a ZIP to someone who wanted a table.
    "cypher", "csv",
    # The same three tables as csv, as one workbook. A spreadsheet is where
    # a lot of due-diligence work actually happens, and "download a zip,
    # extract it, import three CSVs and set the encoding" is a worse answer
    # than a file that opens.
    "xlsx",
}
# One regex for the /export ?format= validation, derived from the set above so
# the two can't drift (ExportNetworkRequest.format is the third place — a
# typing.Literal, which must stay a literal; a test pins it to this set).
_EXPORT_FORMAT_PATTERN = f"^({'|'.join(sorted(_EXPORT_FORMATS))})$"

_TRAFFIC = {"green": "🟢", "amber": "🟡", "red": "🔴"}


class _ExcelUnavailable(RuntimeError):
    """openpyxl is not installed on this deployment.

    Its own type so the 503 handler cannot swallow an unrelated RuntimeError
    raised while building the workbook and report it as a missing dependency.
    """


@router.get("/license-matrix")
@limiter.limit(default_tier)
async def license_matrix(
    request: Request,
    response: Response,
    sources: str | None = Query(
        None,
        description=(
            "Optional comma-separated source ids. When given, the response also "
            "includes an `assessment` of the combined licensing of those sources."
        ),
    ),
) -> dict:
    """The full licensing compatibility matrix: every source's licence terms
    (commercial use, attribution, share-alike) plus the distinct licence
    catalogue. With `?sources=`, also returns the combined assessment for the
    contributing sources. Backs the Export panel's licensing assistant."""
    matrix = full_matrix()
    if sources:
        ids = [s.strip() for s in sources.split(",") if s.strip()]
        matrix["assessment"] = assess_licensing(ids).model_dump()
    return matrix


#: An LEI export's default depth — the same as ``/lookup`` and
#: ``/lookup-stream``. The replay cache is keyed ``LEI:deepen_top``; at 3 (the
#: default until the GLEIF-refusals investigation, 15 Oct 2026) an export
#: after a QuickCheck never matched the stream's ``LEI:5`` run, so every
#: download ran a second full pipeline and exported a shallower graph than
#: the report on screen.
LEI_EXPORT_DEEPEN_TOP = 5
#: A free-text ``q`` export (``/report``'s algorithm) keeps its depth.
QUERY_EXPORT_DEEPEN_TOP = 3


#: The 400 for ``run`` without ``lei``, or beside ``saved_report_id``. Plain
#: prose: it reaches the reader as a JSON error, where markup shows as itself.
RUN_NEEDS_LEI = (
    "The run parameter names a held run of an LEI check. "
    "Give an lei and no saved_report_id."
)

HELD_RUN_GONE = (
    "That export link named a run OpenCheck no longer holds (runs are held for "
    "15 minutes). Run the check again for a new link."
)


def _contributing_ids(payload: Any) -> list[str]:
    """The sources a download's licence notes cover: those that returned a
    record, and those the risk signals quote."""
    return answer_source_ids(
        (h.source_id for h in payload.hits if not h.is_stub), payload.risk_signals
    )


def _payload_subject(payload: Any) -> str:
    """The subject a folded run names: its LEI, else ``SCHEME-id`` for a
    register-anchored run (the no-LEI search ticket)."""
    if getattr(payload, "lei", None):
        return str(payload.lei)
    scheme, ident = getattr(payload, "scheme", None), getattr(payload, "id", None)
    return f"{scheme}-{ident}" if scheme and ident else ""


def _require_held_run(lei: str, deepen_top: int, run: str) -> None:
    """A ``run`` export answers only from the held run it names (the MCP
    export-by-link). Anything else is a 409: a link must never start a check
    the reader did not see, nor spend anyone's lookup budget."""
    from ..lookup_replay import replay_entry

    entry = replay_entry(lei, deepen_top)
    if entry is None or entry.fetched_at != run:
        raise HTTPException(status_code=409, detail=HELD_RUN_GONE)


@router.get("/export")
@limiter.limit(lookup_tier)
async def export(
    request: Request,
    lei: str | None = Query(
        None,
        description=(
            "ISO 17442 LEI. When provided the export uses the same "
            "LEI-anchored synthesis as /lookup; ``q`` is ignored."
        ),
    ),
    scheme: str | None = Query(
        None,
        max_length=40,
        description=(
            "Register scheme (GB-COH, LT-JAR …) for a company with no LEI, "
            "with ``id``: the export uses the register-anchored run of "
            "/lookup-register. Ignored when ``lei`` is given."
        ),
    ),
    id: str | None = Query(
        None,
        max_length=80,
        description="The company's number on that register, with ``scheme``.",
    ),
    q: str | None = Query(
        None,
        min_length=1,
        description=(
            "Free-text query; only used when ``lei`` is absent. Kept "
            "for backward compatibility."
        ),
    ),
    kind: SearchKind = Query(SearchKind.ENTITY),
    deepen_top: int | None = Query(
        None,
        ge=0,
        le=10,
        description=(
            "How many top results to deepen. An LEI export defaults to "
            "/lookup's and /lookup-stream's 5, so the download reuses the run "
            "the reader has just seen (the replay cache is keyed on it) and "
            "carries the same graph; a ``q`` export keeps 3."
        ),
    ),
    format: str = Query(
        "zip",
        pattern=_EXPORT_FORMAT_PATTERN,
        description=(
            "json (pretty array) | jsonl (newline-delimited) | zip (bundle) | "
            "xml (canonical BODS XML) | senzing (newline-delimited Senzing JSON "
            "entity records, ready to load into Senzing) | ftm (newline-delimited "
            "FollowTheMoney entities, ready for OpenSanctions / OpenAleph / "
            "alephclient workflows) | gql (zip: BigQuery property-graph CSV "
            "tables + CREATE PROPERTY GRAPH DDL + 14 GQL queries, via bods-gql) | "
            "amlai (zip: Google AML AI input tables — party / "
            "party_supplementary_data / account_party_link NDJSON, via "
            "bods-aml-ai) | rdf (BODS RDF as TriG: one named graph per "
            "statement per the Open Ownership conversion pattern, canonical "
            "licence URI on every statement, and OpenCheck's risk signals / "
            "entity-resolution links as bods:Annotation overlays in a "
            "separate analysis graph) | cypher (Neo4j Cypher script, the "
            "same writer POST /export-network uses) | csv (zip: the entity / "
            "person / ownership-edge tables, without the BigQuery DDL and "
            "queries) | xlsx (the same three tables as one Excel workbook, "
            "one sheet each, plus a licence sheet)"
        ),
    ),
    saved_report_id: str | None = Query(
        None,
        pattern=r"^[A-Za-z0-9_-]{22}$",
        description=(
            "Phase 218: export a saved report instead of running the check. The "
            "bundle is built from the saved events, carries the licence "
            "assessment made when it was saved, and names the saved report and "
            "its SHA-256 in the manifest. ``lei``, when also given, must match; "
            "``subsidiaries`` is refused (the network was not saved)."
        ),
    ),
    subsidiaries: bool = Query(
        False,
        description=(
            "Opt-in: also fold the GLEIF subsidiary network (direct + ultimate "
            "children) into the BODS bundle. Off by default because a large group "
            "can add hundreds of statements. LEI exports only; requires live mode."
        ),
    ),
    run: str | None = Query(
        None,
        max_length=40,
        description=(
            "Export exactly this run: the ``run_completed_at`` of a check the "
            "server still holds (the 15-minute replay window). The MCP "
            "``opencheck_export_bods`` tool hands back links carrying it. A run "
            "that has aged out, or was replaced, answers 409 and is never "
            "silently run again, so the link never costs a lookup. LEI exports only."
        ),
    ),
) -> Response:
    """Download a BODS v0.4 bundle for a subject."""
    if format not in _EXPORT_FORMATS:
        raise HTTPException(status_code=400, detail=f"Unknown format {format!r}")
    register = lei is None and bool(scheme and id)
    if saved_report_id is None and lei is None and not register and (q is None or not q.strip()):
        raise HTTPException(
            status_code=400,
            detail="Provide ?lei=<LEI>, ?scheme=<scheme>&id=<number>, or ?q=<free-text query>.",
        )

    if run is not None:
        if lei is None or saved_report_id is not None:
            raise HTTPException(
                status_code=400,
                detail=RUN_NEEDS_LEI,
            )
        _require_held_run(
            lei, LEI_EXPORT_DEEPEN_TOP if deepen_top is None else deepen_top, run
        )

    sub_count = 0
    saved: SavedForExport | None = None
    if saved_report_id is not None:
        if subsidiaries:
            raise HTTPException(
                status_code=400,
                detail="A saved report does not hold the subsidiary network, so it cannot be added to its export.",
            )
        saved = await open_for_export(saved_report_id, lei)
        payload = saved.response
        slug = _filename_slug(_payload_subject(payload) or "export")
        export_query = _payload_subject(payload)
        kind = SearchKind.ENTITY
    elif lei is not None:
        with _proprietary.making_copy():
            payload = await _lookup_impl(
                lei=lei,
                deepen_top=LEI_EXPORT_DEEPEN_TOP if deepen_top is None else deepen_top,
            )
        slug = _filename_slug(payload.lei)
        export_query = payload.lei
        if subsidiaries:
            payload, sub_count = await _merge_subsidiaries(payload)
    elif register:
        if subsidiaries:
            raise HTTPException(
                status_code=400,
                detail="The subsidiary network is GLEIF's, so it needs an LEI; this company has none.",
            )
        from .lookup import _register_lookup_impl

        assert scheme is not None and id is not None
        with _proprietary.making_copy():
            payload = await _register_lookup_impl(
                scheme, id,
                deepen_top=LEI_EXPORT_DEEPEN_TOP if deepen_top is None else deepen_top,
            )
        slug = _filename_slug(_payload_subject(payload) or "export")
        export_query = _payload_subject(payload)
    else:
        assert q is not None
        payload = await _build_report(
            q, kind, QUERY_EXPORT_DEEPEN_TOP if deepen_top is None else deepen_top
        )
        payload = _proprietary.withhold_report(payload)
        slug = _filename_slug(q)
        export_query = q
    # opencheck.proprietary: the payload above left out any proprietary source
    # the instance does not share; a file that is not a zip says so here.
    withheld_headers = _proprietary.withheld_headers(payload.withheld_sources)
    stamp = saved.stamp if saved else datetime.now(UTC).strftime("%Y%m%d")
    if saved:
        slug = f"{slug}-saved"
    # BODS requires unique statementIds (Phase 235). The fold already keeps one
    # per id; this is the export's own guarantee, whatever path built the
    # payload. A fresh copy, so the shared replay cache is never mutated.
    unique = unique_statements(payload.bods)
    # Phase 337: each record-consistency disagreement the run showed travels
    # with the bundle as a ``commenting`` annotation on both statements, read
    # off the frozen RECORD_CONSISTENCY signal (so a saved report exports what
    # its run said). The touched statements are copies; the cache is untouched.
    unique = _consistency.annotate_disagreements(unique, payload.risk_signals)
    if unique is not payload.bods:
        payload = payload.model_copy(update={"bods": unique})
    # Phase 267: say how much of the bundle ships with no source OpenCheck can
    # name — and so no licence attribution — instead of letting it fail open.
    record_unresolved(payload.bods, "export")

    def _licensing_for(ids: list[str]) -> LicenseAssessment:
        # A saved report carries the assessment made when it was saved.
        if saved and isinstance(saved.saved.get("licensing"), dict):
            return LicenseAssessment.model_validate(saved.saved["licensing"])
        return assess_licensing(ids)

    if format == "json":
        body = json.dumps(payload.bods, indent=2).encode("utf-8")
        return Response(
            content=body,
            media_type="application/json",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}.json"'
                ),
            },
        )

    if format == "jsonl":
        body = ("\n".join(json.dumps(s) for s in payload.bods) + "\n").encode("utf-8")
        return Response(
            content=body,
            media_type="application/x-ndjson",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}.jsonl"'
                ),
            },
        )

    if format == "xml":
        xml_root = _bods_xml_convert(payload.bods)
        body = _bods_xml_str(xml_root).encode("utf-8")
        return Response(
            content=body,
            media_type="application/xml",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}.xml"'
                ),
            },
        )

    if format == "senzing":
        body = to_senzing_jsonl(payload.bods).encode("utf-8")
        return Response(
            content=body,
            media_type="application/x-ndjson",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}-senzing.jsonl"'
                ),
            },
        )

    if format == "ftm":
        body = to_ftm_jsonl(payload.bods).encode("utf-8")
        return Response(
            content=body,
            media_type="application/x-ndjson",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}-ftm.jsonl"'
                ),
            },
        )

    if format == "rdf":
        body = to_rdf(
            payload.bods,
            fmt="trig",
            anchor_lei=getattr(payload, "lei", None),
            run_date=(
                saved.saved["run_completed_at"][:10]
                if saved and saved.saved.get("run_completed_at")
                else datetime.now(UTC).strftime("%Y-%m-%d")
            ),
            risk_signals=payload.risk_signals,
            possibly_same_entities=payload.possibly_same_entities,
            degraded_sources=payload.degraded_sources,
        ).encode("utf-8")
        return Response(
            content=body,
            media_type="application/trig",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}.trig"'
                ),
            },
        )

    if format == "cypher":
        return Response(
            content=to_cypher(
                payload.bods,
                # A saved report judges "ended" on its own run's day.
                as_of=(
                    saved.saved["run_completed_at"][:10]
                    if saved and saved.saved.get("run_completed_at")
                    else None
                ),
            ).encode("utf-8"),
            media_type="text/plain; charset=utf-8",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}.cypher"'
                ),
            },
        )

    if format == "csv":
        contributing_ids = _contributing_ids(payload)
        licenses_md = _build_licenses_md(
            contributing_ids=contributing_ids,
            withheld_sources=payload.withheld_sources,
            license_notices=payload.license_notices,
            licensing=_licensing_for(contributing_ids),
            query=export_query,
            kind=kind,
        )
        body = _build_csv_zip(payload.bods, slug=slug, stamp=stamp, licenses_md=licenses_md)
        return Response(
            content=body,
            media_type="application/zip",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}-csv.zip"'
                ),
            },
        )

    if format == "xlsx":
        contributing_ids = _contributing_ids(payload)
        licenses_md = _build_licenses_md(
            contributing_ids=contributing_ids,
            withheld_sources=payload.withheld_sources,
            license_notices=payload.license_notices,
            licensing=_licensing_for(contributing_ids),
            query=export_query,
            kind=kind,
        )
        try:
            body = _build_xlsx(payload.bods, licenses_md=licenses_md)
        except _ExcelUnavailable as exc:
            # One format is unavailable, which is a 503 with a reason — not a
            # 500, and not a silent empty file. Anything else raised in here is
            # a bug and must not be reported as a missing dependency.
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return Response(
            content=body,
            media_type=(
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            ),
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}.xlsx"'
                ),
            },
        )

    if format == "gql":
        contributing_ids = _contributing_ids(payload)
        licenses_md = _build_licenses_md(
            contributing_ids=contributing_ids,
            withheld_sources=payload.withheld_sources,
            license_notices=payload.license_notices,
            licensing=_licensing_for(contributing_ids),
            query=export_query,
            kind=kind,
        )
        body = _build_gql_zip(payload.bods, slug=slug, stamp=stamp, licenses_md=licenses_md)
        return Response(
            content=body,
            media_type="application/zip",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}-bigquery.zip"'
                ),
            },
        )

    if format == "amlai":
        contributing_ids = _contributing_ids(payload)
        licenses_md = _build_licenses_md(
            contributing_ids=contributing_ids,
            withheld_sources=payload.withheld_sources,
            license_notices=payload.license_notices,
            licensing=_licensing_for(contributing_ids),
            query=export_query,
            kind=kind,
        )
        body = _build_aml_ai_zip(payload.bods, slug=slug, stamp=stamp, licenses_md=licenses_md)
        return Response(
            content=body,
            media_type="application/zip",
            headers={
                **withheld_headers,
                "Content-Disposition": (
                    f'attachment; filename="opencheck-{slug}-{stamp}-aml-ai.zip"'
                ),
            },
        )

    # format == "zip"
    if saved is not None:
        depth = saved.payload.get("deepen_top", LEI_EXPORT_DEEPEN_TOP)
    elif deepen_top is not None:
        depth = deepen_top
    else:
        depth = LEI_EXPORT_DEEPEN_TOP if lei is not None or register else QUERY_EXPORT_DEEPEN_TOP
    body = _build_export_zip(
        payload, q=export_query, kind=kind, slug=slug, stamp=stamp, deepen_top=depth,
        subsidiary_statement_count=sub_count,
        saved=saved,
    )
    return Response(
        content=body,
        media_type="application/zip",
        headers={
                **withheld_headers,
            "Content-Disposition": (
                f'attachment; filename="opencheck-{slug}-{stamp}.zip"'
            ),
        },
    )


class ExportNetworkRequest(BaseModel):
    """Body for ``POST /export-network`` — export a client-assembled FullCheck
    network (a BODS bundle) without re-running the lookup."""

    bods: list[dict[str, Any]]
    format: Literal[
        "json", "jsonl", "xml", "senzing", "ftm", "cypher", "csv", "xlsx",
        "gql", "amlai", "rdf", "zip"
    ] = "zip"
    slug: str | None = None


@router.post("/export-network")
@limiter.limit(heavy_tier)
async def export_network(request: Request, req: ExportNetworkRequest) -> Response:
    """Format a FullCheck network (posted BODS) for download.

    A FullCheck network is assembled in the browser by progressive expansion, so
    the server can't reproduce it from a lookup — the client posts the BODS bundle
    and this returns it in the requested format, reusing the same Senzing / XML /
    Cypher / licensing machinery as ``/export``.
    """
    # A network assembled by expansion meets the same party from several
    # anchors; publish each statement once (Phase 235).
    bods = unique_statements(req.bods or [])
    # opencheck.proprietary: the posted network can hold a proprietary
    # source's statements (the canvas shows them); the file does not.
    bods, withheld_ids = _proprietary.withhold_statements(bods)
    withheld_headers = _proprietary.withheld_headers(withheld_ids)
    record_unresolved(bods, "export_network")
    slug = _filename_slug(req.slug or "fullcheck-network")
    stamp = datetime.now(UTC).strftime("%Y%m%d")

    def _file(body: bytes, media: str, ext: str) -> Response:
        return Response(
            content=body,
            media_type=media,
            headers={
                **withheld_headers,
                "Content-Disposition": f'attachment; filename="opencheck-{slug}-{stamp}.{ext}"',
            },
        )

    if req.format == "json":
        return _file(json.dumps(bods, indent=2).encode("utf-8"), "application/json", "json")
    if req.format == "jsonl":
        body = ("\n".join(json.dumps(s) for s in bods) + "\n").encode("utf-8")
        return _file(body, "application/x-ndjson", "jsonl")
    if req.format == "xml":
        body = _bods_xml_str(_bods_xml_convert(bods)).encode("utf-8")
        return _file(body, "application/xml", "xml")
    if req.format == "senzing":
        return _file(to_senzing_jsonl(bods).encode("utf-8"), "application/x-ndjson", "senzing.jsonl")
    if req.format == "ftm":
        return _file(to_ftm_jsonl(bods).encode("utf-8"), "application/x-ndjson", "ftm.jsonl")
    if req.format == "cypher":
        return _file(to_cypher(bods).encode("utf-8"), "text/plain; charset=utf-8", "cypher")
    if req.format == "rdf":
        # Client-assembled network: data statements only — the analytical
        # overlay needs a lookup run, so it ships via GET /export?format=rdf.
        return _file(to_rdf(bods, fmt="trig").encode("utf-8"), "application/trig", "trig")
    if req.format == "csv":
        contributing_ids = _network_source_ids(bods)
        licenses_md = _build_licenses_md(
            contributing_ids=contributing_ids,
            withheld_sources=withheld_ids,
            license_notices=[],
            licensing=assess_licensing(contributing_ids),
            query=slug,
            kind=SearchKind.ENTITY,
        )
        return _file(
            _build_csv_zip(bods, slug=slug, stamp=stamp, licenses_md=licenses_md),
            "application/zip",
            "csv.zip",
        )
    if req.format == "xlsx":
        contributing_ids = _network_source_ids(bods)
        licenses_md = _build_licenses_md(
            contributing_ids=contributing_ids,
            withheld_sources=withheld_ids,
            license_notices=[],
            licensing=assess_licensing(contributing_ids),
            query=slug,
            kind=SearchKind.ENTITY,
        )
        try:
            body = _build_xlsx(bods, licenses_md=licenses_md)
        except _ExcelUnavailable as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return _file(
            body,
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "xlsx",
        )
    if req.format == "gql":
        contributing_ids = _network_source_ids(bods)
        licenses_md = _build_licenses_md(
            contributing_ids=contributing_ids,
            withheld_sources=withheld_ids,
            license_notices=[],
            licensing=assess_licensing(contributing_ids),
            query=slug,
            kind=SearchKind.ENTITY,
        )
        return _file(
            _build_gql_zip(bods, slug=slug, stamp=stamp, licenses_md=licenses_md),
            "application/zip",
            "bigquery.zip",
        )
    if req.format == "amlai":
        contributing_ids = _network_source_ids(bods)
        licenses_md = _build_licenses_md(
            contributing_ids=contributing_ids,
            withheld_sources=withheld_ids,
            license_notices=[],
            licensing=assess_licensing(contributing_ids),
            query=slug,
            kind=SearchKind.ENTITY,
        )
        return _file(
            _build_aml_ai_zip(bods, slug=slug, stamp=stamp, licenses_md=licenses_md),
            "application/zip",
            "aml-ai.zip",
        )
    # zip
    body = _build_network_zip(bods, slug=slug, stamp=stamp, withheld_sources=withheld_ids)
    return Response(
        content=body,
        media_type="application/zip",
        headers={
            **withheld_headers,
            "Content-Disposition": f'attachment; filename="opencheck-{slug}-{stamp}.zip"',
        },
    )


def _network_source_ids(bods: list[dict[str, Any]]) -> list[str]:
    """Registered source ids that contributed to a network, from BODS source
    blocks — ``source.opencheckSourceId`` first, the description for
    statements stamped before Phase 267 (``bods/source_ids.py``)."""
    return contributing_source_ids(bods)


def _build_gql_zip(
    bods: list[dict[str, Any]], *, slug: str, stamp: str, licenses_md: str
) -> bytes:
    """The BigQuery GQL package: node/edge CSVs + property-graph DDL + the 14
    GQL queries + README (from ``bods/gql.py``), plus the licence notes."""
    buf = io.BytesIO()
    base = f"opencheck-{slug}-{stamp}-bigquery"
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in build_gql_files(bods).items():
            zf.writestr(f"{base}/{name}", content)
        zf.writestr(f"{base}/LICENSES.md", licenses_md)
        zf.writestr(f"{base}/DATA-DICTIONARY.md", _data_dictionary.render_zip_dictionary("csv"))
    return buf.getvalue()


def _build_csv_zip(
    bods: list[dict[str, Any]], *, slug: str, stamp: str, licenses_md: str
) -> bytes:
    """The plain tables: entity / person / ownership-edge CSVs plus licences.

    These are exactly the tables ``gql`` already produces (``bods/gql.py``) —
    the BigQuery package is those CSVs *plus* DDL, 14 GQL queries and a README.
    Someone who wants a spreadsheet should not have to download a property
    graph and delete two thirds of it, and building a second CSV writer to
    avoid that would be two encodings of the same graph, free to disagree.

    Empty tables are omitted upstream, so a subject with no natural persons
    ships no ``person_nodes.csv`` rather than a header-only file.
    """
    buf = io.BytesIO()
    base = f"opencheck-{slug}-{stamp}-csv"
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in build_gql_files(bods).items():
            if name.endswith(".csv"):
                zf.writestr(f"{base}/{name}", content)
        zf.writestr(f"{base}/LICENSES.md", licenses_md)
        # The columns' meanings travel with the tables (the data dictionary,
        # rendered from the same descriptions as docs/data-dictionary.md).
        zf.writestr(f"{base}/DATA-DICTIONARY.md", _data_dictionary.render_zip_dictionary("csv"))
    return buf.getvalue()


def _build_xlsx(bods: list[dict[str, Any]], *, licenses_md: str) -> bytes:
    """The three tables as one Excel workbook.

    Same tables as ``csv``, from the same ``build_gql_files`` writer — a second
    projection of the graph into rows would be free to disagree with the first,
    and the whole point of the format is that it is the CSVs someone can
    actually open.

    The licence notes travel as a fourth sheet rather than a sibling file: a
    workbook is one file by definition, and dropping the terms would be the one
    thing the CSV zip does that this must not stop doing.
    """
    try:
        from openpyxl import Workbook
    except ImportError as exc:  # pragma: no cover - deployment-dependent
        raise _ExcelUnavailable(
            "Excel export is unavailable on this deployment (openpyxl is not "
            "installed). Use format=csv for the same tables."
        ) from exc

    # openpyxl refuses these in a sheet name, and truncates past 31 characters.
    def _sheet_name(filename: str) -> str:
        return filename.removesuffix(".csv").replace("_", " ").title()[:31]

    wb = Workbook()
    wb.remove(wb.active)
    for name, content in build_gql_files(bods).items():
        if not name.endswith(".csv"):
            continue
        ws = wb.create_sheet(_sheet_name(name))
        for row in csv.reader(io.StringIO(content)):
            ws.append([str(cell) for cell in row])
            # Force every cell to text, *after* append.
            #
            # Two different problems, one fix. A registration number with
            # leading zeros, an ISIN, a company number: Excel reads each as a
            # number and loses the zeros, and "00102498" and "102498" are
            # different companies at Companies House. And a value beginning
            # with "=" — these names come from third-party open registers and
            # free-text sources — is stored as a *formula*, which is a
            # spreadsheet-injection payload inside a downloaded due-diligence
            # artefact. openpyxl decides the type from the value on assignment,
            # so the only way to say "this is text" is to say it afterwards.
            for cell in ws[ws.max_row]:
                if cell.value is not None:
                    cell.data_type = "s"
        ws.freeze_panes = "A2"

    notes = wb.create_sheet("Licences")
    for line in licenses_md.splitlines():
        notes.append([line])
        for cell in notes[notes.max_row]:
            if cell.value is not None:
                cell.data_type = "s"

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _build_aml_ai_zip(
    bods: list[dict[str, Any]], *, slug: str, stamp: str, licenses_md: str
) -> bytes:
    """The Google AML AI package: the three input-table NDJSON files + README
    (from ``bods/aml_ai.py``), plus the licence notes."""
    buf = io.BytesIO()
    base = f"opencheck-{slug}-{stamp}-aml-ai"
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in build_aml_ai_files(bods).items():
            zf.writestr(f"{base}/{name}", content)
        zf.writestr(f"{base}/LICENSES.md", licenses_md)
        zf.writestr(f"{base}/DATA-DICTIONARY.md", _data_dictionary.render_zip_dictionary("amlai"))
    return buf.getvalue()


def _file_digest(data: str | bytes) -> dict[str, Any]:
    """A manifest's entry for one file: ``shasum -a 256`` on it gives the same."""
    raw = data.encode("utf-8") if isinstance(data, str) else data
    return {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


def _build_network_zip(
    bods: list[dict[str, Any]], *, slug: str, stamp: str, withheld_sources: list[str] | None = None
) -> bytes:
    """Bundle a FullCheck network: BODS (json/jsonl/xml) + Senzing + Cypher +
    manifest + LICENSES.md (most-restrictive licence across contributing sources)."""
    contributing_ids = _network_source_ids(bods)
    licensing = assess_licensing(contributing_ids)
    counts = {"entity": 0, "person": 0, "relationship": 0}
    for s in bods:
        rt = s.get("recordType")
        if rt in counts:
            counts[rt] += 1

    manifest = {
        "opencheck_version": __version__,
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "kind": "fullcheck-network",
        "bods_statement_count": len(bods),
        "node_counts": counts,
        "contributing_source_ids": contributing_ids,
        "senzing_record_count": len(map_to_senzing(bods)),
        "ftm_entity_count": len(map_to_ftm(bods)),
        **gql_counts(bods),
        **aml_ai_counts(bods),
        "bods_validation_issues": validate_shape(bods),
        "licensing": licensing.model_dump(),
    }
    if withheld_sources:
        manifest["withheld_sources"] = {
            "source_ids": list(withheld_sources),
            "note": _proprietary.withheld_note(withheld_sources),
        }
    licenses_md = _build_licenses_md(
        withheld_sources=withheld_sources,
        contributing_ids=contributing_ids,
        license_notices=[],
        licensing=licensing,
        query=slug,
        kind=SearchKind.ENTITY,
    )

    buf = io.BytesIO()
    base = f"opencheck-{slug}-{stamp}"
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        files = {
            "bods.json": json.dumps(bods, indent=2),
            "bods.jsonl": "\n".join(json.dumps(s) for s in bods) + "\n",
            "bods.xml": _bods_xml_str(_bods_xml_convert(bods)),
            "senzing.jsonl": to_senzing_jsonl(bods),
            "ftm.jsonl": to_ftm_jsonl(bods),
            "network.cypher": to_cypher(bods),
            "LICENSES.md": licenses_md,
        }
        manifest["files"] = {name: _file_digest(data) for name, data in files.items()}
        files["manifest.json"] = json.dumps(manifest, indent=2, default=str)
        for name, data in files.items():
            zf.writestr(f"{base}/{name}", data)
    return buf.getvalue()


class PdfExportRequest(BaseModel):
    """Body for ``POST /export/pdf``.

    ``narrative`` is the result the client already received from ``/narrative``;
    it is embedded verbatim so the PDF needs no fresh model call (per the product
    decision — the summary appears only when the user generated it on the page).
    The diagrams are rendered server-side from the BODS data, so no graph images
    are uploaded.
    """

    lei: str | None = Field(default=None, description="ISO 17442 Legal Entity Identifier.")
    scheme: str | None = Field(
        default=None, max_length=40, description="Register scheme, e.g. GB-COH, for a subject with no LEI."
    )
    id: str | None = Field(default=None, max_length=80, description="The number on that register.")
    deepen_top: int = Field(5, ge=0, le=10)
    # Phase 218: render a saved report instead of running the check. Its own
    # narrative and frozen disposition sheet are used; posting either with it
    # is refused, so a saved report's PDF can only say what was saved.
    saved_report_id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{22}$")
    narrative: dict[str, Any] | None = None
    # Analyst claim dispositions (a DispositionRecord dict) rendered next to
    # each claim so the PDF is the analyst's defensible record. When omitted,
    # the stored record for narrative.run_id is used if one exists.
    dispositions: dict[str, Any] | None = None
    review_page: bool = Field(
        default=False,
        description=(
            "Add a blank page at the end for the reader to record the purpose of the check, the "
            "beneficial owners identified, the decision and the reasons. Nothing written on it is sent back."
        ),
    )


async def _resolve_dispositions(
    req: PdfExportRequest, norm_lei: str
) -> dict[str, Any] | None:
    """The dispositions to render: the posted record, else the stored sheet for
    this narrative run — so a report downloaded in a later session still
    carries the analyst's decisions."""
    if req.dispositions is not None:
        return req.dispositions
    run_id = (req.narrative or {}).get("run_id") or ""
    if not run_id:
        return None
    try:
        stored = await asyncio.to_thread(load_dispositions, norm_lei, run_id)
    except ValueError:
        return None  # malformed run_id — render without dispositions
    return stored.model_dump(mode="json") if stored is not None else None


async def _saved_for_report(req: PdfExportRequest, norm_lei: str | None) -> SavedForExport | None:
    if req.saved_report_id is None:
        return None
    if req.narrative is not None or req.dispositions is not None:
        raise HTTPException(
            status_code=400,
            detail=(
                "A saved report carries its own summary and sign-off; do not post a "
                "narrative or dispositions with saved_report_id."
            ),
        )
    return await open_for_export(req.saved_report_id, norm_lei)


async def _report_payload(req: PdfExportRequest) -> tuple[Any, dict[str, Any], SavedForExport | None]:
    """The folded run a PDF or Markdown report is built from, its builder
    keyword arguments, and the saved report when one is named. The subject is
    an LEI, or a register number as ``scheme`` + ``id`` (the no-LEI search
    ticket) — a register-anchored run has no AI summary, so it takes none."""
    if req.lei:
        norm_lei = req.lei.strip().upper()
        saved = await _saved_for_report(req, norm_lei)
        if saved is not None:
            return saved.response, _saved_kwargs(saved), saved
        with _proprietary.making_copy():
            payload = await _lookup_impl(lei=norm_lei, deepen_top=req.deepen_top)  # raises 400/404 on bad LEI
        return payload, {"narrative": req.narrative, "dispositions": await _resolve_dispositions(req, norm_lei)}, None
    if req.saved_report_id is not None:
        saved = await _saved_for_report(req, None)
        assert saved is not None
        return saved.response, _saved_kwargs(saved), saved
    if req.scheme and req.id:
        if req.narrative is not None or req.dispositions is not None:
            raise HTTPException(
                status_code=400,
                detail="A check of a company with no LEI has no summary, so it takes no narrative or dispositions.",
            )
        from .lookup import _register_lookup_impl

        with _proprietary.making_copy():
            payload = await _register_lookup_impl(
                req.scheme, req.id, deepen_top=req.deepen_top
            )
        return payload, {"narrative": None, "dispositions": None}, None
    raise HTTPException(status_code=400, detail="Give an LEI, a register scheme and id, or a saved_report_id.")


def _saved_kwargs(saved: SavedForExport) -> dict[str, Any]:
    return {"narrative": saved.narrative, "dispositions": saved.dispositions, "saved": saved.saved}


@router.post("/export/pdf")
@limiter.limit(heavy_tier)
async def export_pdf(request: Request, req: PdfExportRequest) -> Response:
    """Build an accessible (tagged PDF/UA-1) due-diligence report for an LEI.

    Reuses the same cached lookup pipeline as ``/lookup`` (so the PDF can't
    diverge from the page), renders the report off the event loop, and streams
    it back. Returns 503 when the PDF toolchain (WeasyPrint) is unavailable.
    """
    payload, kwargs, saved = await _report_payload(req)
    norm_lei = _payload_subject(payload) or ""
    report = payload.model_dump()

    try:
        pdf_bytes = await asyncio.to_thread(build_report_pdf, report, review=req.review_page, **kwargs)
    except PdfUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    slug = _filename_slug(payload.legal_name or payload.lei or norm_lei) + ("-saved" if saved else "")
    stamp = saved.stamp if saved else datetime.now(UTC).strftime("%Y%m%d")
    return Response(
        content=pdf_bytes,
        media_type="application/pdf",
        headers={
            "Content-Disposition": f'attachment; filename="opencheck-{slug}-{stamp}.pdf"',
        },
    )


@router.post("/export/markdown")
@limiter.limit(heavy_tier)
async def export_markdown(request: Request, req: PdfExportRequest) -> Response:
    """Build the due-diligence report as portable Markdown for an LEI.

    Same request body and lookup pipeline as ``/export/pdf`` — the narrative
    and analyst dispositions are embedded identically — but rendered as plain
    Markdown with no WeasyPrint dependency, so this route is always available
    (including on deployments where ``/export/pdf`` returns 503).
    """
    payload, kwargs, saved = await _report_payload(req)
    norm_lei = _payload_subject(payload) or ""
    report = payload.model_dump()

    markdown = await asyncio.to_thread(build_report_markdown, report, review=req.review_page, **kwargs)

    slug = _filename_slug(payload.legal_name or payload.lei or norm_lei) + ("-saved" if saved else "")
    stamp = saved.stamp if saved else datetime.now(UTC).strftime("%Y%m%d")
    return Response(
        content=markdown.encode("utf-8"),
        media_type="text/markdown; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="opencheck-{slug}-{stamp}.md"',
        },
    )


class RecordsExportRequest(BaseModel):
    """Body for ``POST /export/records``. Only a saved report has a record that
    cannot change, so there is no live form."""

    model_config = ConfigDict(extra="forbid")

    saved_report_id: str = Field(pattern=r"^[A-Za-z0-9_-]{22}$")
    review_page: bool = Field(default=False, description="Add a blank review page at the end of the PDF.")


@router.post("/export/records")
@limiter.limit(heavy_tier)
async def export_records(request: Request, req: RecordsExportRequest) -> Response:
    """One ZIP of a saved report to file away: the PDF, the saved record byte
    for byte, the BODS data, the licence notes and a manifest with a SHA-256
    for each. Returns 503 when the PDF toolchain is unavailable."""
    saved = await open_for_export(req.saved_report_id)
    payload = saved.response
    try:
        pdf = await asyncio.to_thread(
            build_report_pdf, payload.model_dump(), review=req.review_page, **_saved_kwargs(saved)
        )
    except PdfUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    # As in ``export``: one statement per id, with the run's disagreements.
    bods = _consistency.annotate_disagreements(unique_statements(payload.bods), payload.risk_signals)
    payload = payload.model_copy(update={"bods": bods})
    record_unresolved(payload.bods, "export")
    manifest, licenses_md = _export_manifest(
        payload, q=_payload_subject(payload), kind=SearchKind.ENTITY,
        deepen_top=saved.payload.get("deepen_top", LEI_EXPORT_DEEPEN_TOP), saved=saved,
    )
    slug = f"{_filename_slug(payload.legal_name or _payload_subject(payload) or 'export')}-saved"
    base = f"opencheck-{slug}-{saved.stamp}-records"
    body = _write_zip(base, {
        "README.md": _records_readme(saved, instance_name()),
        "report.pdf": pdf,
        "saved-report.json": saved.data,
        "bods.json": json.dumps(payload.bods, indent=2),
        "LICENSES.md": licenses_md,
    }, manifest, saved)
    return Response(
        content=body,
        media_type="application/zip",
        headers={
            **_proprietary.withheld_headers(payload.withheld_sources),
            "Content-Disposition": f'attachment; filename="{base}.zip"',
        },
    )


class DiscrepancyNoteRequest(BaseModel):
    """Body for ``POST /export/discrepancy-note`` (the discrepancy-report
    ticket) and ``POST /export/ownership-worksheet``. The subject is an LEI, or a register number as ``scheme`` +
    ``id`` (the Phase 290 anchor — a company with no LEI). A saved report is
    rendered from its own frozen run, as the PDF and Markdown routes do."""

    lei: str | None = Field(default=None, description="ISO 17442 Legal Entity Identifier.")
    scheme: str | None = Field(default=None, description="Register scheme, e.g. GB-COH, for a subject with no LEI.")
    id: str | None = Field(default=None, description="The number on that register.")
    format: Literal["markdown", "pdf"] = "markdown"
    deepen_top: int = Field(5, ge=0, le=10)
    saved_report_id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{22}$")


async def _discrepancy_note_payload(req: DiscrepancyNoteRequest) -> tuple[Any, SavedForExport | None]:
    """The folded run the note is built from: the saved report when one is
    named, else the (cached) lookup for the LEI or the register number."""
    if req.saved_report_id:
        saved = await open_for_export(req.saved_report_id, req.lei)
        return saved.response, saved
    if req.lei:
        with _proprietary.making_copy():
            return await _lookup_impl(
                lei=req.lei.strip().upper(), deepen_top=req.deepen_top
            ), None
    if req.scheme and req.id:
        from .lookup import _register_lookup_impl

        with _proprietary.making_copy():
            return await _register_lookup_impl(
                req.scheme, req.id, deepen_top=req.deepen_top
            ), None
    raise HTTPException(status_code=400, detail="Give an LEI, or a register scheme and id.")


@router.post("/export/discrepancy-note")
@limiter.limit(heavy_tier)
async def export_discrepancy_note(request: Request, req: DiscrepancyNoteRequest) -> Response:
    """A one-page discrepancy note per register that holds a disputed value,
    built from the run's ``RECORD_CONSISTENCY`` disagreements and addressed
    to that register (``opencheck.discrepancy_note``). Markdown by default,
    PDF through the report toolchain (503 where it is missing). 404 when the
    run found no register disagreement — the UI disables the item first, so a
    404 here is a direct caller asking for a note that has nothing to say.
    """
    from ..discrepancy_note import build_discrepancy_note

    payload, saved = await _discrepancy_note_payload(req)
    report = payload.model_dump()
    try:
        rendered = await asyncio.to_thread(
            build_discrepancy_note,
            report,
            fmt=req.format,
            saved=saved.saved if saved else None,
        )
    except PdfUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    if rendered is None:
        raise HTTPException(
            status_code=404,
            detail="This run found no disagreement between register records, so there is no discrepancy note to export.",
        )
    subject = payload.legal_name or payload.lei or f"{req.scheme}-{req.id}"
    slug = _filename_slug(subject) + ("-saved" if saved else "")
    stamp = saved.stamp if saved else datetime.now(UTC).strftime("%Y%m%d")
    if req.format == "pdf":
        return Response(
            content=rendered,
            media_type="application/pdf",
            headers={"Content-Disposition": f'attachment; filename="opencheck-discrepancy-note-{slug}-{stamp}.pdf"'},
        )
    return Response(
        content=str(rendered).encode("utf-8"),
        media_type="text/markdown; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="opencheck-discrepancy-note-{slug}-{stamp}.md"'},
    )


@router.post("/export/ownership-worksheet")
@limiter.limit(heavy_tier)
async def export_ownership_worksheet(request: Request, req: DiscrepancyNoteRequest) -> Response:
    """A worksheet for a firm that may have to report a beneficial ownership
    discrepancy to a central register (``opencheck.ownership_worksheet``):
    what the register and the other sources say, and blanks for the firm's own
    view. There for any company, because only the firm knows whether there is a
    discrepancy. Markdown by default, PDF where the toolchain is installed."""
    from .. import ownership_worksheet

    payload, saved = await _discrepancy_note_payload(req)
    try:
        rendered = await asyncio.to_thread(
            ownership_worksheet.build, payload.model_dump(), fmt=req.format, saved=saved.saved if saved else None
        )
    except PdfUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    subject = payload.legal_name or payload.lei or f"{req.scheme}-{req.id}"
    slug = _filename_slug(subject) + ("-saved" if saved else "")
    stamp = saved.stamp if saved else datetime.now(UTC).strftime("%Y%m%d")
    pdf = req.format == "pdf"
    return Response(
        content=rendered if isinstance(rendered, bytes) else rendered.encode("utf-8"),
        media_type="application/pdf" if pdf else "text/markdown; charset=utf-8",
        headers={
            "Content-Disposition":
                f'attachment; filename="opencheck-ownership-worksheet-{slug}-{stamp}.{"pdf" if pdf else "md"}"',
        },
    )


def _filename_slug(query: str) -> str:
    """Make a query safe to embed in a download filename."""
    slug = re.sub(r"[^a-z0-9]+", "-", query.lower()).strip("-")
    return slug or "export"


async def _merge_subsidiaries(payload: ReportResponse) -> tuple[ReportResponse, int]:
    """Opt-in: fold the GLEIF subsidiary-network BODS into the export bundle.

    Deduplicated by ``statementId`` — the subsidiary subject shares the GLEIF
    subject's statementId (both derive from the LEI), so it collapses cleanly and
    the child relationships resolve against the existing subject. Best-effort: any
    failure, live-mode-off, or an entity with no children leaves the bundle
    unchanged. Returns the (possibly new) payload and the number of statements
    added. Never mutates the lookup payload in place — a fresh copy is returned so
    the shared lookup cache is untouched.
    """
    from ..bods import validate_shape
    from ..subsidiaries import assemble_subsidiaries

    try:
        data = await assemble_subsidiaries(payload.lei, include_bods=True)
    except Exception:  # noqa: BLE001
        return payload, 0
    sub = (data or {}).get("bods") or []
    if not sub:
        return payload, 0

    existing = {s.get("statementId") for s in payload.bods}
    added = [s for s in sub if s.get("statementId") not in existing]
    if not added:
        return payload, 0

    merged = payload.bods + added
    return (
        payload.model_copy(update={"bods": merged, "bods_issues": validate_shape(merged)}),
        len(added),
    )


def _export_manifest(
    payload: ReportResponse,
    *,
    q: str,
    kind: SearchKind,
    deepen_top: int,
    subsidiary_statement_count: int = 0,
    saved: SavedForExport | None = None,
) -> tuple[dict[str, Any], str]:
    """The manifest of an export ZIP, without its ``files``, and the licence
    notes. From a saved report (Phase 218) nothing reads today's clock or
    registry: the licence assessment is the saved one, ``generated_at`` is the
    save, ``sources_consulted`` reads the saved run, and ``saved_report`` names
    the record and its SHA-256."""
    contributing_ids = _contributing_ids(payload)
    if saved is not None:
        frozen = saved.saved.get("licensing")
        licensing = (
            LicenseAssessment.model_validate(frozen)
            if isinstance(frozen, dict)
            else assess_licensing(contributing_ids)
        )
        generated_at = saved.saved["saved_at"]
    else:
        licensing = assess_licensing(contributing_ids)
        generated_at = datetime.now(UTC).isoformat(timespec="seconds")

    # A free-text export has no ``sources_applicable``: it asks every source
    # that can search this kind of subject.
    asked = (
        None if hasattr(payload, "sources_applicable")
        else [sid for sid, a in REGISTRY.items() if kind in a.info.supports]
    )
    if asked is not None and payload.withheld_sources:
        asked = [sid for sid in asked if sid not in payload.withheld_sources]

    manifest = {
        "opencheck_version": __version__,
        "generated_at": generated_at,
        "query": q,
        "kind": kind.value,
        "run_completed_at": getattr(payload, "run_completed_at", None),
        "deepen_top": deepen_top,
        "sources_consulted": _check_record.source_rows(
            payload.model_dump(), asked=asked, saved=saved.saved if saved else None
        ),
        "contributing_source_ids": contributing_ids,
        "hits": [h.model_dump() for h in payload.hits],
        "cross_source_links": payload.cross_source_links,
        "risk_signals": payload.risk_signals,
        "bods_statement_count": len(payload.bods),
        "senzing_record_count": len(map_to_senzing(payload.bods)),
        "ftm_entity_count": len(map_to_ftm(payload.bods)),
        **gql_counts(payload.bods),
        **aml_ai_counts(payload.bods),
        "subsidiary_network_included": subsidiary_statement_count > 0,
        "subsidiary_statement_count": subsidiary_statement_count,
        "bods_validation_issues": payload.bods_issues,
        "license_notices": payload.license_notices,
        "licensing": licensing.model_dump(),
        "errors": payload.errors,
    }
    if payload.withheld_sources:
        manifest["withheld_sources"] = {
            "source_ids": payload.withheld_sources,
            "note": _proprietary.withheld_note(payload.withheld_sources),
        }
    if saved is not None:
        manifest["saved_report"] = {
            "report_id": saved.saved["report_id"],
            "content_hash": saved.saved["content_hash"],
            "saved_at": saved.saved["saved_at"],
            "run_completed_at": saved.saved["run_completed_at"],
            "report_url": saved.saved["report_url"],
            "json_url": saved.saved["json_url"],
            "opencheck_version_at_save": (saved.payload.get("generator") or {}).get("version"),
        }

    licenses_md = _build_licenses_md(
        contributing_ids=contributing_ids,
        withheld_sources=payload.withheld_sources,
        license_notices=payload.license_notices,
        licensing=licensing,
        query=q,
        kind=kind,
    )

    return manifest, licenses_md


def _write_zip(
    base: str,
    files: dict[str, str | bytes],
    manifest: dict[str, Any],
    saved: SavedForExport | None,
) -> bytes:
    """The files and then the manifest that hashes them, under one folder. A
    saved report's entries are dated to the save, so the same report gives the
    same bytes on any day."""
    entry_date: tuple[int, int, int, int, int, int] | None = None
    if saved is not None:
        try:
            d = datetime.fromisoformat(str(saved.saved["saved_at"]).replace("Z", "+00:00")).astimezone(UTC)
            entry_date = (d.year, d.month, d.day, d.hour, d.minute, d.second)
        except ValueError:
            entry_date = None
    # The manifest goes last, because it names every other file; it cannot
    # name itself.
    manifest = {**manifest, "files": {name: _file_digest(data) for name, data in files.items()}}
    files = {**files, "manifest.json": json.dumps(manifest, indent=2, default=str)}
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in files.items():
            if entry_date is None:
                zf.writestr(f"{base}/{name}", data)
            else:
                info = zipfile.ZipInfo(f"{base}/{name}", date_time=entry_date)
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = 0o644 << 16
                zf.writestr(info, data)
    return buf.getvalue()


def _build_export_zip(
    payload: ReportResponse,
    *,
    q: str,
    kind: SearchKind,
    slug: str,
    stamp: str,
    deepen_top: int,
    subsidiary_statement_count: int = 0,
    saved: SavedForExport | None = None,
) -> bytes:
    """Assemble the canonical export bundle: BODS + manifest + licenses."""
    manifest, licenses_md = _export_manifest(
        payload, q=q, kind=kind, deepen_top=deepen_top,
        subsidiary_statement_count=subsidiary_statement_count, saved=saved,
    )
    files: dict[str, str | bytes] = {
        "bods.json": json.dumps(payload.bods, indent=2),
        "bods.jsonl": "\n".join(json.dumps(s) for s in payload.bods) + "\n",
        "bods.xml": _bods_xml_str(_bods_xml_convert(payload.bods)),
        "senzing.jsonl": to_senzing_jsonl(payload.bods),
        "ftm.jsonl": to_ftm_jsonl(payload.bods),
        "LICENSES.md": licenses_md,
    }
    return _write_zip(f"opencheck-{slug}-{stamp}", files, manifest, saved)


def _records_readme(saved: SavedForExport, site: str) -> str:
    """How to check the files and what the reader is now holding. It says what
    the file supports and never that it meets a rule: the duty is the firm's."""
    return f"""# {site} saved report, for your records

- Subject: {saved.response.legal_name or _payload_subject(saved.response)} ({_payload_subject(saved.response)})
- Check finished: {ui_moment(saved.saved["run_completed_at"])}
- Saved: {ui_moment(saved.saved["saved_at"])}
- Saved report: {saved.saved["report_url"]}

## Files

- `report.pdf`: the report to read.
- `saved-report.json`: the saved record, exactly as {site} stored it.
- `bods.json`: the ownership data in the Beneficial Ownership Data Standard, version 0.4.
- `LICENSES.md`: the licence of each source. Keep it with the data.
- `manifest.json`: the sources asked, when each was read, and the SHA-256 of every other file here.

## Check that nothing has changed

Run `shasum -a 256` on a file and compare the result with its entry under
`files` in `manifest.json`. `saved-report.json` must give:

    {saved.saved["content_hash"]}

## Keeping it

{site} deletes a saved report when its time runs out, and this file does not
depend on it. These files name people. Keep them only as long as your own rules
allow, then delete them.

They record what the sources said at the time of the check. They do not record
your decision or your reasons, which you need to keep yourself.
"""


def _build_licenses_md(
    *,
    contributing_ids: list[str],
    withheld_sources: list[str] | None = None,
    license_notices: list[dict[str, str]],
    licensing,
    query: str,
    kind: SearchKind,
) -> str:
    """Markdown licence notes: a compatibility verdict + traffic-light matrix +
    per-source attribution + any NC notices."""
    lines: list[str] = []
    lines.append("# OpenCheck export — licence notes")
    lines.append("")
    lines.append(
        f"This bundle was generated for query `{query}` (kind: {kind.value}). "
        "It combines data from multiple open-data sources, each with its own "
        "licence. The **most restrictive** licence applies to the combined "
        "dataset for re-use."
    )
    lines.append("")
    lines.append(
        "What each field and column means is in the output data dictionary, "
        f"generated from OpenCheck's code: {_data_dictionary.DOC_URL} — the tabular "
        "packages (CSV, BigQuery, AML AI) also carry their own `DATA-DICTIONARY.md`."
    )
    lines.append("")
    withheld_note = _proprietary.withheld_note(withheld_sources or [])
    if withheld_note:
        lines.append(f"> {withheld_note}")
        lines.append("")

    # Compatibility verdict (the licensing assistant, in print form).
    lines.append("## Compatibility")
    lines.append("")
    lines.append(f"{_TRAFFIC.get(licensing.color, '')} **{licensing.headline}**")
    lines.append("")
    lines.append(f"- Commercial use: **{licensing.commercial_use}**")
    lines.append(f"- Attribution required: **{'yes' if licensing.attribution_required else 'no'}**")
    lines.append(f"- Share-alike obligations: **{'yes' if licensing.share_alike else 'no'}**")
    lines.append("")
    if licensing.warnings:
        for w in licensing.warnings:
            lines.append(f"> ⚠️ {w}")
            lines.append("")

    # Per-source traffic-light matrix.
    if licensing.per_source:
        lines.append("## Source licence matrix")
        lines.append("")
        lines.append("| | Source | Licence | Commercial | Attribution | Share-alike |")
        lines.append("|---|---|---|---|---|---|")
        for s in licensing.per_source:
            t = s.terms
            lines.append(
                f"| {_TRAFFIC.get(t.color, '')} | {s.name} (`{s.source_id}`) | {t.license} "
                f"| {t.commercial_use} | {'yes' if t.attribution_required else 'no'} "
                f"| {'yes' if t.share_alike else 'no'} |"
            )
        lines.append("")

    # Attribution + homepage detail per source.
    lines.append("## Attribution")
    lines.append("")
    for source_id in contributing_ids:
        adapter = REGISTRY.get(source_id)
        if adapter is None:
            continue
        info = adapter.info
        lines.append(f"### {info.name} (`{info.id}`)")
        lines.append("")
        lines.append(f"- **Licence**: {info.license}")
        lines.append(f"- **Homepage**: {info.homepage}")
        lines.append(f"- **Attribution**: {info.attribution}")
        lines.append("")

    if license_notices:
        lines.append("## Specific notices")
        lines.append("")
        for n in license_notices:
            lines.append(f"- **{n['source_id']}/{n['hit_id']}** — {n['notice']}")
        lines.append("")

    lines.append("---")
    lines.append("")
    lines.append(f"_{licensing.disclaimer}_")
    return "\n".join(lines) + "\n"
