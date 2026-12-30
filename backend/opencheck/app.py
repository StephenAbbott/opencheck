"""FastAPI entry point for OpenCheck.

Surface:

* ``GET /health`` — liveness probe.
* ``GET /memstats`` — aggregate memory + traffic counters (see ``memwatch``).
* ``GET /signalstats`` — aggregate risk-signal counts per ``(code, source_id)``,
  degradation counts and the lookup denominator (see ``signalstats``).
* ``GET /mirror`` — how the GLEIF mirror is being used: hits, misses, live
  calls displaced, live-confirm agreement, the file's watermark (see
  ``mirrorstats``; Phase 179) and the in-process delta refresh's state
  (``mirror_refresh``; Phase 180).
* ``GET /sources`` — inventory of registered source adapters with live/stub status.
* ``GET /lookup?lei=<LEI>`` — **primary entry point**. Driven by the
  Legal Entity Identifier: GLEIF first, then dispatch to every other
  source using the LEI (and any cross-references GLEIF carries).
* ``GET /search?q=<query>&kind=<entity|person>`` — free-text fan-out
  search. Kept as a power-user / debugging endpoint; the LEI-driven
  flow is the supported UX.
* ``GET /stream?q=<query>&kind=<entity|person>`` — same fan-out, streamed as SSE.
* ``GET /deepen?source=<id>&hit_id=<id>`` — "Go deeper" on a specific hit.
* ``GET /report?q=<query>&kind=<entity|person>`` — free-text synthesis.
* ``GET /export?q=<query>&kind=<...>&format=<json|jsonl|zip>`` — downloadable BODS bundle.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from contextlib import AsyncExitStack, asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response

from slowapi.errors import RateLimitExceeded

from . import __version__, memwatch
from .config import get_settings
from .lookup_budget import ClientScopeMiddleware
from .openapi_docs import build_openapi
from .instance import InstanceBrandMiddleware
from .static_cache import DownloadNoStoreMiddleware, spa_cache_control
from .ratelimit import limiter, rate_limit_exceeded_handler
from .secret_scrub import safe_message
from .routers import health, search, lookup, expand, national_id, export, narrative, securities, history, nz_associations, person_check, share, subsidiaries, entity_pages, batch, watch, saved_reports, knowability, jurisdictions as jurisdictions_router, field_sources as field_sources_router, leads, blog as blog_router, daily_changes as daily_changes_router, register_search as register_search_router
from .routers.search import _ch_ra_code as _ch_ra_code  # re-exported for backward compat

log = logging.getLogger(__name__)

# MCP server (in-process). Built defensively: a failure here must never take
# down the REST API, so we degrade to "no MCP mount" with a logged warning.
try:
    from . import mcp as _mcp_pkg

    _MCP = _mcp_pkg.mcp
    _MCP_ASGI = _mcp_pkg.asgi_app()  # also lazily creates _MCP.session_manager
except Exception as exc:  # noqa: BLE001
    _MCP = None
    _MCP_ASGI = None
    log.warning("MCP server unavailable, not mounting /mcp: %s", exc)


async def _warm_caches_background() -> None:
    """Pre-build the GEM/GLEIF/GEOT indexes off the event loop.

    Render's filesystem is ephemeral, so every deploy starts cold: the GEM
    CSVs (several MB) and the GLEIF GEM↔LEI mapping must be downloaded and
    parsed before the first climatetrace lookup can answer. Doing it here —
    in a background thread, started at lifespan — means the first user
    never pays that cost, and the event loop is never blocked by it.
    Failures are logged and non-fatal: the adapter falls back to its lazy
    path on first use.
    """
    try:
        from .sources.climatetrace import warm_caches

        stats = await asyncio.to_thread(warm_caches)
        log.info("Startup cache warm-up complete: %s", stats)
    except asyncio.CancelledError:  # shutdown before warm-up finished
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("Startup cache warm-up failed (lazy fallback remains): %s", exc)

    # OpenSanctions answers no age limit would serve any more: deleted so the
    # persistent disk does not fill with them (opencheck/opensanctions_cache).
    try:
        from .opensanctions_cache import prune as prune_os_cache

        removed = await asyncio.to_thread(prune_os_cache)
        log.info("OpenSanctions cache: %d expired answers removed", removed)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("OpenSanctions cache prune failed: %s", exc)

    # Sanctioned-securities index: load the file/URL off the event loop so the
    # first /securities request doesn't block on a download.
    try:
        from .securities import warm_index

        await asyncio.to_thread(warm_index)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("Securities index warm-up failed (lazy fallback remains): %s", exc)

    # SEO entity pages: download the prebuilt GLEIF-derived SQLite when
    # configured by URL (Render's disk is ephemeral, so every deploy starts
    # without it). Until it lands, /entity, /sitemaps and /browse answer 503
    # with Retry-After — crawlers back off rather than record dead URLs.
    try:
        from .entity_pages import warm_entity_pages_db

        stats = await asyncio.to_thread(warm_entity_pages_db)
        log.info("Entity pages warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("Entity pages DB warm-up failed (503s until present): %s", exc)

    # The register name search's LEI bridge: build the register-number → LEI
    # table from the mirror (in a subprocess) when it is missing or was built
    # from another full build. Until then a register row says its LEI was not
    # checked.
    try:
        from .gleif_local_ids import ensure_built

        stats = await asyncio.to_thread(ensure_built)
        log.info("GLEIF local-id table: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("GLEIF local-id table warm-up failed: %s", exc)

    # Phase 222: Serbia's APR company register index — download and index the
    # register when absent, and check for a newer monthly cut once the one
    # held is a month old. Until it lands, a Serbian lookup waits briefly for
    # it and then degrades.
    try:
        from .sources.apr_serbia import warm_index as warm_apr_serbia_index

        stats = await asyncio.to_thread(warm_apr_serbia_index)
        log.info("APR Serbia index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("APR Serbia index warm-up failed (lookups degrade): %s", exc)

    # Phase 209: Moldova's State Register index — download and index the
    # newest weekly export when absent or more than a week old. Until it
    # lands, a Moldovan lookup waits briefly for it and then degrades.
    try:
        from .sources.asp_moldova import warm_index as warm_asp_moldova_index

        stats = await asyncio.to_thread(warm_asp_moldova_index)
        log.info("ASP Moldova index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("ASP Moldova index warm-up failed (lookups degrade): %s", exc)
    # Phase 211: the Romanian Trade Register index — download the release
    # asset when absent, replace it when the asset changed, keep it otherwise.
    # It cannot be built here: data.gov.ro drops connections from datacentre
    # ranges. Until it lands ``onrc_romania`` is never announced, and the ANAF
    # adapter reaches only the ~48% of Romanian LEI holders whose GLEIF record
    # already carries a fiscal code.
    try:
        from .sources.onrc_romania import warm_index as warm_onrc_romania_index

        stats = await asyncio.to_thread(warm_onrc_romania_index)
        log.info("ONRC Romania index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "ONRC Romania index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # Phase 280: the ChileCompra supplier index — download the release asset
    # when absent, replace it when the asset changed, keep it otherwise. Built
    # monthly off-host from ChileCompra's open-data files. Until it lands
    # ``chilecompra`` is not announced (``covers_lei``).
    try:
        from .sources.chilecompra import warm_index as warm_chilecompra_index

        stats = await asyncio.to_thread(warm_chilecompra_index)
        log.info("ChileCompra index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "ChileCompra index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # The Find a Tender supplier index — the ChileCompra rule: download the
    # release asset when absent, replace it when it changed. Built weekly
    # off-host from the OCP Data Registry's copy of the FTS feed. Until it
    # lands ``find_tender_uk`` is not announced (``covers_lei``).
    try:
        from .sources.find_tender_uk import warm_index as warm_find_tender_index

        stats = await asyncio.to_thread(warm_find_tender_index)
        log.info("Find a Tender index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Find a Tender index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # AusTender: the supplier index built monthly from the OCP Data Registry's
    # copy of AusTender's contract notices, the ChileCompra arrangement. Until
    # it lands ``austender`` is not announced (``covers_lei``).
    try:
        from .sources.austender import warm_index as warm_austender_index

        stats = await asyncio.to_thread(warm_austender_index)
        log.info("AusTender index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "AusTender index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # MTender: the supplier index built weekly from the OCP Data Registry's
    # copy of Moldova's procurement awards, the AusTender arrangement. Until
    # it lands ``mtender_moldova`` is not announced (``covers_lei``).
    try:
        from .sources.mtender_moldova import warm_index as warm_mtender_index

        stats = await asyncio.to_thread(warm_mtender_index)
        log.info("MTender index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "MTender index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # Prozorro: the supplier index built daily from OpenCheck's harvest of
    # Ukraine's procurement contracts, the MTender arrangement. Until it
    # lands ``prozorro_ukraine`` is not announced (``covers_lei``).
    try:
        from .sources.prozorro_ukraine import warm_index as warm_prozorro_index

        stats = await asyncio.to_thread(warm_prozorro_index)
        log.info("Prozorro index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Prozorro index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # Compras.gov.br: the supplier index built weekly from the OCP Data
    # Registry's copy of Brazil's procurement awards, the AusTender
    # arrangement. Until it lands ``compras_gov_br`` is not announced.
    try:
        from .sources.compras_gov_br import warm_index as warm_compras_index

        stats = await asyncio.to_thread(warm_compras_index)
        log.info("Compras.gov.br index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Compras.gov.br index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # CAIS EOP: the Bulgarian contracts index built weekly from the Public
    # Procurement Agency's open data. Until it lands ``bg_ppa`` is not
    # announced.
    try:
        from .sources.bg_ppa import warm_index as warm_bg_ppa_index

        stats = await asyncio.to_thread(warm_bg_ppa_index)
        log.info("CAIS EOP index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "CAIS EOP index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # SEAO (Québec public contracts): the supplier index built monthly from
    # the OCP Data Registry's copy, the Compras.gov.br arrangement. Until it
    # lands ``seao_quebec`` is not announced.
    try:
        from .sources.seao_quebec import warm_index as warm_seao_index

        stats = await asyncio.to_thread(warm_seao_index)
        log.info("SEAO index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "SEAO index warm-up failed (the source is not announced until "
            "present): %s",
            exc,
        )
    # DGCP (Dominican procurement): the small ODbL supplier index, for the
    # register-number join and the supplier register's actions. The RNC route
    # works without it.
    try:
        from .sources.dgcp_dominican import warm_index as warm_dgcp_index

        stats = await asyncio.to_thread(warm_dgcp_index)
        log.info("DGCP index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("DGCP index warm-up failed: %s", exc)
    # Phase 330: the Estonian e-Business Register index — the same arrangement.
    # Until it lands the printable page answers, as it did before Phase 330.
    try:
        from .sources.ariregister import warm_index as warm_ariregister_index

        stats = await asyncio.to_thread(warm_ariregister_index)
        log.info("ariregister index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("ariregister index warm-up failed (the page answers instead): %s", exc)
    # Bolagsverket's open data index (Sweden): the same arrangement. It cannot
    # be built here, since the register's firewall refuses cloud addresses.
    # Until it lands, the API is asked.
    try:
        from .sources.bolagsverket import warm_index as warm_bolagsverket_index

        stats = await asyncio.to_thread(warm_bolagsverket_index)
        log.info("Bolagsverket index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("Bolagsverket index warm-up failed (the API answers instead): %s", exc)
    # The Slovak register's index: the same arrangement. Until it lands, the
    # API is asked.
    try:
        from .sources.rpo_slovakia import warm_index as warm_rpo_slovakia_index

        stats = await asyncio.to_thread(warm_rpo_slovakia_index)
        log.info("RPO Slovakia index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("RPO Slovakia index warm-up failed (the API answers instead): %s", exc)
    # Phase 325: the Lithuanian Register of Legal Entities index — download the
    # release asset when absent, replace it when the asset changed, keep it
    # otherwise. It cannot be built here: the register's open-data files sit
    # behind a Cloudflare challenge every datacentre receives. Until it lands
    # ``jar_lithuania`` is not announced (``covers_lei``).
    try:
        from .sources.jar_lithuania import warm_index as warm_jar_lithuania_index

        stats = await asyncio.to_thread(warm_jar_lithuania_index)
        log.info("JAR Lithuania index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "JAR Lithuania index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # The Open DART crosswalk (LEI → DART corp_code), built weekly by a
    # GitHub workflow. Until it lands ``dart_korea`` is not announced.
    try:
        from .sources.dart_korea import warm_index as warm_dart_korea_index

        stats = await asyncio.to_thread(warm_dart_korea_index)
        log.info("Open DART crosswalk warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("Open DART crosswalk warm-up failed (not announced until present): %s", exc)
    # The Répertoire national des associations index (the France Sirene + RNA
    # ticket), rebuilt monthly by a GitHub workflow. Without it ``sirene``
    # still answers, without the associations' RNA records.
    try:
        from .sources.rna_index import warm_index as warm_rna_index

        stats = await asyncio.to_thread(warm_rna_index)
        log.info("RNA index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("RNA index warm-up failed (Sirene answers without it): %s", exc)
    # The Belgium wiring: the KBO Open Data index, rebuilt monthly by a GitHub
    # workflow with the portal's free login, downloaded here when absent or
    # changed. Until it lands ``bce_belgium`` is not announced.
    try:
        from .sources.bce_belgium import warm_index as warm_bce_belgium_index

        stats = await asyncio.to_thread(warm_bce_belgium_index)
        log.info("BCE Belgium index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "BCE Belgium index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # The Bulgarian Commercial Register index: built on a Bulgarian
    # connection (data.egov.bg is geo-blocked) and downloaded here. Until it
    # lands ``bg_tr`` is not announced (``covers_lei``).
    try:
        from .sources.bg_tr import warm_index as warm_bg_tr_index

        stats = await asyncio.to_thread(warm_bg_tr_index)
        log.info("BG Commercial Register index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "BG Commercial Register index warm-up failed (the source is not "
            "announced until present): %s",
            exc,
        )
    # The Ukrainian ЄДР index — the same arrangement as Lithuania's: built
    # off-datacentre (data.gov.ua refuses the download from every datacentre
    # address) and downloaded here when absent or when the asset changed,
    # onto the persistent disk. Until it lands ``edr_ukraine`` is not
    # announced (``covers_lei``).
    try:
        from .sources.edr_ukraine import warm_index as warm_edr_ukraine_index

        stats = await asyncio.to_thread(warm_edr_ukraine_index)
        log.info("EDR Ukraine index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "EDR Ukraine index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # The Canada index ticket: the Federal Corporations open-data index,
    # rebuilt daily by a GitHub workflow and downloaded here when absent or
    # changed. Until it lands ``corporations_canada`` reads the API alone.
    try:
        from .sources.corporations_canada import (
            warm_index as warm_corporations_canada_index,
        )

        stats = await asyncio.to_thread(warm_corporations_canada_index)
        log.info("Corporations Canada index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Corporations Canada index warm-up failed (the API answers alone "
            "until it is present): %s",
            exc,
        )
    # The BORME wiring: the index of Spain's BORME acts since 2020, extended
    # each weekday by a GitHub workflow and downloaded here when absent or
    # changed. Until it lands ``borme`` is not announced.
    try:
        from .sources.borme import warm_index as warm_borme_index

        stats = await asyncio.to_thread(warm_borme_index)
        log.info("BORME index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "BORME index warm-up failed (the source is not announced until present): %s",
            exc,
        )
    # The Cyprus wiring: the DRCOR register index, rebuilt monthly by a
    # GitHub workflow (data.gov.cy answers a datacentre) and downloaded here
    # when absent or changed. Until it lands ``cyprus_drcor`` is not announced.
    try:
        from .sources.cyprus_drcor import warm_index as warm_cyprus_drcor_index

        stats = await asyncio.to_thread(warm_cyprus_drcor_index)
        log.info("Cyprus DRCOR index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Cyprus DRCOR index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # The CCEW charities wiring: the Charity Commission register index,
    # rebuilt daily by a GitHub workflow and downloaded here when absent or
    # changed. Until it lands ``ccew`` is not announced.
    try:
        from .sources.ccew import warm_index as warm_ccew_index

        stats = await asyncio.to_thread(warm_ccew_index)
        log.info("Charity Commission index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Charity Commission index warm-up failed (the source is not "
            "announced until present): %s",
            exc,
        )
    # The CCNI charities wiring: the Charity Commission for Northern
    # Ireland's register index, rebuilt daily by a GitHub workflow and
    # downloaded here when absent or changed. Until it lands ``ccni`` is not
    # announced.
    try:
        from .sources.ccni import warm_index as warm_ccni_index

        stats = await asyncio.to_thread(warm_ccni_index)
        log.info("Charity Commission for Northern Ireland index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Charity Commission for Northern Ireland index warm-up failed (the "
            "source is not announced until present): %s",
            exc,
        )
    # The ASIC companies wiring: ASIC's company register index, rebuilt
    # weekly by a GitHub workflow and downloaded here when absent or changed.
    # Until it lands ``asic_companies`` is not announced.
    try:
        from .sources.asic_companies import warm_index as warm_asic_index

        stats = await asyncio.to_thread(warm_asic_index)
        log.info("ASIC company index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "ASIC company index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # The Quebec REQ wiring: the Registre des entreprises index, rebuilt
    # twice a month by a GitHub workflow and downloaded here when absent or
    # changed. Until it lands ``req_quebec`` is not announced.
    try:
        from .sources.req_quebec import warm_index as warm_req_quebec_index

        stats = await asyncio.to_thread(warm_req_quebec_index)
        log.info("Registre des entreprises index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Registre des entreprises index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # The HATVP lobbying wiring: France's register of interest
    # representatives, rebuilt daily by a GitHub workflow and downloaded here
    # when absent or changed. Until it lands ``hatvp_lobbying`` is not
    # announced.
    try:
        from .sources.hatvp_lobbying import warm_index as warm_hatvp_lobbying_index

        stats = await asyncio.to_thread(warm_hatvp_lobbying_index)
        log.info("HATVP lobbying register index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "HATVP lobbying register index warm-up failed (the source is not "
            "announced until present): %s",
            exc,
        )
    # The Argentina lobbying-meetings wiring: the Registro Único de
    # Audiencias, rebuilt monthly by a GitHub workflow and downloaded here
    # when absent or changed. Until it lands ``audiencias_argentina`` is not
    # announced.
    try:
        from .sources.audiencias_argentina import warm_index as warm_audiencias_index

        stats = await asyncio.to_thread(warm_audiencias_index)
        log.info("Argentina meetings register index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Argentina meetings register index warm-up failed (the source is not "
            "announced until present): %s",
            exc,
        )
    # The federal Grants and Contributions wiring: open.canada.ca's proactive
    # disclosure file, rebuilt monthly into an index by a GitHub workflow and
    # downloaded here when absent or changed. Until it lands
    # ``grants_canada`` is not announced.
    try:
        from .sources.grants_canada import warm_index as warm_grants_canada_index

        stats = await asyncio.to_thread(warm_grants_canada_index)
        log.info("Canada grants and contributions index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Canada grants and contributions index warm-up failed (the source is "
            "not announced until present): %s",
            exc,
        )
    # Live companies per registered address, counted monthly from bulk register
    # files by a GitHub workflow. Until it lands nothing is said about addresses.
    try:
        from .shared_address import warm_index as warm_address_counts

        stats = await asyncio.to_thread(warm_address_counts)
        log.info("Address counts warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("Address counts warm-up failed: %s", exc)
    # FINTRAC's money services business registry: FINTRAC's XLSX, rebuilt
    # weekly into an index by a GitHub workflow and downloaded here when
    # absent or changed. Until it lands ``fintrac_msb`` is not announced.
    try:
        from .sources.fintrac_msb import warm_index as warm_fintrac_msb_index

        stats = await asyncio.to_thread(warm_fintrac_msb_index)
        log.info("FINTRAC MSB registry index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "FINTRAC MSB registry index warm-up failed (the source is not "
            "announced until present): %s",
            exc,
        )
    # ESTMA payments to governments: Statistics Canada's weekly file, rebuilt
    # into an index by a GitHub workflow and downloaded here when absent or
    # changed. Until it lands ``estma`` is not announced.
    try:
        from .sources.estma import warm_index as warm_estma_index

        stats = await asyncio.to_thread(warm_estma_index)
        log.info("ESTMA index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "ESTMA index warm-up failed (the source is not announced until "
            "present): %s",
            exc,
        )
    # The Israel wiring: the Corporations Authority index, rebuilt daily by a
    # GitHub workflow and downloaded here when absent or changed. Until it
    # lands ``ica_israel`` is not announced.
    try:
        from .sources.ica_israel import warm_index as warm_ica_israel_index

        stats = await asyncio.to_thread(warm_ica_israel_index)
        log.info("Israel Corporations Authority index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Israel Corporations Authority index warm-up failed (the source "
            "is not announced until present): %s",
            exc,
        )
    # The Slovenia wiring: the AJPES PRS index, rebuilt by hand from a CSV
    # saved in a browser and downloaded here when absent or changed. Until it
    # lands ``si_prs`` is not announced.
    try:
        from .sources.si_prs import warm_index as warm_si_prs_index

        stats = await asyncio.to_thread(warm_si_prs_index)
        log.info("Slovenian Business Register index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Slovenian Business Register index warm-up failed (the source "
            "is not announced until present): %s",
            exc,
        )
    # The NTA Japan wiring: the Corporate Number index, rebuilt monthly by a
    # GitHub workflow and downloaded here when absent or changed. Until it
    # lands ``nta_japan`` is not announced (unless the Web-API ID is set).
    try:
        from .sources.nta_japan import warm_index as warm_nta_japan_index

        stats = await asyncio.to_thread(warm_nta_japan_index)
        log.info("NTA Corporate Number (Japan) index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "NTA Corporate Number (Japan) index warm-up failed (the source "
            "is not announced until present): %s",
            exc,
        )
    # The Argentina wiring: the RNS + IGJ index, rebuilt by a GitHub workflow
    # when either dataset changes and downloaded here when absent or changed.
    # Until it lands ``registro_sociedades_argentina`` is not announced.
    try:
        from .sources.registro_sociedades_argentina import (
            warm_index as warm_ar_sociedades_index,
        )

        stats = await asyncio.to_thread(warm_ar_sociedades_index)
        log.info("Argentina RNS + IGJ index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Argentina RNS + IGJ index warm-up failed (the source is not "
            "announced until present): %s",
            exc,
        )
    # The Peru RNP wiring: OECE's supplier legal make-up index, rebuilt by a
    # GitHub workflow when the file changes and downloaded here when absent
    # or changed. Until it lands ``oece_rnp`` is not announced.
    try:
        from .sources.oece_rnp import warm_index as warm_oece_rnp_index

        stats = await asyncio.to_thread(warm_oece_rnp_index)
        log.info("Peru RNP supplier index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Peru RNP supplier index warm-up failed (the source is not "
            "announced until present): %s",
            exc,
        )
    # The Chile SII + RES wiring: the SII's company lists and the RES, rebuilt
    # monthly by a GitHub workflow and downloaded here when absent or changed.
    # Until it lands ``sii_chile`` is not announced.
    try:
        from .sources.sii_chile import warm_index as warm_sii_chile_index

        stats = await asyncio.to_thread(warm_sii_chile_index)
        log.info("Chile SII company index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Chile SII company index warm-up failed (the source is not "
            "announced until present): %s",
            exc,
        )
    # The Florida wiring: the Sunbiz index, rebuilt quarterly and downloaded
    # here when absent or changed. Until it lands ``sunbiz_florida`` is not
    # announced.
    try:
        from .sources.sunbiz_florida import warm_index as warm_sunbiz_florida_index

        stats = await asyncio.to_thread(warm_sunbiz_florida_index)
        log.info("Sunbiz Florida index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "Sunbiz Florida index warm-up failed (the source is not announced "
            "until present): %s",
            exc,
        )
    # Phase 208: the OECD-UNSD MEIP register (BODS) — download the SQLite
    # release asset when absent, replace it when the asset changed, keep it
    # otherwise. Until it lands the ``meip`` source covers nothing and the
    # Subsidiaries tab uses the committed LEI-keyed subset.
    try:
        from .meip import warm_meip_db

        stats = await asyncio.to_thread(warm_meip_db)
        log.info("MEIP register warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("MEIP register warm-up failed (the source covers nothing until present): %s", exc)

    # Phase 186: the UK PSC graph — download the daily seed when absent,
    # replace it when the release asset changed, keep it otherwise. Nothing
    # depends on it yet (Phase 188 puts the walk behind the lookup).
    try:
        from .psc_graph import warm_psc_graph_db

        stats = await asyncio.to_thread(warm_psc_graph_db)
        log.info("PSC graph warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("PSC graph warm-up failed (the live walk remains): %s", exc)

    # Phase 258: GLEIF's ISIN-to-LEI file as a local table behind /securities
    # — built here from GLEIF's daily zip when absent or superseded (~40 s).
    # Last in the sequence so it never delays a source's index. Until it
    # lands, /securities uses the Phase 253 cached live call.
    try:
        from .isin_index import warm_index as warm_isin_index

        stats = await asyncio.to_thread(warm_isin_index)
        log.info("ISIN index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("ISIN index warm-up failed (live GLEIF calls remain): %s", exc)
    # GLEIF's official LEI mapping files (PermID, OpenCorporates, QCC, BIC,
    # MIC, GEM) as local tables. Until they land, the anchor's cross-references
    # come from the live record alone, as before.
    try:
        from .gleif_mappings import warm_mappings

        stats = await asyncio.to_thread(warm_mappings)
        log.info("GLEIF mapping files warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("GLEIF mapping files warm-up failed (live record only): %s", exc)
    # Phase 334: the Form 13F index (institutional shareholders) — download the
    # release asset when absent, replace it when the asset changed. Last of
    # all: it reads the ISIN table, and until it lands a lookup simply carries
    # no ``form13f`` event.
    try:
        from .form13f import warm_index as warm_form13f_index

        stats = await asyncio.to_thread(warm_form13f_index)
        log.info("Form 13F index warm-up: %s", stats)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001
        log.warning("Form 13F index warm-up failed (no institutional shareholders): %s", exc)


# The MCP streamable-HTTP session manager is single-use per instance (its
# ``run()`` can be entered only once per process). Production starts the lifespan
# exactly once, but the test suite spins it up repeatedly in one process — so we
# guard with a module-level flag and only enter it the first time.
_mcp_session_started = False


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    """FastAPI lifespan hook — kicks off cache warm-up and runs the MCP server.

    The mounted MCP streamable-HTTP app does not get its own lifespan run by the
    parent, so the session manager must be entered here, or ``/mcp`` requests
    would fail. When MCP failed to build (or was already started in this
    process), we just run the warm-up.
    """
    global _mcp_session_started
    # Phase 268: load the record-consistency counters from the persistent
    # disk (opencheck/consistencystats.py) so the /consistencystats window
    # spans deploys. Unset = in-process, as before. Never fails the boot.
    from . import consistencystats

    consistencystats.configure(get_settings().consistencystats_db_file)
    # The OpenSanctions bulk-files ticket: the request counter, on the
    # persistent disk so a month's count spans deploys. Never fails the boot.
    from . import opensanctionsstats

    opensanctionsstats.configure(get_settings().opensanctions_stats_db_file)
    # Phase 266: the suite turns the boot downloads off (see config.py).
    warmup: asyncio.Task[None] | None = None
    if get_settings().warm_caches_on_start:
        warmup = asyncio.create_task(_warm_caches_background())
    # Periodic memory/traffic report (opencheck/memwatch.py) — one log line
    # every OPENCHECK_MEMWATCH_INTERVAL seconds so an OOM kill is diagnosable
    # from the Render log stream after the fact.
    memwatch_task = asyncio.create_task(memwatch.run())
    # Phase 180: keep the GLEIF mirror within a day of GLEIF by applying the
    # Golden Copy deltas in-process (opencheck/mirror_refresh.py). 0 disables.
    refresh_task: asyncio.Task[None] | None = None
    refresh_interval = get_settings().mirror_refresh_interval_s
    if refresh_interval > 0:
        from .mirror_refresh import refresh_loop

        refresh_task = asyncio.create_task(refresh_loop(refresh_interval))
    # Phase 186: re-check the PSC graph's release asset on a timer so the
    # daily seed lands without a deploy. 0 disables; boot still checks once.
    psc_task: asyncio.Task[None] | None = None
    psc_interval = get_settings().psc_graph_refresh_interval_s
    if psc_interval > 0 and get_settings().psc_graph_db_file:
        from .psc_graph import refresh_loop as psc_refresh_loop

        psc_task = asyncio.create_task(psc_refresh_loop(psc_interval))
    # Phase 258: ask GLEIF for a newer ISIN-to-LEI file on a timer, so the
    # daily file lands without a deploy. 0 disables; boot still checks once.
    isin_task: asyncio.Task[None] | None = None
    isin_interval = get_settings().isin_index_refresh_interval_s
    if isin_interval > 0 and get_settings().allow_live and get_settings().isin_index_sync:
        from .isin_index import refresh_loop as isin_refresh_loop

        isin_task = asyncio.create_task(isin_refresh_loop(isin_interval))
    # GLEIF's mapping files: weekly (PermID) to monthly (BIC, MIC).
    mappings_task: asyncio.Task[None] | None = None
    mappings_interval = get_settings().gleif_mappings_refresh_interval_s
    if (
        mappings_interval > 0
        and get_settings().allow_live
        and get_settings().gleif_mappings_sync
    ):
        from .gleif_mappings import refresh_loop as mappings_refresh_loop

        mappings_task = asyncio.create_task(mappings_refresh_loop(mappings_interval))
    # The Estonian index: re-check its release asset hourly, so the daily
    # build lands without a restart (the watchlist's register tier needs the
    # server to hold the day it re-runs for). Off with the boot downloads.
    ee_task: asyncio.Task[None] | None = None
    ee_interval = get_settings().ariregister_refresh_interval_s
    if ee_interval > 0 and get_settings().warm_caches_on_start and get_settings().ariregister_db_url:
        from .sources.ariregister import refresh_loop as ee_refresh_loop

        ee_task = asyncio.create_task(ee_refresh_loop(ee_interval))
    # The Israeli index and its change log, the same arrangement.
    il_task: asyncio.Task[None] | None = None
    il_interval = get_settings().ica_israel_refresh_interval_s
    if il_interval > 0 and get_settings().warm_caches_on_start and get_settings().ica_israel_db_url:
        from .sources.ica_israel import refresh_loop as il_refresh_loop

        il_task = asyncio.create_task(il_refresh_loop(il_interval))
    # Phase 187: feed the PSC graph from the register's stream. Needs the
    # graph file and the streaming key; returns at once otherwise.
    stream_task: asyncio.Task[None] | None = None
    if get_settings().psc_graph_db_file and get_settings().companies_house_stream_key:
        from .psc_stream import run_loop as psc_stream_loop

        stream_task = asyncio.create_task(psc_stream_loop())
    # Phase 215: the watchlist worker — drains the re-runs the GLEIF delta
    # hook and the OpenSanctions delta queued (opencheck/watchlist.py).
    # Needs the store file; 0 disables the worker.
    watch_task: asyncio.Task[None] | None = None
    watch_interval = get_settings().watchlist_interval_s
    if watch_interval > 0 and get_settings().watchlist_db_file:
        from .watchlist import watch_loop

        watch_task = asyncio.create_task(watch_loop(watch_interval))
    # The daily changes list (shadow): reads OpenSanctions' entity deltas for
    # every LEI-bearing organisation and prunes old days. Needs the store
    # file; 0 disables the worker (the GLEIF side rides on the mirror refresh).
    changes_task: asyncio.Task[None] | None = None
    changes_interval = get_settings().daily_changes_interval_s
    if changes_interval > 0 and get_settings().daily_changes_db_file:
        from .daily_changes import loop as daily_changes_loop

        changes_task = asyncio.create_task(daily_changes_loop(changes_interval))
    # Option 3 of the OpenSanctions bulk-files ticket, in shadow: keep the
    # name prefilter's index current with OpenSanctions' exports
    # (opencheck/opensanctions_prefilter.py). Off unless the mode is "shadow"
    # and the cache disk is set.
    prefilter_task: asyncio.Task[None] | None = None
    from . import opensanctions_prefilter

    if (
        opensanctions_prefilter.mode() == "shadow"
        and opensanctions_prefilter.index_path() is not None
        and get_settings().allow_live
    ):
        prefilter_task = asyncio.create_task(opensanctions_prefilter.refresh_loop())
    # Phase 216: delete saved reports past their retention date. Needs the
    # store file; 0 disables (an expired report is still refused on read).
    prune_task: asyncio.Task[None] | None = None
    prune_interval = get_settings().saved_reports_prune_interval_s
    if prune_interval > 0 and get_settings().saved_reports_db_file:
        from .saved_reports import prune_loop

        prune_task = asyncio.create_task(prune_loop(prune_interval))
    # Phase 260: off-host, encrypted backups of the watchlist and saved-report
    # files to a private GitHub release (opencheck/backups.py). Needs the
    # repo, token and passphrase; 0 on the interval disables.
    backup_task: asyncio.Task[None] | None = None
    from . import backups

    if get_settings().backup_interval_s > 0 and backups.configured():
        backup_task = asyncio.create_task(backups.backup_loop())
    async with AsyncExitStack() as stack:
        if _MCP is not None and not _mcp_session_started:
            await stack.enter_async_context(_MCP.session_manager.run())
            _mcp_session_started = True
        try:
            yield  # server runs here
        finally:
            if warmup is not None and not warmup.done():
                warmup.cancel()
            if not memwatch_task.done():
                memwatch_task.cancel()
            if refresh_task is not None and not refresh_task.done():
                refresh_task.cancel()
            if psc_task is not None and not psc_task.done():
                psc_task.cancel()
            if isin_task is not None and not isin_task.done():
                isin_task.cancel()
            if mappings_task is not None and not mappings_task.done():
                mappings_task.cancel()
            if ee_task is not None and not ee_task.done():
                ee_task.cancel()
            if il_task is not None and not il_task.done():
                il_task.cancel()
            if stream_task is not None and not stream_task.done():
                stream_task.cancel()
            if watch_task is not None and not watch_task.done():
                watch_task.cancel()
            if prune_task is not None and not prune_task.done():
                prune_task.cancel()
            if backup_task is not None and not backup_task.done():
                backup_task.cancel()
            if changes_task is not None and not changes_task.done():
                changes_task.cancel()
            if prefilter_task is not None and not prefilter_task.done():
                prefilter_task.cancel()


app = FastAPI(
    title="OpenCheck",
    version=__version__,
    description=(
        "A free, open-source tool that shows who owns and controls a company, "
        "and the risk signals around it, by bringing together open registers "
        "and datasets through its Legal Entity Identifier (LEI). Results follow "
        "the Beneficial Ownership Data Standard (BODS)."
    ),
    lifespan=_lifespan,
)

# Per-IP rate limiting (see opencheck/ratelimit.py). Budgets are applied with
# explicit @limiter.limit decorators on the routes themselves; /health and
# /sources are deliberately undecorated, and the mounted /mcp routes, which a
# decorator cannot reach, sit behind mcp/guard.py (Phase 234).
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, rate_limit_exceeded_handler)


_cors_origin = get_settings().cors_origin
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"] if _cors_origin == "*" else [_cors_origin],
    allow_credentials=(_cors_origin != "*"),
    allow_methods=["*"],
    allow_headers=["*"],
    # Browser-based MCP clients must be able to read the session/protocol headers
    # off streamable-HTTP responses (otherwise the handshake can't continue).
    # Phase 216: the saved-report page reads the content hash off the JSON
    # download and the refusal code off a 409 ("run the check again").
    expose_headers=[
        "Mcp-Session-Id",
        "Mcp-Protocol-Version",
        "X-OpenCheck-Content-SHA256",
        "X-OpenCheck-Refusal",
    ],
)


@app.exception_handler(Exception)
async def _unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Catch-all for unhandled exceptions."""
    import logging
    logging.getLogger(__name__).exception("Unhandled exception in %s %s", request.method, request.url)
    origin = request.headers.get("origin")
    extra_headers: dict[str, str] = {"access-control-allow-origin": "*"} if origin else {}
    return JSONResponse(
        status_code=500,
        content={"detail": f"Internal server error: {safe_message(exc)}"},
        headers=extra_headers,
    )


# Phase 234: every request carries its client's IP in a context variable, so
# a full lookup started anywhere in-process — a route, a batch row, an MCP
# tool — is charged to the one per-client lookup budget (lookup_budget.py).
# Pure ASGI; added last so it is outermost and wraps the /mcp routes too.
app.add_middleware(ClientScopeMiddleware)

# A file download (Content-Disposition: attachment) that names no
# Cache-Control is no-store, so Render's edge cache never keeps an export
# (static_cache.py). Pure ASGI, like the one above.
app.add_middleware(DownloadNoStoreMiddleware)

# A copy of OpenCheck run by someone else carries its own name in the site's
# brand places (titles, og:site_name, the server pages' header) — rewritten
# on the way out of every HTML response (opencheck/instance.py). Pure ASGI;
# on the reference instance it passes everything through.
app.add_middleware(InstanceBrandMiddleware)

app.include_router(health.router)
app.include_router(register_search_router.router)
app.include_router(search.router)
app.include_router(lookup.router)
app.include_router(expand.router)
app.include_router(national_id.router)
app.include_router(export.router)
app.include_router(narrative.router)
app.include_router(securities.router)
app.include_router(history.router)
app.include_router(nz_associations.router)
app.include_router(person_check.router)
app.include_router(subsidiaries.router)
app.include_router(share.router)
app.include_router(entity_pages.router)
app.include_router(batch.router)
app.include_router(watch.router)
app.include_router(saved_reports.router)
app.include_router(knowability.router)
app.include_router(jurisdictions_router.router)
app.include_router(field_sources_router.router)
app.include_router(leads.router)
app.include_router(daily_changes_router.router)
app.include_router(blog_router.router)

# The public OpenAPI document (/docs, /redoc, /openapi.json) is rewritten for
# callers: tags, summaries, examples, the website's own pages left out. Built
# lazily on the first request, so routes registered below are included too.
app.openapi = lambda: build_openapi(app)  # type: ignore[method-assign]


# ---------------------------------------------------------------------------
# MCP server: streamable-HTTP app mounted at /mcp, plus its ARD descriptor.
# ---------------------------------------------------------------------------
if _MCP_ASGI is not None:

    @app.get("/.well-known/mcp.json")
    async def mcp_descriptor() -> JSONResponse:
        """ARD / ai-catalog descriptor for the MCP server (CORS-readable)."""
        return JSONResponse(
            _mcp_pkg.descriptor(),
            headers={"access-control-allow-origin": "*"},
        )

    # Register the streamable-HTTP route (published at /mcp) directly on the app
    # instead of app.mount("/mcp", …): a Mount would 307-redirect a bare
    # POST /mcp → /mcp/, which breaks MCP clients that don't replay POST bodies
    # across redirects. A direct route serves /mcp with no redirect.
    # Phase 234: each route is wrapped in the MCP rate guard (mcp/guard.py) —
    # slowapi's decorators cannot reach it, and before this phase nothing did.
    from .mcp.guard import guard_routes as _guard_mcp_routes

    app.router.routes.extend(_guard_mcp_routes(_MCP_ASGI.routes))

    @app.get("/mcp/server-card", include_in_schema=False)
    async def mcp_server_card() -> JSONResponse:
        """The MCP Server Card (SEP-2127), at the location the extension
        reserves: ``GET <streamable-http-url>/server-card``. The AI Catalog
        (``/.well-known/ai-catalog.json``) points at it."""
        from . import site_markdown as _site_md

        desc = _mcp_pkg.descriptor()
        return JSONResponse(
            _site_md.server_card(
                get_settings().public_api_base or "https://api.opencheck.world",
                desc["version"],
                desc["protocolVersions"],
            ),
            headers={
                "access-control-allow-origin": "*",
                "Cache-Control": "public, max-age=3600",
            },
        )


# ---------------------------------------------------------------------------
# Optional single-service mode: serve the built SPA from this process.
#
# Phase 88 (SEO entity pages) needs opencheck.world to serve /entity/*,
# /sitemaps/* and /browse as real server-rendered HTML. Render static-site
# rewrites cannot proxy to another service (only redirect — wrong for SEO),
# so the cutover puts the whole site behind this app: set
# OPENCHECK_FRONTEND_DIST to a built frontend (the backend Docker image bakes
# one at /app/frontend_dist) and point the custom domain at this service.
# Unset (the default), nothing below registers and the split deploy is
# unchanged.
# ---------------------------------------------------------------------------
_frontend_dist = get_settings().frontend_dist_dir
if _frontend_dist:
    from pathlib import Path as _Path

    from fastapi.responses import FileResponse

    from fastapi.responses import HTMLResponse as _HTMLResponse
    from fastapi.responses import RedirectResponse as _RedirectResponse

    from . import knowability_pages as _knowability_pages
    from . import site_pages as _site_pages

    _DIST = _Path(_frontend_dist).resolve()
    _INDEX = _DIST / "index.html"
    if not _INDEX.exists():
        log.warning("OPENCHECK_FRONTEND_DIST=%s has no index.html; not serving SPA", _DIST)
    else:
        _INDEX_HTML = _INDEX.read_text(encoding="utf-8")

        from . import site_markdown as _site_md

        def _origins() -> tuple[str, str]:
            frontend = (get_settings().frontend_origin or "").rstrip("/")
            if not frontend.startswith("http"):
                frontend = "https://opencheck.world"
            api = (get_settings().public_api_base or "https://api.opencheck.world").rstrip("/")
            return frontend, api

        #: Client-routed addresses the SPA answers besides the site pages:
        #: a saved report (``lib/savedReport.ts`` REPORT_PATH_RE).
        _SPA_ROUTE_RE = re.compile(r"^/report/[A-Za-z0-9_-]{22}/?$")

        def _shell(path: str, cache_control: str) -> Response:
            """The SPA shell, with the page's own head and text for a known
            page (site_pages.py, site_markdown.py) so neither a crawler nor
            an agent that runs no JavaScript reads every view as ``/``.

            Any address the SPA does not route answers **404** (with the
            shell, so a person still gets the app and its home page). Until
            the agent-readiness ticket every unknown path answered 200 with
            the homepage — a soft 404 Google and agents index as a page.
            """
            country = _knowability_pages.canonical_path(path)
            if country is not None and "/" + path.lstrip("/") != country:
                # Reports link a country by its code (/knowability/cy).
                return _RedirectResponse(country, status_code=301)
            frontend, api = _origins()
            page = _site_pages.render_shell(_INDEX_HTML, path, frontend, api)
            if page is not None:
                return _HTMLResponse(
                    page, headers={"Cache-Control": cache_control, "Vary": "Accept"}
                )
            norm = "/" + path.strip("/")
            if norm == "/index.html" or _SPA_ROUTE_RE.match("/" + path.lstrip("/")):
                return FileResponse(_INDEX, headers={"Cache-Control": cache_control})
            return _HTMLResponse(
                _INDEX_HTML.replace(
                    "</head>", '<meta name="robots" content="noindex" /></head>', 1
                ),
                status_code=404,
                headers={"Cache-Control": "no-store"},
            )

        def _markdown(path: str) -> Response | None:
            frontend, api = _origins()
            md = _site_md.page_markdown(path, frontend, api)
            if md is None:
                return None
            return Response(
                md,
                media_type="text/markdown; charset=utf-8",
                headers={"Cache-Control": "public, max-age=3600", "Vary": "Accept"},
            )

        @app.middleware("http")
        async def _spa_view_negotiation(request: Request, call_next):  # type: ignore[no-untyped-def]
            """Serve the SPA shell for /sources when a *browser* navigates there.

            In the split deploy the SPA view ``opencheck.world/sources`` and
            the JSON inventory ``api.opencheck.world/sources`` live on
            different hosts. Single-service mode folds them onto one path, so
            disambiguate by Accept header: page navigations send
            ``text/html`` first, while the SPA's own ``fetch("/sources")``
            (and every API client) does not. The other SPA views (/about,
            /api, /changelog) collide with nothing and just fall through to
            the catch-all below.
            """
            if (
                request.method in ("GET", "HEAD")
                and (
                    "/" + request.url.path.strip("/") in _site_md.known_paths()
                    or _knowability_pages.canonical_path(request.url.path) is not None
                )
                and _site_md.accepts_markdown(request.headers.get("accept", ""))
            ):
                # The agent-readiness ticket: a reader that asks for Markdown
                # (Claude Code, Cursor and other coding agents send
                # ``Accept: text/markdown``) gets the page as Markdown.
                md = _markdown(request.url.path)
                if md is not None:
                    return md
            if (
                request.method in ("GET", "HEAD")
                and request.url.path == "/sources"
                and request.headers.get("accept", "").lstrip().startswith("text/html")
            ):
                return _shell("/sources", "no-cache")
            if (
                # The list page shares its address with ``GET /knowability?
                # jurisdictions=``, which means nothing without the parameter:
                # a reader that sends none, and does not ask for JSON, wants
                # the page. With the parameter it is always the API.
                request.method in ("GET", "HEAD")
                and request.url.path == "/knowability"
                and "jurisdictions" not in request.query_params
                and "application/json" not in request.headers.get("accept", "")
            ):
                return _shell("/knowability", "no-cache")
            return await call_next(request)

        @app.get("/{spa_path:path}", include_in_schema=False)
        async def spa_fallback(spa_path: str) -> Response:
            """Static files from the dist, index.html for everything else.

            Registered after every API route, so it only sees paths nothing
            else claimed — the SPA's client-routed views (/, /sources,
            /about, …) and the build's asset files. Hashed assets cache
            forever; the HTML shell never caches; everything else is kept an
            hour (``static_cache.spa_cache_control``).
            """
            if not spa_path.strip("/"):
                # The home page is a page of the site: its head, text and
                # JSON-LD come from site_pages, never index.html as built.
                return _shell("/", spa_cache_control("index.html"))
            candidate = (_DIST / spa_path).resolve()
            inside = candidate.is_relative_to(_DIST)  # traversal guard
            if inside and candidate.is_file():
                return FileResponse(
                    candidate,
                    headers={"Cache-Control": spa_cache_control(spa_path)},
                )
            return _shell(spa_path, spa_cache_control("index.html"))


# Access log + per-window request counters (opencheck/memwatch.py). Registered
# LAST so Starlette makes it the OUTERMOST middleware — it must observe every
# request, including ones the SPA view-negotiation middleware above answers
# without calling further into the stack.
app.middleware("http")(memwatch.access_log_middleware)
