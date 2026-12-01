"""Slovak Register of Financial Statements (Register účtovných závierok — RÚZ).

The Ministry of Finance of the Slovak Republic publishes every financial
statement and annual report Slovak accounting units file, through a keyless
JSON API, the RÚZ Open API (version 2.5,
https://www.registeruz.sk/cruz-public/home/api). Its licence section reads:
"Všetky dáta v rámci RÚZ Open API sú zverejňované pod licenciou CC0."

What OpenCheck takes from it (Stephen's decisions on the Notion ticket
"Ministry of Finance of the Slovak Republic – Register of Financial Statements
(RÚZ) Open API", 1 Dec 2026):

1. **Its own source**, beside ``rpo_slovakia`` (the Statistical Office's
   register of legal persons): a different publisher and licence. Dispatched on
   the same ``sk_ico`` GLEIF derives under RA000526 (the ``rpvs_slovakia``
   arrangement). Measured on 1 Dec 2026: 463 of 465 ISSUED LEIs found, each to
   one live unit once deleted duplicates are dropped; the two misses had been
   registered for weeks.
2. **Filing facts only**, the Brreg accounts rule: the latest statement's
   period, filed and approved days, whether an auditor's report is attached,
   consolidated or not, IFRS or a Slovak template, and the latest annual
   report. **No figure** — the statements' tables (balance sheet, profit and
   loss) are never read into the bundle, and the schema refuses them. Neither
   the employee size band (``velkostOrganizacie``) nor the Statistical
   Office's "kind of ownership" class (``druhVlastnictva``) is carried: the
   second would read as ownership and is a statistical classification.
3. **The register's own PDFs are linked**, never fetched: the reports of the
   latest :data:`MAX_STATEMENTS` statements and the latest
   :data:`MAX_ANNUAL_REPORTS` annual reports. A report the register keeps in
   its non-public part is counted as "filed, not public" and never linked.
4. **Live, cached a day**, about twenty requests at most. No index, and no
   name search: RÚZ holds sole traders under their own names.
5. **One identity-only entity statement** in BODS (``map_ruz_slovakia``); the
   filing facts stay out of BODS. RÚZ publishes no owners, so the disclosure
   status is ``not_covered``.

The API's traps:

* **An IČO can name a deleted duplicate.** ``/api/uctovne-jednotky?ico=``
  returns every unit ever held under the number; a deleted one answers
  ``{"id": …, "stav": "ZMAZANÉ"}`` (Slovnaft, Slovenské elektrárne). Skipped.
* **A unit moved to the non-public part** (§ 23(8) Act 431/2002) answers
  ``stav: "Neverejná"``; its filings carry no data.
* **Statement ids rise with time**, so the newest are picked without reading
  every statement (Slovnaft has 23).

Failures: the unit read failing raises (the pipeline records a
``source_error``). A failure reading the statements after the unit answered
is a ``source_read`` degradation, the accounts read ``unavailable``, and the
bundle is not cached. An IČO RÚZ does not hold is a note card.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from .. import degradation
from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from ..secret_scrub import describe_exception
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .rpo_slovakia import normalise_ico
from .schemas import validate_raw
from .schemas.ruz_slovakia import RuzSlovakiaBundle

_log = logging.getLogger(__name__)

API_BASE = "https://www.registeruz.sk/cruz-public/api"
SITE_BASE = "https://www.registeruz.sk/cruz-public"
DOCUMENT_HOST = "www.registeruz.sk"

_CACHE_NS = "ruz_slovakia"
#: Bump when the bundle's shape changes.
_BUNDLE_KEY = f"{_CACHE_NS}/bundle-v1"
_TEMPLATES_KEY = f"{_CACHE_NS}/sablony-v1"
_CACHE_MAX_AGE_DAYS = 1.0
_TEMPLATES_MAX_AGE_DAYS = 30.0

#: How many of the newest statements and annual reports are read.
MAX_STATEMENTS = 3
MAX_ANNUAL_REPORTS = 2

DELETED = "ZMAZANÉ"
NON_PUBLIC_UNIT = "Neverejná"
#: ``pristupnostDat`` values that publish a report's attachments.
PUBLIC_ACCESS = frozenset({"Verejné", "Verejné prílohy"})

#: The register's annual-report types, in English.
ANNUAL_REPORT_WORDS: dict[str, str] = {
    "Individuálna výročná správa": "Annual report",
    "Konsolidovaná výročná správa": "Consolidated annual report",
    "Ročná finančná správa": "Annual financial report",
    "Súhrnná výročná správa SR": "Summary annual report of the Slovak Republic",
}

COVERAGE_NOT_FOUND = (
    "The Register of Financial Statements holds no accounting unit under this "
    "IČO. A company registered in the last few weeks may not be in it yet."
)

DETAIL_UNAVAILABLE = (
    "The Register of Financial Statements did not answer for the company's "
    "filings; the card says nothing about its accounts. This is not a "
    "statement that none were filed."
)


def unit_url(unit_id: int | str) -> str:
    """The register's own page for an accounting unit."""
    return f"{SITE_BASE}/domain/accountingentity/show/{unit_id}"


def attachment_url(attachment_id: int | str) -> str:
    return f"{SITE_BASE}/domain/financialreport/attachment/{attachment_id}"


def report_pdf_url(report_id: int | str) -> str:
    """The register's PDF rendering of a report's structured data."""
    return f"{SITE_BASE}/domain/financialreport/pdf/{report_id}"


def template_words(name: str | None) -> tuple[str, str]:
    """``(kind, English title)`` for a report template's Slovak name."""
    raw = (name or "").strip()
    if raw == "IFRS účtovná závierka":
        return "accounts", "IFRS financial statements"
    if raw.startswith("Úč "):
        return "accounts", f"Financial statements ({raw})"
    if raw == "Správa audítora":
        return "filing", "Auditor's report"
    if raw.startswith("Oznámenie o dátume schválenia"):
        return "filing", "Notice of the approval date"
    if raw.startswith("Výkaz vybraných údajov"):
        return "filing", "Selected data report"
    return "filing", raw or "Report"


def is_ifrs(name: str | None) -> bool:
    return "IFRS" in (name or "")


def period_words(period_from: str | None, period_to: str | None) -> str | None:
    """``2025`` for a calendar year, else ``07/2024–06/2025``. RÚZ gives
    periods as ``YYYY-MM``."""
    start = str(period_from or "")
    end = str(period_to or "")
    if len(end) < 7:
        return None
    if start == f"{end[:4]}-01" and end[5:7] == "12":
        return end[:4]
    if len(start) >= 7:
        return f"{start[5:7]}/{start[:4]}–{end[5:7]}/{end[:4]}"
    return f"to {end[5:7]}/{end[:4]}"


def _titled(title: str, period_from: str | None, period_to: str | None) -> str:
    words = period_words(period_from, period_to)
    return f"{title} {words}" if words else title


def _template_name(templates: dict[int, str], report: dict[str, Any]) -> str | None:
    template_id = report.get("idSablony")
    return templates.get(int(str(template_id))) if str(template_id or "").isdigit() else None


def _first_file(report: dict[str, Any]) -> tuple[str | None, str | None]:
    """``(url, format)`` of the report's own file: its first PDF attachment,
    else its first attachment, else the register's PDF rendering of the
    structured data."""
    attachments = [a for a in report.get("prilohy") or [] if isinstance(a, dict) and a.get("id")]
    pdf = next((a for a in attachments if "pdf" in str(a.get("mimeType") or "").lower()), None)
    chosen = pdf or (attachments[0] if attachments else None)
    if chosen:
        return attachment_url(chosen["id"]), "pdf" if chosen is pdf else None
    if report.get("pristupnostDat") == "Verejné" and report.get("id"):
        return report_pdf_url(report["id"]), "pdf"
    return None, None


def statement_filings(
    statement: dict[str, Any], reports: list[dict[str, Any]], templates: dict[int, str]
) -> list[dict[str, Any]]:
    """One filing per report of a statement: kind, title, dates, link."""
    out: list[dict[str, Any]] = []
    for report in reports:
        name = _template_name(templates, report)
        kind, title = template_words(name)
        public = report.get("pristupnostDat") in PUBLIC_ACCESS
        url, fmt = _first_file(report) if public else (None, None)
        out.append({
            "kind": kind,
            "title": _titled(title, statement.get("obdobieOd"), statement.get("obdobieDo")),
            "template": name,
            "period_from": statement.get("obdobieOd"),
            "period_to": statement.get("obdobieDo"),
            "filed": statement.get("datumPodania"),
            "public": public,
            "url": url,
            "format": fmt,
        })
    return out


def annual_report_filing(report: dict[str, Any]) -> dict[str, Any]:
    typ = str(report.get("typ") or "")
    title = ANNUAL_REPORT_WORDS.get(typ, typ or "Annual report")
    public = report.get("pristupnostDat", "Verejné") in PUBLIC_ACCESS
    url, fmt = _first_file(report) if public else (None, None)
    return {
        "kind": "filing",
        "title": _titled(title, report.get("obdobieOd"), report.get("obdobieDo")),
        "template": typ or None,
        "period_from": report.get("obdobieOd"),
        "period_to": report.get("obdobieDo"),
        "filed": report.get("datumPodania"),
        "public": public,
        "url": url,
        "format": fmt,
    }


def summarise(
    unit: dict[str, Any],
    statements: list[tuple[dict[str, Any], list[dict[str, Any]]]],
    annual_reports: list[dict[str, Any]],
    templates: dict[int, str],
) -> dict[str, Any]:
    """The facts about the latest statement. Reads no figure."""
    statements_total = len(unit.get("idUctovnychZavierok") or [])
    annual_total = len(unit.get("idVyrocnychSprav") or [])
    if not statements:
        return {
            "status": "none",
            "statements_total": statements_total,
            "annual_reports_total": annual_total,
        }
    latest, reports = max(
        statements,
        key=lambda pair: (
            str(pair[0].get("obdobieDo") or ""),
            str(pair[0].get("datumPodania") or ""),
            int(pair[0].get("id") or 0),
        ),
    )
    names = [_template_name(templates, r) or "" for r in reports]
    summary: dict[str, Any] = {
        "status": "filed",
        "period_from": latest.get("obdobieOd"),
        "period_to": latest.get("obdobieDo"),
        "filed": latest.get("datumPodania"),
        "approved": latest.get("datumSchvalenia"),
        "type": latest.get("typ"),
        "auditor_report": bool(latest.get("datumPrilozeniaSpravyAuditora"))
        or any(n == "Správa audítora" for n in names),
        "consolidated": bool(
            latest.get("konsolidovana")
            or latest.get("konsolidovanaZavierkaUstrednejStatnejSpravy")
            or latest.get("suhrnnaUctovnaZavierkaVerejnejSpravy")
        ),
        "ifrs": any(is_ifrs(n) for n in names),
        "not_public": bool(reports) and all(
            r.get("pristupnostDat") not in PUBLIC_ACCESS for r in reports
        ),
        "statements_total": statements_total,
        "annual_reports_total": annual_total,
    }
    if annual_reports:
        newest = max(annual_reports, key=lambda r: (str(r.get("obdobieDo") or ""), int(r.get("id") or 0)))
        summary["annual_report"] = {
            "period_from": newest.get("obdobieOd"),
            "period_to": newest.get("obdobieDo"),
            "filed": newest.get("datumPodania"),
            "public": newest.get("pristupnostDat", "Verejné") in PUBLIC_ACCESS,
        }
    return summary


def _newest(ids: list[Any] | None, n: int) -> list[int]:
    numbers = sorted({int(i) for i in ids or [] if str(i).isdigit()})
    return numbers[-n:]


def _unit_identity(unit: dict[str, Any]) -> dict[str, Any]:
    keep = (
        "id", "ico", "nazovUJ", "ulica", "mesto", "psc", "datumZalozenia",
        "datumZrusenia", "pravnaForma", "stav", "datumPoslednejUpravy",
    )
    return {k: unit[k] for k in keep if unit.get(k) is not None}


def documents(bundle: dict[str, Any] | None) -> list[Any]:
    """The bundle's public filings as register documents, newest first."""
    from .documents import make_document

    if not bundle or not bundle.get("filings"):
        return []
    out = []
    for filing in bundle["filings"]:
        if not filing.get("public") or not filing.get("url"):
            continue
        out.append(
            make_document(
                "ruz_slovakia",
                title=filing["title"],
                kind=filing["kind"],
                url=str(filing["url"]),
                date=filing.get("filed"),
                format=filing.get("format"),
            )
        )
    return out


class RuzSlovakiaAdapter(SourceAdapter):
    """Adapter for the Slovak Register of Financial Statements (RÚZ)."""

    id = "ruz_slovakia"
    # A cancellation date (``datumZrusenia``) is a register status.
    supplies = frozenset({"identity", "status"})

    # The IČO GLEIF files under RA000526, derived by rpo_slovakia.
    lookup_dispatch_keys = ("sk_ico",)

    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name="RÚZ Slovakia",
            homepage="https://www.registeruz.sk/",
            description=(
                "Slovak Register of Financial Statements (Register účtovných "
                "závierok), published by the Ministry of Finance of the Slovak "
                "Republic: which financial statements and annual reports a "
                "company filed, with links to the filed documents."
            ),
            license="CC0-1.0",
            attribution=(
                "Contains data from the Register of Financial Statements (RÚZ), "
                "published by the Ministry of Finance of the Slovak Republic "
                "under CC0."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=settings.allow_live,
            is_national_register=True,
            country="SK",
        )

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        # No name search: RÚZ holds sole traders under their own names
        # (decision 4). Reached by IČO only.
        return []

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        try:
            ico = normalise_ico(hit_id)
        except (TypeError, ValueError):
            return {"source_id": self.id, "hit_id": str(hit_id or ""), "is_stub": True}
        if not ico.isdigit() or len(ico) != 8:
            return {"source_id": self.id, "hit_id": str(hit_id or ""), "is_stub": True}

        key = f"{_BUNDLE_KEY}/{ico}"
        cached = self._cache.get_payload(key, max_age_days=_CACHE_MAX_AGE_DAYS)
        if cached is not None and isinstance(cached[0], dict):
            return cached[0]
        if not self.info.live_available:
            return {"source_id": self.id, "hit_id": ico, "ico": ico, "is_stub": True}

        async with build_client() as client:
            units = await self._live_units(client, ico)
            if not units:
                bundle = self._not_found(ico)
                self._cache.put(key, bundle)
                return bundle
            # One live unit per IČO on every record measured; with more, the
            # most recently updated one stands, and the count is kept.
            unit = max(units, key=lambda u: (str(u.get("datumPoslednejUpravy") or ""), int(u["id"])))
            try:
                statements, annual, templates = await self._filings(client, unit)
            except (httpx.HTTPError, ValueError, OSError) as exc:
                failure = describe_exception(exc)
                _log.warning("RÚZ filings unavailable for %s: %s", ico, failure)
                reason = degradation.reason_for_failure(failure)
                degradation.record(
                    self.id,
                    DETAIL_UNAVAILABLE,
                    check=degradation.CHECK_SOURCE_READ,
                    reason=reason,
                )
                bundle = self._bundle(ico, unit, len(units), {"status": "unavailable", "reason": reason}, [])
                return bundle

        filings: list[dict[str, Any]] = []
        for statement, reports in statements:
            filings.extend(statement_filings(statement, reports, templates))
        filings.extend(annual_report_filing(r) for r in annual)
        filings.sort(key=lambda f: (str(f.get("filed") or ""), str(f.get("period_to") or "")), reverse=True)
        bundle = self._bundle(ico, unit, len(units), summarise(unit, statements, annual, templates), filings)
        self._cache.put(key, bundle)
        return bundle

    # ------------------------------------------------------------------

    async def _get(self, client: httpx.AsyncClient, path: str) -> Any:
        response = await client.get(f"{API_BASE}{path}", headers={"Accept": "application/json"})
        response.raise_for_status()
        return response.json()

    async def _live_units(self, client: httpx.AsyncClient, ico: str) -> list[dict[str, Any]]:
        """Every unit RÚZ holds under the IČO, deleted ones dropped. Raises
        when the register does not answer."""
        listing = await self._get(client, f"/uctovne-jednotky?zmenene-od=2000-01-01&ico={ico}")
        ids = listing.get("id") if isinstance(listing, dict) else None
        if not isinstance(ids, list):
            raise ValueError("RÚZ unit list is not a list of ids")
        details = await asyncio.gather(*(self._get(client, f"/uctovna-jednotka?id={int(i)}") for i in ids))
        return [
            d for d in details
            if isinstance(d, dict) and d.get("id") and d.get("stav") != DELETED
        ]

    async def _templates(self, client: httpx.AsyncClient) -> dict[int, str]:
        cached = self._cache.get_payload(_TEMPLATES_KEY, max_age_days=_TEMPLATES_MAX_AGE_DAYS)
        if cached is not None and isinstance(cached[0], dict):
            return {int(k): v for k, v in cached[0].items()}
        body = await self._get(client, "/sablony")
        rows = body.get("sablony") if isinstance(body, dict) else None
        if not isinstance(rows, list):
            raise ValueError("RÚZ template list is not a list")
        names = {int(r["id"]): str(r.get("nazov") or "") for r in rows if isinstance(r, dict) and r.get("id")}
        self._cache.put(_TEMPLATES_KEY, {str(k): v for k, v in names.items()})
        return names

    async def _filings(
        self, client: httpx.AsyncClient, unit: dict[str, Any]
    ) -> tuple[list[tuple[dict[str, Any], list[dict[str, Any]]]], list[dict[str, Any]], dict[int, str]]:
        statement_ids = _newest(unit.get("idUctovnychZavierok"), MAX_STATEMENTS)
        annual_ids = _newest(unit.get("idVyrocnychSprav"), MAX_ANNUAL_REPORTS)
        if not statement_ids and not annual_ids:
            return [], [], {}
        templates = await self._templates(client)
        statements = await asyncio.gather(
            *(self._get(client, f"/uctovna-zavierka?id={i}") for i in statement_ids)
        )
        annual = await asyncio.gather(
            *(self._get(client, f"/vyrocna-sprava?id={i}") for i in annual_ids)
        )
        statements = [s for s in statements if isinstance(s, dict) and s.get("stav") != DELETED]
        annual = [a for a in annual if isinstance(a, dict) and a.get("stav") != DELETED]
        paired: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
        for statement in statements:
            report_ids = sorted(int(i) for i in statement.get("idUctovnychVykazov") or [])
            reports = await asyncio.gather(
                *(self._get(client, f"/uctovny-vykaz?id={i}") for i in report_ids)
            )
            paired.append((
                statement,
                [r for r in reports if isinstance(r, dict) and r.get("stav") != DELETED],
            ))
        return paired, annual, templates

    def _not_found(self, ico: str) -> dict[str, Any]:
        return {
            "source_id": self.id,
            "hit_id": ico,
            "ico": ico,
            "is_stub": False,
            "not_found": True,
            "coverage_note": COVERAGE_NOT_FOUND,
        }

    def _bundle(
        self,
        ico: str,
        unit: dict[str, Any],
        unit_count: int,
        accounts: dict[str, Any],
        filings: list[dict[str, Any]],
    ) -> dict[str, Any]:
        identity = _unit_identity(unit)
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "hit_id": ico,
            "ico": ico,
            "is_stub": False,
            "unit": identity,
            "units_under_ico": unit_count,
            "non_public_unit": identity.get("stav") == NON_PUBLIC_UNIT,
            "accounts": accounts,
            "filings": filings,
            "not_public_filings": sum(1 for f in filings if not f.get("public")),
            "link": unit_url(identity["id"]),
        }
        validate_raw(self.id, RuzSlovakiaBundle, bundle)
        return bundle


__all__ = [
    "ANNUAL_REPORT_WORDS",
    "API_BASE",
    "COVERAGE_NOT_FOUND",
    "DETAIL_UNAVAILABLE",
    "DOCUMENT_HOST",
    "MAX_ANNUAL_REPORTS",
    "MAX_STATEMENTS",
    "RuzSlovakiaAdapter",
    "annual_report_filing",
    "attachment_url",
    "documents",
    "period_words",
    "report_pdf_url",
    "statement_filings",
    "summarise",
    "template_words",
    "unit_url",
]
