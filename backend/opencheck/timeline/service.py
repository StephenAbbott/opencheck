"""Time Machine fetch service — pull raw change data and assemble a timeline.

Lazy and never on the main lookup (same posture as ``/securities``). Fetches
from every register OpenCheck holds a change log for — eight, not the two this
docstring claimed until Phase 190:

- **GLEIF** (key-free): the LEI record (to derive the national registry numbers
  below) and the field-modification change log, partitioned into LEI vs RR
  records.
- **Companies House** (needs ``COMPANIES_HOUSE_API_KEY``): filing history for the
  derived company number. Degrades to GLEIF-only when no key is set or the
  company is not GB / has no CH number.
- **New Zealand Companies Office** (needs ``NZBN_API_KEY``): events
  reconstructed from the NZBN dated records.
- **Estonian e-Äriregister** (needs the RIK credentials): registry-card and
  beneficial-owner history over the read-only SOAP API.
- **Danish CVR** (needs ``CVR_DENMARK_API_KEY``): events reconstructed from the
  bitemporal ``virkning`` records the ordinary adapter fetch already returns.
- **New York Department of State** (key-free, Phase 263): events reconstructed
  from the All Filings, status, name and address rows the ordinary adapter
  fetch already returns, name-gated against the GLEIF legal name.
- **INSEE Sirene** (needs ``INSEE_SIRENE_API_KEY``, the Sirene history
  ticket): events read from the legal unit's history periods, which the
  ordinary ``sirene`` fetch already returns — for every French SIREN GLEIF
  files under RA000189, RA000192 or RA001129.
- **French JOAFE** (key-free, the JOAFE History ticket): an association's
  notices and an association's or foundation's accounts deposits, read live
  from DILA's portal and cached a day (:mod:`..sources.joafe`). Keyed on the
  same SIREN; the association's RNA numbers come from the RNA index. A
  failure lands in ``registers_unavailable``.
- **Latvian Register of Enterprises** (key-free, the Estonia–Latvia emitters
  phase): events reconstructed from UR's dated open data — the lookup's
  tables plus six event tables read on this path only. Additions only for
  people: UR publishes no end dates.
- **Japan's National Tax Agency** (needs ``NTA_JAPAN_APP_ID``, the Japan
  History ticket): every change the Corporate Number Web-API holds for the
  number (``history=1``), read here only, never in a lookup, and cached a day
  (:func:`..sources.nta_japan.history_records`). Keyed on the corporate number
  GLEIF files under RA000412 or RA001075. A failure — a refused application
  ID included — lands in ``registers_unavailable``.

Every one of them lands in the same ``ChangeEvent`` model and is merged onto one
axis by :mod:`.assemble` — a national register that publishes history is not a
separate timeline, it is more of this one.

Failures of either source are swallowed so the endpoint always returns a
(possibly empty) timeline rather than erroring — but **swallowed is not the
same as unreported** (Phase 146). Until then a GLEIF 429 (the Phase 143
transport hands the last one back to its caller) produced an empty change log
that read as "checked — no history", and, because the CH / NZ / Estonia /
Denmark branches gate on registry numbers taken from that same swallowed
record, silently skipped every other timeline source too. The timeline now
carries what did and did not run:

* ``gleif_record_available`` / ``gleif_events_available`` — false when GLEIF
  refused that call, so the frontend can say the history could not be checked
  rather than showing an empty one;
* ``registry_sources_blocked`` — the record failed, so the registry-history
  sources could not even be *attempted* (no company number to attempt them
  with) — a different statement from "attempted, no events";
* ``company_number_basis`` — ``"cached"`` when the number came from the GLEIF
  adapter's on-disk record rather than a live call. The Golden Copy snapshot
  cannot help here: it holds no ``registeredAs``/``registeredAt``.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, cast
from urllib.parse import quote

import httpx

from .. import bodacc as _bodacc
from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from .ariregister import ariregister_change_events, card_entry_events, general_events
from .assemble import Timeline, assemble_timeline
from .model import RecordType
from .bodacc import bodacc_change_events
from .companies_house import officer_change_events
from .cvr_denmark import cvr_change_events
from .ica_israel import ica_israel_change_events
from .joafe import joafe_change_events
from .ct_sots import ct_sots_change_events
from .nta_japan import nta_japan_change_events
from .ny_dos import ny_dos_change_events
from .sirene import sirene_change_events
from .nz_companies import nz_change_events
from .ur_latvia import ur_latvia_change_events

log = logging.getLogger(__name__)

_GLEIF_RECORD_URL = "https://api.gleif.org/api/v1/lei-records/{lei}"
_GLEIF_MODS_URL = "https://api.gleif.org/api/v1/lei-records/{lei}/field-modifications"
_CH_API_BASE = "https://api.company-information.service.gov.uk"

# GLEIF Registration Authority codes.
_CH_RA_CODE = "RA000585"   # UK Companies House
_NZ_RA_CODE = "RA000466"   # NZ Companies Register
_EE_RA_CODE = "RA000181"   # Estonian e-Business Register
_DK_RA_CODE = "RA000170"   # Danish CVR / Erhvervsstyrelsen
_NY_RA_CODE = "RA000628"   # New York Department of State (keyed on RA, not jurisdiction)
_LV_RA_CODE = "RA000423"   # Latvian Register of Enterprises (Uzņēmumu reģistrs)
_IL_RA_CODE = "RA000406"   # Israel Corporations Authority (Registrar of Companies)
_CT_RA_CODE = "RA000600"   # Connecticut Secretary of the State (keyed on RA, not jurisdiction)
#: The French authorities whose records file a SIREN — the INPI / Sirene
#: deriver's set (RA000189 Sirene, RA000192 Infogreffe, RA001129 the RNE).
_FR_RA_CODES = frozenset({"RA000189", "RA000192", "RA001129"})
#: The Japanese authorities filing a corporate number (RA001075) or the
#: registration number it is built from (RA000412) — the nta_japan deriver's
#: set. RA000413 files fund codes and is never read.
_JP_RA_CODES = frozenset({"RA000412", "RA001075"})

#: The GLEIF adapter's own on-disk record for this LEI — the only local copy
#: of ``registeredAs``/``registeredAt`` there is. Read with no age bound: a
#: stale registry number is still the right registry number far more often
#: than ``None`` is, and the response says the number came from cache.
_GLEIF_RECORD_CACHE_KEY = "gleif/lei/{lei}"

_cache = Cache()

_MODS_PAGE_SIZE = 200
_MODS_PAGE_CAP = 5  # ≤ 1000 modifications — plenty for a per-entity timeline
_CH_PAGE_SIZE = 100  # the register's maximum
# Phase 194: was 10, so a company with a long life had its history cut at
# 1,000 filings — Lloyds Bank PLC has 2,404 — and Companies House returns
# them newest first, so what went missing was the oldest, which is exactly
# what a history tab is for. Unmarked, the way the officers list was cut
# before Phase 192. 50 pages covers every company measured; a list cut by the
# cap now says so (``filings_truncated``) rather than ending quietly.
_CH_PAGE_CAP = 50  # ≤ 5,000 filings
# Officers are far fewer than filings — Lloyds Bank PLC, the deepest board
# measured, has 232 across its whole life. 20 pages is 2,000.
_CH_OFFICERS_PAGE_CAP = 20


_Numbers = tuple[
    str | None,
    str | None,
    str | None,
    str | None,
    str | None,
    str | None,
    str | None,
    str | None,
    str | None,
    str | None,
    str | None,
]

#: Positions in :data:`_Numbers`. A registration read older than a register
#: (a test double, a cached tuple) is shorter; :func:`_unpack` pads it.
_NUMBERS_LEN = 11


#: The source behind each position of :data:`_Numbers` (``None``: not a
#: source — the legal name, and the SIREN, which BODACC and the JOAFE read
#: too; Sirene's own read is gated where it is made).
_NUMBER_SOURCES: tuple[str | None, ...] = (
    "companies_house", "nz_companies", "ariregister", "cvr_denmark", "ny_dos",
    "ur_latvia", "ica_israel", None, None, "ct_sots", "nta_japan",
)


def _unpack(numbers: tuple) -> _Numbers:
    """A registration tuple padded with ``None`` to the current length, with
    the number of any register this instance switched off removed — the
    History tab never reads a source ``OPENCHECK_SOURCES_OFF`` names."""
    from ..sources import REGISTRY

    padded = tuple(numbers) + (None,) * (_NUMBERS_LEN - len(numbers))
    return tuple(  # type: ignore[return-value]
        None if sid is not None and sid not in REGISTRY else value
        for value, sid in zip(padded[:_NUMBERS_LEN], _NUMBER_SOURCES)
    )


def _registry() -> Any:
    from ..sources import REGISTRY

    return REGISTRY


async def _gleif_registration(client: httpx.AsyncClient, lei: str) -> _Numbers:
    """Return ``(ch, nz, ee, dk, ny, lv, il, legal_name, fr_siren, ct, jp)`` from GLEIF."""
    resp = await client.get(_GLEIF_RECORD_URL.format(lei=quote(lei)))
    if resp.status_code == 404:
        return _unpack(())
    resp.raise_for_status()
    return _registration_numbers(resp.json())


def _cached_registration(lei: str) -> _Numbers | None:
    """Registry numbers from the GLEIF adapter's cached record, or ``None``.

    No network, no age bound. This is the fallback for a rate-limited live
    record: without it the CH / NZ / EE / DK branches do not merely fail, they
    are never attempted, and the timeline loses every source at once.
    """
    hit = _cache.get_payload(_GLEIF_RECORD_CACHE_KEY.format(lei=lei))
    if hit is None:
        return None
    numbers = _registration_numbers(hit[0])
    return numbers if any(numbers[:7]) or any(numbers[8:]) else None


def _registration_numbers(payload: dict | None) -> _Numbers:
    """``(ch, nz, ee, dk, ny, lv, il, legal_name, fr_siren, ct, jp)`` from a GLEIF Level-1 record payload.

    The French SIREN, the Connecticut business ID and the Japanese corporate
    number come last so the positions before them keep their meaning. ``jp``
    is the 13-digit corporate number: RA001075 files it as is, RA000412 files
    the 12-digit 会社法人等番号 it is built from (check digit prefixed).

    The legal name rides along for New York: the DOS emitter is name-gated,
    because six ISSUED LEIs file a DOS ID that belongs to another entity, and
    a timeline for the wrong company is worse than none.
    """
    entity = (
        (((payload or {}).get("data") or {}).get("attributes") or {}).get("entity")
        or {}
    )
    registered_as = (entity.get("registeredAs") or "").strip()
    registered_at = (entity.get("registeredAt") or {}).get("id")
    jurisdiction = entity.get("jurisdiction")
    ch = registered_as if (
        registered_as and (registered_at == _CH_RA_CODE or jurisdiction == "GB")
    ) else None
    nz = registered_as if (registered_as and registered_at == _NZ_RA_CODE) else None
    ee = registered_as if (registered_as and registered_at == _EE_RA_CODE) else None
    dk = registered_as if (registered_as and registered_at == _DK_RA_CODE) else None
    ny = registered_as if (registered_as and registered_at == _NY_RA_CODE) else None
    lv = registered_as if (registered_as and registered_at == _LV_RA_CODE) else None
    il = registered_as if (registered_as and registered_at == _IL_RA_CODE) else None
    legal_name = ((entity.get("legalName") or {}).get("name") or "").strip() or None
    fr: str | None = None
    if registered_as and registered_at in _FR_RA_CODES:
        from ..sources.inpi import normalise_siren

        try:
            fr = normalise_siren(registered_as)
        except ValueError:
            fr = None
    ct: str | None = None
    if registered_as and registered_at == _CT_RA_CODE:
        from ..sources.ct_sots import normalise_business_id

        try:
            ct = normalise_business_id(registered_as)
        except ValueError:
            ct = None
    jp: str | None = None
    if registered_as and registered_at in _JP_RA_CODES:
        from ..identifiers import japanese_corporate_number

        jp = japanese_corporate_number(registered_as)
    return ch, nz, ee, dk, ny, lv, il, legal_name, fr, ct, jp


async def _gleif_modifications(
    client: httpx.AsyncClient, lei: str
) -> tuple[list[dict], list[dict]]:
    """Return ``(lei_mods, rr_mods)`` — field-modifications split by record type."""
    lei_mods: list[dict] = []
    rr_mods: list[dict] = []
    for page in range(1, _MODS_PAGE_CAP + 1):
        resp = await client.get(
            _GLEIF_MODS_URL.format(lei=quote(lei)),
            params={"page[size]": _MODS_PAGE_SIZE, "page[number]": page},
        )
        if resp.status_code == 404:
            break
        resp.raise_for_status()
        payload = resp.json()
        data = payload.get("data") or []
        for node in data:
            attrs = node.get("attributes") or {}
            if (attrs.get("recordType") or "").upper() == "RR":
                rr_mods.append(attrs)
            else:
                lei_mods.append(attrs)
        last_page = ((payload.get("meta") or {}).get("pagination") or {}).get("lastPage")
        if not data or (last_page and page >= last_page):
            break
    return lei_mods, rr_mods


async def _ch_filings(
    client: httpx.AsyncClient, number: str, api_key: str
) -> tuple[list[dict], bool]:
    """Fetch Companies House filing history for ``number`` (Basic auth: key, '').

    Returns the filings and whether the register holds more than the page cap
    allowed — a truncated history is a fact about the fetch, not about the
    company, and the tab has to be able to say which it is showing.
    """
    filings: list[dict] = []
    truncated = False
    auth = httpx.BasicAuth(api_key, "")
    for page in range(_CH_PAGE_CAP):
        resp = await client.get(
            f"{_CH_API_BASE}/company/{quote(number)}/filing-history",
            params={"items_per_page": _CH_PAGE_SIZE, "start_index": page * _CH_PAGE_SIZE},
            auth=auth,
        )
        if resp.status_code in (401, 403, 404):
            break
        resp.raise_for_status()
        payload = resp.json()
        items = payload.get("items") or []
        filings.extend(items)
        total = payload.get("total_count") or 0
        if not items or (page + 1) * _CH_PAGE_SIZE >= total:
            break
    else:
        # The loop ran out of pages rather than out of filings.
        truncated = True
    return filings, truncated


async def _ch_officers(
    client: httpx.AsyncClient, number: str, api_key: str
) -> dict | None:
    """Fetch the Companies House officers list for ``number``, all pages.

    Phase 198. The board stream used to be read out of filing history, which
    was free — the fetch above already had it — but a filing publishes a
    *name* and no officer id, so a board row could say who joined and never
    point at them. The officers list publishes the id, which is the same key
    the BODS mapper builds a person statement on, so a row assembled from it
    can address the person the graph draws.

    ``None`` (not ``{}``) when the register refused or was not asked, so the
    caller can tell "no officers" from "did not read the officers": the
    difference between an empty board stream and an unchecked one.

    Paginated the way Phase 192 paginated the lookup adapter's copy of this
    call: the register's default page is 35 officers and Lloyds Bank PLC has
    more than 200 once the resigned ones are counted.
    """
    items: list[dict] = []
    auth = httpx.BasicAuth(api_key, "")
    resigned_count = active_count = 0
    for page in range(_CH_OFFICERS_PAGE_CAP):
        resp = await client.get(
            f"{_CH_API_BASE}/company/{quote(number)}/officers",
            params={
                "items_per_page": _CH_PAGE_SIZE,
                "start_index": page * _CH_PAGE_SIZE,
                # The default omits resigned officers, and a board *history*
                # is mostly resigned officers.
                "register_view": "false",
            },
            auth=auth,
        )
        if resp.status_code in (401, 403, 404):
            return None if page == 0 else {"items": items}
        resp.raise_for_status()
        payload = resp.json()
        batch = payload.get("items") or []
        items.extend(batch)
        resigned_count = payload.get("resigned_count") or resigned_count
        active_count = payload.get("active_count") or active_count
        total = payload.get("total_results") or 0
        if not batch or (page + 1) * _CH_PAGE_SIZE >= total:
            break
    return {
        "items": items,
        "active_count": active_count,
        "resigned_count": resigned_count,
    }


async def fetch_timeline(lei: str) -> Timeline:
    """Fetch GLEIF (+ Companies House where possible) history and assemble it."""
    settings = get_settings()
    if not settings.allow_live:
        # Live mode off is not a GLEIF refusal — nothing was asked, and the
        # endpoint's `available: false` already says the history is not there.
        return Timeline(subject_lei=lei, company_number=None, events=[], notable=[])

    company_number: str | None = None
    nz_number: str | None = None
    ee_code: str | None = None
    dk_cvr: str | None = None
    ny_dos_id: str | None = None
    lv_regcode: str | None = None
    il_number: str | None = None
    fr_siren: str | None = None
    ct_business_id: str | None = None
    jp_number: str | None = None
    legal_name: str | None = None
    lei_mods: list[dict] = []
    rr_mods: list[dict] = []
    ch_filings: list[dict] = []
    ch_filings_truncated = False
    ch_officers: dict | None = None

    gleif_record_available = True
    gleif_events_available = True
    company_number_basis: str | None = None

    async with build_client() as client:
        # GLEIF record (for the CH/NZ/EE numbers) and the change log run concurrently.
        results = await asyncio.gather(
            _gleif_registration(client, lei),
            _gleif_modifications(client, lei),
            return_exceptions=True,
        )
        reg_res, mods_res = results
        if not isinstance(reg_res, BaseException):
            company_number, nz_number, ee_code, dk_cvr, ny_dos_id, lv_regcode, il_number, legal_name, fr_siren, ct_business_id, jp_number = _unpack(reg_res)
            company_number_basis = "live"
        else:
            # A 429 handed back by the Phase 143 transport, the throttle
            # refusing to send, a timeout. Until Phase 146 this exception was
            # dropped on the floor and took every registry source with it.
            log.warning("timeline: GLEIF record unavailable for %s: %s", lei, reg_res)
            gleif_record_available = False
            cached = _cached_registration(lei)
            if cached is not None:
                company_number, nz_number, ee_code, dk_cvr, ny_dos_id, lv_regcode, il_number, legal_name, fr_siren, ct_business_id, jp_number = _unpack(cached)
                company_number_basis = "cached"
        if not isinstance(mods_res, BaseException):
            lei_mods, rr_mods = mods_res
        else:
            log.warning("timeline: GLEIF change log unavailable for %s: %s", lei, mods_res)
            gleif_events_available = False

        # Prefer the dedicated history key; fall back to the lookup adapter's key.
        api_key = (
            settings.companies_house_history_api_key
            or settings.companies_house_api_key
        )
        if api_key and company_number:
            # Two reads of the same register, independent of each other: the
            # filing history behind the administrative stream, and (Phase 198)
            # the officers list behind the board stream. Concurrent, and each
            # allowed to fail without taking the other with it.
            filings_res, officers_res = await asyncio.gather(
                _ch_filings(client, company_number, api_key),
                _ch_officers(client, company_number, api_key),
                return_exceptions=True,
            )
            if isinstance(filings_res, BaseException):
                log.warning(
                    "timeline: CH filing history unavailable for %s: %s",
                    company_number,
                    filings_res,
                )
            else:
                ch_filings, ch_filings_truncated = filings_res
            if isinstance(officers_res, BaseException):
                log.warning(
                    "timeline: CH officers unavailable for %s: %s",
                    company_number,
                    officers_res,
                )
            else:
                ch_officers = officers_res

    # New Zealand — reconstruct events from the NZBN dated records (manages its
    # own client + key). Best-effort; never sinks the timeline.
    nz_events = []
    if nz_number and settings.nzbn_api_key:
        try:
            from ..sources import REGISTRY
            data = await REGISTRY["nz_companies"].fetch_timeline_data(nz_number)
        except Exception:  # noqa: BLE001
            data = None
        if data:
            nz_events = nz_change_events(data)

    # Estonia — registry-card history via RIK's REST API (or SOAP without the
    # key) + beneficial-owner history via SOAP. Best-effort; never sinks the
    # timeline.
    ee_events = []
    ee_history_read = False
    from ..sources import ariregister_rest as _rik

    if ee_code and (
        (settings.ariregister_username and settings.ariregister_password) or _rik.rest_configured()
    ):
        try:
            from ..sources import REGISTRY
            data = await REGISTRY["ariregister"].fetch_timeline_data(ee_code)
        except Exception:  # noqa: BLE001
            data = None
        if data:
            ee_events = ariregister_change_events(data)
            ee_history_read = bool(data.get("detail_xml") or data.get("detail_rest"))
    # Every entry on the company's registry cards, from the open-data index
    # (no credentials): the dated spine under the SOAP history, and the only
    # Estonian history when that was not read. Best-effort, like the rest.
    if ee_code:
        from ..sources import ariregister as _ee

        try:
            entries = await asyncio.to_thread(_ee.card_entries, ee_code)
        except Exception:  # noqa: BLE001
            entries = None
        if entries:
            ee_events += card_entry_events(ee_code, entries, history_read=ee_history_read)
        # The general data's dated status changes and succession entries.
        try:
            general = await asyncio.to_thread(_ee.general_record, ee_code)
        except Exception:  # noqa: BLE001
            general = None
        ee_events += general_events(ee_code, general)

    # Denmark — reconstruct events from CVR's bitemporal records. The normal CVR
    # adapter fetch already returns the full virkning history in the bundle, so no
    # dedicated history call is needed. Best-effort; never sinks the timeline.
    dk_events = []
    if dk_cvr and settings.cvr_denmark_api_key:
        try:
            from ..sources import REGISTRY
            bundle = await REGISTRY["cvr_denmark"].fetch(dk_cvr)
        except Exception:  # noqa: BLE001
            bundle = None
        if bundle:
            dk_events = cvr_change_events(bundle)

    # New York — reconstruct events from the DOS rows the ordinary adapter
    # fetch returns (no key; one cached read serves the lookup and this).
    # Name-gated against the GLEIF legal name: a DOS ID that belongs to a
    # different entity yields no events. Best-effort; never sinks the timeline.
    ny_events = []
    if ny_dos_id:
        try:
            from ..sources import REGISTRY
            bundle = await REGISTRY["ny_dos"].fetch_timeline_data(
                ny_dos_id, legal_name=legal_name or ""
            )
        except Exception:  # noqa: BLE001
            bundle = None
        if bundle:
            ny_events = ny_dos_change_events(bundle)

    # Connecticut — the lookup's rows (name-gated, cached) plus the Filing
    # History, read here only. A filing read that failed is said on the tab
    # (``registers_unavailable``); the recorded renames still show.
    ct_events = []
    ct_unavailable: str | None = None
    if ct_business_id:
        try:
            from ..sources import REGISTRY

            ct_adapter: Any = REGISTRY["ct_sots"]
            ct_bundle = await ct_adapter.fetch_timeline_data(
                ct_business_id, legal_name=legal_name or ""
            )
        except Exception:  # noqa: BLE001
            log.warning("timeline: Connecticut read failed for %s", ct_business_id, exc_info=True)
            ct_bundle, ct_unavailable = None, "upstream_error"
        if ct_bundle:
            ct_unavailable = ct_bundle.get("filings_unavailable") or None
            ct_events = ct_sots_change_events(ct_bundle)

    # Japan — the NTA Web-API's change history (``history=1``), read here
    # only, never in a lookup (decision E). Needs the application ID; without
    # it nothing is asked and nothing is said. A failure is said on the tab
    # (``registers_unavailable``), never read as "no changes".
    jp_events = []
    jp_unavailable: str | None = None
    if jp_number:
        from ..sources import nta_japan as _nta

        if _nta.api_configured():
            try:
                jp_rows = await _nta.history_records(jp_number)
            except _nta.NtaApiUnavailable as exc:
                log.warning("timeline: NTA Web-API history unavailable for %s: %s", jp_number, exc.detail)
                jp_rows, jp_unavailable = [], exc.cause or exc.reason
            except Exception:  # noqa: BLE001
                log.warning("timeline: NTA Web-API history failed for %s", jp_number, exc_info=True)
                jp_rows, jp_unavailable = [], "upstream_error"
            jp_events = nta_japan_change_events(jp_number, jp_rows)

    # Latvia — reconstruct events from UR's dated open data (no key; the
    # lookup's cached read plus six event tables read here only). Additions
    # only for people: the register publishes no end dates, and the tab says
    # so. Best-effort; never sinks the timeline.
    lv_events = []
    lv_unavailable: str | None = None
    lv_withheld: list[str] = []
    if lv_regcode and settings.allow_live:
        from ..sources import REGISTRY
        from ..sources.ur_latvia import UrLatviaUnavailable

        try:
            lv_adapter: Any = REGISTRY["ur_latvia"]
            data = await lv_adapter.fetch_timeline_data(lv_regcode, legal_name=legal_name or "")
        except UrLatviaUnavailable as exc:
            # Phase 262: a register that did not answer is said on the tab
            # (``registers_unavailable``), never dropped as if it had nothing.
            log.warning("timeline: UR Latvia did not answer for %s: %s", lv_regcode, exc.reason)
            data, lv_unavailable = None, exc.reason
        except Exception:  # noqa: BLE001
            log.warning("timeline: UR Latvia read failed for %s", lv_regcode, exc_info=True)
            data, lv_unavailable = None, "upstream_error"
        if data:
            if data.get("unavailable"):
                log.warning(
                    "timeline: UR Latvia tables did not answer for %s: %s",
                    lv_regcode, ", ".join(data["unavailable"]),
                )
                # Some tables answered and some did not: what was read is
                # shown, and the tab says the rest is unchecked.
                lv_unavailable = "partial"
            # A table the register refuses to the public is said as withheld,
            # never as a failure to try again.
            lv_withheld = list(data.get("withheld") or [])
            lv_events = ur_latvia_change_events(data)

    # Israel — the Corporations Authority's change log, from the index (no
    # key, no network: the index is downloaded at boot). The register's
    # number is normalised as the lookup's deriver does. Best-effort.
    il_events = []
    il_kept_since: str | None = None
    if il_number:
        from ..sources import ica_israel as _il

        try:
            il_number = _il.normalise_il_number(il_number)
            il_rows = await asyncio.to_thread(_il.change_rows, il_number)
            coverage = await asyncio.to_thread(_il.change_coverage) if il_rows is not None else None
        except Exception:  # noqa: BLE001
            il_rows, coverage = None, None
        il_events = ica_israel_change_events(il_number, il_rows)
        il_kept_since = (coverage or {}).get("kept_since")

    # France — INSEE's Sirene history periods, from the ``sirene`` source's
    # ordinary fetch (one cached read serves the lookup and this; paced by the
    # INSEE throttle). Gated on the key: without one the source answers a
    # stub. Best-effort; never sinks the timeline.
    fr_events = []
    if fr_siren and settings.insee_sirene_api_key and "sirene" in _registry():
        try:
            from ..sources import REGISTRY
            from ..sources.sirene import SireneAdapter

            sirene_adapter = cast(SireneAdapter, REGISTRY["sirene"])
            bundle = await sirene_adapter.fetch(fr_siren, legal_name=legal_name or "")
        except Exception:  # noqa: BLE001
            bundle = None
        if bundle:
            fr_events = sirene_change_events(bundle)

    # France — BODACC's notices, read live (keyless; one call a page, cached
    # a day per SIREN). A failure is said on the tab, never read as "no
    # notices". Best-effort; never sinks the timeline.
    bodacc_events = []
    bodacc_unavailable: str | None = None
    bodacc_truncated = False
    if fr_siren:
        try:
            bodacc_payload = await _bodacc.notices_for(fr_siren)
        except _bodacc.BodaccUnavailable as exc:
            log.warning("timeline: BODACC unavailable for %s: %s", fr_siren, exc.detail)
            bodacc_payload, bodacc_unavailable = None, exc.reason
        except Exception:  # noqa: BLE001
            log.warning("timeline: BODACC read failed for %s", fr_siren, exc_info=True)
            bodacc_payload, bodacc_unavailable = None, "upstream_error"
        bodacc_events = bodacc_change_events(fr_siren, bodacc_payload)
        bodacc_truncated = bool((bodacc_payload or {}).get("truncated"))

    # France — the JOAFE: an association's notices (keyed by its RNA numbers,
    # read from the RNA index) and an association's or foundation's accounts
    # deposits (keyed by the SIREN). One live query, cached a day. A failure
    # is said (``registers_unavailable``), never read as "no notices".
    joafe_events = []
    joafe_number: str | None = None
    joafe_unavailable: str | None = None
    if fr_siren:
        from ..sources import joafe as _joafe

        try:
            joafe_read = await _joafe.notices(fr_siren)
        except Exception:  # noqa: BLE001
            joafe_read = {"status": "unavailable"}
        if joafe_read.get("status") == "read":
            joafe_events = joafe_change_events(joafe_read.get("rows"))
            rnas = joafe_read.get("rnas") or []
            # The RNA number is how the JOAFE names a notice; the SIREN is
            # how it names an accounts deposit. One RNA → link by it.
            joafe_number = rnas[0] if len(rnas) == 1 else fr_siren
        elif joafe_read.get("reason") != "not_configured":
            joafe_unavailable = joafe_read.get("reason") or "upstream_error"

    # The board stream. Emitted here rather than inside ``assemble_timeline``
    # because it comes from a second Companies House call, not from the filing
    # stream that function already classifies.
    officer_events = (
        officer_change_events(ch_officers, company_id=company_number or "")
        if ch_officers
        else []
    )

    timeline = assemble_timeline(
        lei=lei,
        company_number=company_number,
        gleif_lei_mods=lei_mods,
        gleif_rr_mods=rr_mods,
        ch_filings=ch_filings,
        extra_events=(
            nz_events
            + ee_events
            + dk_events
            + ny_events
            + ct_events
            + jp_events
            + lv_events
            + il_events
            + fr_events
            + bodacc_events
            + joafe_events
            + officer_events
        ),
    )
    # Phase 190: the numbers above are how each register addresses this
    # company, and until now they were derived, used to decide which history
    # calls to make, and dropped. The History tab links every dated row back to
    # the record it came from, and a link to the Danish or Estonian register
    # cannot be built from an LEI. Present here means "this register knows the
    # company by this number" — not that its history was fetched, which the
    # events themselves say.
    timeline.registry_numbers = {
        source_id: number
        for source_id, number in (
            ("companies_house", company_number),
            ("nz_companies", nz_number),
            ("ariregister", ee_code),
            ("cvr_denmark", dk_cvr),
            ("ny_dos", ny_dos_id),
            ("ct_sots", ct_business_id),
            ("nta_japan", jp_number),
            ("ur_latvia", lv_regcode),
            ("ica_israel", il_number),
            ("sirene", fr_siren),
            ("bodacc", fr_siren),
            ("joafe", joafe_number),
        )
        if number
    }
    if il_kept_since:
        timeline.registers_kept_since = {"ica_israel": il_kept_since}
    unavailable = {
        source_id: reason
        for source_id, reason in (
            ("bodacc", bodacc_unavailable),
            ("joafe", joafe_unavailable),
            ("ur_latvia", lv_unavailable),
            ("ct_sots", ct_unavailable),
            ("nta_japan", jp_unavailable),
        )
        if reason
    }
    if unavailable:
        timeline.registers_unavailable = unavailable
    if bodacc_truncated:
        timeline.registers_truncated = {"bodacc": True}
    if lv_withheld:
        timeline.registers_withheld = {"ur_latvia": lv_withheld}
    timeline.filings_truncated = ch_filings_truncated
    # Phase 198: whether the officers list was READ, not whether it had rows.
    # An empty board stream means one of two very different things and the tab
    # has to be able to say which.
    timeline.officers_available = ch_officers is not None
    timeline.gleif_record_available = gleif_record_available
    timeline.gleif_events_available = gleif_events_available
    # "Blocked" only when the record failed AND nothing local stood in: with a
    # cached number the registry sources really were attempted.
    timeline.registry_sources_blocked = (
        not gleif_record_available and company_number_basis is None
    )
    timeline.company_number_basis = company_number_basis
    await _name_gleif_parents(timeline)
    await _name_japanese_successors(timeline)
    return timeline


async def _name_gleif_parents(timeline: Timeline) -> None:
    """Name each GLEIF parent the timeline shows by its LEI, from the Golden
    Copy mirror — a local read, never a GLEIF call. Without the mirror, or
    for a parent it does not hold, the row shows the LEI alone."""
    leis = {
        e.counterparty
        for e in timeline.notable
        if e.counterparty and "gleif" in e.sources
        and e.record_type is RecordType.RELATIONSHIP
    }
    if not leis:
        return
    from ..entity_pages import get_store

    store = get_store()
    if store is None:
        return
    try:
        rows = await asyncio.to_thread(store.get_many, sorted(leis))
    except Exception:  # noqa: BLE001 — a name is a courtesy, never a failure
        log.warning("GLEIF parent names not read from the mirror", exc_info=True)
        return
    for e in timeline.notable:
        row = rows.get(e.counterparty or "")
        if row is not None and row.name and "gleif" in e.sources:
            e.counterparty_name = row.name


async def _name_japanese_successors(timeline: Timeline) -> None:
    """Name a merger's successor by its corporate number, from the NTA index
    — a local read. Without the index, or for a number it lacks, the row
    shows the number alone."""
    numbers = {
        e.counterparty
        for e in timeline.notable
        if e.counterparty and "nta_japan" in e.sources
    }
    if not numbers:
        return
    from ..sources import nta_japan as _nta

    # A primary-key read per successor, on the loop: a merger names one.
    names = {n: name for n in sorted(numbers) if (name := _nta._name_in_index(n))}
    for e in timeline.notable:
        if "nta_japan" in e.sources and e.counterparty in names:
            e.counterparty_name = names[e.counterparty]


__all__ = ["fetch_timeline"]
