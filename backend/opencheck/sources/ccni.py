"""Northern Ireland — the Charity Commission for Northern Ireland's Register of Charities.

An **index-tier** register source, the ``ccew`` shape, with one live read.
The lookup reads a SQLite index of the Commission's register export,
downloaded at boot from the ``ccni-index`` release asset (``CCNI_DB_URL``)
and replaced when the asset changes. Dispatch is gated on the index being
present (``covers_lei``); a number the index does not hold is a note card.
The index is rebuilt daily by ``.github/workflows/refresh-ccni-index.yml``
running ``scripts/build_ccni_index.py`` — the export answers a datacentre
address.

What the register publishes
---------------------------
The export (``/api/charity-search/exportSearchResultsToCsv/``, keyless,
8,396 rows on 1 Dec 2026) holds every charity registered in Northern Ireland
since the register opened in December 2013, removed charities included: name,
registration date, a combined status (``Registered``, ``Removed``,
``Received: on time``, ``Received: N days late``, ``Overdue: N days``), the
financial year end, the governing document's type, one other name and the
public address. Its company-number column is ``0`` on every row, so there is
no Companies House join. It names **no trustees**: the Commission restricts
downloads to non-personal data. The trustee names, and the date a charity was
removed, are only on each charity's page.

Stephen's decisions (1 Dec 2026, the Notion ticket, "All as recommended"):

* **D1** — build it; ``GB-NIC`` register lookups, kept apart from England
  and Wales's ``GB-CHC`` (the two number ranges overlap).
* **D2** — the looked-up charity's own page is read for its trustee names
  (often partial: initials, a title), cached a day; never a harvest of the
  register, never the contact person.
* **D3** — the removal date is read from the same request.
* **D4** — the public address only as its town (or county); never the
  street, the contact name, the phone or the e-mail.
* **D5** — facts about the annual return and accounts, never an amount.
* **D6** — licence: the OpenDataNI listing's UK Open Government Licence
  (the Commission's own site states none); a note to the Commission asks it
  to confirm.

How a lookup reaches it
-----------------------
GLEIF files 146 LEIs under **RA000701** with the bare six-digit charity
number (82 ISSUED, all in the export, 1 Dec 2026). RA000701 is not a company
register (``test_ra_codes.NOT_A_COMPANY_REGISTRY``), so it is in no country
map, and its ``registeredAs`` is never read as a Companies House number.
"""

from __future__ import annotations

import html
import logging
import re
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .. import degradation, provenance
from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo, index_search
from .index_conn import PerThreadConnections
from .schemas import validate_raw
from .schemas.ccni import CcniBundle

logger = logging.getLogger(__name__)

#: GLEIF Registration Authority code for the Charity Commission for Northern
#: Ireland. Not a company register, so it is in no country map.
CCNI_RA_CODE: str = "RA000701"

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

EXPORT_URL = (
    "https://www.charitycommissionni.org.uk/api/charity-search/"
    "exportSearchResultsToCsv/?pageNumber=1"
)
#: A charity's page on the register, checked 1 Dec 2026.
RECORD_URL = (
    "https://www.charitycommissionni.org.uk/charity-search/charity-details-page/"
    "?regId={number}&subId=0"
)
HOMEPAGE = "https://www.charitycommissionni.org.uk/charity-search/"

COVERAGE_NOT_IN_INDEX = (
    "This charity number is not in the Charity Commission for Northern "
    "Ireland's register as indexed. GLEIF may hold a number the register does "
    "not use, or a charity registered in England and Wales or Scotland, which "
    "have their own regulators."
)

#: The page's trustee list, read once a day per charity (D2).
_PAGE_CACHE_NS = "ccni/page-v1"
_PAGE_CACHE_MAX_AGE_DAYS = 1

_NUMBER = re.compile(r"^(?:NIC)?(\d{6})$")
_STATUS = re.compile(r"^(Received|Overdue):\s*(?:(on time)|(\d+)\s*days?(?:\s+late)?)$", re.I)


def normalise_charity_number(raw: str) -> str:
    """The register key for a filed charity number: six digits (``106481``).
    ``NIC 106481`` / ``NIC106481`` are read too. Raises ``ValueError`` for
    anything else, so the source is skipped rather than asked about a number
    it cannot hold."""
    text = re.sub(r"[\s.\-]+", "", str(raw or "")).upper()
    m = _NUMBER.match(text)
    if not m:
        raise ValueError(f"not a Northern Ireland charity number: {raw!r}")
    return m.group(1)


def parse_status(raw: str | None) -> dict[str, Any]:
    """The export's one status column, split into what it says.

    ``Registered`` is a charity with no annual return due yet; ``Removed``
    is off the register; ``Received: on time`` / ``Received: N days late`` /
    ``Overdue: N days`` describe the latest annual return. Returns
    ``{"status": "Registered" | "Removed", "return": None | "on_time" |
    "late" | "overdue" | "new", "days": int | None}``; an unrecognised value
    keeps its words in ``status`` and ``return`` None."""
    text = re.sub(r"\s+", " ", str(raw or "")).strip()
    if text.casefold() == "removed":
        return {"status": "Removed", "return": None, "days": None}
    if text.casefold() == "registered":
        return {"status": "Registered", "return": "new", "days": None}
    m = _STATUS.match(text)
    if not m:
        return {"status": text or None, "return": None, "days": None}
    days = int(m.group(3)) if m.group(3) else None
    if m.group(1).casefold() == "overdue":
        return {"status": "Registered", "return": "overdue", "days": days}
    return {"status": "Registered", "return": "on_time" if m.group(2) else "late", "days": days}


def status_class(bundle: dict[str, Any]) -> str:
    """``live`` for a registered charity, ``unknown`` otherwise.

    The register publishes no removal reason, and removal takes a body off the
    register without by itself ending it (the CCEW rule for a removal whose
    reason does not say it ended), so a removed charity is never terminal."""
    return "live" if bundle.get("status") == "Registered" else "unknown"


RETURN_WORDS: dict[str, str] = {
    "on_time": "annual return received on time",
    "late": "annual return received {days} days late",
    "overdue": "annual return overdue by {days} days",
    "new": "newly registered, no annual return due yet",
}


def return_words(bundle: dict[str, Any]) -> str | None:
    """The annual return's state in words (D5: facts, never an amount)."""
    template = RETURN_WORDS.get(str(bundle.get("return_status") or ""))
    if not template:
        return None
    days = bundle.get("return_days")
    if "{days}" in template:
        if not days:
            return template.replace(" {days} days", "").replace(" by", "")
        if int(days) == 1:
            template = template.replace("{days} days", "1 day")
        return template.format(days=days)
    return template


#: A public address's last part is kept only when it is a place: a word the
#: register's addresses use as their last part again and again (towns and
#: counties do; a person's name or a house name does not), never a street.
STREET_WORDS = re.compile(
    r"\b(road|rd|street|st|avenue|ave|lane|park|drive|way|close|gardens|crescent|"
    r"terrace|place|square|hill|grove|court|centre|center|house|estate|manor|glen|"
    r"mews|walk|row|view|hall|building|unit|office|church|school)\b",
    re.I,
)
PLACEHOLDERS = frozenset({
    "withheld", "as above", "n/a", "na", "none", "contact the commission",
    "charity no longer operates", "not applicable", "unknown", "not provided",
})


def address_parts(address: str | None) -> list[str]:
    return [p.strip(" .") for p in re.split(r"[,\n]", str(address or "")) if p.strip(" .")]


def last_place(address: str | None) -> str | None:
    """The address's last part without a digit, or None. The builder keeps it
    only when the register uses it often enough to be a place (D4)."""
    for part in reversed(address_parts(address)):
        if re.search(r"\d", part):
            continue
        text = re.sub(r"\s+", " ", part).strip()
        if not text or text.casefold() in PLACEHOLDERS or STREET_WORDS.search(text):
            return None
        return text
    return None


def parse_day(value: str | None, *formats: str) -> str | None:
    text = re.sub(r"\s+", " ", str(value or "")).strip()
    for fmt in formats:
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    return None


# ---------------------------------------------------------------------------
# The charity's page — trustee names and the removal date (D2, D3)
# ---------------------------------------------------------------------------

_TRUSTEE_BLOCK = re.compile(
    r"<h3[^>]*>\s*Trustee board\s*</h3>\s*<ul[^>]*>(.*?)</ul>", re.S | re.I
)
_LIST_ITEM = re.compile(r"<li[^>]*>(.*?)</li>", re.S | re.I)
_REMOVED = re.compile(
    r"removed from the register on\s+(\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4})", re.I
)
_TAG = re.compile(r"<[^>]+>")
_TRUSTEE_COUNT = re.compile(
    r"<span[^>]*members-list__amount[^>]*>\s*(\d+)\s*</span>\s*"
    r"<span[^>]*members-list__purpose[^>]*>\s*Trustees?\s*</span>",
    re.S | re.I,
)


class PageUnreadable(ValueError):
    """The page answered but is not this charity's page."""


def parse_page(text: str, number: str) -> dict[str, Any]:
    """The trustee count, the trustee names and the removal date from a
    charity's page.

    Reads the "Trustees" count, the "Trustee board" list and the "removed
    from the register on" sentence and nothing else: the page's contact
    details and public address (which names the contact person) are never
    read. Most pages give the count and an empty "Trustee board" (10 of 12
    ISSUED-LEI charities sampled on 1 Dec 2026): ``trustees`` is then an empty
    list and ``trustee_count`` says how many there are. Raises
    ``PageUnreadable`` when the page does not name this charity number."""
    if not re.search(rf"Charity no\.?\s*{re.escape(number)}\b", text):
        raise PageUnreadable(f"the page does not name charity {number}")
    trustees: list[str] = []
    block = _TRUSTEE_BLOCK.search(text)
    if block:
        for item in _LIST_ITEM.findall(block.group(1)):
            name = re.sub(r"\s+", " ", html.unescape(_TAG.sub(" ", item))).strip()
            if name and name not in trustees:
                trustees.append(name)
    count = _TRUSTEE_COUNT.search(text)
    removed_on = None
    m = _REMOVED.search(text)
    if m:
        removed_on = parse_day(m.group(1), "%d %b %Y", "%d %B %Y")
    return {
        "trustees": trustees,
        "trustee_count": int(count.group(1)) if count else None,
        "removed_on": removed_on,
    }


#: Whole-word legal-form tokens that make a trustee an organisation. Kept to
#: forms, never words that are also surnames (Church, Hall), so a doubtful
#: name stays a person, as the register types none.
_ORG_TOKENS = re.compile(r"\b(ltd|limited|plc|clg|cic|llp|inc|council)\b\.?", re.I)


def trustee_is_organisation(name: str) -> bool:
    return bool(_ORG_TOKENS.search(name or ""))


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``CCNI_DB_FILE`` or the data-root default — one function, so the
    reader, the boot download and the sweep's ``requires_files`` agree."""
    from ..cache import data_root

    configured = get_settings().ccni_db_file
    return Path(configured) if configured else data_root() / "ccni.sqlite"


#: Per thread: an index search runs in a worker thread (``index_conn``).
_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().ccni_db_file:
            logger.warning("ccni: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "ccni: index at %s has an unexpected schema (want %s); ignoring",
            path, INDEX_SCHEMA_VERSION,
        )
        conn.close()
        return None
    return conn


def _shared_conn() -> sqlite3.Connection | None:
    if _SHARED.get("conn") is None:
        _SHARED["conn"] = _connect()
    return _SHARED.get("conn")


def reset_connection() -> None:
    """Forget the cached connection (after a download, or in tests)."""
    conn = _SHARED.pop("conn", None)
    if conn is not None:
        try:
            conn.close()
        except sqlite3.Error:  # pragma: no cover - best effort
            pass


def index_available() -> bool:
    """True when a readable index of the expected schema is present."""
    return _shared_conn() is not None


def read_meta() -> dict[str, str]:
    conn = _shared_conn()
    if conn is None:
        return {}
    try:
        return {str(k): str(v) for k, v in conn.execute("SELECT key, value FROM meta")}
    except sqlite3.Error:  # pragma: no cover
        return {}


def cut_date(meta: dict[str, str] | None = None) -> datetime | None:
    """The day the export was generated (it is built on request)."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime(meta.get("cut") or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """Declare an index read as a snapshot: the export's day is the
    register's clock, ``built_at`` is ours (Phase 314)."""
    meta = read_meta() if meta is None else meta
    cut = meta.get("cut") or ""
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=(
            f"Charity Commission for Northern Ireland register export of {cut}"
            if cut else "Charity Commission for Northern Ireland register export"
        ),
    )


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed; keep it otherwise. Never raises — no index is a state
    this module models (``covers_lei`` is False, the source not announced)."""
    from ..entity_pages import (
        ASSET_STAMP_KEY,
        asset_check,
        download_db,
        record_asset_stamp,
    )
    from ..entity_pages import (
        read_meta as read_file_meta,
    )

    settings = get_settings()
    path = db_path()
    url = settings.ccni_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"ccni": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"ccni": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"ccni": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("ccni: asset check/download failed: %s", exc)
        return {"ccni": f"failed: {exc}"}


_CHARITY_COLUMNS = (
    "reg_no, name, other_name, registered_on, status, return_status, return_days,"
    " year_end, governing_document, locality"
)


def charity_record(number: str) -> dict[str, Any] | None:
    """The index's row for one six-digit charity number."""
    conn = _shared_conn()
    if conn is None:
        return None
    row = conn.execute(
        f"SELECT {_CHARITY_COLUMNS} FROM charity WHERE reg_no = ?", (number,)
    ).fetchone()
    return dict(row) if row is not None else None


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class CcniAdapter(SourceAdapter):
    """Source adapter for the Charity Commission for Northern Ireland's
    register (local index, plus the charity's own page for its trustees)."""

    id = "ccni"
    supplies = frozenset({"identity", "status", "officers"})

    lookup_derivers = (
        LookupDeriver(frozenset({CCNI_RA_CODE}), "gb_nic", normalise_charity_number),
    )
    lookup_pass_legal_name = True

    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="Charity Commission for Northern Ireland — Register of Charities",
            homepage=HOMEPAGE,
            description=(
                "The register of charities in Northern Ireland, read from a "
                "daily index of the Commission's register export (name, "
                "registration, removal, the annual return's state, the "
                "financial year end, the governing document and the town) "
                "and, for the charity looked up, the trustee names on its "
                "register page. Charities have no owners; trustees are listed "
                "as board members."
            ),
            license="OGL-3.0",
            attribution=(
                "Contains public sector information from the Register of "
                "Charities, Charity Commission for Northern Ireland, licensed "
                "under the Open Government Licence v3.0 "
                "(https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=True,
            country="GB",
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file, not on the LEI (the JAR gate)."""
        return index_available()

    @index_search
    def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY or not (query or "").strip():
            return []
        conn = _shared_conn()
        if conn is None:
            return []
        q = query.strip()
        try:
            rows = conn.execute(
                f"SELECT {_CHARITY_COLUMNS} FROM charity WHERE name LIKE ? OR other_name LIKE ?"
                " ORDER BY status = 'Registered' DESC, upper(name) = ? DESC, name LIMIT 10",
                (f"%{q}%", f"%{q}%", q.upper()),
            ).fetchall()
        except sqlite3.Error:
            return []
        if not rows:
            return []
        declare_snapshot()
        return [self._search_hit(dict(row)) for row in rows]

    @staticmethod
    def _search_hit(row: dict[str, Any]) -> SourceHit:
        number = str(row["reg_no"])
        segments = [f"GB-NIC {number}"]
        if row.get("status") and row["status"] != "Registered":
            segments.append(str(row["status"]).lower())
        return SourceHit(
            source_id="ccni",
            hit_id=number,
            kind=SearchKind.ENTITY,
            name=row.get("name") or f"Charity {number}",
            summary=" · ".join(segments),
            identifiers={"gb_nic": number},
            raw={"reg_no": number},
            is_stub=False,
            liveness="snapshot",
        )

    def _stub(self, number: str, legal_name: str) -> dict[str, Any]:
        """Nothing was read: no index, or not a number. Dropped by the pipeline."""
        return {
            "source_id": self.id,
            "reg_no": number,
            "name": legal_name or "",
            "legal_name": legal_name,
            "trustees": [],
            "link": HOMEPAGE,
            "is_stub": True,
        }

    def _not_in_index(self, number: str, legal_name: str, meta: dict[str, str]) -> dict[str, Any]:
        """The index answered and holds no such charity — a note card."""
        bundle = self._stub(number, legal_name)
        bundle.update({
            "is_stub": False,
            "not_found": True,
            "coverage_note": COVERAGE_NOT_IN_INDEX,
            "cut": meta.get("cut"),
        })
        return bundle

    async def _read_page(self, number: str) -> tuple[dict[str, Any] | None, str]:
        """The charity's page, reduced to trustee names and the removal date.

        Returns ``(page, outcome)``: ``read`` (from the register or the
        day's cache), ``off`` (live calls disabled — nothing read, nothing
        said) or ``failed`` (a degradation is recorded; never cached)."""
        key = f"{_PAGE_CACHE_NS}/{number}"
        cached = self._cache.get_payload(key, max_age_days=_PAGE_CACHE_MAX_AGE_DAYS)
        if cached is not None and isinstance(cached[0], dict):
            return cached[0], "read"
        if not get_settings().allow_live:
            return None, "off"
        detail = (
            "The charity's register page did not answer, so its trustee names "
            "were not read. The rest of the card is from the register export."
        )
        try:
            async with build_client() as client:
                response = await client.get(
                    RECORD_URL.format(number=number), headers={"Accept": "text/html"}
                )
        except Exception as exc:  # noqa: BLE001 — a failed read is a degradation
            degradation.record(
                self.id, detail,
                check=degradation.CHECK_SOURCE_READ,
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return None, "failed"
        if not response.is_success:
            degradation.record(
                self.id, detail,
                check=degradation.CHECK_SOURCE_READ,
                reason=degradation.reason_for_failure(f"HTTP {response.status_code}"),
            )
            return None, "failed"
        try:
            page = parse_page(response.text, number)
        except PageUnreadable:
            degradation.record(
                self.id, detail, check=degradation.CHECK_SOURCE_READ, reason=degradation.REASON_UPSTREAM_ERROR,
            )
            return None, "failed"
        self._cache.put(key, page)
        return page, "read"

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """Return the index's record for one charity, with the trustee names
        and removal date from its register page.

        ``hit_id`` is the charity number as the lookup derives it from GLEIF's
        ``registeredAs``; ``legal_name`` is GLEIF's name, used for the card
        when the register holds nothing.
        """
        try:
            number = normalise_charity_number(hit_id)
        except ValueError:
            logger.warning("ccni: not a charity number: %r", hit_id)
            return self._stub("", legal_name)
        if _shared_conn() is None:
            return self._stub(number, legal_name)
        try:
            row = charity_record(number)
            meta = read_meta()
            # Declared as soon as the index has answered: "not in it" is what the
            # read found, and a note card must say which snapshot was read.
            declare_snapshot(meta)
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The charity register index could not be read; the card shows "
                "nothing from the register. This is not a confirmation that "
                "the register holds nothing.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(number, legal_name)
        if row is None:
            return self._not_in_index(number, legal_name, meta)

        page, page_outcome = await self._read_page(number)
        trustees = [
            {"name": name, "kind": "O" if trustee_is_organisation(name) else "P"}
            for name in (page or {}).get("trustees") or []
        ]
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "reg_no": number,
            "name": row.get("name") or legal_name or f"Charity {number}",
            "legal_name": legal_name,
            "other_name": row.get("other_name"),
            "status": row.get("status"),
            "registered_on": row.get("registered_on"),
            "removed_on": (page or {}).get("removed_on"),
            "return_status": row.get("return_status"),
            "return_days": row.get("return_days"),
            "year_end": row.get("year_end"),
            "governing_document": row.get("governing_document"),
            "locality": row.get("locality"),
            "trustees": trustees,
            "trustee_count": (page or {}).get("trustee_count"),
            "page_read": page_outcome,
            "cut": meta.get("cut"),
            "link": RECORD_URL.format(number=number),
            "is_stub": False,
        }
        bundle["status_class"] = status_class(bundle)
        validate_raw("ccni", CcniBundle, bundle)
        return bundle
