"""Slovak Register of Legal Persons (Register právnických osôb — RPO) adapter.

RPO is the authoritative business register for the Slovak Republic, operated
by the Statistical Office of the Slovak Republic (Štatistický úrad SR / ŠÚ SR).
It covers all legal persons registered in Slovakia: obchodné spoločnosti
(companies), živnostníci (sole traders), neziskové organizácie (non-profits),
and other entity types.

An index first, the API second (the Slovak name search ticket, 30 Dec 2026)
---------------------------------------------------------------------------
``scripts/build_rpo_slovakia_index.py`` packs the register's own bulk export
(a full set of files each month, a file of changed records each day) into a
SQLite index, rebuilt daily by ``.github/workflows/
refresh-rpo-slovakia-index.yml`` and downloaded at boot. It answers every name
search and every lookup of a number it holds. The API is asked for a number it
lacks, and for everything when there is no index.

The API cannot carry the name search. It refuses a server that asks too often
(HTTP 429, no ``Retry-After``), it ignores ``limit`` and sends every match (177
records for "holdings"), and the same request takes 1 second or 6.

API: https://api.statistics.sk/rpo/v1/
Documentation: https://susrrpo.docs.apiary.io/

* ``GET /search?fullName=<query>``    : free-text name search.
* ``GET /search?identifier=<ico>``    : every record filed under an IČO.

Record structure, the same in the export and the API (read 30 Dec 2026)
------------------------------------------------------------------------
* ``id``                    : the register's own record number
* ``identifiers[]``         : ``{value, validFrom, validTo}``. The value is the
  IČO, or "Neuvedené" (not given). **No type is given**: until this ticket the
  adapter looked for one, so no name search ever returned a Slovak company.
* ``fullNames[]``           : ``{value, validFrom, validTo}``; the current name
  has no ``validTo``, and a dissolved entity has only ended names
* ``addresses[]``           : flat entries, ``street``, ``regNumber`` (0 = none),
  ``buildingNumber``, ``postalCodes[]``, ``municipality.value``, ``country.code``
  (ISO 3166-1 numeric)
* ``establishment`` / ``termination`` : ISO dates
* ``sourceRegister``        : its name, registration numbers and offices
* ``legalForms[]``          : the export only

**An IČO can name several records.** 31320155 is VÚB and two of its dissolved
branches, and the API lists the branches first. ``best_record`` chooses the
live one.

GLEIF integration
-----------------
GLEIF Registration Authority code for the Slovak Obchodný register:
  RA000526  (Ministry of Justice SR, Obchodný register)

The ``registeredAs`` field in GLEIF Level 1 records for Slovak entities
contains the IČO.  ``app.py`` extracts ``sk_ico`` from this and passes it
to ``fetch()``.

Authentication: none — fully public API.
License: Creative Commons Attribution 4.0 International (CC BY 4.0)
Attribution: "Contains data from the Slovak Register of Legal Persons (RPO),
  published by the Statistical Office of the Slovak Republic (ŠÚ SR),
  CC BY 4.0. https://creativecommons.org/licenses/by/4.0/"
Portal: https://rpo.statistics.sk/
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pycountry

from .. import provenance
from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from .base import (
    LookupDeriver,
    SearchKind,
    SourceAdapter,
    SourceHit,
    SourceInfo,
    run_index_read,
)
from .index_conn import PerThreadConnections
from .name_fts import SHOWN, former_rowids, preferred_rowids

_log = logging.getLogger(__name__)

# GLEIF Registration Authority code for the Slovak Obchodný register.
SK_RPO_RA_CODE: str = "RA000526"

_BASE = "https://api.statistics.sk/rpo/v1"
_PORTAL_BASE = "https://rpo.statistics.sk"

_CACHE_NS = "rpo_slovakia"

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

#: The columns of the index's ``entity`` table, which are the keys of the
#: record ``record_from_item`` reads out of an API or export item.
#: ``former_names`` is a JSON list in the table.
RECORD_COLUMNS: tuple[str, ...] = (
    "id", "ico", "name", "former_names", "address", "address_country",
    "establishment", "termination", "registration_number", "registration_office",
    "source_register", "form_code",
)

#: Organisational units and branches: never the entity an IČO stands for
#: while another record has the same number.
BRANCH_FORMS = frozenset({"002"})

#: A legal form at the end of a typed name. Its letters ("a", "s", "r", "o")
#: are in most names on the register, so reading them back takes the index a
#: second, and "a.s." does not match "akciová spoločnosť".
_FORM_AT_END = re.compile(
    r"[\s,]+(?:a\.?\s?s|(?:spol\.?\s+)?s\.?\s?r\.?\s?o|k\.\s?s|v\.\s?o\.\s?s|š\.\s?p|j\.\s?s\.\s?a|n\.\s?o|o\.\s?z)\.?$",
    re.IGNORECASE,
)

#: Matches on a former name shown after those on a current one.
FORMER_SHOWN = 3


# ---------------------------------------------------------------------------
# Helper utilities
# ---------------------------------------------------------------------------


def normalise_ico(ico: str | int) -> str:
    """Return IČO normalised to an 8-digit zero-padded string."""
    return str(ico).strip().zfill(8)


def _slug(text: str) -> str:
    return hashlib.sha256(text.lower().strip().encode("utf-8")).hexdigest()[:16]


def _latest(items: list[dict[str, Any]] | None) -> dict[str, Any] | None:
    """The current entry of a history list: the one with no ``validTo``, the
    latest ``validFrom`` first; the last to end when every entry has ended."""
    if not items:
        return None
    current = [i for i in items if not i.get("validTo")]
    if current:
        return max(current, key=lambda i: i.get("validFrom") or "")
    return max(items, key=lambda i: (i.get("validTo") or "", i.get("validFrom") or ""))


def _text(value: Any) -> str:
    """A codelist entry's ``value``, or the string itself, trimmed."""
    if isinstance(value, dict):
        value = value.get("value")
    return " ".join(str(value or "").split())


def current_value(items: list[dict[str, Any]] | None) -> str | None:
    """The current ``value`` of a history list (names, numbers, offices)."""
    entry = _latest(items)
    return (_text(entry.get("value")) or None) if entry else None


def extract_address(addresses: list[dict[str, Any]] | None) -> tuple[str | None, str | None]:
    """The current address as "Vlčie hrdlo 1, 82412 Bratislava", and its
    country's ISO 3166 alpha-2 code. A house can have a register number, a
    street number or both ("1059/52"); 0 means none."""
    entry = _latest(addresses)
    if entry is None:
        return None, None
    number = "/".join(
        n for n in (_text(entry.get("regNumber")), _text(entry.get("buildingNumber")))
        if n and n != "0"
    )
    municipality = _text(entry.get("municipality"))
    line = f"{_text(entry.get('street')) or municipality} {number}".strip()
    postal = next((_text(p) for p in entry.get("postalCodes") or [] if _text(p)), "")
    town = f"{postal} {municipality}".strip()
    # A village without street names files only a number; the line names it.
    parts = [p for p in (line if number or line != municipality else "", town) if p]
    code = _text((entry.get("country") or {}).get("code"))
    country = pycountry.countries.get(numeric=code.zfill(3)) if code.isdigit() else None
    return ", ".join(parts) or None, country.alpha_2 if country else None


def extract_ico(identifiers: list[dict[str, Any]] | None) -> str | None:
    """The current IČO, else the last one held. "Neuvedené" is no number."""
    numbered = [i for i in identifiers or [] if _text(i.get("value")).isdigit()]
    entry = _latest(numbered)
    return normalise_ico(_text(entry.get("value"))) if entry else None


def record_from_item(item: dict[str, Any]) -> dict[str, Any] | None:
    """One API or export item as the flat record the index stores
    (``RECORD_COLUMNS``). ``None`` for an item with no IČO or no name: a
    record dated in the future has neither yet."""
    ico = extract_ico(item.get("identifiers"))
    name = current_value(item.get("fullNames"))
    if not ico or not name:
        return None
    former: list[str] = []
    for entry in item.get("fullNames") or []:
        text = _text(entry.get("value"))
        if text and text != name and text not in former:
            former.append(text)
    address, country = extract_address(item.get("addresses"))
    register = item.get("sourceRegister") or {}
    form = _latest(item.get("legalForms")) or {}
    return {
        "id": item.get("id"),
        "ico": ico,
        "name": name,
        "former_names": former,
        "address": address,
        "address_country": country,
        "establishment": item.get("establishment"),
        "termination": item.get("termination"),
        "registration_number": current_value(register.get("registrationNumbers")),
        "registration_office": current_value(register.get("registrationOffices")),
        "source_register": _text(register.get("value")) or None,
        "form_code": (form.get("value") or {}).get("code"),
    }


def best_record(records: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The record an IČO stands for when several are filed under it: a live
    one before a dissolved one, an entity before a branch, then the one that
    ended last."""
    if not records:
        return None
    return max(records, key=lambda r: (
        not r["termination"], r["form_code"] not in BRANCH_FORMS, r["termination"] or ""
    ))


def _entity_link(ico: str) -> str:
    return f"{_PORTAL_BASE}/#/search/detail/{ico}"


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``RPO_SLOVAKIA_DB_FILE`` or the data-root default: one function, so
    the reader, the boot download and the sweep agree."""
    from ..cache import data_root

    configured = get_settings().rpo_slovakia_db_file
    return Path(configured) if configured else data_root() / "rpo_slovakia.sqlite"


#: Per thread: an index search runs in a worker thread (``index_conn``).
_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute(
            "SELECT value FROM meta WHERE key = 'schema_version'"
        ).fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        _log.warning(
            "rpo_slovakia: index at %s has an unexpected schema (want %s); ignoring",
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
    return {str(k): str(v) for k, v in conn.execute("SELECT key, value FROM meta")}


def declare_snapshot() -> None:
    """Declare an index read as a snapshot: the export's date is the
    register's clock, ``built_at`` is ours (Phase 314)."""
    meta = read_meta()
    cut = meta.get("cut") or ""
    try:
        as_of = datetime.strptime(cut, "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        as_of = None
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=as_of,
        detail=f"Slovak Register of Legal Persons bulk export, {cut}".rstrip(", "),
    )


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed; keep it otherwise. Never raises: without an index the API
    answers alone."""
    from ..entity_pages import (
        ASSET_STAMP_KEY,
        asset_check,
        download_db,
        record_asset_stamp,
    )
    from ..entity_pages import (
        read_meta as read_file_meta,
    )

    path = db_path()
    url = get_settings().rpo_slovakia_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"rpo_slovakia": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"rpo_slovakia": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"rpo_slovakia": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 - no index is a state, not a crash
        _log.warning("rpo_slovakia: asset check/download failed: %s", exc)
        return {"rpo_slovakia": f"failed: {exc}"}


def _row_record(row: sqlite3.Row) -> dict[str, Any]:
    record = {key: row[key] for key in RECORD_COLUMNS}
    record["former_names"] = json.loads(record["former_names"] or "[]")
    return record


def index_record(ico: str) -> dict[str, Any] | None:
    """The index's record for one IČO; ``None`` when it holds none."""
    conn = _shared_conn()
    if conn is None:
        return None
    rows = conn.execute("SELECT * FROM entity WHERE ico = ?", (ico,)).fetchall()
    return best_record([_row_record(r) for r in rows])


def search_index(query: str) -> list[dict[str, Any]]:
    """Records whose current name matches, live entities first, then a few
    whose former name does. Raises ``sqlite3.Error``."""
    conn = _shared_conn()
    text = " ".join(query.split())
    if conn is None or not text:
        return []
    phrase = _FORM_AT_END.sub("", text) or text
    current = preferred_rowids(conn, phrase)
    former = [r for r in former_rowids(conn, phrase) if r not in set(current)]
    wanted = [*current, *former]
    rows = {
        row["id"]: _row_record(row)
        for row in conn.execute(
            f"SELECT * FROM entity WHERE id IN ({','.join('?' * len(wanted))})", wanted
        )
    }
    declare_snapshot()
    named = sorted(
        (rows[r] for r in current),
        key=lambda r: (bool(r["termination"]), r["name"].casefold() != text.casefold()),
    )
    renamed = sorted((rows[r] for r in former), key=lambda r: bool(r["termination"]))
    return [*named[:SHOWN], *renamed[:FORMER_SHOWN]]


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class RpoSlovakiaAdapter(SourceAdapter):
    """Adapter for the Slovak Register of Legal Persons (RPO)."""

    id = "rpo_slovakia"
    supplies = frozenset({"identity", "status"})

    lookup_derivers = (
        LookupDeriver(frozenset({SK_RPO_RA_CODE}), "sk_ico", normalise_ico),
    )


    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        settings = get_settings()
        return SourceInfo(
            id=self.id,
            name="RPO Slovakia",
            homepage="https://rpo.statistics.sk/",
            description=(
                "Slovak Register of Legal Persons (Register právnických osôb), "
                "operated by the Statistical Office of the Slovak Republic: name, "
                "registered address, dates of establishment and dissolution, and "
                "registration number, read from a daily index of the register's "
                "bulk export, without sole traders. A number the index lacks is "
                "asked of the register's API."
            ),
            license="CC-BY-4.0",
            attribution=(
                "Contains data from the Slovak Register of Legal Persons (RPO), "
                "published by the Statistical Office of the Slovak Republic (ŠÚ SR), "
                "CC BY 4.0."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=bool(settings.allow_live) or index_available(),
            is_national_register=True,
            country="SK",
        )

    # ------------------------------------------------------------------
    # Search
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY:
            return []

        if index_available():
            return [self._hit(r, liveness="snapshot") for r in await run_index_read(search_index, query)]

        cache_key = f"{_CACHE_NS}/search/{_slug(query)}"
        if not get_settings().allow_live and not self._cache.has(cache_key):
            return self._stub_search(query)

        items = await self._get_list(f"{_BASE}/search?fullName={quote(query)}", cache_key=cache_key)
        records = [r for item in items if (r := record_from_item(item)) is not None]
        # Every match comes back, in the register's own order.
        records.sort(key=lambda r: (
            bool(r["termination"]), r["name"].casefold() != query.strip().casefold(), len(r["name"])
        ))
        return [self._hit(r) for r in records[:SHOWN]]

    # ------------------------------------------------------------------
    # Fetch (identifier-keyed — by IČO)
    # ------------------------------------------------------------------

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        """The register's record for one IČO: the index's, else the API's.

        Returns ``{"is_stub": True}`` when live mode is off and nothing is
        cached, or when the register answered with no record. A register that
        did not answer raises.
        """
        ico = normalise_ico(hit_id)
        stub = {"source_id": self.id, "hit_id": hit_id, "is_stub": True}
        if index_available():
            try:
                record = index_record(ico)
            except sqlite3.Error as exc:
                _log.warning("rpo_slovakia: index read failed, asking the API: %s", exc)
                record = None
            if record is not None:
                declare_snapshot()
                return self._build_bundle(record)

        cache_key = f"{_CACHE_NS}/ico/{ico}"
        if not get_settings().allow_live and not self._cache.has(cache_key):
            return stub

        items = await self._get_list(
            f"{_BASE}/search?identifier={quote(ico)}", cache_key=cache_key
        )
        record = best_record([r for item in items if (r := record_from_item(item)) is not None])
        return self._build_bundle(record) if record is not None else stub

    # ------------------------------------------------------------------
    # HTTP helpers
    # ------------------------------------------------------------------

    async def _get_list(self, url: str, *, cache_key: str) -> list[dict[str, Any]]:
        """GET a URL expected to return a JSON array (or object with results).

        Caches only an answer: a non-empty list as itself, an empty one as a
        definitive absence (``put_absent``, which expires). A timeout, an HTTP
        error or an unreadable body is **raised**, never cached and never
        turned into ``[]``. Until the silent-stub fix it was swallowed here,
        so a register that did not answer Render (26 Oct 2026: ~16 s, then
        nothing) read exactly like live mode switched off — no
        ``source_error``, no degradation. Raised, the pipeline records a
        ``source_error`` and a ``source_fetch`` degradation and the card
        offers a retry (Phase 241, Phase 262).
        """
        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            data = cached[0]
            return data if isinstance(data, list) else []

        try:
            async with build_client() as client:
                response = await client.get(url)
                response.raise_for_status()
                payload = response.json()
        except Exception as exc:
            _log.warning("RPO Slovakia request failed for %s: %s", url, exc)
            raise

        # API returns a raw list or an object containing a list.
        if isinstance(payload, list):
            items = payload
        elif isinstance(payload, dict):
            # Try common wrapper keys.
            for key in ("results", "items", "data", "content"):
                if isinstance(payload.get(key), list):
                    items = payload[key]
                    break
            else:
                items = [payload] if payload else []
        else:
            items = []

        if items:
            self._cache.put(cache_key, items)
        else:
            # The register answered and holds nothing under this key.
            self._cache.put_absent(cache_key)
        return items

    # ------------------------------------------------------------------
    # Bundle builder
    # ------------------------------------------------------------------

    def _build_bundle(self, record: dict[str, Any]) -> dict[str, Any]:
        ico = record["ico"]
        number, office = record["registration_number"], record["registration_office"]
        return {
            "source_id": self.id,
            "hit_id": ico,
            "sk_ico": ico,
            "name": record["name"],
            "former_names": record["former_names"],
            "address": record["address"],
            "address_country": record["address_country"],
            "establishment": record["establishment"],
            "termination": record["termination"],
            "status": "dissolved" if record["termination"] else "active",
            "registration_numbers": [number] if number else [],
            "registration_offices": [office] if office else [],
            "source_register": record["source_register"] or "",
            "link": _entity_link(ico),
            "is_stub": False,
        }

    # ------------------------------------------------------------------
    # Hit factory
    # ------------------------------------------------------------------

    def _hit(self, record: dict[str, Any], **liveness: Any) -> SourceHit:
        ico = record["ico"]
        bits = [f"IČO {ico}", record["address"], "dissolved" if record["termination"] else "active"]
        return SourceHit(
            source_id=self.id,
            hit_id=ico,
            kind=SearchKind.ENTITY,
            name=record["name"],
            summary=" · ".join(b for b in bits if b),
            identifiers={"sk_ico": ico},
            raw={k: record[k] for k in ("ico", "name", "former_names", "termination")},
            is_stub=False,
            **liveness,
        )

    # ------------------------------------------------------------------
    # Stub path
    # ------------------------------------------------------------------

    def _stub_search(self, query: str) -> list[SourceHit]:
        return [
            SourceHit(
                source_id=self.id,
                hit_id="00000000",
                kind=SearchKind.ENTITY,
                name=f"{query} (stub)",
                summary="Stub RPO Slovakia record — set OPENCHECK_ALLOW_LIVE=true to query live.",
                identifiers={"sk_ico": "00000000"},
                raw={"ico": "00000000", "name": f"{query} (stub)"},
            )
        ]
