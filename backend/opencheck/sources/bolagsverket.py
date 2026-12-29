"""Bolagsverket (Swedish Companies Registration Office) adapter.

Bolagsverket operates the Swedish Handelsregistret (Companies Register),
Föreningsregistret (Cooperative Register), and other registers.

Two tiers, one source id (the missing Swedish cards ticket, 24 Dec 2026)
------------------------------------------------------------------------
1. **A weekly index of the open bulk file**, every organisation Bolagsverket
   has registered, deregistered ones included: name, legal form, postal
   address, registration date, deregistration and any winding-up. Built by
   ``scripts/build_bolagsverket_index.py`` on a home connection and
   downloaded at boot (:func:`warm_index`) from the ``bolagsverket-index``
   release asset. A number it holds is answered from it alone.
2. **The "API for valuable datasets"** (värdefulla datamängder), for a number
   the index lacks: free, but it needs OAuth2 client credentials.

:func:`company_from_index` writes an index row in the API's shape, so the
mapper, the schema and the hit builder read one record whichever tier
answered. The index leaves out people: sole traders, estates, and the c/o
line of an address.

Note: Officer/board member data (foretradare) is NOT returned by the
/organisationer endpoint. This endpoint covers the EU high-value company
dataset (värdefulla datamängder) only.

The flow with GLEIF:
  1. GLEIF returns ``registeredAt.id == "RA000544"`` (Bolagsverket RA code)
     and ``registeredAs = "<10-digit org number>"`` for Swedish entities.
  2. app.py extracts ``derived["se_org_number"]`` and calls ``fetch()``
     here.
  3. We read the index, or POST the number to /organisationer, and map the
     result to a BODS entity statement.

Authentication: OAuth2 Client Credentials Grant.
  Token endpoint: https://portal.api.bolagsverket.se/oauth2/token
  BOLAGSVERKET_API_KEY       → OAuth2 client_id  (Consumer Key)
  BOLAGSVERKET_CLIENT_SECRET → OAuth2 client_secret (Consumer Secret)

Both values are issued via the Bolagsverket developer portal:
  https://portal.api.bolagsverket.se/

GLEIF RA code: RA000544

Organisation number format: 10-digit number, canonically displayed as
``NNNNNN-NNNN`` (e.g. ``556016-0680`` for Telefonaktiebolaget LM Ericsson).
The API accepts the raw 10-digit form in the POST body.

API endpoint: POST /vardefulla-datamangder/v1/organisationer
  Request body: {"identitetsbeteckning": "<10-digit-org-number>"}
  Required OAuth2 scope: vardefulla-datamangder:read
Gateway host: gw.api.bolagsverket.se

**A refusal arrives as HTTP 200** (the missing Swedish cards ticket, 24 Dec
2026). Since about 22 Dec 2026 the firewall in front of ``*.api.bolagsverket.se``
answers cloud addresses with ``200 text/html`` and a "Request Rejected" page,
for every path, before any credential is read; the same pages load from a home
connection. ``raise_for_status`` lets that through, so every body is read by
:func:`_read_json`, which says what came back. Nothing in the request changes
the answer: the block is on the address. It is never cached as "no record".

License: PSI-compliant open data. Bolagsverket publishes this data under
Swedish public sector information legislation (PSI-lagen), consistent with
the EU Open Data Directive. Attribution required.
"""

from __future__ import annotations

import base64
import json
import logging
import re
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from .. import degradation, identifiers, provenance
from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from ..secret_scrub import UnreadableAnswerError, describe_exception, scrub
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo
from .index_conn import PerThreadConnections
from .schemas import validate_raw
from .schemas.bolagsverket import BVBundle

# Gateway and token endpoints — production environment (confirmed).
# Token endpoint confirmed: OAuth2 Client Credentials Grant returns a
# valid JWT with scope="default". The gateway returns 403 scope error
# until Bolagsverket grants the application access to /organisationer
# in the WSO2 developer portal (subscription scope configuration).
_GATEWAY_BASE = "https://gw.api.bolagsverket.se/vardefulla-datamangder/v1"
_ORGANISATIONER_URL = f"{_GATEWAY_BASE}/organisationer"
_TOKEN_URL = "https://portal.api.bolagsverket.se/oauth2/token"

_CACHE_NS = "bolagsverket"

_LOG = logging.getLogger(__name__)

#: The title of the firewall's refusal page.
_REJECTED_MARK = "Request Rejected"

#: Shown on the card after "Did not answer — ", so no final full stop.
BLOCKED = "Bolagsverket's firewall refused OpenCheck's request"
UNREADABLE = "Bolagsverket did not return a readable answer"

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

COVERAGE_NOT_IN_INDEX = (
    "This number is not among the organisations in Bolagsverket's weekly open "
    "data file as OpenCheck indexes it. The index leaves out sole traders, and "
    "a company registered since the file was made is not in it yet."
)

COVERAGE_API_NO_RECORD = (
    "Bolagsverket's API holds no record for this number, and neither does its "
    "weekly open data file as OpenCheck indexes it."
)

#: What the register's codes mean, in its own Swedish and in English. Only the
#: certain ones: no list comes with the bulk file, so a code that is not here
#: is never worded on a card (precision over coverage).
FORMS: dict[str, tuple[str, str]] = {
    "AB": ("Aktiebolag", "limited company"),
    "BAB": ("Bankaktiebolag", "banking company"),
    "BRF": ("Bostadsrättsförening", "housing cooperative"),
    "EK": ("Ekonomisk förening", "cooperative association"),
    "FAB": ("Försäkringsaktiebolag", "insurance company"),
    "FL": ("Filial", "branch"),
    "HB": ("Handelsbolag", "general partnership"),
    "KB": ("Kommanditbolag", "limited partnership"),
    "SE": ("Europabolag", "European company"),
}
#: Proceedings that may end the organisation. The register lists others beside
#: them, the acquiring side of a merger among them, so a code that is not here
#: must not read as a company winding up.
PENDING: dict[str, tuple[str, str]] = {
    "KK": ("Konkurs", "in bankruptcy"),
    "LI": ("Likvidation", "in liquidation"),
    "FR": ("Företagsrekonstruktion", "in company reorganisation"),
}

# GLEIF Registration Authority code for Bolagsverket.
# All Swedish entities in GLEIF carry registeredAt.id == "RA000544".
BV_RA_CODE: str = "RA000544"

# Swedish organisation number: 10 digits, optionally with a hyphen after
# the sixth digit (e.g. ``556016-0680`` or ``5560160680``).
_ORG_NUMBER_RE = re.compile(r"^(\d{6})-?(\d{4})$")

# In-memory token cache: (access_token, expires_at_epoch)
_token_cache: tuple[str, float] | None = None


def normalise_org_number(org_number: str) -> str:
    """Normalise a Swedish organisation number to raw 10-digit form.

    Accepts:
    * ``556016-0680`` → ``5560160680``
    * ``5560160680``  → ``5560160680``
    * ``  556016-0680  `` (strips whitespace)

    Raises ``ValueError`` for values that don't match the expected 10-digit
    (with optional hyphen) format.
    """
    m = _ORG_NUMBER_RE.match(org_number.strip())
    if m:
        return f"{m.group(1)}{m.group(2)}"
    # Already a clean 10-digit string?
    stripped = org_number.strip().replace("-", "")
    if len(stripped) == 10 and stripped.isdigit():
        return stripped
    raise ValueError(f"Unrecognised Swedish organisation number format: {org_number!r}")


def format_org_number(org_number: str) -> str:
    """Format a 10-digit org number as the canonical hyphenated display form.

    ``5560160680`` → ``556016-0680``
    """
    raw = normalise_org_number(org_number)
    return f"{raw[:6]}-{raw[6:]}"


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``BOLAGSVERKET_DB_FILE`` or the data-root default: one function, so
    the reader, the boot download and the sweep agree."""
    from ..cache import data_root

    configured = get_settings().bolagsverket_db_file
    return Path(configured) if configured else data_root() / "bolagsverket.sqlite"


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
        _LOG.warning(
            "bolagsverket: index at %s has an unexpected schema (want %s); ignoring",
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


def index_record(org_number: str) -> dict[str, Any] | None:
    """The index's row for one organisation number; None when it has none (or
    there is no index). Raises ``sqlite3.Error``."""
    conn = _shared_conn()
    if conn is None:
        return None
    row = conn.execute("SELECT * FROM org WHERE id = ?", (int(org_number),)).fetchone()
    return dict(row) if row is not None else None


def declare_snapshot(meta: dict[str, str]) -> None:
    """The bulk file's date is the register's clock, ``built_at`` is ours."""
    cut = meta.get("cut") or ""
    try:
        as_of = datetime.strptime(cut, "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        as_of = None
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=as_of,
        detail=f"Bolagsverket open data bulk file, {cut}".rstrip(", "),
    )


def company_from_index(row: dict[str, Any]) -> dict[str, Any]:
    """An index row in the shape ``/organisationer`` answers with.

    ``klartext`` is written only for a code in :data:`FORMS` or
    :data:`PENDING`; a deregistration reason never is, since the register's
    codes for it come with no explanation.
    """

    def coded(code: str, words: dict[str, tuple[str, str]]) -> dict[str, str]:
        out = {"kod": code}
        if code in words:
            out["klartext"] = words[code][0]
        return out

    country = row.get("country")
    company: dict[str, Any] = {
        "organisationsidentitet": {"identitetsbeteckning": f"{row['id']:010d}"},
        "organisationsnamn": {"organisationsnamnLista": [{"namn": row["name"]}]},
        "organisationsdatum": {"registreringsdatum": row.get("registered_on")},
        "postadressOrganisation": {
            "postadress": {
                "utdelningsadress": row.get("street"),
                "postnummer": row.get("postcode"),
                "postort": row.get("city"),
                "land": "Sverige" if country == "SE" else country,
            }
        },
    }
    if row.get("form"):
        company["organisationsform"] = coded(row["form"], FORMS)
    if row.get("deregistered_on"):
        company["avregistreradOrganisation"] = {"avregistreringsdatum": row["deregistered_on"]}
        if row.get("deregistration_code"):
            company["avregistreringsorsak"] = {"kod": row["deregistration_code"]}
    if row.get("pending"):
        listed = []
        for item in row["pending"].split():
            code, _, day = item.partition(":")
            listed.append({**coded(code, PENDING), "fromDatum": day or None})
        company["pagaendeAvvecklingsEllerOmstruktureringsforfarande"] = {
            "pagaendeAvvecklingsEllerOmstruktureringsforfarandeLista": listed
        }
    return company


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed; keep it otherwise. Never raises: with no index the API is
    asked, as before it existed."""
    from ..entity_pages import (
        ASSET_STAMP_KEY,
        asset_check,
        download_db,
        record_asset_stamp,
    )
    from ..entity_pages import read_meta as read_file_meta

    path = db_path()
    url = get_settings().bolagsverket_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"bolagsverket": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        outcome = "downloaded"
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"bolagsverket": f"already present: {path}"}
            outcome = "replaced"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"bolagsverket": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        reason = describe_exception(exc)
        _LOG.warning("bolagsverket: asset check/download failed: %s", reason)
        return {"bolagsverket": f"failed: {reason}"}


def _read_json(response: httpx.Response, what: str) -> dict[str, Any]:
    """The JSON object in a successful ``response``, or a sentence saying why not.

    The log line carries the status, the content type and the start of the
    body. A body that parsed is never logged: the token answer is one.
    """
    try:
        data = response.json()
    except ValueError:  # JSONDecodeError, or bytes that are not UTF-8
        data = None
        start = scrub(" ".join(response.text[:300].split()))
        _LOG.warning(
            "bolagsverket: %s answered HTTP %s, %s, not JSON: %s",
            what,
            response.status_code,
            response.headers.get("content-type") or "no content type",
            start or "(empty body)",
        )
        if _REJECTED_MARK in start:
            raise UnreadableAnswerError(BLOCKED) from None
    if not isinstance(data, dict):
        raise UnreadableAnswerError(UNREADABLE)
    return data


async def _get_access_token(client_id: str, client_secret: str) -> str:
    """Obtain a Bearer token via OAuth2 Client Credentials Grant.

    The token is cached in-process until 60 seconds before expiry.
    WSO2 tokens typically have a 3600-second TTL.
    """
    global _token_cache
    now = time.monotonic()
    if _token_cache is not None:
        token, expires_at = _token_cache
        if now < expires_at:
            return token

    credentials = base64.b64encode(
        f"{client_id}:{client_secret}".encode()
    ).decode()

    async with build_client() as client:
        response = await client.post(
            _TOKEN_URL,
            headers={
                "Authorization": f"Basic {credentials}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            content="grant_type=client_credentials&scope=vardefulla-datamangder%3Aread",
        )
        response.raise_for_status()
        data = _read_json(response, "the token endpoint")

    token = data["access_token"]
    expires_in = int(data.get("expires_in", 3600))
    _token_cache = (token, now + expires_in - 60)  # 60s safety margin
    return token


class BolagsverketAdapter(SourceAdapter):
    """Source adapter for Bolagsverket — Swedish Companies Registration Office."""

    id = "bolagsverket"
    supplies = frozenset({"identity", "status"})

    lookup_derivers = (
        LookupDeriver(frozenset({BV_RA_CODE}), "se_org_number", normalise_org_number),
    )
    lookup_pass_legal_name = True


    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="Bolagsverket — Swedish Companies Registration Office",
            homepage="https://www.bolagsverket.se/",
            description=(
                "Swedish company data from Bolagsverket's open data "
                "(värdefulla datamängder): name, organisation number, postal "
                "address, registration date, and any deregistration, "
                "bankruptcy or liquidation. Read from a weekly index of the "
                "bulk file, which leaves out sole traders; a number the index "
                "lacks is asked of the API. It publishes no officers or "
                "beneficial owners."
            ),
            license="SE-PSI",
            attribution=(
                "Contains data from Bolagsverket (Swedish Companies Registration "
                "Office), published as open PSI data."
            ),
            supports=[SearchKind.ENTITY],
            # The keys only reach the API, for a number the index lacks.
            requires_api_key=False,
            live_available=index_available() or self._api_configured(),
            is_national_register=True,
            country="SE",
        )

    @staticmethod
    def _api_configured() -> bool:
        settings = get_settings()
        return bool(
            settings.allow_live
            and settings.bolagsverket_api_key
            and settings.bolagsverket_client_secret
        )

    # ------------------------------------------------------------------
    # Search — identifier-keyed; reached via GLEIF org number, not by name.
    # ------------------------------------------------------------------

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        """Name search is not supported — returns an empty list.

        Swedish entities are reached via their organisation number derived
        from the GLEIF ``registeredAs`` field, not via free-text search.
        """
        return []

    # ------------------------------------------------------------------
    # Fetch
    # ------------------------------------------------------------------

    async def _post_organisation(self, org_number: str) -> dict[str, Any]:
        """POST one organisation number and return the parsed answer.

        A 401 means the token was withdrawn before its stated expiry: it is
        dropped and a new one tried, once.
        """
        global _token_cache
        settings = get_settings()
        for attempt in (1, 2):
            token = await _get_access_token(
                settings.bolagsverket_api_key,
                settings.bolagsverket_client_secret,
            )
            async with build_client() as client:
                # Response: {"organisationer": [{...}, ...]}
                response = await client.post(
                    _ORGANISATIONER_URL,
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                    content=json.dumps({"identitetsbeteckning": org_number}),
                )
            if response.status_code == 401 and attempt == 1:
                _token_cache = None
                continue
            break
        response.raise_for_status()
        return _read_json(response, "/organisationer")

    def _bundle(self, org_number: str, legal_name: str, **parts: Any) -> dict[str, Any]:
        return {
            "source_id": self.id,
            "org_number": org_number,
            "company": None,
            "legal_name": legal_name,
            "is_stub": False,
            **parts,
        }

    async def _from_api(self, org_number: str) -> dict[str, Any]:
        """The API's record for one number, cached; ``{}`` when it has none."""
        cache_key = f"{_CACHE_NS}/org/{org_number}"
        cached = self._cache.get_payload(cache_key)
        if cached is not None:
            return cached[0]
        raw = await self._post_organisation(org_number)
        # We posted a single org number so take the first element.
        organisationer = raw.get("organisationer") or []
        data = organisationer[0] if organisationer else {}
        self._cache.put(cache_key, data)
        return data

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """Return the Bolagsverket record for a Swedish organisation number.

        ``hit_id`` may be a 10-digit raw number or the hyphenated form
        (``556016-0680``). The index answers when it holds the number, else
        the API. A number neither gave a record for is a note card; when that
        is because the API failed, the failure is recorded beside it.

        ``legal_name`` (from GLEIF) names a record that carries no name.
        """
        try:
            org_number = normalise_org_number(hit_id)
        except ValueError:
            return self._bundle(hit_id, legal_name, is_stub=True)
        # Luhn check digit when enforcement is on (see identifiers.py): a
        # failing organisationsnummer cannot exist in the register, so skip
        # the read and stub out exactly like a malformed number.
        if not identifiers.national_checksum_ok("se_orgnr", org_number):
            return self._bundle(org_number, legal_name, is_stub=True)

        meta: dict[str, str] = {}
        row: dict[str, Any] | None = None
        try:
            meta = read_meta()
            row = index_record(org_number)
        except sqlite3.Error as exc:
            meta = {}
            degradation.record(
                self.id,
                "The index of Bolagsverket's open data could not be read.",
                check=degradation.CHECK_SOURCE_READ,
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
        if row is not None:
            declare_snapshot(meta)
            bundle = self._bundle(
                org_number, legal_name,
                company=company_from_index(row), tier="index", cut=meta.get("cut"),
            )
            validate_raw("bolagsverket", BVBundle, bundle)
            return bundle

        not_in_index = self._bundle(
            org_number, legal_name,
            not_found=True, coverage_note=COVERAGE_NOT_IN_INDEX, cut=meta.get("cut"),
        )
        has_cached = self._cache.get_payload(f"{_CACHE_NS}/org/{org_number}") is not None
        if not has_cached and not self._api_configured():
            if not meta:
                return self._bundle(org_number, legal_name, is_stub=True)
            # The index is the only read, and it answered: the note card says
            # which snapshot does not hold the number.
            declare_snapshot(meta)
            return not_in_index
        try:
            company = await self._from_api(org_number)
        except Exception as exc:
            if not meta:
                raise
            # The index answered; what is missing is the second read.
            _LOG.warning("bolagsverket: API read failed: %s", describe_exception(exc))
            degradation.record(
                self.id,
                "The number is not in the index of Bolagsverket's open data, and "
                "its API, which may hold a newer record, did not answer.",
                check=degradation.CHECK_SOURCE_READ,
                reason=degradation.reason_for_failure(describe_exception(exc)),
            )
            # The client recorded a live read when it was made. The card's
            # sentence comes from the index, so the index's date must win.
            declare_snapshot(meta)
            return not_in_index
        if not company and meta:
            # The API answered: its own read (live, or the cached answer's
            # date) is the card's date.
            return {**not_in_index, "tier": "api", "coverage_note": COVERAGE_API_NO_RECORD}
        bundle = self._bundle(org_number, legal_name, company=company, tier="api")
        validate_raw("bolagsverket", BVBundle, bundle)
        return bundle
