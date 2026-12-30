"""How many live companies have the same registered address (the shared-address
ticket, 30 Dec 2026): a fact on the register card from :data:`CARD_FROM`
companies up, and the context signal ``SHARED_ADDRESS`` from
:data:`SIGNAL_FROM` up.

Where the numbers come from
---------------------------
From **bulk register files only**, once a month. ``scripts/build_address_counts.py``
counts live companies per address in nine registers and writes
``address_counts.sqlite``: for each address with ten or more companies, a hash
of the register and the address, and the number. It holds no address, name or
company number. A check normalises the subject's own registered address, from
the record its source already returned, and looks one number up. OpenCheck
never runs a check per company to collect addresses (Stephen, 30 Dec 2026).

:func:`address_keys` is used by both sides. A key built differently in the
builder and in the lookup would silently match nothing, so both go through it.

What a count means
------------------
* **At least.** Registers hold one building under many spellings (one Dublin
  building had 132), so a count is a minimum and is always said as one.
* **Silence is not an answer.** No count for the register, no usable address,
  or fewer than ten companies: nothing is said. OpenCheck never says that an
  address is not shared.
* **Context, never a finding.** Shell plc and Tesco PLC share theirs with
  about a hundred companies. The usual causes are formation agents, fund
  administrators, serviced offices and group head offices.

Decisions (Stephen, 30 Dec 2026): the signal at 100, the card from 10.
"""

from __future__ import annotations

import hashlib
import logging
import re
import sqlite3
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import get_settings
from .default_address import is_default_address
from .sources.index_conn import PerThreadConnections
from .ui_dates import ui_date

logger = logging.getLogger(__name__)

#: ``meta.schema_version`` the reader accepts. Bump it with any change to a key
#: function: an old file read with new keys would match nothing.
SCHEMA_VERSION = "1"

CARD_FROM = 10
SIGNAL_FROM = 100

#: FATF and the Egmont Group, Concealment of Beneficial Ownership, Annex E.
INDICATOR_URL = (
    "https://egmontgroup.org/wp-content/uploads/2021/10/"
    "FATF-Egmont-Concealment-beneficial-ownership-annex-E.pdf"
)


# ---------------------------------------------------------------------------
# Normalising
# ---------------------------------------------------------------------------


def _words(value: Any) -> str:
    """Upper case, accents off, everything but letters and digits a space."""
    text = unicodedata.normalize("NFKD", str(value or "")).upper()
    text = "".join(c for c in text if not unicodedata.combining(c))
    return " ".join(re.sub(r"[\W_]+", " ", text).split())


def _tight(value: Any) -> str:
    return _words(value).replace(" ", "")


#: A unit inside a building: set aside, so every suite counts to its building.
_UNIT = re.compile(
    r"\b(?:UNIT|SUITE|STE|OFFICE|FLAT|ROOM|RM|FLOOR|FL|APARTMENT|APT|LEVEL|DESK|BUREAU)\b"
    r"\.?\s*(?:NO\.?\s*)?#?\s*[A-Z]?\d[\w./-]*",
    re.IGNORECASE,
)
_NUMBER = re.compile(r"\b(\d+[A-Z]?)\b")


def _building_number(text: str) -> str | None:
    found = _NUMBER.search(_words(_UNIT.sub(" ", text)))
    return found.group(1) if found else None


# ---------------------------------------------------------------------------
# One key function per register
# ---------------------------------------------------------------------------


def _uk(f: dict[str, Any]) -> list[str]:
    """Postcode and building number; the first address line where the building
    has a name and no number."""
    postcode = _tight(f.get("postal_code"))
    if not re.fullmatch(r"[A-Z]{1,2}\d[A-Z\d]?\d[A-Z]{2}", postcode) or is_default_address(f):
        return []
    lines = " ".join(str(f.get(k) or "") for k in ("address_line_1", "address_line_2"))
    where = _building_number(lines) or _tight(f.get("address_line_1"))
    if not where and f.get("po_box"):
        where = f"BOX{_tight(f['po_box'])}"
    return [f"{postcode}|{where}"] if where else []


_IE_SHORT = {"ROAD": "RD", "STREET": "ST", "AVENUE": "AVE", "LIMITED": "LTD", "FLOOR": "FL"}
_IE_DROP = frozenset({"CO", "COUNTY", "IRELAND"})
_EIRCODE = re.compile(r"[A-Z]\d[\dW][A-Z\d]{4}")


def eircode(value: Any) -> str | None:
    code = _tight(value)
    return code if _EIRCODE.fullmatch(code) else None


def _ireland(f: dict[str, Any]) -> list[str]:
    """The Eircode, then the address's own words in any order. The builder
    counts a spelling without an Eircode at the Eircode its twins carry, and
    drops one that names no building number and has no such twin."""
    keys = []
    code = eircode(f.get("eircode"))
    if code:
        keys.append(f"EIR|{code}")
    text = _words(" ".join(str(f.get(f"company_address_{n}") or "") for n in range(1, 5)))
    words = sorted({_IE_SHORT.get(w, w) for w in text.split()} - _IE_DROP)
    if words:
        keys.append("W|" + " ".join(words))
    return keys


def irish_words_name_a_building(key: str, f: dict[str, Any]) -> bool:
    """Whether the words hold a number that is not a Dublin postal district."""
    text = _words(" ".join(str(f.get(f"company_address_{n}") or "") for n in range(1, 5)))
    return bool(re.search(r"\d", re.sub(r"\bDUBLIN \d+W?\b", " ", text)))


def _belgium(f: dict[str, Any]) -> list[str]:
    parts = [_tight(f.get(k)) for k in ("zipcode", "street", "house")]
    return ["|".join(parts)] if all(parts) else []


def _sweden(f: dict[str, Any]) -> list[str]:
    postcode, street = _tight(f.get("postcode")), _tight(f.get("street"))
    return [f"{postcode}|{street}"] if postcode and re.search(r"\d", street) else []


def _canada(f: dict[str, Any]) -> list[str]:
    postcode = _tight(f.get("postal_code"))
    street = str(f.get("street") or "")
    # "200-1055 West Hastings Street" is suite 200 of number 1055.
    street = re.sub(r"^\s*#?\w*\d\w*\s*-\s*(?=\d)", "", street)
    number = _building_number(street)
    return [f"{postcode}|{number}"] if postcode and number else []


def _cyprus(f: dict[str, Any]) -> list[str]:
    street, place = _tight(f.get("street")), _tight(f.get("territory"))
    return [f"{street}|{place}"] if place and re.search(r"\d", street) else []


def _israel(f: dict[str, Any]) -> list[str]:
    parts = [_tight(f.get(k)) for k in ("city", "street", "house")]
    return ["|".join(parts)] if all(parts) and re.search(r"\d", parts[2]) else []


def _lithuania(f: dict[str, Any]) -> list[str]:
    text = re.sub(r",?\s*LT-\d+.*$", "", str(f.get("address") or ""))
    text = re.sub(r"(?<=\d)([A-Za-z]?)-\d+[A-Za-z]?\s*$", r"\1", text.strip())
    key = _tight(text)
    return [key] if re.search(r"\d", key) else []


def _slovenia(f: dict[str, Any]) -> list[str]:
    parts = [_tight(f.get("settlement")), _tight(f.get("street")), _tight(f.get("house")).lstrip("0")]
    if not (parts[0] and parts[2]):
        return []
    return ["|".join([*parts, _tight(f.get("house_suffix"))])]


# ---------------------------------------------------------------------------
# Reading the subject's address off its register bundle
# ---------------------------------------------------------------------------


def _bundle_uk(raw: dict[str, Any]) -> dict[str, Any] | None:
    profile = raw.get("profile") or {}
    return profile.get("registered_office_address") if profile.get("company_status") == "active" else None


def _bundle_ireland(raw: dict[str, Any]) -> dict[str, Any] | None:
    company = raw.get("company") or {}
    return company if str(company.get("company_status") or "").strip() == "Normal" else None


def _bundle_belgium(raw: dict[str, Any]) -> dict[str, Any] | None:
    live = (
        raw.get("status") == "AC"
        and raw.get("juridical_situation_code") == "000"
        and str(raw.get("enterprise_type_code")) == "2"
    )
    return raw.get("registered_office") if live else None


def _bundle_sweden(raw: dict[str, Any]) -> dict[str, Any] | None:
    company = raw.get("company") or {}
    if not company or company.get("avregistreradOrganisation"):
        return None
    address = (company.get("postadressOrganisation") or {}).get("postadress") or {}
    return {"street": address.get("utdelningsadress"), "postcode": address.get("postnummer")}


def _bundle_canada(raw: dict[str, Any]) -> dict[str, Any] | None:
    row = raw.get("index") or {}
    return row if str(row.get("status") or "").startswith("Active") else None


def _bundle_live_class(raw: dict[str, Any]) -> dict[str, Any] | None:
    return raw.get("address") if raw.get("status_class") == "live" else None


def _bundle_cyprus(raw: dict[str, Any]) -> dict[str, Any] | None:
    return _bundle_live_class(raw) if raw.get("type_code") == "C" else None


def _bundle_lithuania(raw: dict[str, Any]) -> dict[str, Any] | None:
    return None if raw.get("deregistered") else {"address": raw.get("address")}


def _bundle_slovenia(raw: dict[str, Any]) -> dict[str, Any] | None:
    return raw.get("address") if raw.get("legal_person") else None


@dataclass(frozen=True)
class Register:
    """One register: how its addresses compare, and what they are called."""

    words: str
    keys: Callable[[dict[str, Any]], list[str]]
    from_bundle: Callable[[dict[str, Any]], dict[str, Any] | None]
    compared_on: str
    address_words: str = "registered address"


REGISTERS: dict[str, Register] = {
    "cro": Register("Irish", _ireland, _bundle_ireland, "Eircode, or the address as written"),
    "companies_house": Register("UK", _uk, _bundle_uk, "postcode and building number"),
    "bce_belgium": Register("Belgian", _belgium, _bundle_belgium, "postcode, street and number"),
    "bolagsverket": Register(
        "Swedish", _sweden, _bundle_sweden, "postcode and street or box", "postal address"
    ),
    "corporations_canada": Register(
        "Canadian federal", _canada, _bundle_canada, "postal code and building number"
    ),
    "cyprus_drcor": Register("Cypriot", _cyprus, _bundle_cyprus, "street, number and place"),
    "ica_israel": Register("Israeli", _israel, _bundle_live_class, "town, street and number"),
    "jar_lithuania": Register(
        "Lithuanian", _lithuania, _bundle_lithuania, "address without the flat number"
    ),
    "si_prs": Register("Slovenian", _slovenia, _bundle_slovenia, "place, street and number"),
}


def address_keys(source_id: str, fields: dict[str, Any]) -> list[str]:
    """The address's keys in the order to try, or ``[]`` when it names no place."""
    return REGISTERS[source_id].keys(fields)


def key_hash(source_id: str, key: str) -> bytes:
    return hashlib.sha256(f"{source_id}|{key}".encode()).digest()[:8]


# ---------------------------------------------------------------------------
# The counts file
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``ADDRESS_COUNTS_DB_FILE`` or the data-root default."""
    from .cache import data_root

    configured = get_settings().address_counts_db_file
    return Path(configured) if configured else data_root() / "address_counts.sqlite"


_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != SCHEMA_VERSION:
        logger.warning("address counts: %s has an unexpected schema; ignoring", path)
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
        conn.close()


def warm_index() -> dict[str, Any]:
    """Download the counts at boot when absent; replace them when the release
    asset changed. Never raises: without them nothing is said about addresses."""
    from .entity_pages import ASSET_STAMP_KEY, asset_check, download_db, read_meta, record_asset_stamp

    path = db_path()
    url = get_settings().address_counts_db_url
    if not url:
        return {"address_counts": f"{'present' if path.exists() else 'absent'}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        outcome = "downloaded"
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"address_counts": f"already present: {path}"}
            outcome = "replaced"
        size, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"address_counts": f"{outcome}: {path} ({size} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no counts is a state, not a crash
        logger.warning("address counts: check/download failed: %s", exc)
        return {"address_counts": f"failed: {exc}"}


# ---------------------------------------------------------------------------
# One company
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SharedAddress:
    source_id: str
    companies: int
    cut: str


def for_bundle(source_id: str, raw: Any) -> SharedAddress | None:
    """The count for the subject's own registered address, from
    :data:`CARD_FROM` up; ``None`` in every other case."""
    register = REGISTERS.get(source_id)
    if register is None or not isinstance(raw, dict) or raw.get("is_stub"):
        return None
    fields = register.from_bundle(raw)
    keys = register.keys(fields) if isinstance(fields, dict) else []
    if not keys:
        return None
    try:
        conn = _shared_conn()
        if conn is None:
            return None
        cut = conn.execute("SELECT cut FROM register WHERE source_id = ?", (source_id,)).fetchone()
        for key in keys:
            row = conn.execute(
                "SELECT companies FROM address WHERE hash = ?", (key_hash(source_id, key),)
            ).fetchone()
            if row and cut and row[0] >= CARD_FROM:
                return SharedAddress(source_id, row[0], cut[0])
    except sqlite3.Error as exc:
        logger.warning("address counts: could not be read (%s)", type(exc).__name__)
    return None


def card_sentence(source_id: str, raw: Any) -> str | None:
    """What the register card adds after its own sentence."""
    shared = for_bundle(source_id, raw)
    if shared is None:
        return None
    words = REGISTERS[source_id].address_words
    return f"At least {shared.companies:,} live companies have this {words}."


def facts(source_id: str, raw: dict[str, Any]) -> tuple[str, dict[str, Any]] | None:
    """``(summary, evidence)`` for the signal, or ``None`` below the threshold."""
    shared = for_bundle(source_id, raw)
    if shared is None or shared.companies < SIGNAL_FROM:
        return None
    register = REGISTERS[source_id]
    summary = (
        f"At least {shared.companies:,} live companies on the {register.words} register have the "
        f"same {register.address_words} as this company (register file of {ui_date(shared.cut)}). "
        "Formation agents, fund administrators, serviced offices and group head offices "
        "often cause this."
    )
    return summary, {
        "companies": shared.companies,
        "register_file_date": shared.cut,
        "compared_on": register.compared_on,
        "indicator_url": INDICATOR_URL,
    }
