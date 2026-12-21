"""Canada — FINTRAC's Money Services Business (MSB) registry.

An **index-tier** context source. A business that offers money services in
Canada — foreign exchange, money transferring, virtual currency dealing,
cheque cashing, money orders, armoured cars, crowdfunding platforms, payment
service providers — must register with FINTRAC, Canada's financial
intelligence unit, under the Proceeds of Crime (Money Laundering) and
Terrorist Financing Act. FINTRAC publishes the whole registry, every
registration it has granted and what became of it, on open.canada.ca
("Money services business registry", package
``8beacccf-3b54-4d12-9cf7-24e2ada90a83``, Open Government Licence - Canada)
as one keyless XLSX, listed as updated daily.

The lookup reads a SQLite index downloaded at boot from the
``fintrac-msb-index`` release asset (``FINTRAC_MSB_DB_URL``) and replaced when
the asset changes. ``scripts/build_fintrac_msb_index.py`` builds it, weekly,
in ``.github/workflows/refresh-fintrac-msb-index.yml``.

The file, measured on 21 Dec 2026
---------------------------------
* 9,471 registrations: Registered 4,739, Expired 2,661, Ceased 1,662,
  Revoked 409. 546 are foreign MSBs (no place of business in Canada).
* Each row names the business (legal and operating names in one cell), its
  address and website, the services, the status, the MSB registration number
  (``M08992367``; ``C…`` and ``N…`` numbers since 2025), the dates of first
  approval, expiry, cessation and revocation, and — for a corporation — the
  **jurisdiction of incorporation and the incorporation number**.
* Jurisdiction: federal 2,428, a province or territory 5,681, outside Canada
  741, blank 576 (sole proprietorships and partnerships carry none). Federal
  numbers are written with the check digit after a hyphen (``370501-3``),
  British Columbia's with the ``BC`` prefix (``BC0811357``).

How a lookup reaches it
-----------------------
**By jurisdiction and incorporation number only** — never by name (the
FINTRAC MSB ticket, 21 Dec 2026). The province matters: two provinces can
issue the same number. So a registration is indexed under the GLEIF
registration authority of its jurisdiction and its number, and:

* a federal corporation through ``ca_corp_id`` (RA000072, Corporations
  Canada's deriver);
* a Québec company through ``ca_qc_neq`` (RA000081, the REQ's deriver);
* any other province or territory through ``ca_prov_reg``, which the
  lookup derives (``provincial_key``) from the province's own registration
  authority (RA000073–RA000085): ``CA-BC:811357`` — the ISO 3166-2 code, a colon and
  the number as compared (letters and digits only, British Columbia's ``BC``
  prefix and leading zeros removed).

A registration outside Canada, or with no jurisdiction, is not indexed (it
could be reached only by name), and so no sole proprietor is either: a row
without an incorporation number never reaches the index. Measured on
21 Dec 2026: 323 ISSUED Canadian LEIs reach a registration, 8 of them one
FINTRAC revoked.

What is said
------------
The card is context: the business's registrations, their status and dates,
the services, and — when no legal name FINTRAC holds agrees with GLEIF's —
that the names differ (the link is the number; a numbered company renamed is
the usual case). A **revoked** registration is a supervisor's enforcement
action that the registry does not grade or explain, so it raises the
``REGULATORY_ACTION`` context signal (``risk._fintrac_revocation_signals``),
never a risk finding. Expired and ceased registrations are the business's
own lapse or choice and raise nothing.
"""

from __future__ import annotations

import logging
import os
import re
import sqlite3
import time
from collections.abc import Iterable, Iterator
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from .. import degradation, provenance
from ..config import get_settings
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .index_conn import PerThreadConnections
from .schemas import validate_raw
from .schemas.fintrac_msb import FintracMsbBundle

logger = logging.getLogger(__name__)

SOURCE_ID = "fintrac_msb"
#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

DATASET_ID = "8beacccf-3b54-4d12-9cf7-24e2ada90a83"
DATASET_URL = f"https://open.canada.ca/data/en/dataset/{DATASET_ID}"
XLSX_URL = "https://fintrac-canafe.canada.ca/msb-esm/reg-eng.xlsx"
#: FINTRAC's own search of the registry (where a reader checks one entry).
SEARCH_URL = "https://fintrac-canafe.canada.ca/msb-esm/public/msb-search/search-by-name/"
LICENCE = "OGL-Canada-2.0"
AUTHORITY = "FINTRAC (Financial Transactions and Reports Analysis Centre of Canada)"

#: GLEIF's registration authority for each Canadian jurisdiction FINTRAC
#: names, with its ISO 3166-2 code (GLEIF RA list, read 21 Dec 2026).
FEDERAL_RA = "RA000072"
QUEBEC_RA = "RA000081"
PROVINCES: dict[str, tuple[str, str]] = {
    "alberta": ("RA000073", "CA-AB"),
    "british columbia": ("RA000074", "CA-BC"),
    "manitoba": ("RA000075", "CA-MB"),
    "new brunswick": ("RA000076", "CA-NB"),
    "newfoundland and labrador": ("RA000077", "CA-NL"),
    "newfoundland": ("RA000077", "CA-NL"),
    "nova scotia": ("RA000078", "CA-NS"),
    "ontario": ("RA000079", "CA-ON"),
    "prince edward island": ("RA000080", "CA-PE"),
    "quebec": (QUEBEC_RA, "CA-QC"),
    "québec": (QUEBEC_RA, "CA-QC"),
    "saskatchewan": ("RA000082", "CA-SK"),
    "northwest territories": ("RA000083", "CA-NT"),
    "nunavut": ("RA000084", "CA-NU"),
    "yukon": ("RA000085", "CA-YT"),
}
#: ISO 3166-2 code → GLEIF RA, for the provinces ``ca_prov_reg`` covers
#: (Québec and the federal register have derivers of their own).
PROVINCIAL_RAS: dict[str, str] = {
    sub: ra for ra, sub in PROVINCES.values() if ra != QUEBEC_RA
}
#: What a jurisdiction reads as on the card.
JURISDICTION_NAMES: dict[str, str] = {
    FEDERAL_RA: "Canada (federal)",
    "RA000073": "Alberta",
    "RA000074": "British Columbia",
    "RA000075": "Manitoba",
    "RA000076": "New Brunswick",
    "RA000077": "Newfoundland and Labrador",
    "RA000078": "Nova Scotia",
    "RA000079": "Ontario",
    "RA000080": "Prince Edward Island",
    QUEBEC_RA: "Québec",
    "RA000082": "Saskatchewan",
    "RA000083": "Northwest Territories",
    "RA000084": "Nunavut",
    "RA000085": "Yukon",
}

STATUSES = ("Registered", "Revoked", "Ceased", "Expired")
REVOKED = "Revoked"

#: The columns the builder needs, by the file's header (whitespace and case
#: set aside; FINTRAC writes "Jurisdication").
COLUMNS = {
    "names": "organization names (legal and operating)",
    "website": "website",
    "services": "services offered",
    "status": "msb registration status",
    "registration": "msb registration number",
    "initial": "date initial msb registration approval",
    "expiry": "msb registration expiry date",
    "ceased": "msb registration cessation date",
    "revoked": "msb registration revocation date",
    "jurisdiction": "jurisdication of incorporation",
    "number": "incorporation number",
    "incorporated": "incorporation date",
    "foreign": "foreign msb indicator",
}

COVERAGE_NOTE = (
    "FINTRAC's registry is matched to a company by its jurisdiction and "
    "incorporation number only. A registration that names no Canadian "
    "jurisdiction or number (a foreign MSB, a sole proprietorship or a "
    "partnership) is not matched, so a company with no entry here may still "
    "be registered under another name or as a foreign MSB."
)

#: Text cells are cut to this many characters.
TEXT_MAX = 200


# ---------------------------------------------------------------------------
# Parsing the file's cells
# ---------------------------------------------------------------------------


def clean_text(value: object, limit: int = TEXT_MAX) -> str:
    """A cell as text: Excel's ``_x000D_`` escapes and line breaks become
    spaces, runs of space collapse, the ends are trimmed."""
    text = str(value or "").replace("_x000D_", " ")
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit]


_NAMES_RE = re.compile(
    r"^\s*Legal Name:\s*(?P<legal>.*?)\s*,?\s*Operating Name:\s*(?P<operating>.*?)\s*$",
    re.S | re.I,
)


def split_names(value: object) -> tuple[str, str]:
    """``"Legal Name: X, \\nOperating Name: Y"`` → ``("X", "Y")``.

    A cell without the two labels is all legal name. The trailing comma the
    file puts after the legal name is dropped.
    """
    text = str(value or "").replace("_x000D_", " ")
    m = _NAMES_RE.match(text)
    if not m:
        return clean_text(text), ""
    legal = clean_text(m.group("legal")).rstrip(", ").strip()
    operating = clean_text(m.group("operating")).rstrip(", ").strip()
    return legal, operating


def jurisdiction_ra(value: object) -> str | None:
    """FINTRAC's jurisdiction cell → the GLEIF RA of that register, or None.

    ``"Federal (Canada)"`` → RA000072; ``"Provincial or territorial (Canada):
    Ontario"`` → RA000079 (case and spacing set aside). A cell naming two
    provinces, outside Canada or blank → None: such a registration is not
    reachable by number.
    """
    text = re.sub(r"\s+", " ", str(value or "")).strip().lower()
    if text == "federal (canada)":
        return FEDERAL_RA
    m = re.fullmatch(r"provincial or territorial \(canada\):\s*(.+)", text)
    if not m:
        return None
    found = PROVINCES.get(m.group(1).strip())
    return found[0] if found else None


def number_key(ra: str, value: object) -> str | None:
    """The incorporation number as compared: letters and digits only, upper
    case, British Columbia's ``BC`` prefix and leading zeros removed.

    ``("RA000072", "370501-3")`` → ``"3705013"`` (Corporations Canada's own
    spelling, ``normalise_corp_id``); ``("RA000074", "BC0811357")`` →
    ``"811357"``. None for an empty value. An Excel cell read as a float
    (``2138287.0``) is read as its integer.
    """
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = re.sub(r"[^0-9A-Za-z]", "", str(value)).upper()
    if ra == "RA000074" and text.startswith("BC"):
        text = text[2:]
    text = text.lstrip("0")
    return text or None


def normalise_prov_reg(subdivision: str, registered_as: str) -> str:
    """The ``ca_prov_reg`` deriver: ``CA-BC:811357`` from a provincial
    filing. Raises ``ValueError`` on an empty number (the source is then
    skipped for that lookup). Reads its own output back unchanged, so a
    ``/deepen`` re-fetch with the key works."""
    text = str(registered_as or "").strip()
    m = re.fullmatch(r"(CA-[A-Z]{2}):(.+)", text.upper())
    if m:
        subdivision, text = m.group(1), m.group(2)
    ra = PROVINCIAL_RAS.get(subdivision)
    if ra is None:
        raise ValueError(f"not a provincial register: {subdivision!r}")
    key = number_key(ra, text)
    if not key:
        raise ValueError(f"no registration number: {registered_as!r}")
    return f"{subdivision}:{key}"


#: GLEIF RA → ISO 3166-2 code, for :func:`provincial_key`.
_SUBDIVISION_BY_RA: dict[str, str] = {ra: sub for sub, ra in PROVINCIAL_RAS.items()}


def provincial_key(registered_at: str, registered_as: str) -> str | None:
    """The ``ca_prov_reg`` key for a GLEIF record filed under a province's or
    territory's register (RA000073–RA000085 but Québec), or None."""
    sub = _SUBDIVISION_BY_RA.get(str(registered_at or "").strip().upper())
    if sub is None:
        return None
    try:
        return normalise_prov_reg(sub, registered_as)
    except ValueError:
        return None


def parse_key(key: str) -> tuple[str, str] | None:
    """A dispatch key → ``(GLEIF RA, number key)``, or None.

    * ``CA-BC:811357`` (``ca_prov_reg``) → the province's RA.
    * ``CA-CORP:<n>`` (the REQ bridge's key for a federal corporation) and
      any other digits (``ca_corp_id``) → RA000072.
    * Ten digits (``ca_qc_neq``) → RA000081. A federal corporation number
      never has ten digits.
    * ``BN<9 digits>`` (a Business Number GLEIF filed under RA000072) → None:
      FINTRAC files the corporation number, not the BN.
    """
    text = str(key or "").strip().upper()
    if not text or text.startswith("BN"):
        return None
    m = re.fullmatch(r"(CA-[A-Z]{2}):(.+)", text)
    if m:
        ra = PROVINCIAL_RAS.get(m.group(1))
        n = number_key(ra, m.group(2)) if ra else None
        return (ra, n) if ra and n else None
    m = re.fullmatch(r"CA-CORP:(.+)", text)
    if m:
        n = number_key(FEDERAL_RA, m.group(1))
        return (FEDERAL_RA, n) if n else None
    digits = re.sub(r"\D", "", text)
    if len(digits) == 10:
        return QUEBEC_RA, digits.lstrip("0")
    n = number_key(FEDERAL_RA, digits)
    return (FEDERAL_RA, n) if n else None


def day(value: object) -> str | None:
    """A date cell → ``YYYY-MM-DD``, or None. A typed date is read as is; a
    text date FINTRAC wrote that is not a calendar day (``2029-04-31``) is
    dropped rather than guessed."""
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value or "").strip()[:10]
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        return None


def services(value: object) -> list[str]:
    """The services cell, split on commas, as FINTRAC words them."""
    return [s for s in (clean_text(p, 80) for p in str(value or "").split(",")) if s]


def is_foreign(value: object) -> bool:
    return str(value or "").strip().lower() == "yes"


# ---------------------------------------------------------------------------
# Building the index
# ---------------------------------------------------------------------------


class IndexBuildError(ValueError):
    """The file is not what the builder expects; nothing is written."""


def _header_map(header: Iterable[object]) -> dict[str, int]:
    seen = {re.sub(r"\s+", " ", str(h or "")).strip().lower(): i for i, h in enumerate(header)}
    out: dict[str, int] = {}
    missing = []
    for field, label in COLUMNS.items():
        if label in seen:
            out[field] = seen[label]
        else:
            missing.append(label)
    if missing:
        raise IndexBuildError(f"missing columns: {', '.join(missing)}")
    return out


def iter_rows(path: Path | str) -> Iterator[dict[str, Any]]:
    """The XLSX's rows as dicts of the fields in ``COLUMNS``."""
    import openpyxl

    wb = openpyxl.load_workbook(str(path), read_only=True, data_only=True)
    try:
        ws = wb.worksheets[0]
        rows = ws.iter_rows(values_only=True)
        header = next(rows, None)
        if header is None:
            raise IndexBuildError("the workbook is empty")
        cols = _header_map(header)
        for row in rows:
            if row is None or all(c is None for c in row):
                continue
            yield {f: (row[i] if i < len(row) else None) for f, i in cols.items()}
    finally:
        wb.close()


def build_index(
    rows: Iterable[dict[str, Any]],
    out_path: Path | str,
    *,
    source_meta: dict[str, str] | None = None,
    minimums: bool = True,
) -> dict[str, str]:
    """Build the SQLite index from the file's rows.

    Keeps a registration that names a Canadian jurisdiction OpenCheck can
    read and an incorporation number; counts the rest. Written beside
    ``out_path`` and renamed into place. Returns the ``meta`` table.
    """
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    counts = {k: 0 for k in ("rows", "rows_not_canadian", "rows_without_number", "rows_kept")}
    status_counts = {s: 0 for s in STATUSES}
    kept: list[tuple[Any, ...]] = []
    data_to = ""
    for row in rows:
        counts["rows"] += 1
        status = clean_text(row.get("status"), 20)
        if status in status_counts:
            status_counts[status] += 1
        ra = jurisdiction_ra(row.get("jurisdiction"))
        if ra is None:
            counts["rows_not_canadian"] += 1
            continue
        key = number_key(ra, row.get("number"))
        if not key:
            counts["rows_without_number"] += 1
            continue
        registration = clean_text(row.get("registration"), 20)
        if not registration:
            counts["rows_without_number"] += 1
            continue
        legal, operating = split_names(row.get("names"))
        dates = {f: day(row.get(f)) for f in ("initial", "expiry", "ceased", "revoked", "incorporated")}
        for f in ("initial", "ceased", "revoked"):
            if dates[f]:
                data_to = max(data_to, dates[f] or "")
        website = clean_text(row.get("website"), 120)
        if website.lower() in ("not available", "n/a", "none"):
            website = ""
        counts["rows_kept"] += 1
        kept.append((
            registration, ra, key, clean_text(row.get("number"), 40), legal, operating,
            website, "\n".join(services(row.get("services"))), status,
            dates["initial"], dates["expiry"], dates["ceased"], dates["revoked"],
            dates["incorporated"], 1 if is_foreign(row.get("foreign")) else 0,
        ))
    if minimums and (counts["rows"] < 5_000 or counts["rows_kept"] < 3_000):
        raise IndexBuildError(
            f"only {counts['rows']:,} rows, {counts['rows_kept']:,} matchable — not the file"
        )
    tmp = out_path.with_name(out_path.name + ".building")
    tmp.unlink(missing_ok=True)
    conn = sqlite3.connect(str(tmp))
    conn.executescript(_SCHEMA)
    conn.executemany(
        "INSERT OR REPLACE INTO registration VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", kept
    )
    meta = {
        "schema_version": INDEX_SCHEMA_VERSION,
        "built_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "build_seconds": f"{time.monotonic() - started:.1f}",
        "data_to": data_to,
        "registrations": str(conn.execute("SELECT COUNT(*) FROM registration").fetchone()[0]),
        **{k: str(v) for k, v in counts.items()},
        **{f"status_{k.lower()}": str(v) for k, v in status_counts.items()},
        **(source_meta or {}),
    }
    conn.executemany("INSERT INTO meta VALUES (?, ?)", list(meta.items()))
    conn.commit()
    conn.execute("VACUUM")
    conn.close()
    os.replace(tmp, out_path)
    logger.info("fintrac_msb: index built at %s: %s registrations", out_path, meta["registrations"])
    return meta


_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE registration (
    registration TEXT PRIMARY KEY,
    ra TEXT NOT NULL,
    number_key TEXT NOT NULL,
    number TEXT NOT NULL,
    legal_name TEXT NOT NULL,
    operating_name TEXT NOT NULL,
    website TEXT NOT NULL,
    services TEXT NOT NULL,
    status TEXT NOT NULL,
    initial TEXT,
    expiry TEXT,
    ceased TEXT,
    revoked TEXT,
    incorporated TEXT,
    foreign_msb INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX registration_by_number ON registration (ra, number_key);
"""


# ---------------------------------------------------------------------------
# Where the index lives, and getting it onto the host
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``FINTRAC_MSB_DB_FILE`` or the data-root default — one function, so
    the reader, the boot download and the sweep's ``requires_files`` agree."""
    from ..cache import data_root

    configured = get_settings().fintrac_msb_db_file
    return Path(configured) if configured else data_root() / "fintrac_msb.sqlite"


_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().fintrac_msb_db_file:
            logger.warning("fintrac_msb: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "fintrac_msb: index at %s has an unexpected schema (want %s); ignoring",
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
    """The day FINTRAC last changed the file (its ``Last-Modified``)."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime((meta.get("cut") or "")[:10], "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """An index read is a snapshot: the file's day is FINTRAC's clock,
    ``built_at`` is ours (Phase 314)."""
    meta = read_meta() if meta is None else meta
    cut = (meta.get("cut") or "")[:10]
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=(
            f"FINTRAC Money Services Business registry, file of {cut}"
            if cut else "FINTRAC Money Services Business registry"
        ),
    )


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed. Never raises — no index means the source is not announced."""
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
    url = get_settings().fintrac_msb_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {SOURCE_ID: f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {SOURCE_ID: f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {SOURCE_ID: f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("fintrac_msb: asset check/download failed: %s", exc)
        return {SOURCE_ID: f"failed: {exc}"}


# ---------------------------------------------------------------------------
# Reading one company
# ---------------------------------------------------------------------------

#: Registered first, then the most recent event.
_STATUS_ORDER = {s: i for i, s in enumerate(STATUSES)}


def registrations_for(ra: str, key: str) -> list[dict[str, Any]]:
    """Every registration filed under one jurisdiction and number, current
    first. Raises ``sqlite3.Error``."""
    conn = _shared_conn()
    if conn is None:
        return []
    out = []
    for r in conn.execute(
        "SELECT * FROM registration WHERE ra = ? AND number_key = ?", (ra, key)
    ):
        out.append({
            "registration": r["registration"],
            "status": r["status"],
            "legal_name": r["legal_name"],
            "operating_name": r["operating_name"],
            "website": r["website"],
            "services": [s for s in str(r["services"] or "").split("\n") if s],
            "initial": r["initial"],
            "expiry": r["expiry"],
            "ceased": r["ceased"],
            "revoked": r["revoked"],
            "incorporated": r["incorporated"],
            "incorporation_number": r["number"],
            "foreign_msb": bool(r["foreign_msb"]),
        })
    out.sort(key=lambda g: (
        _STATUS_ORDER.get(g["status"], 9),
        -int((g["revoked"] or g["ceased"] or g["initial"] or "0").replace("-", "") or 0),
        g["registration"],
    ))
    return out


def current_status(registrations: list[dict[str, Any]]) -> str:
    """One word for the company: Registered when any registration is,
    else the status of the most recent one."""
    if any(r["status"] == "Registered" for r in registrations):
        return "Registered"
    latest = max(
        registrations,
        key=lambda r: (r["revoked"] or r["ceased"] or r["expiry"] or r["initial"] or ""),
        default=None,
    )
    return str(latest["status"]) if latest else ""


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class FintracMsbAdapter(SourceAdapter):
    """FINTRAC's Money Services Business registry (index tier)."""

    id = SOURCE_ID
    supplies = frozenset({"identity"})

    #: ``ca_corp_id`` (Corporations Canada's deriver, RA000072),
    #: ``ca_qc_neq`` (the REQ's, RA000081) and ``ca_prov_reg``, which
    #: ``routers/lookup._build_derived`` builds with :func:`provincial_key`
    #: for the other provinces' and territories' authorities. Not a
    #: ``LookupDeriver``: a deriver makes its RA a register-hop scheme
    #: (``register_hops.hop_schemes``) and demands an org-id scheme for it,
    #: and FINTRAC is not those provinces' company register.
    lookup_dispatch_keys = ("ca_corp_id", "ca_qc_neq", "ca_prov_reg")
    #: The legal names FINTRAC holds are compared with GLEIF's, and the card
    #: says when none agrees (the link stays the number).
    lookup_pass_legal_name = True

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="FINTRAC Money Services Business registry (Canada)",
            homepage=DATASET_URL,
            description=(
                "Canada's registry of money services businesses — foreign "
                "exchange, money transfers, virtual currency, cheque cashing, "
                "money orders, crowdfunding and payment services — kept by "
                "FINTRAC, Canada's financial intelligence unit, read from a "
                "weekly index of the whole file: for a company, by its "
                "jurisdiction and incorporation number, each registration, its "
                "status (registered, expired, ceased or revoked), its dates "
                "and the services. No name matching, so a foreign MSB or a "
                "registration with no Canadian incorporation number has no "
                "card. A revocation is a supervisor's action the registry "
                "does not explain; it is stated as context, not a finding."
            ),
            license=LICENCE,
            attribution=(
                "Contains information licensed under the Open Government "
                "Licence – Canada: Money services business registry, Financial "
                "Transactions and Reports Analysis Centre of Canada (FINTRAC) "
                "(open.canada.ca); the date of the file read is on each statement."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=False,
            country=None,
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file (the JAR gate)."""
        return index_available()

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        # Reached by incorporation number only.
        return []

    def _stub(self, key: str, legal_name: str) -> dict[str, Any]:
        """Nothing to say: no index, an unreadable key, or no registration."""
        return {
            "source_id": self.id,
            "key": key,
            "name": legal_name or "",
            "legal_name": legal_name,
            "is_stub": True,
        }

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """Every registration filed under one company's jurisdiction and
        incorporation number."""
        if _shared_conn() is None:
            return self._stub(hit_id, legal_name)
        parsed = parse_key(hit_id)
        if parsed is None:
            return self._stub(hit_id, legal_name)
        ra, key = parsed
        try:
            regs = registrations_for(ra, key)
            meta = read_meta()
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The FINTRAC money services business index could not be read; "
                "this is not a confirmation that the company is not registered.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(hit_id, legal_name)
        if not regs:
            return self._stub(hit_id, legal_name)
        declare_snapshot(meta)
        from ..names import register_names_agree

        names = list(dict.fromkeys(r["legal_name"] for r in regs if r["legal_name"]))
        names_agree: bool | None = None
        if legal_name and names:
            names_agree = any(register_names_agree(n, legal_name) for n in names)
        revoked = [r for r in regs if r["status"] == REVOKED]
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "key": hit_id,
            "ra": ra,
            "number_key": key,
            "jurisdiction": JURISDICTION_NAMES.get(ra, ""),
            "incorporation_number": regs[0]["incorporation_number"],
            "name": names[0] if names else legal_name,
            "legal_name": legal_name,
            "names": names,
            "names_agree": names_agree,
            "status": current_status(regs),
            "registrations": regs,
            "revoked_count": len(revoked),
            "cut": (meta.get("cut") or "")[:10] or None,
            "link": DATASET_URL,
            "search_url": SEARCH_URL,
            "coverage_note": COVERAGE_NOTE,
            "is_stub": False,
        }
        validate_raw(self.id, FintracMsbBundle, bundle)
        return bundle
