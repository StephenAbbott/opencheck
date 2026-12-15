"""Dominican Republic — DGCP, the public procurement system and its supplier register.

The Dirección General de Contrataciones Públicas (DGCP) runs the Portal
Transaccional and the Registro de Proveedores del Estado (RPE), the register
every company must join to sell to the Dominican state. Its open-data API
answers two questions for OpenCheck: **which public contracts this company
won, from which buying units**, and **what the supplier register records
about its standing** (active, suspended, debarred). Contracts won and
register standing, never ownership: the DGCP publishes no shareholders,
directors or beneficial owners.

Measured on 9 Dec 2026 (Notion ticket "Dominican Republic / DGCP public
procurement API", decisions A–D):

The API
-------
``https://datosabiertos.dgcp.gob.do/api-dgcp/v1``, keyless, answers a
datacentre, ``x-ratelimit-limit: 60`` per 60 s. Every answer is wrapped:
``{code, hasError, payload: {content}, page, limit, totalResults, pages}``.

* ``/proveedores?numero_documento=<RNC>`` — the supplier record (RPE number,
  name, status, legal form, register number). No record is ``content: null``
  with HTTP 200 — an answer, not a failure.
* ``/contratos?rpe=<RPE>&limit=1000`` — the contracts the supplier won, back
  to 2016, one page for nearly every supplier (Claro: 124).
* **An error is HTTP 500 with ``hasError: true``**, and an unfiltered
  ``/proveedores`` with a large limit answers 500: always filter. A failure
  is a degradation, never "no record".

The join (decision B, name gate on every join)
----------------------------------------------
GLEIF's Dominican population files three kinds of number (231 LEIs, 144
ISSUED): an **RNC** (nine digits with a check digit, weights 7-9-8-6-5-4-3-2
mod 11, written ``1-01-00157-7``, ``101-00157-7`` or bare) under any DR
authority; a **Registro Mercantil number** (``136524SD``, the suffix the
chamber) under RA000175; and under RA000174 (ONAPI, the industrial-property
office) bare digits that are probably trade-name registrations. An RNC is
read live. A register number is resolved to the supplier's RNC through a
small index of the DGCP's bulk supplier file (``NUMERO_REGISTRO_MERCANTIL``;
the numbering is per chamber, 305 numbers name two suppliers). **Every join
is name-gated** against the supplier's name in the register: Banco Múltiple
Vimenca's ONAPI number names Constructora Balarias in the supplier file. 45
of 144 ISSUED DR LEIs (31%) are state suppliers.

The supplier register's actions (decision C)
--------------------------------------------
``/tablas/proveedores?inhabilitados=true&Type=csv`` lists **every
registration taken out of use**, the reason only in free text: suspensions,
cancellations at the supplier's request, the Art. 99 prohibitions regime,
duplicates — and 325 debarments (*inhabilitación*, each under a resolution
number). ``classify_action`` reads the text into one kind. Only a
**debarment** with a resolution number, not reinstated (its reinstatement
date absent or still ahead), on a supplier the register shows today as
``Inhabilitado``, raises ``DEBARMENT``; everything else is the card's status,
said as filed. The 2026 precautionary suspensions (resolutions
DGCP44-2026-003760 and -005194) suspend companies with "a possible corporate
link" to suppliers under investigation: possible links, never findings.

The index (decision D: ODbL)
----------------------------
Built weekly by ``.github/workflows/refresh-dgcp-dominican-index.yml``
(``scripts/build_dgcp_dominican_index.py``) and published as the
``dgcp-dominican-index`` release asset under ODbL (a Derivative Database of
the DGCP's). **Legal persons only**, and only the RPE number, the RNC, the
register-number key and the register's actions in classified form — no
name, no contact, no free text: a natural person's cédula and every contact
person stay out. Names come live from the API. Without the index the RNC
route still works; the register-number route and the actions do not, and
the card says the actions were not read (a ``source_read`` degradation).

Personal data
-------------
A natural person (``Persona Física``/``Persona Natural``) is never read. A
supplier record's contact person, phones and e-mails are dropped where it is
read (``reduce_supplier``, an allowlist).

Licence: ODbL 1.0 (datos.gob.do lists the dataset as ``odc-odbl``; the OCP
Data Registry gives ODbL for publication 22).
"""

from __future__ import annotations

import asyncio
import csv
import logging
import os
import re
import sqlite3
import time
import weakref
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import httpx

from .. import degradation, names, provenance
from ..cache import Cache
from ..config import get_settings
from ..http import build_client
from ..outbound_rate import TokenBucket
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.dgcp_dominican import DgcpDominicanBundle

logger = logging.getLogger(__name__)

_CACHE_NS = "dgcp_dominican"
_CACHE_MAX_AGE_DAYS = 1.0

API_BASE = "https://datosabiertos.dgcp.gob.do/api-dgcp/v1"
SUPPLIERS_URL = f"{API_BASE}/proveedores"
CONTRACTS_URL = f"{API_BASE}/contratos"
SUPPLIER_FILE_URL = f"{API_BASE}/tablas/proveedores?Type=csv"
ACTIONS_FILE_URL = f"{API_BASE}/tablas/proveedores?inhabilitados=true&Type=csv"
HOMEPAGE = "https://datosabiertos.dgcp.gob.do/api-dgcp/docs/index.html"
PORTAL_URL = "https://comunidad.comprasdominicana.gob.do/"
LICENSE_ID = "ODbL-1.0"
AUTHORITY = "Dirección General de Contrataciones Públicas (DGCP)"

#: Every Dominican registration authority a DR company's LEI is filed under
#: (GLEIF, 9 Dec 2026): ONAPI, the Santo Domingo chamber's Registro
#: Mercantil, the RNC register, the Superintendencia de Bancos and RA000863.
#: An RNC is accepted under any of them; a register number is looked up in
#: the index and name-gated whichever filed it.
DO_RA_CODES: frozenset[str] = frozenset(
    {"RA000174", "RA000175", "RA001058", "RA000863", "RA000865"}
)

#: The Dominican Republic is UTC−4 all year (no daylight saving).
DR_TZ = timezone(timedelta(hours=-4))

#: Bumped whenever the index tables change shape.
INDEX_SCHEMA_VERSION = "1"

PAGE_LIMIT = 1000
#: Contract pages one read may spend; past it the read says it stopped.
MAX_PAGES = 5
#: Register numbers that name more than this many suppliers are not read.
MAX_CANDIDATES = 4
TOP_BUYERS = 5
LATEST_KEPT = 8
LARGEST_KEPT = 4
DESCRIPTION_CHARS = 160
_TIMEOUT_S = 20.0
#: 60 a minute is the published limit, shared by every caller; pace under it.
_RATE_PER_MINUTE = 50.0
_CONCURRENCY = 2

#: One bucket per running event loop (the ny_dos rule).
_BUCKETS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, TokenBucket]" = (
    weakref.WeakKeyDictionary()
)


def _bucket() -> TokenBucket:
    loop = asyncio.get_running_loop()
    bucket = _BUCKETS.get(loop)
    if bucket is None:
        bucket = TokenBucket(_RATE_PER_MINUTE, capacity=_CONCURRENCY, name="dgcp_dominican")
        _BUCKETS[loop] = bucket
    return bucket


# ---------------------------------------------------------------------------
# Identifiers
# ---------------------------------------------------------------------------

_RNC_WEIGHTS = (7, 9, 8, 6, 5, 4, 3, 2)


def rnc_valid(rnc: str) -> bool:
    """Nine digits, not all the same, and the DGII check digit right."""
    if not re.fullmatch(r"\d{9}", rnc or "") or len(set(rnc)) == 1:
        return False
    rest = sum(int(d) * w for d, w in zip(rnc[:8], _RNC_WEIGHTS)) % 11
    check = 2 if rest == 0 else 1 if rest == 1 else 11 - rest
    return int(rnc[8]) == check


def normalise_rnc(value: Any) -> str:
    """``1-01-00157-7`` / ``101-00157-7`` / ``101001577`` → ``101001577``;
    '' when not a valid RNC."""
    digits = re.sub(r"\D", "", str(value or ""))
    return digits if rnc_valid(digits) else ""


def format_rnc(rnc: str) -> str:
    """``101001577`` → ``1-01-00157-7``, the DGII's printed form."""
    return f"{rnc[0]}-{rnc[1:3]}-{rnc[3:8]}-{rnc[8]}" if len(rnc) == 9 else rnc


def register_key(value: Any) -> str:
    """A Registro Mercantil number's comparable form: upper case, without
    spaces, hyphens, dots or commas. ``136524 SD`` → ``136524SD``."""
    key = re.sub(r"[\s.,\-/]", "", str(value or "")).upper()
    if key in ("", "NA", "N/A", "NO", "0"):
        return ""
    return key


def register_keys(value: Any) -> list[str]:
    """The keys a GLEIF register number is looked up under: itself, and for a
    bare number the Santo Domingo chamber's (``+ "SD"``), the chamber most
    Dominican companies are registered at."""
    key = register_key(value)
    if not key:
        return []
    return [key, f"{key}SD"] if key.isdigit() else [key]


def candidate_route(registered_at: str, registered_as: str) -> tuple[str, str] | None:
    """``("rnc", rnc)`` or ``("register_number", raw)`` for a Dominican
    filing; None for any other."""
    if registered_at not in DO_RA_CODES:
        return None
    rnc = normalise_rnc(registered_as)
    if rnc:
        return ("rnc", rnc)
    if register_key(registered_as):
        return ("register_number", str(registered_as).strip())
    return None


# ---------------------------------------------------------------------------
# The register's actions (the inhabilitados table)
# ---------------------------------------------------------------------------

#: What each kind of action is called on the card. Classified by
#: ``classify_action`` from the register's free text.
ACTION_WORDS: dict[str, str] = {
    "debarment": "debarred (inhabilitación)",
    "suspension": "suspended",
    "prohibition": "under the Art. 99 prohibitions regime",
    "cancelled_at_request": "cancelled at the supplier's request",
    "cancellation": "registration cancelled",
    "breach": "action for breach of contract",
    "duplicate": "duplicate registration cancelled",
    "other": "registration taken out of use (reason not classified)",
}

#: The grounds of a debarment, read from its text.
GROUNDS_WORDS: dict[str, str] = {
    "false_documents": "false or altered documents",
    "breach": "breach of contract",
    "withdrawal": "withdrawing without justification",
    "other": "",
}


def _fold(text: str) -> str:
    import unicodedata

    decomposed = unicodedata.normalize("NFKD", text.lower())
    return "".join(c for c in decomposed if not unicodedata.combining(c))


def classify_action(reason: Any) -> str:
    """The kind of a row of the inhabilitados table, from its free text.

    Order matters: a request is a request whatever word follows, and a
    suspension under "el régimen de inhabilidades" is a suspension (the word
    is *inhabilid-*, not *inhabilit-*).
    """
    text = _fold(str(reason or ""))
    if "solicitud del proveedor" in text or "requerimiento del proveedor" in text or "solicita" in text:
        return "cancelled_at_request"
    if "duplicidad" in text or "duplicad" in text:
        return "duplicate"
    if "no se encuentra dentro del regimen" in text:
        return "other"
    if "inhabilit" in text:
        return "debarment"
    if "suspen" in text:
        return "suspension"
    if "regimen de prohibiciones" in text or "articulo 99" in text or "art. 99" in text:
        return "prohibition"
    if "incumplimiento" in text:
        return "breach"
    if "cancela" in text:
        return "cancellation"
    return "other"


def debarment_grounds(reason: Any) -> str:
    text = _fold(str(reason or ""))
    if "falso" in text or "adulterad" in text or "falsa" in text:
        return "false_documents"
    if "renunci" in text:
        return "withdrawal"
    if "incumplimiento" in text:
        return "breach"
    return "other"


def _iso_day(value: Any) -> str | None:
    text = str(value or "").strip()
    return text[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", text) else None


def _local_day(value: Any) -> str | None:
    """An API timestamp (UTC, ``2026-07-28T21:13:17.02Z``) → the day in the
    Dominican Republic. A plain date is returned as it is."""
    text = str(value or "").strip()
    if not re.match(r"^\d{4}-\d{2}-\d{2}", text):
        return None
    if len(text) <= 10:
        return text[:10]
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text[:10]
    if moment.tzinfo is None:
        return text[:10]
    return moment.astimezone(DR_TZ).date().isoformat()


def action_row(row: dict[str, Any]) -> dict[str, Any]:
    """One inhabilitados row → the classified fields the index keeps. The
    free text is read here and never stored."""
    reason = row.get("MOTIVO_INHABILITACION")
    kind = classify_action(reason)
    folded = _fold(str(reason or ""))
    resolution = " ".join(str(row.get("OFICIO_INHABILITACION") or "").split())[:60]
    return {
        "kind": kind,
        "recorded": _iso_day(row.get("FECHA")),
        "start": _iso_day(row.get("FECHA_INHABILITACION")),
        "until": _iso_day(row.get("FECHA_HABILITACION")),
        "resolution": resolution or None,
        "grounds": debarment_grounds(reason) if kind == "debarment" else None,
        "permanent": kind == "debarment" and "permanente" in folded,
    }


def action_current(action: dict[str, Any], today: str) -> bool:
    """A debarment with a resolution number that has not been reinstated:
    the reinstatement date is absent or still ahead."""
    if action.get("kind") != "debarment" or not action.get("resolution"):
        return False
    until = action.get("until")
    return not until or until > today


# ---------------------------------------------------------------------------
# Index build
# ---------------------------------------------------------------------------


class IndexBuildError(RuntimeError):
    """The files are not what the index builder understands."""


_LEGAL_PERSON = "persona juridica"

#: Columns the builder needs in each file; a changed header stops the build.
SUPPLIER_COLUMNS = ("RPE", "NUMERO_DOCUMENTO", "TIPO_PERSONA", "NUMERO_REGISTRO_MERCANTIL")
ACTION_COLUMNS = (
    "RPE", "MOTIVO_INHABILITACION", "FECHA", "FECHA_INHABILITACION",
    "FECHA_HABILITACION", "OFICIO_INHABILITACION",
)
MIN_SUPPLIERS = 20_000


def _check_header(reader_fields: Iterable[str] | None, wanted: tuple[str, ...], what: str) -> None:
    fields = set(reader_fields or [])
    missing = [c for c in wanted if c not in fields]
    if missing:
        raise IndexBuildError(f"{what}: missing columns {', '.join(missing)}")


def build_index(
    suppliers_csv: str | Path,
    actions_csv: str | Path,
    out_path: str | Path,
    *,
    source_meta: dict[str, str] | None = None,
    min_suppliers: int = MIN_SUPPLIERS,
) -> dict[str, str]:
    """Build the SQLite index from the DGCP's two CSV files.

    Legal persons only; RPE, RNC, register key and classified actions only.
    Written beside ``out_path`` and renamed into place.
    """
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    counts = {k: 0 for k in (
        "supplier_rows", "legal_persons", "natural_persons_skipped", "with_rnc",
        "with_register_number", "action_rows", "actions_kept", "actions_not_legal_person",
    )}
    suppliers: dict[int, tuple[str, str]] = {}

    with open(suppliers_csv, encoding="utf-8-sig", newline="") as fh:
        csv.field_size_limit(10**9)
        reader = csv.DictReader(fh)
        _check_header(reader.fieldnames, SUPPLIER_COLUMNS, "supplier file")
        for row in reader:
            counts["supplier_rows"] += 1
            if _fold(row.get("TIPO_PERSONA") or "").strip() != _LEGAL_PERSON:
                counts["natural_persons_skipped"] += 1
                continue
            try:
                rpe = int(str(row.get("RPE") or "").strip())
            except ValueError:
                continue
            rnc = normalise_rnc(row.get("NUMERO_DOCUMENTO"))
            key = register_key(row.get("NUMERO_REGISTRO_MERCANTIL"))
            if not rnc and not key:
                continue
            counts["legal_persons"] += 1
            counts["with_rnc"] += bool(rnc)
            counts["with_register_number"] += bool(key)
            suppliers[rpe] = (rnc, key)
    if len(suppliers) < min_suppliers:
        raise IndexBuildError(
            f"supplier file: {len(suppliers)} legal persons, fewer than {min_suppliers}"
        )

    actions: list[tuple[Any, ...]] = []
    with open(actions_csv, encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        _check_header(reader.fieldnames, ACTION_COLUMNS, "inhabilitados file")
        for row in reader:
            counts["action_rows"] += 1
            try:
                rpe = int(str(row.get("RPE") or "").strip())
            except ValueError:
                continue
            if rpe not in suppliers:
                counts["actions_not_legal_person"] += 1
                continue
            a = action_row(row)
            counts["actions_kept"] += 1
            actions.append((
                rpe, a["kind"], a["recorded"], a["start"], a["until"], a["resolution"],
                a["grounds"], int(a["permanent"]),
            ))

    tmp = out_path.with_name(out_path.name + ".building")
    if tmp.exists():
        tmp.unlink()
    conn = sqlite3.connect(str(tmp))
    conn.executescript(_SCHEMA)
    conn.executemany(
        "INSERT INTO supplier VALUES (?,?,?)",
        [(rpe, rnc or None, key or None) for rpe, (rnc, key) in sorted(suppliers.items())],
    )
    conn.executemany("INSERT INTO action VALUES (?,?,?,?,?,?,?,?)", actions)
    data_to = max((a[2] or "" for a in actions), default="")
    meta = {
        "schema_version": INDEX_SCHEMA_VERSION,
        "built_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "build_seconds": f"{time.monotonic() - started:.1f}",
        "actions_to": data_to,
        "suppliers": str(len(suppliers)),
        "licence": "ODbL-1.0",
        **{k: str(v) for k, v in counts.items()},
        **(source_meta or {}),
    }
    conn.executemany("INSERT INTO meta VALUES (?, ?)", list(meta.items()))
    conn.commit()
    conn.execute("VACUUM")
    conn.close()
    os.replace(tmp, out_path)
    logger.info("dgcp_dominican: index built at %s: %s suppliers", out_path, len(suppliers))
    return meta


_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE supplier (
    rpe INTEGER PRIMARY KEY,
    rnc TEXT,
    regkey TEXT
);
CREATE INDEX supplier_rnc ON supplier (rnc);
CREATE INDEX supplier_regkey ON supplier (regkey);
CREATE TABLE action (
    rpe INTEGER NOT NULL,
    kind TEXT NOT NULL,
    recorded TEXT,
    start TEXT,
    until TEXT,
    resolution TEXT,
    grounds TEXT,
    permanent INTEGER NOT NULL
);
CREATE INDEX action_rpe ON action (rpe);
"""


# ---------------------------------------------------------------------------
# Where the index lives, and getting it onto the host
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``DGCP_DOMINICAN_DB_FILE`` or the data-root default."""
    from ..cache import data_root

    configured = get_settings().dgcp_dominican_db_file
    return Path(configured) if configured else data_root() / "dgcp_dominican.sqlite"


_SHARED: dict[str, sqlite3.Connection | None] = {}


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().dgcp_dominican_db_file:
            logger.warning("dgcp_dominican: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning("dgcp_dominican: index at %s has an unexpected schema; ignoring", path)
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


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed; keep it otherwise. Never raises."""
    from ..entity_pages import (
        ASSET_STAMP_KEY,
        asset_check,
        download_db,
        read_meta as read_file_meta,
        record_asset_stamp,
    )

    settings = get_settings()
    path = db_path()
    url = settings.dgcp_dominican_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"dgcp_dominican": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"dgcp_dominican": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"dgcp_dominican": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("dgcp_dominican: asset check/download failed: %s", exc)
        return {"dgcp_dominican": f"failed: {exc}"}


def rncs_for_register_number(value: Any) -> list[str] | None:
    """The RNCs of legal persons whose register number is ``value`` (either
    key), at most ``MAX_CANDIDATES + 1``; None without an index."""
    conn = _shared_conn()
    if conn is None:
        return None
    keys = register_keys(value)
    if not keys:
        return []
    marks = ",".join("?" * len(keys))
    rows = conn.execute(
        f"SELECT DISTINCT rnc FROM supplier WHERE regkey IN ({marks}) AND rnc IS NOT NULL"
        f" ORDER BY rnc LIMIT {MAX_CANDIDATES + 1}",
        keys,
    ).fetchall()
    return [str(r["rnc"]) for r in rows]


def actions_for(rpe: int) -> list[dict[str, Any]] | None:
    """The register's actions on one RPE, newest first; None without an index."""
    conn = _shared_conn()
    if conn is None:
        return None
    rows = conn.execute(
        "SELECT * FROM action WHERE rpe = ? ORDER BY COALESCE(start, recorded) DESC, recorded DESC",
        (int(rpe),),
    ).fetchall()
    return [
        {
            "kind": r["kind"],
            "recorded": r["recorded"],
            "start": r["start"],
            "until": r["until"],
            "resolution": r["resolution"],
            "grounds": r["grounds"],
            "permanent": bool(r["permanent"]),
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Reading the live answers
# ---------------------------------------------------------------------------

#: The supplier-record fields OpenCheck keeps (an allowlist): never the
#: contact person, a phone, an e-mail or the street address.
SUPPLIER_FIELDS = (
    "rpe", "razon_social", "tipo_documento", "numero_documento", "estado",
    "tipo_persona", "forma_juridica", "fecha_creacion_empresa",
    "fecha_registro_rpe", "numero_registro_mercantil", "provincia",
    "url_certificacion",
)


def _amount(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(Decimal(str(value)).quantize(Decimal(1), rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, TypeError):
        return None


def is_legal_person(record: dict[str, Any]) -> bool:
    return _fold(str(record.get("tipo_persona") or "")).strip() == _LEGAL_PERSON


def reduce_supplier(record: dict[str, Any]) -> dict[str, Any]:
    """The supplier record → the fields the card and the mapper read."""
    try:
        rpe = int(str(record.get("rpe") or "").strip())
    except ValueError:
        rpe = 0
    return {
        "rpe": rpe,
        "name": " ".join(str(record.get("razon_social") or "").split()),
        "rnc": normalise_rnc(record.get("numero_documento")),
        "status": str(record.get("estado") or "").strip(),
        "legal_form": str(record.get("forma_juridica") or "").strip(),
        "company_created": _local_day(record.get("fecha_creacion_empresa")),
        "registered_rpe": _local_day(record.get("fecha_registro_rpe")),
        "register_number": str(record.get("numero_registro_mercantil") or "").strip(),
        "province": str(record.get("provincia") or "").strip(),
        "certificate_url": str(record.get("url_certificacion") or "").strip(),
    }


#: Supplier statuses, most current first, to choose among an RNC's records.
_STATUS_RANK = {"activo": 0, "desactualizado": 1, "inhabilitado": 2, "suspendido": 3,
                "inactivo": 4, "cancelado": 5}


def choose_supplier(records: list[dict[str, Any]], rnc: str = "") -> dict[str, Any] | None:
    """The legal-person record an RNC names: its own RNC, then the most
    current status, then the lowest RPE."""
    pool = [r for r in records if isinstance(r, dict) and is_legal_person(r)]
    if rnc:
        pool = [r for r in pool if normalise_rnc(r.get("numero_documento")) == rnc]
    if not pool:
        return None

    def rank(r: dict[str, Any]) -> tuple[int, int]:
        try:
            rpe = int(str(r.get("rpe") or 0))
        except ValueError:
            rpe = 0
        return (_STATUS_RANK.get(_fold(str(r.get("estado") or "")), 9), rpe)

    return sorted(pool, key=rank)[0]


def reduce_contract(row: dict[str, Any]) -> dict[str, Any] | None:
    code = str(row.get("codigo_contrato") or "").strip()
    if not code:
        return None
    description = " ".join(str(row.get("descripcion") or "").split())
    if len(description) > DESCRIPTION_CHARS:
        description = description[: DESCRIPTION_CHARS - 1].rstrip() + "…"
    url = str(row.get("url_contrato") or "").strip()
    return {
        "code": code,
        "process": str(row.get("codigo_proceso") or "").strip(),
        "status": str(row.get("estado_contrato") or "").strip(),
        "award_status": str(row.get("estado_adjudicacion") or "").strip(),
        "awarded": _local_day(row.get("fecha_adjudicacion")),
        "currency": str(row.get("divisa") or "").strip().upper(),
        "value": _amount(row.get("valor_contratado")),
        "description": description,
        "buyer": " ".join(str(row.get("unidad_compra") or "").split()),
        "buyer_code": str(row.get("codigo_unidad_compra") or "").strip(),
        "url": url if url.startswith("https://") else "",
    }


_CANCELLED_STATUSES = frozenset({"cancelado"})


def summarise(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Totals, the five largest buying units and the kept contracts.

    The value is summed in Dominican pesos over contracts not cancelled; a
    contract in another currency is counted, never converted.
    """
    by_code: dict[str, dict[str, Any]] = {}
    for row in rows:
        reduced = reduce_contract(row) if "codigo_contrato" in row else row
        if reduced is not None:
            by_code.setdefault(reduced["code"], reduced)
    contracts = list(by_code.values())
    if not contracts:
        return {"totals": None, "buyers": [], "contracts": []}
    live = [c for c in contracts if _fold(c["status"]) not in _CANCELLED_STATUSES]
    dop = [c for c in live if c["currency"] in ("DOP", "")]
    days = sorted(c["awarded"] for c in contracts if c["awarded"])
    buyers: dict[str, dict[str, Any]] = {}
    for c in contracts:
        key = c["buyer_code"] or c["buyer"]
        tally = buyers.setdefault(key, {"name": c["buyer"], "contracts": 0, "value_dop": 0})
        tally["contracts"] += 1
        if c in dop:
            tally["value_dop"] += c["value"] or 0
    ranked = sorted(buyers.values(), key=lambda b: (-b["value_dop"], -b["contracts"], b["name"]))
    totals = {
        "contracts": len(contracts),
        "value_dop": sum(c["value"] or 0 for c in dop),
        "cancelled": len(contracts) - len(live),
        "other_currency": len([c for c in live if c["currency"] not in ("DOP", "")]),
        "buyers": len(buyers),
        "first_date": days[0] if days else None,
        "last_date": days[-1] if days else None,
    }
    newest = sorted(contracts, key=lambda c: (c["awarded"] or "", c["code"]), reverse=True)
    largest = sorted(dop, key=lambda c: (c["value"] or 0, c["code"]), reverse=True)
    kept: dict[str, dict[str, Any]] = {}
    for c in (*newest[:LATEST_KEPT], *largest[:LARGEST_KEPT]):
        kept.setdefault(c["code"], c)
    out = [{k: v for k, v in c.items() if k != "buyer_code"} for c in kept.values()]
    out.sort(key=lambda c: (c["awarded"] or "", c["code"]), reverse=True)
    return {"totals": totals, "buyers": ranked[:TOP_BUYERS], "contracts": out}


class _Unanswered(Exception):
    """One DGCP call that did not answer."""

    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


def _today() -> str:
    return datetime.now(DR_TZ).date().isoformat()


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class DgcpDominicanAdapter(SourceAdapter):
    """DGCP contracts and supplier-register standing, by the RNC."""

    id = "dgcp_dominican"
    #: The re-fetch behind /deepen and the export passes GLEIF's name too
    #: (``_legal_name_kwargs``): the bundle stores no supplier name, so
    #: without it the mapper names nothing (or a bare number).
    lookup_pass_legal_name = True
    supplies = frozenset({"identity"})
    # Reached from ``_dispatch`` via ``fetch_by_identifiers`` (the AusTender
    # shape). No Dominican register adapter exists; this is not one.
    lookup_timeout_s = 45.0

    def __init__(self) -> None:
        self._cache = Cache()

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="DGCP — Dominican Republic public procurement",
            homepage=HOMEPAGE,
            description=(
                "Public contracts Dominican buying units awarded through the "
                "DGCP's Portal Transaccional, and the supplier's standing in the "
                "Registro de Proveedores del Estado (active, suspended, debarred), "
                "read live from the DGCP's open-data API (contracts from 2016). "
                "Matched on the RNC GLEIF files, or on the Registro Mercantil "
                "number through a weekly index of the DGCP's supplier file, with "
                "the name checked. Contracts won, not ownership."
            ),
            license=LICENSE_ID,
            attribution=(
                "Contains public procurement data from the Dirección General de "
                "Contrataciones Públicas (DGCP) of the Dominican Republic, made "
                "available under the Open Database License (ODbL) 1.0."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=_live_calls_allowed(),
            is_national_register=False,
            country=None,
        )

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        """Not name-searchable: reached from the number GLEIF files."""
        return []

    @staticmethod
    def applies_to(registered_at: str, registered_as: str) -> bool:
        """A Dominican authority filing an RNC or a register number."""
        return candidate_route(registered_at, registered_as) is not None

    # ------------------------------------------------------------------
    # Bundles
    # ------------------------------------------------------------------

    def _bundle(self, rnc: str, legal_name: str, **extra: Any) -> dict[str, Any]:
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "rnc": rnc,
            "rnc_display": format_rnc(rnc) if rnc else "",
            "matched_via": "rnc",
            "register_number": "",
            "legal_name": legal_name or "",
            "supplier": None,
            "totals": None,
            "buyers": [],
            "contracts": [],
            "truncated": False,
            "actions": [],
            "actions_read": False,
            "debarred_now": False,
            "link": PORTAL_URL,
            "data_url": HOMEPAGE,
            "not_found": False,
            "name_mismatch": False,
            "registered_name": "",
            "ambiguous": False,
            "is_stub": True,
        }
        bundle.update(extra)
        return bundle

    # ------------------------------------------------------------------
    # The pipeline's entry point
    # ------------------------------------------------------------------

    async def fetch_by_identifiers(
        self,
        lei: str,
        registered_as: str,
        registered_at: str,
        *,
        legal_name: str = "",
    ) -> dict[str, Any] | None:
        """RNC (live) or register number (index) → name gate → contracts."""
        route = candidate_route(registered_at, registered_as)
        if route is None:
            return None
        kind, value = route
        if not _live_calls_allowed():
            return self._bundle(value if kind == "rnc" else "", legal_name)
        if kind == "rnc":
            candidates = [value]
        else:
            found = rncs_for_register_number(value)
            if found is None:
                # The register-number route needs the index; without it nothing
                # was asked, and nothing is claimed.
                return self._bundle("", legal_name, matched_via="register_number",
                                    register_number=value)
            if not found:
                return self._bundle("", legal_name, matched_via="register_number",
                                    register_number=value, not_found=True, is_stub=False)
            if len(found) > MAX_CANDIDATES:
                return self._bundle("", legal_name, matched_via="register_number",
                                    register_number=value, ambiguous=True, is_stub=False)
            candidates = found

        agreeing: list[tuple[str, dict[str, Any]]] = []
        names_seen: list[str] = []
        async with build_client() as client:
            for rnc in candidates:
                try:
                    record = await self._supplier(client, rnc)
                except _Unanswered as exc:
                    degradation.record(self.id, exc.detail, reason=exc.reason)
                    return self._bundle(rnc if kind == "rnc" else "", legal_name)
                if record is None:
                    continue
                names_seen.append(str(record.get("razon_social") or ""))
                if legal_name and names.register_names_agree(
                    legal_name, str(record.get("razon_social") or "")
                ):
                    agreeing.append((rnc, record))
        extra = {"matched_via": kind, "register_number": value if kind != "rnc" else ""}
        if not names_seen:
            return self._bundle(candidates[0] if kind == "rnc" else "", legal_name,
                                not_found=True, is_stub=False, **extra)
        if not agreeing:
            return self._bundle(candidates[0] if kind == "rnc" else "", legal_name,
                                name_mismatch=True, registered_name=names_seen[0],
                                is_stub=False, **extra)
        if len(agreeing) > 1:
            return self._bundle("", legal_name, ambiguous=True, is_stub=False, **extra)
        rnc, record = agreeing[0]
        bundle = await self._complete(rnc, record, legal_name)
        bundle.update(extra)
        return bundle

    # ------------------------------------------------------------------
    # Fetch — one RNC (the deepen and retry path too)
    # ------------------------------------------------------------------

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """What the DGCP holds for one RNC (already name-gated at dispatch)."""
        rnc = normalise_rnc(hit_id)
        if not rnc:
            return self._bundle("", legal_name)
        cached = self._cache.get_payload(self._key(rnc), max_age_days=_CACHE_MAX_AGE_DAYS)
        if cached is not None and isinstance(cached[0], dict):
            return self._finish(rnc, legal_name, cached[0])
        if not _live_calls_allowed():
            return self._bundle(rnc, legal_name)
        async with build_client() as client:
            try:
                record = await self._supplier(client, rnc)
            except _Unanswered as exc:
                degradation.record(self.id, exc.detail, reason=exc.reason)
                return self._bundle(rnc, legal_name)
        if record is None:
            return self._bundle(rnc, legal_name, not_found=True, is_stub=False)
        return await self._complete(rnc, record, legal_name)

    @staticmethod
    def _key(rnc: str) -> str:
        return f"{_CACHE_NS}/supplier-v1/{rnc}"

    async def _complete(
        self, rnc: str, record: dict[str, Any], legal_name: str
    ) -> dict[str, Any]:
        """Contracts for a supplier record already read, cached on success."""
        cached = self._cache.get_payload(self._key(rnc), max_age_days=_CACHE_MAX_AGE_DAYS)
        if cached is not None and isinstance(cached[0], dict):
            return self._finish(rnc, legal_name, cached[0])
        supplier = reduce_supplier(record)
        try:
            async with build_client() as client:
                rows, truncated = await self._contracts(client, supplier["rpe"])
        except _Unanswered as exc:
            degradation.record(self.id, exc.detail, reason=exc.reason)
            return self._bundle(rnc, legal_name)
        read = {"supplier": supplier, "rows": rows, "truncated": truncated}
        self._cache.put(self._key(rnc), read)
        return self._finish(rnc, legal_name, read)

    def _finish(self, rnc: str, legal_name: str, read: dict[str, Any]) -> dict[str, Any]:
        supplier = dict(read.get("supplier") or {})
        summary = summarise(list(read.get("rows") or []))
        actions = actions_for(supplier.get("rpe") or 0) if supplier.get("rpe") else []
        today = _today()
        if actions is None:
            actions_read = False
            actions = []
        else:
            actions_read = True
            for a in actions:
                a["current"] = action_current(a, today)
        status_debarred = _fold(supplier.get("status") or "") == "inhabilitado"
        debarred_now = status_debarred and any(a["current"] for a in actions)
        meta = read_meta() if actions_read else {}
        bundle = self._bundle(
            rnc,
            legal_name,
            supplier=supplier,
            totals=summary["totals"],
            buyers=summary["buyers"],
            contracts=summary["contracts"],
            truncated=bool(read.get("truncated")),
            actions=actions,
            actions_read=actions_read,
            actions_to=meta.get("actions_to") or None,
            debarred_now=debarred_now,
            is_stub=False,
        )
        if summary["totals"] is not None or actions or debarred_now:
            # Only a card is said to be missing the register's actions.
            if not actions_read:
                degradation.record(
                    self.id,
                    "The DGCP supplier index was not available, so the supplier "
                    "register's suspensions and debarments were not read",
                    check=degradation.CHECK_SOURCE_READ,
                    reason=degradation.REASON_NOT_CONFIGURED,
                )
        validate_raw(self.id, DgcpDominicanBundle, bundle)
        return bundle

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    async def _get(self, client: httpx.AsyncClient, url: str, params: dict[str, str]) -> Any:
        """One call; the wrapped payload's ``content`` (None = no record)."""
        await _bucket().acquire()
        try:
            response = await client.get(url, params=params, timeout=_TIMEOUT_S,
                                        headers={"Accept": "application/json"})
        except httpx.TimeoutException:
            raise _Unanswered(degradation.REASON_TIMEOUT, "The DGCP API timed out") from None
        except httpx.HTTPError:
            raise _Unanswered(
                degradation.REASON_UPSTREAM_ERROR, "The DGCP API dropped the connection"
            ) from None
        if response.status_code == 429:
            raise _Unanswered(degradation.REASON_RATE_LIMITED, "The DGCP API returned HTTP 429")
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if not response.is_success or not isinstance(payload, dict) or payload.get("hasError"):
            raise _Unanswered(
                degradation.REASON_UPSTREAM_ERROR,
                f"The DGCP API returned an error (HTTP {response.status_code})",
            )
        body = payload.get("payload")
        content = body.get("content") if isinstance(body, dict) else None
        return content, payload

    async def _supplier(self, client: httpx.AsyncClient, rnc: str) -> dict[str, Any] | None:
        content, _ = await self._get(
            client, SUPPLIERS_URL, {"numero_documento": rnc, "limit": "10", "page": "1"}
        )
        if not isinstance(content, list):
            return None
        return choose_supplier(content, rnc)

    async def _contracts(
        self, client: httpx.AsyncClient, rpe: int
    ) -> tuple[list[dict[str, Any]], bool]:
        rows: list[dict[str, Any]] = []
        page = 1
        pages = 1
        while page <= pages and page <= MAX_PAGES:
            content, payload = await self._get(
                client, CONTRACTS_URL,
                {"rpe": str(rpe), "limit": str(PAGE_LIMIT), "page": str(page)},
            )
            for row in content or []:
                if isinstance(row, dict):
                    reduced = reduce_contract(row)
                    if reduced is not None:
                        rows.append(reduced)
            try:
                pages = int(payload.get("pages") or 1)
            except (TypeError, ValueError):
                pages = 1
            page += 1
        return rows, pages > MAX_PAGES


def _live_calls_allowed() -> bool:
    """Live calls are on (``OPENCHECK_ALLOW_LIVE``)."""
    return bool(get_settings().allow_live)


__all__ = [
    "DgcpDominicanAdapter", "build_index", "classify_action", "rnc_valid",
    "normalise_rnc", "register_key", "candidate_route", "warm_index",
]
