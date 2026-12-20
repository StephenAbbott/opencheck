"""Argentina — the Registro Único de Audiencias de Gestión de Intereses.

An **index-tier** context source, the ``hatvp_lobbying`` shape. Decreto
1172/2003 requires senior officials of the national executive to publish
every meeting ("audiencia") held at someone's request to influence a decision,
and the Ministerio del Interior publishes the register as open data on
``datos.mininterior.gob.ar`` (dataset ``registro-unico-de-audiencias-de-
gestion-de-intereses``, CC BY 4.0): one semicolon-separated CSV per year,
2004 to 2025. Each row is a meeting: the day, the official's post and the
body they serve, the requester, the reason, and the party represented — for
a company, its name and **CUIT**.

The lookup reads a SQLite index downloaded at boot from the
``audiencias-argentina-index`` release asset (``AUDIENCIAS_ARGENTINA_DB_URL``)
and replaced when the asset changes. ``scripts/build_audiencias_argentina_index.py``
builds it, monthly, in ``.github/workflows/refresh-audiencias-argentina-index.yml``.

The files, measured on 20 Dec 2026
----------------------------------
* 23 files (2016 twice: the old system and the first months of the new one).
  The 2025 file stops at 22 Aug 2025 (published 20 Oct 2025).
* **Two systems.** 2004–2016 (``id_audiencia`` …): the represented party's
  number is ``numero_documento_representadoo`` when ``es_persona_juridica``
  is ``1``, and a meeting has a state (*Realizada*, *Derivada*, *No
  Realizada*, *Cancelación* …). From 2016 bis (``sujeto_obligado_*`` …): the
  CUIT is ``persona_juridica_representada_cuit``, and only held meetings are
  published. Windows-1252 throughout.
* 7,260 distinct represented-company CUITs; 122 carry an ISSUED LEI (227
  with any LEI). A sample of old-system CUITs agreed with GLEIF's names.

Stephen's decision (D3 on the Notion ticket, 18 Dec 2026, "Yes. Accept
recommendation"): a hatvp-style context card, people counted, not named.
What that means here:

* **Kept:** the company's CUIT and the name it was entered under, and per
  meeting the day, the official's **post** and **body**, and the stated
  reason (``motivo`` / ``objeto_audiencia``, cut to 160 characters).
* **Not kept:** any person's name or document number — the official, the
  requester, the people present — the place, and the synthesis.
* Only a CUIT whose check digit agrees and whose prefix is a legal person's
  (30, 33, 34) is indexed: a natural person's CUIT (20, 23, 24, 27) entered
  in the company column is a person, and is dropped.
* Old system: only meetings in state *Realizada* and not cancelled.
* **Context only**: an entity statement and a card; no signal, no verdict
  clause, no relationship. A meeting is not ownership or control, and not a
  finding against the company.

How a lookup reaches it: the ``ar_cuit`` key the Argentina register's
deriver builds from RA000009 / RA000010 / RA000800 (``lookup_dispatch_keys``).
No name gate: the CUIT is the register's own key.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .. import degradation, provenance
from ..config import get_settings
from ..identifiers import argentine_cuit
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .index_conn import PerThreadConnections
from .schemas import validate_raw
from .schemas.audiencias_argentina import AudienciasArgentinaBundle

logger = logging.getLogger(__name__)

SOURCE_ID = "audiencias_argentina"
#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

PACKAGE_ID = "f9fcd62a-3656-4bb9-ba83-7544b4b156b8"
PACKAGE_API = f"https://datos.mininterior.gob.ar/api/3/action/package_show?id={PACKAGE_ID}"
HOMEPAGE = (
    "https://datos.mininterior.gob.ar/dataset/registro-unico-de-audiencias-de-gestion-de-intereses"
)
#: The register's public search, where a reader can check a meeting.
SEARCH_URL = "https://audiencias.mininterior.gob.ar/"
LICENCE = "CC-BY-4.0"

#: CUIT prefixes of legal persons. 20/23/24/27 are natural persons.
ENTITY_CUIT_PREFIXES = frozenset({"30", "33", "34"})
#: The stated reason is cut to this many characters.
SUBJECT_MAX = 160

#: The old system's states of a meeting that took place.
OLD_HELD_STATES = frozenset({"Realizada"})

COVERAGE_NOTE = (
    "The register covers meetings requested of senior officials of Argentina's "
    "national executive under Decreto 1172/2003; Congress, the courts and the "
    "provinces are outside it, so a company with no meeting is not by that "
    "fact one that never met an official."
)


def entity_cuit(raw: object) -> str | None:
    """The 11 digits of a legal person's CUIT whose check digit agrees."""
    cuit = argentine_cuit(raw)
    if cuit and cuit[:2] in ENTITY_CUIT_PREFIXES:
        return cuit
    return None


def parse_day(value: object) -> str | None:
    """``2025-01-02 12:00`` / ``2010-01-03 18:00:00.000`` → ``2025-01-02``."""
    m = re.match(r"\s*(\d{4})-(\d{2})-(\d{2})", str(value or ""))
    if not m:
        return None
    try:
        return datetime(int(m.group(1)), int(m.group(2)), int(m.group(3))).date().isoformat()
    except ValueError:
        return None


def clean_text(value: object, limit: int | None = None) -> str:
    """Collapse whitespace; ``[NULL]`` is empty; cut at ``limit`` on a word."""
    text = re.sub(r"\s+", " ", str(value or "")).strip()
    if text.upper() in ("[NULL]", "NULL"):
        return ""
    if limit and len(text) > limit:
        cut = text[:limit].rsplit(" ", 1)[0].rstrip(" ,;:.-")
        text = cut + "…"
    return text


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``AUDIENCIAS_ARGENTINA_DB_FILE`` or the data-root default."""
    from ..cache import data_root

    configured = get_settings().audiencias_argentina_db_file
    return Path(configured) if configured else data_root() / "audiencias_argentina.sqlite"


_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().audiencias_argentina_db_file:
            logger.warning("audiencias_argentina: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "audiencias_argentina: index at %s has an unexpected schema (want %s); ignoring",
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
    """The day the Ministerio last updated the files (CKAN ``last_modified``)."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime(meta.get("cut") or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """An index read is a snapshot: the files' day is the register's clock,
    ``built_at`` is ours (Phase 314)."""
    meta = read_meta() if meta is None else meta
    cut = meta.get("cut") or ""
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=(
            f"Registro Único de Audiencias de Gestión de Intereses, open data of {cut}"
            if cut else "Registro Único de Audiencias de Gestión de Intereses, open data"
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
    url = get_settings().audiencias_argentina_db_url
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
        logger.warning("audiencias_argentina: asset check/download failed: %s", exc)
        return {SOURCE_ID: f"failed: {exc}"}


#: The latest meetings the card lists.
RECENT_LIMIT = 5
#: The bodies the card names, by number of meetings.
TOP_BODIES = 3


def company_record(cuit: str) -> dict[str, Any] | None:
    """What the index holds for one CUIT: counts, span, top bodies, the
    latest meetings and the names it was entered under. None when none."""
    conn = _shared_conn()
    if conn is None:
        return None
    head = conn.execute(
        "SELECT COUNT(*) AS n, MIN(day) AS first_day, MAX(day) AS last_day,"
        " COUNT(DISTINCT body) AS bodies FROM meeting WHERE cuit = ?",
        (cuit,),
    ).fetchone()
    if head is None or not head["n"]:
        return None
    bodies = [
        {"body": r["body"], "meetings": int(r["n"])}
        for r in conn.execute(
            "SELECT body, COUNT(*) AS n FROM meeting WHERE cuit = ? AND body != ''"
            " GROUP BY body ORDER BY n DESC, body LIMIT ?",
            (cuit, TOP_BODIES),
        )
    ]
    recent = [
        {"day": r["day"], "body": r["body"], "post": r["post"], "subject": r["subject"]}
        for r in conn.execute(
            "SELECT day, body, post, subject FROM meeting WHERE cuit = ?"
            " ORDER BY day DESC, rowid DESC LIMIT ?",
            (cuit, RECENT_LIMIT),
        )
    ]
    names = [
        r["represented_name"]
        for r in conn.execute(
            "SELECT represented_name, COUNT(*) AS n, MAX(day) AS last FROM meeting"
            " WHERE cuit = ? AND represented_name != '' GROUP BY represented_name"
            " ORDER BY last DESC, n DESC LIMIT 3",
            (cuit,),
        )
    ]
    return {
        "meetings": int(head["n"]),
        "first_day": head["first_day"],
        "last_day": head["last_day"],
        "body_count": int(head["bodies"] or 0),
        "top_bodies": bodies,
        "recent": recent,
        "names": names,
    }


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class AudienciasArgentinaAdapter(SourceAdapter):
    """Argentina's register of meetings to influence decisions (index tier)."""

    id = SOURCE_ID
    supplies = frozenset({"identity"})

    #: The CUIT the Argentina register's deriver builds.
    lookup_dispatch_keys = ("ar_cuit",)

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="Registro Único de Audiencias de Gestión de Intereses (Argentina)",
            homepage=HOMEPAGE,
            description=(
                "Argentina's register of meetings held at someone's request to "
                "influence a decision of a senior official of the national "
                "executive (Decreto 1172/2003), published by the Ministerio del "
                "Interior and read from a monthly index of its yearly files, "
                "2004 onward: how many meetings a company was represented at, "
                "when, with which bodies, and the stated reason. People are "
                "counted, never named. Context only: a meeting is not ownership "
                "or control, and not a finding against the company."
            ),
            license=LICENCE,
            attribution=(
                "Registro Único de Audiencias de Gestión de Intereses, Ministerio "
                "del Interior (datos.mininterior.gob.ar), CC BY 4.0; the date of "
                "the files read is on each statement."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=False,
            country="AR",
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file (the JAR gate)."""
        return index_available()

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        # Reached by CUIT; the register is not a directory of companies.
        return []

    def _stub(self, cuit: str, legal_name: str) -> dict[str, Any]:
        """Nothing to say: no index, not a legal person's CUIT, or no meeting."""
        return {
            "source_id": self.id,
            "cuit": cuit,
            "name": legal_name or "",
            "legal_name": legal_name,
            "is_stub": True,
        }

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """The index's record of one CUIT."""
        cuit = entity_cuit(hit_id) or ""
        if not cuit or _shared_conn() is None:
            return self._stub(cuit, legal_name)
        try:
            record = company_record(cuit)
            meta = read_meta()
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The meetings register index could not be read; this is not a "
                "confirmation that the company had no meeting.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(cuit, legal_name)
        if record is None:
            return self._stub(cuit, legal_name)
        declare_snapshot(meta)
        names = record.get("names") or []
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "cuit": cuit,
            "name": (names[0] if names else "") or legal_name or f"CUIT {cuit}",
            "legal_name": legal_name,
            **record,
            "cut": meta.get("cut"),
            "latest_file_day": meta.get("latest_meeting"),
            "link": HOMEPAGE,
            "search_url": SEARCH_URL,
            "is_stub": False,
        }
        validate_raw(self.id, AudienciasArgentinaBundle, bundle)
        return bundle
