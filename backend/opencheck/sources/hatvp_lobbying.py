"""France — the HATVP's register of interest representatives (lobbying register).

An **index-tier** context source, the ``ccni`` shape. The lookup reads a
SQLite index of the Haute Autorité pour la transparence de la vie publique's
*Répertoire des représentants d'intérêts*, downloaded at boot from the
``hatvp-lobbying-index`` release asset (``HATVP_LOBBYING_DB_URL``) and
replaced when the asset changes. The index is rebuilt daily by
``.github/workflows/refresh-hatvp-lobbying-index.yml`` running
``scripts/build_hatvp_lobbying_index.py`` — the file answers a datacentre
address.

What the register publishes
---------------------------
One keyless JSON file, regenerated each night
(``agora_repertoire_opendata.json``, 139 MB, 4,127 registrants on 1 Dec 2026):
each registrant's name, its national identifier (a SIREN for 3,798, an RNA
number or an HATVP number for the rest), its category, its first publication
on the register and, for one that left, the day and reason; its directors and
the people who lobby for it; the clients it represents and the organisations
it belongs to; and one activity report per financial year — a spend band, the
number of activities, the number of staff and every activity sheet.

Stephen's decisions (1 Dec 2026, the Notion ticket, "All as recommended"):

1. **The lobbying register only.** The declarations of interests are left
   out: OpenSanctions already reads them (``fr_hatvp_declarations``,
   ``list.pep``), they carry every declarant's full birth date, and they name
   companies in free text only.
2. **"Named as a client" is read too**: how many registrants still on the
   register name the company as a current client.
3. **Context only**: a QuickCheck card and an entity statement; no signal, no
   verdict clause, no graph node for a client or a consultancy.
4. **Counts of people, never names**: the number of people the registrant
   declares lobby for it. No name, phone, e-mail or street is stored.
5. **The latest filed year only**: its spend band and activity count, and a
   link to the registrant's page on the HATVP site. The activity sheets are
   not stored; earlier years are a follow-up.
6. **A company that is on no list is "answered with no record"**, and the
   source description says why that is expected (registration is required
   only past the Sapin II thresholds).
7. **A daily GitHub workflow** builds the index.

How a lookup reaches it
-----------------------
Through the SIREN INPI's deriver builds from RA000189 / RA000192 / RA001129
(``lookup_dispatch_keys``, the Sirene arrangement). On 1 Dec 2026, 715
registrant SIRENs and 2,598 client SIRENs carried an ISSUED LEI — 2,794 LEIs
in all. No name gate: the SIREN is the register's own key.

Licence: Licence Ouverte / Etalab 2.0. The arrêté of 8 July 2014, art. 2,
asks a reuser to state the source and the date of its last update; the
attribution and every statement carry both.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from .. import degradation, provenance
from ..config import get_settings
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo, index_search
from .index_conn import PerThreadConnections
from .inpi import normalise_siren
from .schemas import validate_raw
from .schemas.hatvp_lobbying import HatvpLobbyingBundle

logger = logging.getLogger(__name__)

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

DATA_URL = "https://www.hatvp.fr/agora/opendata/agora_repertoire_opendata.json"
HOMEPAGE = "https://www.hatvp.fr/le-repertoire/"
#: A registrant's page on the HATVP site, checked 1 Dec 2026.
RECORD_URL = "https://www.hatvp.fr/fiche-organisation/?organisation={siren}"

#: Categories whose registrant is a natural person (independent worker,
#: consultant or lawyer): in the index (a lookup by SIREN reads them),
#: never offered by name search.
INDIVIDUAL_CATEGORIES = frozenset({"TRAIND", "COIND", "AVIND"})

#: What the latest report says, by the register's three flags.
LATEST_STATES = ("filed", "no_activity", "not_filed")

COVERAGE_NOTE = (
    "Registration with the HATVP is required only of organisations whose "
    "staff lobby French public officials past the Sapin II thresholds, so a "
    "company on no list is not by that fact out of scope."
)

_SPEND_RANGE = re.compile(r">\s*=\s*([\d\s]+?)\s*euros?\s+et\s*<\s*([\d\s]+?)\s*euros?", re.I)
_SPEND_FLOOR = re.compile(r">\s*=\s*([\d\s]+?)\s*euros?\s*$", re.I)
_SPEND_CEILING = re.compile(r"^<\s*([\d\s]+?)\s*euros?\s*$", re.I)


def _euros(text: str) -> str:
    amount = int(re.sub(r"\s+", "", text))
    return f"€{amount:,}"


def spend_words(raw: str | None) -> str | None:
    """The register's spend band in English: ``> = 1 250 000 euros et
    < 1 500 000 euros`` → ``€1,250,000 to €1,500,000``. An unrecognised band
    keeps its own words."""
    text = re.sub(r"\s+", " ", str(raw or "")).strip()
    if not text:
        return None
    m = _SPEND_RANGE.search(text)
    if m:
        return f"{_euros(m.group(1))} to {_euros(m.group(2))}"
    m = _SPEND_CEILING.search(text)
    if m:
        return f"under {_euros(m.group(1))}"
    m = _SPEND_FLOOR.search(text)
    if m:
        return f"{_euros(m.group(1))} or more"
    return text


def parse_day(value: str | None) -> str | None:
    """A register date (``30/10/2017 17:33:53``, ``01/04/2024``,
    ``01-01-2025``, ``27/03/2026 à 09:24:58``) as an ISO day."""
    text = str(value or "").strip()
    m = re.match(r"(\d{2})[/-](\d{2})[/-](\d{4})", text)
    if not m:
        return None
    try:
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1))).isoformat()
    except ValueError:
        return None


def latest_report(exercises: list[dict[str, Any]], cut: str) -> dict[str, Any] | None:
    """The latest financial year ended by ``cut`` whose report the register
    answers for: filed, filed as no activity, or recorded as not filed.

    A year that has ended with none of the three is not yet due, and the rule
    steps back a year. Returns ``{"year", "start", "end", "state",
    "spend", "activities", "filed_on"}`` or None."""
    best: tuple[str, dict[str, Any]] | None = None
    for item in exercises or []:
        pc = (item or {}).get("publicationCourante") or {}
        end = parse_day(pc.get("dateFin"))
        if not end or end > cut:
            continue
        if pc.get("publicationDate"):
            state = "filed"
        elif pc.get("noActivite"):
            state = "no_activity"
        elif pc.get("defautDeclaration"):
            state = "not_filed"
        else:
            continue
        report = {
            "year": int((parse_day(pc.get("dateDebut")) or end)[:4]),
            "start": parse_day(pc.get("dateDebut")),
            "end": end,
            "state": state,
            "spend": (pc.get("montantDepense") or None) if state == "filed" else None,
            "activities": int(pc.get("nombreActivite") or 0) if state == "filed" else 0,
            "filed_on": parse_day(pc.get("publicationDate")),
        }
        if best is None or end > best[0]:
            best = (end, report)
    return best[1] if best else None


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``HATVP_LOBBYING_DB_FILE`` or the data-root default."""
    from ..cache import data_root

    configured = get_settings().hatvp_lobbying_db_file
    return Path(configured) if configured else data_root() / "hatvp_lobbying.sqlite"


_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().hatvp_lobbying_db_file:
            logger.warning("hatvp_lobbying: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "hatvp_lobbying: index at %s has an unexpected schema (want %s); ignoring",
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
    """The day the HATVP generated the file (its ``Last-Modified``)."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime(meta.get("cut") or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """An index read is a snapshot: the file's day is the register's clock,
    ``built_at`` is ours (Phase 314)."""
    meta = read_meta() if meta is None else meta
    cut = meta.get("cut") or ""
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=(
            f"HATVP register of interest representatives, open data file of {cut}"
            if cut else "HATVP register of interest representatives, open data file"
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
    url = get_settings().hatvp_lobbying_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"hatvp_lobbying": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"hatvp_lobbying": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"hatvp_lobbying": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("hatvp_lobbying: asset check/download failed: %s", exc)
        return {"hatvp_lobbying": f"failed: {exc}"}


_REGISTRANT_COLUMNS = (
    "siren, name, category_code, category, first_published, ceased_on, ceased_reason,"
    " people_count, latest_year, latest_start, latest_end, latest_state, latest_spend,"
    " latest_activities, latest_filed_on, reports_filed"
)


def registrant_record(siren: str) -> dict[str, Any] | None:
    conn = _shared_conn()
    if conn is None:
        return None
    row = conn.execute(
        f"SELECT {_REGISTRANT_COLUMNS} FROM registrant WHERE siren = ?", (siren,)
    ).fetchone()
    return dict(row) if row is not None else None


def client_count(siren: str) -> int:
    """How many registrants still on the register name the company as a
    current client (decision 2)."""
    conn = _shared_conn()
    if conn is None:
        return 0
    row = conn.execute(
        "SELECT COUNT(DISTINCT registrant_key) FROM client WHERE client_siren = ?", (siren,)
    ).fetchone()
    return int(row[0] or 0) if row else 0


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class HatvpLobbyingAdapter(SourceAdapter):
    """Source adapter for the HATVP's register of interest representatives."""

    id = "hatvp_lobbying"
    supplies = frozenset({"identity"})

    #: The SIREN INPI's deriver builds (the Sirene arrangement).
    lookup_dispatch_keys = ("siren",)

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="HATVP — Register of interest representatives (France)",
            homepage=HOMEPAGE,
            description=(
                "France's register of interest representatives (lobbyists), "
                "kept by the Haute Autorité pour la transparence de la vie "
                "publique and read from a daily index of its open data file: "
                "whether a company is registered, since when, how many people "
                "lobby for it, its latest year's spend band and number of "
                "activities, and how many registered lobbyists name it as a "
                "client. Context only. Registration is required only past the "
                "Sapin II thresholds, so most companies are on no list."
            ),
            license="Licence Ouverte / Open Licence 2.0",
            attribution=(
                "Répertoire des représentants d'intérêts, Haute Autorité pour la "
                "transparence de la vie publique (HATVP), Licence Ouverte / Open "
                "Licence 2.0 (https://www.etalab.gouv.fr/licence-ouverte-open-licence/); "
                "the date of the file read is on each statement."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=False,
            country="FR",
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file (the JAR gate)."""
        return index_available()

    @index_search
    def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY or not (query or "").strip():
            return []
        conn = _shared_conn()
        if conn is None:
            return []
        q = query.strip()
        placeholders = ",".join("?" for _ in INDIVIDUAL_CATEGORIES)
        try:
            rows = conn.execute(
                f"SELECT {_REGISTRANT_COLUMNS} FROM registrant WHERE name LIKE ?"
                f" AND category_code NOT IN ({placeholders})"
                " ORDER BY ceased_on IS NULL DESC, upper(name) = ? DESC, name LIMIT 10",
                (f"%{q}%", *sorted(INDIVIDUAL_CATEGORIES), q.upper()),
            ).fetchall()
        except sqlite3.Error:
            return []
        if not rows:
            return []
        declare_snapshot()
        return [self._search_hit(dict(row)) for row in rows]

    @staticmethod
    def _search_hit(row: dict[str, Any]) -> SourceHit:
        siren = str(row["siren"])
        segments = [f"FR-SIREN {siren}", "lobbying register"]
        if row.get("ceased_on"):
            segments.append("left the register")
        return SourceHit(
            source_id="hatvp_lobbying",
            hit_id=siren,
            kind=SearchKind.ENTITY,
            name=row.get("name") or f"SIREN {siren}",
            summary=" · ".join(segments),
            identifiers={"siren": siren},
            raw={"siren": siren},
            is_stub=False,
            liveness="snapshot",
        )

    def _stub(self, siren: str, legal_name: str) -> dict[str, Any]:
        """Nothing to say: no index, not a SIREN, or on no list (decision 6)."""
        return {
            "source_id": self.id,
            "siren": siren,
            "name": legal_name or "",
            "legal_name": legal_name,
            "registrant": None,
            "client_of": 0,
            "link": HOMEPAGE,
            "is_stub": True,
        }

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """The index's record of one SIREN: the company as a registrant, and
        how many registrants name it as a client."""
        try:
            siren = normalise_siren(hit_id)
        except ValueError:
            logger.warning("hatvp_lobbying: not a SIREN: %r", hit_id)
            return self._stub("", legal_name)
        if _shared_conn() is None:
            return self._stub(siren, legal_name)
        try:
            row = registrant_record(siren)
            clients = client_count(siren)
            meta = read_meta()
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The lobbying register index could not be read; this is not a "
                "confirmation that the company is on no list.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(siren, legal_name)
        if row is None and not clients:
            return self._stub(siren, legal_name)

        declare_snapshot(meta)
        registrant: dict[str, Any] | None = None
        if row is not None:
            registrant = {
                "name": row.get("name"),
                "category": row.get("category"),
                "first_published": row.get("first_published"),
                "ceased_on": row.get("ceased_on"),
                "ceased_reason": row.get("ceased_reason"),
                "people_count": row.get("people_count"),
                "reports_filed": row.get("reports_filed"),
                "latest": (
                    {
                        "year": row.get("latest_year"),
                        "start": row.get("latest_start"),
                        "end": row.get("latest_end"),
                        "state": row.get("latest_state"),
                        "spend": row.get("latest_spend"),
                        "spend_words": spend_words(row.get("latest_spend")),
                        "activities": row.get("latest_activities"),
                        "filed_on": row.get("latest_filed_on"),
                    }
                    if row.get("latest_state") else None
                ),
            }
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "siren": siren,
            "name": (registrant or {}).get("name") or legal_name or f"SIREN {siren}",
            "legal_name": legal_name,
            "registrant": registrant,
            "client_of": clients,
            "cut": meta.get("cut"),
            "link": RECORD_URL.format(siren=siren) if registrant else HOMEPAGE,
            "is_stub": False,
        }
        validate_raw("hatvp_lobbying", HatvpLobbyingBundle, bundle)
        return bundle
