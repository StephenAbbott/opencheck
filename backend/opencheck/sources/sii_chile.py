"""Chile — the SII's published company lists and the Registro de Empresas y
Sociedades (RES), as one index.

Three files, one RUT
--------------------
* **Nómina de personas jurídicas** (``PUB_NOMBRES_PJ.zip``, sii.cl,
  quarterly): every legal person registered with the Servicio de Impuestos
  Internos — its RUT, its current *razón social*, its legal subtype (one of
  55 codes in ``CODIGO_TIPO_SUBTIPO_.txt``) and the date it filed a *término
  de giro* (that it ceased business, for tax), where it has. 3.37M rows on
  the August 2026 list.
* **Composición de sociedades** (``composicion_sociedades.zip``, sii.cl,
  yearly in the fourth quarter): each company's partners or shareholders as
  the SII records them for tax — a corporate partner by its RUT with its
  percentage, and the company's natural persons **aggregated into one row**
  ("Personas Naturales") with their combined percentage and no names.
* **Registro de Empresas y Sociedades** (datos.gob.cl, CC BY 4.0, monthly):
  the companies constituted through the Ministry of Economy's simplified
  register since 2013 — one row per company, its constitution date, capital
  and comuna. Constitutions only: no later act, no status.

An **index-tier** source, the ``oece_rnp`` shape: the lookup reads a SQLite
index downloaded at boot from the ``sii-chile-index`` release asset
(``SII_CHILE_DB_URL``), rebuilt monthly by
``.github/workflows/refresh-sii-chile-index.yml`` running
``scripts/build_sii_chile_index.py``. A RUT the index does not hold is a
note card, never a failure; nothing touches the response ``Cache``.

Measured 24 Nov 2026: 622 of the 630 ISSUED Chilean LEIs whose
``registeredAs`` is a valid RUT are on the names list; 480 have a corporate
partner; only 25 are in the RES.

What the SII lists are, and what they are not
---------------------------------------------
* **Tax records, not a company register and not a beneficial ownership
  register.** The composition is what the company reported to the SII for
  tax; it is not a shareholder register, names no natural person, and no
  interest asserts ``beneficialOwnershipOrControl``.
* **A término de giro is a tax notice**, that the taxpayer ceased business.
  It is said in words and never written as a dissolution.
* **A company recorded as its own partner** (2,080 rows; most open
  corporations, SQM and Banco de Chile among them, read 100%) is a
  composition the SII does not break down. It is said in a note, never drawn
  as a relationship.
* **Three cuts.** The names list, the composition and the RES are dated
  separately (``meta``), and each statement is dated by the file it came
  from.

Licence (Stephen's decision, 7 Dec 2026)
----------------------------------------
The RES is CC BY 4.0. The SII publishes no licence for its lists. Asked
through its transparency office (AE006W50032917), the SII answered on
7 Dec 2026 (Res. Ex. LTNot 0032917) that the lists are "información
pública", without addressing reuse; its website terms (§4) allow
reproduction with attribution for personal, non-commercial use only.
OpenCheck uses the lists as public information, credits the SII on every
statement drawn from them, and says on each that no licence is published —
the ``SII-Public-Information`` licence row is amber (verify before reuse).

Personal data
-------------
The names list's subtypes 311–315 (*sin personalidad jurídica*: de facto
partnerships, estates and inheritance communities, building communities)
are named after people and are never indexed. A partner RUT is kept only
when it is a legal person's on the names list; any other (a natural
person's RUN, an estate) becomes an unnamed partner with no identifier.
"""

from __future__ import annotations

import logging
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .. import degradation, provenance
from ..config import get_settings
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo, index_search
from .chilecompra import CL_RA_CODES, format_rut, parse_rut
from .index_conn import PerThreadConnections
from .schemas import validate_raw
from .schemas.sii_chile import SiiChileBundle

logger = logging.getLogger(__name__)

SOURCE_ID = "sii_chile"

#: The scheme GLEIF's statement carries for a valid RUT (``bods/mapper.py``,
#: value-schemed); the two corroborate on it.
CL_RUT_SCHEME = "CL-RUT"
CL_RUT_SCHEME_NAME = "RUT — Rol Único Tributario (Chile)"

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

NAMES_URL = "https://www.sii.cl/estadisticas/nominas/PUB_NOMBRES_PJ.zip"
NAMES_PAGE_URL = "https://www.sii.cl/estadisticas/nominas/nominapersonasjuridicas.htm"
COMPOSITION_URL = "https://www.sii.cl/sobre_el_sii/composicion_sociedades.zip"
COMPOSITION_PAGE_URL = "https://www.sii.cl/sobre_el_sii/composicion_sociedades.html"
RES_DATASET_ID = "363edd60-4919-4ff1-b85f-f8e14d61285a"
RES_DATASET_URL = "https://datos.gob.cl/dataset/registro-de-empresas-y-sociedades"
SII_TERMS_URL = "https://www.sii.cl/sobre_el_sii/terminos_sitio_web.html"

LICENSE_ID = "SII-Public-Information"

#: Subtypes *sin personalidad jurídica*: named after people, never indexed.
PERSONAL_SUBTYPES: frozenset[str] = frozenset({"311", "312", "313", "314", "315"})

#: RUTs the SII uses as placeholders, not parties ("EXTRANJEROS SIN RUT").
PLACEHOLDER_RUTS: frozenset[int] = frozenset({55555555, 43999999, 43555555})

#: Subtypes whose partners hold shares or participations in a company with
#: limited liability: their partners are ``shareholding`` with the SII's
#: percentage. Limitada (211) and EIRL (212) are companies, not partnerships.
SHARE_SUBTYPES: frozenset[str] = frozenset(
    {"211", "212", "213", "214", "216", "217", "218", "219", "220", "222", "223", "227", "230"}
)
#: Partnerships: a partner is never a shareholder (Stephen, 1 Dec 2026).
PARTNERSHIP_SUBTYPES: frozenset[str] = frozenset({"215", "224", "228"})
#: Public bodies (instituciones fiscales, municipalidades).
STATE_SUBTYPE_PREFIXES: tuple[str, ...] = ("5", "6")
#: Foreign companies' Chilean registrations: no jurisdiction is asserted.
FOREIGN_SUBTYPE_PREFIX = "4"

#: English glosses of the SII's subtypes; the SII's words ride beside them.
#: A code with no gloss is shown in the SII's words alone.
SUBTYPE_GLOSSES: dict[str, str] = {
    "211": "limited liability company",
    "212": "individual limited liability enterprise",
    "213": "closely held corporation",
    "214": "publicly held corporation",
    "215": "civil general partnership",
    "216": "partnership limited by shares",
    "217": "legal mining company",
    "218": "bank",
    "219": "pension fund administrator",
    "220": "insurance company",
    "222": "sports corporation",
    "223": "simplified joint-stock company",
    "224": "limited partnership",
    "225": "public investment fund",
    "226": "private investment fund",
    "227": "reciprocal guarantee corporation",
    "228": "commercial general partnership",
    "229": "mutual fund",
    "230": "special corporation",
}

COVERAGE_NOT_IN_INDEX = (
    "This RUT is not a legal person on the SII's published list, as indexed, "
    "nor a company constituted in the Registro de Empresas y Sociedades."
)

#: The caveat every statement drawn from an SII list carries.
SII_LICENCE_NOTE = (
    "From a list the Servicio de Impuestos Internos (SII, Chile) publishes on "
    "sii.cl. The SII calls its published lists public information (Res. Ex. "
    "LTNot 0032917, 7 Dec 2026) but publishes no licence for them, and its "
    "website terms limit reproduction to personal, non-commercial use with "
    "attribution. Verify before reusing."
)


# ---------------------------------------------------------------------------
# Identifier grammar
# ---------------------------------------------------------------------------


def normalise_rut(raw: str) -> str:
    """The dispatch key: a valid RUT as ``76242192-5``. Raises ``ValueError``
    for anything else — a CMF number, a commercial-register inscription — so
    the source is not dispatched for it. A RUT below 50 million is accepted:
    the SII issues them to some foreign companies, and the index decides."""
    parsed = parse_rut(raw)
    if parsed is None:
        raise ValueError(f"not a valid Chilean RUT: {raw!r}")
    body, dv = parsed
    return f"{body}-{dv}"


def display_rut(canonical: str) -> str:
    """``76242192-5`` → ``76.242.192-5``, the form GLEIF's statement carries."""
    return format_rut(canonical)


def subtype_label(code: str | None, sii_words: str | None) -> str | None:
    gloss = SUBTYPE_GLOSSES.get(code or "")
    words = (sii_words or "").strip()
    if gloss and words:
        return f"{gloss[0].upper()}{gloss[1:]} ({words})"
    if gloss:
        return f"{gloss[0].upper()}{gloss[1:]}"
    return words.capitalize() if words else None


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``SII_CHILE_DB_FILE`` or the data-root default."""
    from ..cache import data_root

    configured = get_settings().sii_chile_db_file
    return Path(configured) if configured else data_root() / "sii_chile.sqlite"


_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().sii_chile_db_file:
            logger.warning("%s: index not found at %s", SOURCE_ID, path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "%s: index at %s has an unexpected schema (want %s); ignoring",
            SOURCE_ID, path, INDEX_SCHEMA_VERSION,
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


def _day(value: str | None) -> datetime | None:
    try:
        return datetime.strptime(value or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """Declare an index read as a snapshot. The oldest of the files' cuts is
    the register's clock (the provenance recorder keeps the oldest anyway);
    ``built_at`` is ours."""
    meta = read_meta() if meta is None else meta
    cuts = [c for c in (meta.get("names_cut"), meta.get("composition_cut")) if c]
    oldest = min(cuts) if cuts else None
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=_day(oldest),
        detail=(
            "SII nómina de personas jurídicas (cut {names}), composición de "
            "sociedades (cut {comp}); Registro de Empresas y Sociedades (to {res})".format(
                names=meta.get("names_cut") or "?",
                comp=meta.get("composition_cut") or "?",
                res=meta.get("res_cut") or "?",
            )
        ),
    )


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed; keep it otherwise. Never raises."""
    from ..entity_pages import ASSET_STAMP_KEY, asset_check, download_db, record_asset_stamp
    from ..entity_pages import read_meta as read_file_meta

    settings = get_settings()
    path = db_path()
    url = settings.sii_chile_db_url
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
        logger.warning("%s: asset check/download failed: %s", SOURCE_ID, exc)
        return {SOURCE_ID: f"failed: {exc}"}


def company_record(body: int) -> dict[str, Any] | None:
    conn = _shared_conn()
    if conn is None:
        return None
    row = conn.execute(
        "SELECT c.*, s.label AS subtype_words, s.tipo AS tipo_words "
        "FROM company c LEFT JOIN subtype s ON s.code = c.subtype WHERE c.rut = ?",
        (body,),
    ).fetchone()
    return dict(row) if row is not None else None


def partners_of(body: int) -> list[dict[str, Any]]:
    """The partners the SII records for one company, in file order, each
    corporate partner with its current name from the names list."""
    conn = _shared_conn()
    if conn is None:
        return []
    rows = conn.execute(
        "SELECT p.seq, p.kind, p.partner_rut, p.share, c.dv AS partner_dv, "
        "c.name AS partner_name, c.subtype AS partner_subtype "
        "FROM partner p LEFT JOIN company c ON c.rut = p.partner_rut "
        "WHERE p.rut = ? ORDER BY p.seq",
        (body,),
    ).fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        entry = dict(row)
        prut, pdv = entry.pop("partner_rut"), entry.pop("partner_dv")
        entry["rut"] = f"{prut}-{pdv}" if prut and pdv else None
        entry["name"] = entry.pop("partner_name")
        entry["subtype"] = entry.pop("partner_subtype")
        if entry["kind"] in {"N", "U", "S"}:
            entry["rut"], entry["name"], entry["subtype"] = None, None, None
        if entry["kind"] == "E" and not entry["rut"]:
            entry["kind"] = "U"  # never a partner with no RUT on the list
        out.append(entry)
    return out


def held_in_count(body: int) -> int:
    """How many companies record this one as a partner (the reverse side)."""
    conn = _shared_conn()
    if conn is None:
        return 0
    row = conn.execute(
        "SELECT COUNT(DISTINCT rut) FROM partner WHERE partner_rut = ?", (body,)
    ).fetchone()
    return int(row[0] or 0) if row else 0


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class SiiChileAdapter(SourceAdapter):
    """Source adapter for the SII's company lists and the RES (Chile)."""

    id = SOURCE_ID
    supplies = frozenset({"identity", "shareholders"})

    lookup_derivers = (LookupDeriver(CL_RA_CODES, "cl_rut", normalise_rut),)
    lookup_pass_legal_name = False

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="SII company lists and Registro de Empresas y Sociedades (Chile)",
            homepage="https://www.sii.cl/",
            description=(
                "The legal persons the Servicio de Impuestos Internos lists "
                "(name, legal form, término de giro), the partners each "
                "company reports to the SII for tax — corporate partners by "
                "RUT with their percentage, natural persons aggregated and "
                "unnamed — and the constitutions in the Ministry of "
                "Economy's Registro de Empresas y Sociedades. Tax records, "
                "not a beneficial ownership register. The SII publishes no "
                "licence for its lists."
            ),
            license=LICENSE_ID,
            attribution=(
                "Contains information from the Servicio de Impuestos Internos "
                "(SII), Chile: Nómina de personas jurídicas and Composición de "
                "sociedades, published on sii.cl as public information, with "
                "no licence stated (SII website terms §4: personal, "
                "non-commercial reproduction with attribution). Contains "
                "information from the Registro de Empresas y Sociedades, "
                "Ministerio de Economía, Fomento y Turismo, published on "
                "datos.gob.cl under CC BY 4.0. OpenCheck leaves out entities "
                "without legal personality and every RUT that is not a legal "
                "person's."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=True,
            country="CL",
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file, not on the LEI."""
        return index_available()

    @index_search
    def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        """A RUT search only (no name index in v1)."""
        if kind != SearchKind.ENTITY:
            return []
        parsed = parse_rut(query)
        if parsed is None or _shared_conn() is None:
            return []
        try:
            record = company_record(parsed[0])
        except sqlite3.Error:
            return []
        if record is None:
            return []
        rut = f"{record['rut']}-{record['dv']}"
        declare_snapshot()
        segments = [f"CL RUT {display_rut(rut)}"]
        label = subtype_label(record.get("subtype"), record.get("subtype_words"))
        if label:
            segments.append(label)
        if record.get("end_tg"):
            segments.append("término de giro filed")
        return [
            SourceHit(
                source_id=SOURCE_ID,
                hit_id=rut,
                kind=SearchKind.ENTITY,
                name=record.get("name") or record.get("res_name") or f"RUT {display_rut(rut)}",
                summary=" · ".join(segments),
                identifiers={"cl_rut": rut},
                raw={"rut": rut},
                is_stub=False,
                liveness="snapshot",
            )
        ]

    def _stub(self, key: str) -> dict[str, Any]:
        return {"source_id": self.id, "rut": key, "name": "", "link": NAMES_PAGE_URL, "is_stub": True}

    async def fetch(self, hit_id: str) -> dict[str, Any]:
        """Return what the SII lists and the RES hold for one RUT."""
        try:
            rut = normalise_rut(hit_id)
        except ValueError:
            logger.warning("%s: not a RUT: %r", self.id, hit_id)
            return self._stub(str(hit_id or ""))
        body = int(rut.split("-")[0])
        if _shared_conn() is None:
            return self._stub(rut)
        try:
            meta = read_meta()
            # Declared as soon as the index has answered: "not in it" is what the
            # read found, and a note card must say which snapshot was read.
            declare_snapshot(meta)
            record = company_record(body)
            if record is None:
                card = self._stub(rut)
                card.update(
                    {
                        "is_stub": False,
                        "not_found": True,
                        "coverage_note": COVERAGE_NOT_IN_INDEX,
                        "names_cut": meta.get("names_cut"),
                    }
                )
                return card
            partners = partners_of(body)
            held_in = held_in_count(body)
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The Chilean SII company index could not be read; the card "
                "shows nothing from it. This is not a confirmation that the "
                "SII lists hold nothing.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(rut)

        res = None
        if record.get("res_id"):
            res = {
                "id": record.get("res_id"),
                "name": record.get("res_name"),
                "constituted": record.get("res_constituted"),
                "registered": record.get("res_registered"),
                "approved": record.get("res_approved"),
                "form": record.get("res_form"),
                "capital": record.get("res_capital"),
                "comuna": record.get("res_comuna"),
                "region": record.get("res_region"),
            }
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "rut": rut,
            "rut_display": display_rut(rut),
            "name": record.get("name") or (res or {}).get("name") or "",
            "on_names_list": bool(record.get("name")),
            "subtype": record.get("subtype"),
            "subtype_words": record.get("subtype_words"),
            "tipo_words": record.get("tipo_words"),
            "name_since": record.get("start"),
            "termino_de_giro": record.get("end_tg"),
            "partners": partners,
            "held_in": held_in,
            "res": res,
            "names_cut": meta.get("names_cut"),
            "composition_cut": meta.get("composition_cut"),
            "res_cut": meta.get("res_cut"),
            "link": NAMES_PAGE_URL,
            "is_stub": False,
        }
        validate_raw(self.id, SiiChileBundle, bundle)
        return bundle
