"""Quebec — the Registre des entreprises, from the REQ's open data.

An **index-tier** register source, the ``asic_companies`` shape: the lookup
reads a SQLite index of the Registraire des entreprises du Québec's open
data, downloaded at boot from the ``req-quebec-index`` release asset
(``REQ_QUEBEC_DB_URL``) and replaced when the asset changes. Dispatch is
gated on the index being present (``covers_lei``); a number the index does
not hold is a note card, never a failure. The index is rebuilt twice a month
by ``.github/workflows/refresh-req-quebec-index.yml`` running
``scripts/build_req_quebec_index.py`` — the REQ's download answers a
datacentre address.

What the open data publishes
----------------------------
The whole Registre des entreprises (2,976,049 enterprises on the 16 Nov 2026
file, struck-off records included): the Quebec enterprise number (NEQ),
names (current, former, and the version in another language), legal form,
registration status and its date, the legal regime it is constituted under,
constitution date and place, a bankruptcy flag, whether a unanimous
shareholder agreement exists and whether it withdraws the board's powers,
economic activity, an employee band, the head-office address, mergers,
amalgamations, conversions and splits, continuations and transformations.
**No directors, shareholders or beneficial owners**: the REQ shows them on
its online register, which is not under the open-data licence, and this
source never reads it (decision 2). The finding never says "none on file".

Sole proprietorships (``IND``, 1.02 million) carry no legal name and no
address in the file, only the trade names they use, which often contain the
proprietor's own name. They are in the index, so a number GLEIF files still
resolves, but their names are never stored or searchable; the card and the
statement use GLEIF's name and say the register withholds it (decision 3,
the Lithuania precedent).

How a lookup reaches it
-----------------------
GLEIF files the bare ten-digit NEQ under **RA000081** ("Enterprise Register
(Services Quebec)"): 3,523 distinct ISSUED records on 1 Dec 2026, every one
of which resolves — 550 of them federal (CBCA) corporations registered in
Quebec, which ``corporations_canada`` never reaches by this number. The
scheme is ``CA-QC`` (decision 4); a register-anchored lookup takes it too.
A name gate on current, former and other-language names: a disagreement is
a note card naming the register's company. No gate on a sole
proprietorship (the register holds no name to compare).

**A federal corporation's LEI** (RA000072, the Corporations Canada number)
reaches its Québec registration through the ``federal_bridge`` table the
index builder writes (``req_quebec_bridge``): OpenCheck's own match on name
and incorporation date (or postcode), which neither register publishes. The
lookup dispatches it as ``CA-CORP:<corporation number>`` (``federal_key``),
so a re-fetch resolves it again and the card always says how the link was
made. A bridged enterprise whose name disagrees with GLEIF's is no card at
all, never a note (decision D2 of the federal companies ticket).

**Struck off is not dissolved.** The REQ strikes an enterprise off
(``radiée d'office``) for failing to file, and on request; a strike-off can
be revoked, and a federal or other-province corporation struck off in Quebec
only stopped being registered here. So only ``IM`` (registered) is a
liveness; every other status is said in the register's words, as a note.

Licence: CC BY-NC-SA 4.0, Registraire des entreprises du Québec via Données
Québec — **non-commercial, share-alike** (decision 1). The REQ's user guide
asks that the data not be used in a way that suggests an official status:
every statement says the data come from the open data of a given day and may
lag the official register on Québec.ca.
"""

from __future__ import annotations

import logging
import re
import sqlite3
import unicodedata
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .. import degradation, names, provenance
from ..config import get_settings
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo, index_search
from .index_conn import PerThreadConnections
from .schemas import validate_raw
from .schemas.req_quebec import ReqQuebecBundle

logger = logging.getLogger(__name__)

SOURCE_ID = "req_quebec"

#: GLEIF's Registration Authority code for the Registre des entreprises.
REQ_RA_CODE: str = "RA000081"

#: The identifier scheme on both sides (decision 4): the ISO 3166-2 code, as
#: ``US-NY`` / ``US-CT`` are for those registers.
REQ_SCHEME = "CA-QC"
REQ_SCHEME_NAME = "Quebec enterprise number (NEQ) — Registraire des entreprises du Québec"

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

SOLE_PROPRIETORSHIP_FORM = "IND"

DATASET_URL = "https://www.donneesquebec.ca/recherche/dataset/registre-des-entreprises"
REGISTER_URL = (
    "https://www.quebec.ca/entreprises-et-travailleurs-autonomes/"
    "obtenir-renseignements-entreprise/recherche-registre-entreprises"
)

#: The legal forms, in English (the register's French in ``vocab``).
FORM_WORDS: dict[str, str] = {
    "APE": "non-profit legal person",
    "ASS": "association",
    "AU": "other",
    "AUG": "group of persons",
    "CIE": "business corporation or company",
    "COP": "cooperative",
    "IND": "sole proprietorship",
    "MUT": "mutual insurance company",
    "SEC": "limited partnership",
    "SENC": "general partnership",
    "SENCRL": "limited liability partnership",
    "SEP": "undeclared partnership",
    "SMU": "mutual benefit society",
    "SOC": "legal person not constituted in Quebec",
    "SYC": "syndicate of co-owners",
    "SYP": "professional syndicate",
}

#: The registration statuses, in English.
STATUS_WORDS: dict[str, str] = {
    "IM": "Registered",
    "RO": "Struck off by the Registraire",
    "RX": "Struck off by the Registraire (section 59)",
    "RD": "Struck off on request",
    "NI": "Not registered",
    "AI": "Notice of intention to incorporate",
}

#: Status → liveness. Only registration is a liveness: a strike-off can be
#: revoked and is not a dissolution (the module docstring).
STATUS_CLASS: dict[str, str] = {"IM": "live"}

#: Merger and split relationships, in English (``RELA_ASSUJ``).
RELATION_WORDS: dict[str, str] = {
    "CO": "conversion",
    "FO": "amalgamation",
    "FS": "short-form amalgamation",
    "IN": "integration",
    "RP": "replaced by",
    "SC": "split",
}

CHANGE_WORDS: dict[str, str] = {"CONTN": "continuation", "TRANS": "transformation"}

#: The regime's jurisdiction, read off the register's own words: the
#: ``REGIM_JURI`` values open with the jurisdiction ("QUÉBEC : Loi sur les
#: sociétés par actions …", "CANADA: Loi canadienne …").
REGIME_JURISDICTIONS: dict[str, tuple[str, str]] = {
    "QUÉBEC": ("Quebec, Canada", "CA-QC"),
    "CANADA": ("Canada", "CA"),
    "ALBERTA": ("Alberta, Canada", "CA-AB"),
    "COLOMBIE-BRITANNIQUE": ("British Columbia, Canada", "CA-BC"),
    "MANITOBA": ("Manitoba, Canada", "CA-MB"),
    "NOUVEAU-BRUNSWICK": ("New Brunswick, Canada", "CA-NB"),
    "NOUVELLE-ÉCOSSE": ("Nova Scotia, Canada", "CA-NS"),
    "NUNAVUT": ("Nunavut, Canada", "CA-NU"),
    "ONTARIO": ("Ontario, Canada", "CA-ON"),
    "SASKATCHEWAN": ("Saskatchewan, Canada", "CA-SK"),
    "TERRE-NEUVE ET LABRADOR": ("Newfoundland and Labrador, Canada", "CA-NL"),
    "TERRITOIRES DU NORD-OUEST": ("Northwest Territories, Canada", "CA-NT"),
    "YUKON": ("Yukon, Canada", "CA-YT"),
    "ÎLE-DU-PRINCE-ÉDOUARD": ("Prince Edward Island, Canada", "CA-PE"),
}

COVERAGE_NOT_IN_INDEX = (
    "This number is not in the Registre des entreprises open data as indexed. "
    "The file holds every enterprise the register has, struck-off records "
    "included, so the number is probably not a Quebec enterprise number."
)

#: Said wherever the register's data are shown (the REQ's user guide asks
#: that the data not be presented as having an official status).
LAG_NOTE = (
    "From the Registraire des entreprises du Québec's open data (file of {cut}), "
    "which may lag the official register at Québec.ca."
)


#: The dispatch key of a federal corporation reached through the bridge:
#: ``CA-CORP:358185``. Not a NEQ, and never asserted as one.
FEDERAL_KEY_PREFIX = "CA-CORP:"


def normalise_neq(raw: str) -> str:
    """The ten-digit NEQ for a filed value: ``1140 030 355`` → ``1140030355``.
    Raises ``ValueError`` for anything else, so the source is skipped rather
    than asked about a number it cannot hold."""
    digits = re.sub(r"\D", "", str(raw or ""))
    if len(digits) != 10:
        raise ValueError(f"not a NEQ: {raw!r}")
    return digits


def search_text(value: str | None) -> str:
    """The form names are searched in: accents removed, case-folded, words
    only (the FTS5 tokenizer removes diacritics too; this makes the query and
    the indexed text agree on punctuation)."""
    text = unicodedata.normalize("NFKD", value or "")
    text = "".join(c for c in text if not unicodedata.combining(c)).casefold()
    return " ".join(re.findall(r"\w+", text))


def regime_jurisdiction(words: str | None) -> tuple[str, str] | None:
    """The jurisdiction a regime's words name, or None ("Autre loi
    étrangère", a regime the table does not know)."""
    text = " ".join(str(words or "").split())
    if not text:
        return None
    if text.casefold().startswith("autre loi canadienne"):
        return ("Canada", "CA")
    if text.casefold().startswith("charte de l'ontario"):
        return REGIME_JURISDICTIONS["ONTARIO"]
    if ":" not in text:
        return None
    return REGIME_JURISDICTIONS.get(text.split(":", 1)[0].strip().upper())


def status_class(bundle: dict[str, Any]) -> str:
    """``live`` or ``unknown`` (a strike-off is never terminal here)."""
    return STATUS_CLASS.get(str(bundle.get("status") or "").strip().upper(), "unknown")


def is_sole_proprietorship(bundle: dict[str, Any]) -> bool:
    return str(bundle.get("form") or "").upper() == SOLE_PROPRIETORSHIP_FORM


def register_names(bundle: dict[str, Any]) -> list[str]:
    """Every name the register holds for the enterprise, current first."""
    out: list[str] = []
    rows = sorted(bundle.get("names") or [], key=lambda r: r.get("status") != "V")
    for row in rows:
        for text in (row.get("name"), row.get("other_language")):
            text = " ".join(str(text or "").split())
            if text and text not in out:
                out.append(text)
    return out


def current_name(bundle: dict[str, Any]) -> str | None:
    """The name in force: the legal name (``M``/``N``) before any other."""
    current = [r for r in bundle.get("names") or [] if r.get("status") == "V"]
    current.sort(key=lambda r: (r.get("type") not in ("M", "N"), r.get("type") == "A"))
    return current[0]["name"] if current else None


def name_check(legal_name: str | None, bundle: dict[str, Any]) -> str:
    """``agrees`` or ``differs``.

    An empty GLEIF name, or a sole proprietorship (the register holds no
    name of it), cannot contradict the number. Otherwise any name the
    register holds — current, former or the other-language version — must
    agree (``names.register_names_agree``).
    """
    wanted = " ".join(str(legal_name or "").split())
    held = register_names(bundle)
    if not wanted or not held or names.has_dense_script(wanted):
        return "agrees"
    for candidate in held:
        if names.register_names_agree(wanted, candidate) or names.register_names_agree(
            _form_folded(wanted), _form_folded(candidate)
        ):
            return "agrees"
    return "differs"


_FORM_FOLDS = {
    "incorporated": "inc", "incorporee": "inc", "limited": "ltd", "limitee": "ltee",
    "corporation": "corp", "company": "co", "compagnie": "cie",
}


def _form_folded(value: str) -> str:
    """``search_text`` with a legal form's long spelling folded to its short
    one (DELIFLAIR INCORPORATED is DELIFLAIR INC.)."""
    return " ".join(_FORM_FOLDS.get(w, w) for w in search_text(value).split())


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``REQ_QUEBEC_DB_FILE`` or the data-root default — one function, so the
    reader, the boot download and the sweep's ``requires_files`` agree."""
    from ..cache import data_root

    configured = get_settings().req_quebec_db_file
    return Path(configured) if configured else data_root() / "req_quebec.sqlite"


#: Per thread: an index search runs in a worker thread (``index_conn``).
_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().req_quebec_db_file:
            logger.warning("req_quebec: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "req_quebec: index at %s has an unexpected schema (want %s); ignoring",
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
    """The day the REQ wrote the file (the zip member's stamp)."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime(meta.get("cut") or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """Declare an index read as a snapshot: the file's day is the register's
    clock, ``built_at`` is ours (Phase 314)."""
    meta = read_meta() if meta is None else meta
    cut = meta.get("cut") or ""
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=(
            f"Registre des entreprises open data of {cut}" if cut
            else "Registre des entreprises open data"
        ),
    )


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed; keep it otherwise. Never raises — no index is a state this
    module models (``covers_lei`` is False, the source not announced)."""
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
    url = settings.req_quebec_db_url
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
        logger.warning("req_quebec: asset check/download failed: %s", exc)
        return {SOURCE_ID: f"failed: {exc}"}


def _vocab(conn: sqlite3.Connection, domain: str, code: str | None) -> str | None:
    if not code:
        return None
    row = conn.execute(
        "SELECT words FROM vocab WHERE domain = ? AND code = ?", (domain, code)
    ).fetchone()
    return str(row[0]) if row and row[0] else None


def federal_bridge(corp_id: str) -> dict[str, Any] | None:
    """The bridge's row for a federal corporation number: ``neq``, ``tier``
    (``date`` or ``postcode``), ``federal_date`` and ``date_kind``; None when
    the bridge holds none, or the index has no bridge (built without one)."""
    digits = re.sub(r"\D", "", str(corp_id or "")).lstrip("0")
    conn = _shared_conn()
    if conn is None or not digits:
        return None
    try:
        row = conn.execute(
            "SELECT corp_id, neq, tier, federal_date, date_kind FROM federal_bridge"
            " WHERE corp_id = ?", (int(digits),),
        ).fetchone()
    except sqlite3.Error:
        return None
    if row is None:
        return None
    return {**dict(row), "corp_id": str(row["corp_id"])}


def federal_key(corp_id: str) -> str | None:
    """The dispatch key for a federal corporation the bridge holds, or None."""
    bridge = federal_bridge(corp_id)
    return f"{FEDERAL_KEY_PREFIX}{bridge['corp_id']}" if bridge else None


def resolve_key(hit_id: str) -> tuple[str, dict[str, Any] | None] | None:
    """A dispatch key read: ``(neq, None)`` for a NEQ, ``(neq, bridge)`` for
    ``CA-CORP:<n>`` the bridge holds; None for anything else."""
    text = str(hit_id or "").strip()
    if text.upper().startswith(FEDERAL_KEY_PREFIX):
        bridge = federal_bridge(text[len(FEDERAL_KEY_PREFIX):])
        return (str(bridge["neq"]), bridge) if bridge else None
    try:
        return normalise_neq(text), None
    except ValueError:
        return None


def company_record(neq: str) -> dict[str, Any] | None:
    """The index's row for one NEQ, with its names, its merger and split
    partners (both directions), its continuations and the register's words
    for its codes."""
    conn = _shared_conn()
    if conn is None:
        return None
    row = conn.execute("SELECT * FROM company WHERE neq = ?", (neq,)).fetchone()
    if row is None:
        return None
    record = dict(row)
    record["names"] = [
        dict(r) for r in conn.execute(
            "SELECT name, other_language, status, type, start_on, end_on FROM name"
            " WHERE neq = ? ORDER BY rowid", (neq,),
        )
    ]
    related: list[dict[str, Any]] = []
    for r in conn.execute(
        "SELECT related_neq, related_name, code, effective_on FROM related WHERE neq = ?"
        " ORDER BY effective_on, rowid", (neq,),
    ):
        related.append({**dict(r), "direction": "component"})
    for r in conn.execute(
        "SELECT neq, code, effective_on FROM related WHERE related_neq = ?"
        " ORDER BY effective_on, rowid", (neq,),
    ):
        partner = str(r["neq"])
        name_row = conn.execute(
            "SELECT name FROM name WHERE neq = ? AND status = 'V' ORDER BY rowid LIMIT 1",
            (partner,),
        ).fetchone()
        related.append({
            "related_neq": partner,
            "related_name": name_row[0] if name_row else None,
            "code": r["code"],
            "effective_on": r["effective_on"],
            "direction": "result",
        })
    record["related"] = related
    record["changes"] = [
        {**dict(r), "regime_words": _vocab(conn, "REGIM_JURI", r["regime"])}
        for r in conn.execute(
            "SELECT kind, regime, other_regime, place, effective_on FROM change"
            " WHERE neq = ? ORDER BY effective_on, rowid", (neq,),
        )
    ]
    record["regime_words"] = _vocab(conn, "REGIM_JURI", record.get("regime"))
    record["regime_at_constitution_words"] = _vocab(
        conn, "REGIM_JURI", record.get("regime_at_constitution")
    )
    record["activity_words"] = _vocab(conn, "ACT_ECON", record.get("activity"))
    record["activity2_words"] = _vocab(conn, "ACT_ECON", record.get("activity2"))
    record["employees_words"] = _vocab(conn, "INTVAL_EMPLO_QUE", record.get("employees"))
    return record


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class ReqQuebecAdapter(SourceAdapter):
    """Source adapter for the Registre des entreprises du Québec (local index)."""

    id = SOURCE_ID
    supplies = frozenset({"identity", "status"})
    #: Placed under Quebec in the per-jurisdiction field tables.
    subdivision = "CA-QC"

    lookup_derivers = (
        LookupDeriver(frozenset({REQ_RA_CODE}), "ca_qc_neq", normalise_neq),
    )
    lookup_pass_legal_name = True

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="Registre des entreprises du Québec",
            homepage=DATASET_URL,
            description=(
                "Quebec's enterprise register, read from a twice-monthly index "
                "of the Registraire des entreprises' open data: the NEQ, "
                "names (current, former and in another language), legal form, "
                "registration status, legal regime, constitution date and "
                "place, the bankruptcy and unanimous-shareholder-agreement "
                "flags, economic activity, head office, and merger, split and "
                "continuation records. The open data carries no directors, "
                "shareholders or beneficial owners, and no name or address "
                "of a sole proprietorship. Licensed for non-commercial use "
                "only (CC BY-NC-SA 4.0); it may lag the official register."
            ),
            license="CC-BY-NC-SA-4.0",
            attribution=(
                "Contains data from the Registre des entreprises open data of the "
                "Registraire des entreprises du Québec (Données Québec), used under "
                "CC BY-NC-SA 4.0 (https://creativecommons.org/licenses/by-nc-sa/4.0/). "
                "The open data may lag the official register at Québec.ca; the "
                "Registraire des entreprises does not endorse OpenCheck or this use."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=True,
            country="CA",
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file, not on the LEI (the JAR gate)."""
        return index_available()

    # ------------------------------------------------------------------
    # Search
    # ------------------------------------------------------------------

    @index_search
    def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY or not (query or "").strip():
            return []
        conn = _shared_conn()
        if conn is None:
            return []
        try:
            try:
                neqs = [normalise_neq(query)] if re.fullmatch(r"[\d\s]+", query.strip()) else []
            except ValueError:
                neqs = []
            if not neqs:
                text = search_text(query)
                tokens = text.split()
                if not tokens:
                    return []
                match = " ".join('"' + t.replace('"', '""') + '"' for t in tokens)
                ids = [
                    r[0] for r in conn.execute(
                        "SELECT rowid FROM name_fts WHERE name_fts MATCH ? ORDER BY rank LIMIT 200",
                        (match,),
                    )
                ]
                if not ids:
                    return []
                marks = ",".join("?" * len(ids))
                neqs = list(dict.fromkeys(
                    str(r[0]) for r in conn.execute(
                        f"SELECT neq FROM name WHERE rowid IN ({marks}) ORDER BY rowid", ids
                    )
                ))[:50]
            records = [rec for rec in (company_record(n) for n in neqs) if rec]
        except sqlite3.Error:
            return []
        if not records:
            return []
        text = search_text(query)
        records.sort(key=lambda r: (
            text not in [search_text(n) for n in register_names(r)],
            status_class(r) != "live",
            len(current_name(r) or ""),
            r["neq"],
        ))
        declare_snapshot()
        return [self._search_hit(r) for r in records[:10]]

    @staticmethod
    def _search_hit(record: dict[str, Any]) -> SourceHit:
        neq = record["neq"]
        segments = [f"CA-QC {neq}"]
        form = FORM_WORDS.get(str(record.get("form") or ""))
        if form:
            segments.append(form)
        status = str(record.get("status") or "")
        if status and status != "IM":
            segments.append(STATUS_WORDS.get(status, status).lower())
        return SourceHit(
            source_id=SOURCE_ID,
            hit_id=neq,
            kind=SearchKind.ENTITY,
            name=current_name(record) or f"NEQ {neq}",
            summary=" · ".join(segments),
            identifiers={"ca_qc_neq": neq},
            raw={"neq": neq},
            is_stub=False,
            liveness="snapshot",
        )

    # ------------------------------------------------------------------
    # Fetch
    # ------------------------------------------------------------------

    def _stub(self, neq: str, legal_name: str) -> dict[str, Any]:
        """Nothing was read: no index, or not a number. Dropped by the pipeline."""
        return {
            "source_id": self.id,
            "neq": neq,
            "name": legal_name or "",
            "legal_name": legal_name,
            "names": [],
            "related": [],
            "changes": [],
            "link": DATASET_URL,
            "is_stub": True,
        }

    def _note(self, neq: str, legal_name: str, meta: dict[str, str], **extra: Any) -> dict[str, Any]:
        bundle = self._stub(neq, legal_name)
        bundle.update({"is_stub": False, "cut": meta.get("cut"), **extra})
        return bundle

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """Return the index's record for one NEQ.

        ``hit_id`` is the NEQ as the lookup derives it from GLEIF's
        ``registeredAs`` under RA000081, or ``CA-CORP:<n>`` for a federal
        corporation the bridge links to a NEQ; ``legal_name`` is GLEIF's
        name, used for the name gate and as the name of a sole
        proprietorship.
        """
        federal = str(hit_id or "").strip().upper().startswith(FEDERAL_KEY_PREFIX)
        if _shared_conn() is None:
            return self._stub("" if federal else re.sub(r"\D", "", str(hit_id or "")), legal_name)
        try:
            resolved = resolve_key(hit_id)
        except sqlite3.Error:
            resolved = None
        if resolved is None:
            if not federal:
                logger.warning("req_quebec: not a NEQ: %r", hit_id)
            # A corporation the bridge does not hold: nothing to say.
            return self._stub("", legal_name)
        neq, bridge = resolved
        try:
            row = company_record(neq)
            meta = read_meta()
            # Declared as soon as the index has answered: "not in it" is what the
            # read found, and a note card must say which snapshot was read.
            declare_snapshot(meta)
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The Registre des entreprises index could not be read; the card "
                "shows nothing from the register. This is not a confirmation "
                "that the register holds nothing.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(neq, legal_name)
        if row is None:
            if bridge is not None:
                return self._stub(neq, legal_name)
            return self._note(
                neq, legal_name, meta, not_found=True, coverage_note=COVERAGE_NOT_IN_INDEX
            )

        sole = str(row.get("form") or "") == SOLE_PROPRIETORSHIP_FORM
        name = current_name(row)
        bundle: dict[str, Any] = {
            **{k: v for k, v in row.items() if k != "neq"},
            "source_id": self.id,
            "neq": neq,
            "name": name or legal_name or f"NEQ {neq}",
            "name_withheld": sole,
            "legal_name": legal_name,
            "cut": meta.get("cut"),
            "link": DATASET_URL,
            "is_stub": False,
        }
        bundle["status_class"] = status_class(bundle)
        if bridge is not None:
            bundle["federal_bridge"] = bridge
            bundle["dispatch_key"] = f"{FEDERAL_KEY_PREFIX}{bridge['corp_id']}"
            if name_check(legal_name, bundle) != "agrees":
                # Our own match, and GLEIF's name disagrees: say nothing (D2).
                return self._stub(neq, legal_name)
        if name_check(legal_name, bundle) != "agrees":
            # A note card: the register's enterprise is not GLEIF's subject.
            # Its name is said, nothing is mapped and no identifier asserted.
            note = self._note(neq, legal_name, meta, name_mismatch=True, registered_name=name)
            validate_raw(SOURCE_ID, ReqQuebecBundle, note)
            return note
        validate_raw(SOURCE_ID, ReqQuebecBundle, bundle)
        return bundle
