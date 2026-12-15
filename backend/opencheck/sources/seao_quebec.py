"""Québec — SEAO, the public contracts Québec's public bodies publish.

The Secrétariat du Conseil du trésor publishes the contracts posted on the
Système électronique d'appel d'offres (SEAO) — by government departments and
agencies, the education and health networks, municipalities and other
municipal bodies — as open data on Données Québec. The Open Contracting
Partnership's Data Registry (publication 79) compiles them into one OCDS
``full.jsonl.gz``, retrieved monthly. This adapter answers one question from
it: **which Québec public bodies awarded this company what** — awards won,
never ownership.

What the file holds (measured on the retrieval of 3 Dec 2026)
-------------------------------------------------------------
423,343 compiled releases, May 2004 – Nov 2026, 572,214 awards (1,112
cancelled). No release id or ocid repeats in the compiled file (the
registry's 2021 note on duplicates is about the raw releases); the build
still keys an award on ``ocid`` + award id.

The join key is the NEQ
-----------------------
Suppliers carry no ``identifier``. The Québec enterprise number (NEQ) sits
in ``details.NEQ`` or ``details.neq`` — the spelling changes by period, and
no party carries both — on 89.6% of supplier parties. Party ids are bid ids
(``FO-746641``), unique to one process, so the NEQ is the only identifier
that follows a supplier from contract to contract. A value that is not ten
digits once non-digits are removed (zeros, ``0000000NA``, nine digits) is
dropped.

GLEIF files a Québec company's NEQ under ``RA000081`` (the REQ); 700 of 3,534
ISSUED LEIs there appear as suppliers. Federal (CBCA) companies registered in
Québec have a NEQ too, but GLEIF files their LEI under the Corporations
Canada number (``RA000072``), so they are not reached (decision D: a
separate ticket).

Personal data (decisions B and C)
---------------------------------
- Only suppliers with a valid NEQ are indexed; the rest can never be joined.
- **Sole proprietorships are dropped** at build time: a NEQ the REQ index
  holds as form ``IND``. SEAO names them by the proprietor's own name, which
  ``req_quebec`` never stores, so the build refuses to run without that
  index.
- No supplier name, address or contact is stored; the card is named from
  GLEIF or the REQ. Tenderers' losing bids are not read.

Values (decision E)
-------------------
Each award's published value (CAD), and a total said as OpenCheck's sum of
published award values — not money paid. Cancelled awards are left out and
counted. Contract amendments (supplementary spending, ``dépenses
supplémentaires``) are counted separately: the file gives their date and
reason, never an amount.

Links (decision F)
------------------
Each award links to its SEAO notice. The file still writes the old
``www.seao.ca`` host for 2004–2021 notices; that host no longer answers, and
the same ``ItemId`` opens on ``seao.gouv.qc.ca`` (checked in a browser,
14 Dec 2026), so the index keeps the ``ItemId`` and the link is rebuilt. The
dataset page on Données Québec is the attribution link.

Index, not live API
-------------------
SEAO has no supplier-searchable API. The index is built monthly by
``.github/workflows/refresh-seao-quebec-index.yml``
(``scripts/build_seao_quebec_index.py``), published as the
``seao-quebec-index`` release asset and downloaded at boot (``warm_index``).
Without it the source is not announced (``covers_lei``).

Licence: CC BY 4.0 (Données Québec, the publisher's own statement; the
registry agrees). Données Québec asks reusers not to suggest official status
or endorsement.
"""

from __future__ import annotations

import gzip
import heapq
import json
import logging
import os
import re
import sqlite3
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from .. import provenance
from ..config import get_settings
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.seao_quebec import SeaoQuebecBundle

logger = logging.getLogger(__name__)

#: GLEIF's registration authority for the Registraire des entreprises du
#: Québec, which files the bare ten-digit NEQ.
REQ_RA_CODE = "RA000081"


def _digits(raw: Any) -> str:
    return re.sub(r"\D", "", str(raw or ""))


def normalise_neq(raw: Any) -> str | None:
    """The ten-digit NEQ in a filed value, or None. ``0000000000`` is not one."""
    digits = _digits(raw)
    if len(digits) != 10 or len(set(digits)) == 1:
        return None
    return digits


def candidate_neq(registered_at: str, registered_as: str) -> str | None:
    """The NEQ GLEIF's (registeredAt, registeredAs) pair names, or None."""
    if registered_at != REQ_RA_CODE:
        return None
    return normalise_neq(registered_as)


def _dispatch_key(registered_at: str, registered_as: str) -> str | None:
    """What ``fetch`` is asked for: the NEQ the REQ filed, or
    ``CA-CORP:<n>`` for a federal corporation (RA000072) the REQ index's
    bridge holds; None otherwise."""
    neq = candidate_neq(registered_at, registered_as)
    if neq is not None:
        return neq
    from .corporations_canada import CA_CORP_RA_CODE, normalise_corp_id
    from .req_quebec import federal_key

    if registered_at != CA_CORP_RA_CODE:
        return None
    corp = normalise_corp_id(registered_as)
    return federal_key(corp) if corp.isdigit() else None


# ---------------------------------------------------------------------------
# Where the data is
# ---------------------------------------------------------------------------

REGISTRY_URL = "https://data.open-contracting.org/en/publication/79"
FULL_FILE_URL = "https://data.open-contracting.org/en/publication/79/download?name=full.jsonl.gz"
#: Decision F: the attribution link is the dataset page, not a file.
DATASET_URL = "https://www.donneesquebec.ca/recherche/dataset/systeme-electronique-dappel-doffres-seao"
SEAO_HOME = "https://seao.gouv.qc.ca/"
NOTICE_URL = "https://seao.gouv.qc.ca/avis-resultat-recherche/consulter?ItemId={item}"
LICENSE_ID = "CC-BY-4.0"

#: Bumped whenever the index tables change shape.
INDEX_SCHEMA_VERSION = "1"

TOP_BUYERS = 5
LATEST_KEPT = 8
LARGEST_KEPT = 4
TITLE_CHARS = 140

_ITEM_ID = re.compile(r"ItemId=([0-9a-fA-F-]{36})")


def notice_url(item: str | None) -> str:
    """The SEAO notice for an ``ItemId``, or ''."""
    return NOTICE_URL.format(item=item) if item else ""


def _item_id(tender: dict[str, Any]) -> str | None:
    for doc in tender.get("documents") or []:
        match = _ITEM_ID.search(str(doc.get("url") or ""))
        if match:
            return match.group(1).lower()
    return None


#: ``tender.procurementMethodDetails`` → a one-letter code. Matched on words,
#: because the file spells the same method with straight and curly
#: apostrophes and with "suite à" / "à la suite de".
METHOD_WORDS = {
    "G": "Direct award (gré à gré)",
    "O": "Public call for tenders",
    "I": "Call for tenders by invitation",
    "M": "Mandated or grouped purchase",
    "T": "Transport infrastructure contract",
    "N": "Public call for tenders not published on SEAO",
    "Q": "Request for prices from qualified firms",
}


def method_code(details: Any) -> str:
    text = str(details or "").lower().replace("’", "'")
    if not text:
        return ""
    if "gré à gré" in text:
        return "G"
    if "non publié" in text:
        return "N"
    if "achat mandaté" in text or "regroupement" in text:
        return "M"
    if "infrastructures de transport" in text:
        return "T"
    if "entreprises qualifiées" in text:
        return "Q"
    if "invitation" in text:
        return "I"
    if "appel d'offres" in text:
        return "O"
    return ""


CATEGORY_WORDS = {"goods": "Goods", "services": "Services", "works": "Works"}


def _amount(value: Any) -> int | None:
    """``1455272.31`` → whole dollars, half up. Unreadable → None."""
    if value is None:
        return None
    try:
        return int(Decimal(str(value)).quantize(Decimal(1), rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, TypeError):
        return None


def _day(stamp: Any) -> str | None:
    text = str(stamp or "").strip()
    return text[:10] if re.fullmatch(r"\d{4}-\d{2}-\d{2}.*", text) else None


def clean_text(text: Any, limit: int) -> str:
    folded = " ".join(str(text or "").split())
    return folded if len(folded) <= limit else folded[: limit - 1].rstrip() + "…"


def _party_neq(party: dict[str, Any]) -> str | None:
    details = party.get("details") or {}
    raw = details.get("NEQ")
    if raw in (None, ""):
        raw = details.get("neq")
    return normalise_neq(raw)


def _municipal(party: dict[str, Any] | None) -> str:
    details = (party or {}).get("details") or {}
    flag = details.get("municipal", details.get("Municipal"))
    return {"1": "M", "0": "Q"}.get(str(flag), "")


BUYER_KIND_WORDS = {"M": "Municipal", "Q": "Provincial"}


def buyer_name_key(name: str) -> str:
    """``Ville de Lévis.`` and ``VILLE DE LÉVIS`` → one key."""
    return " ".join(name.casefold().rstrip(". ").split())


# ---------------------------------------------------------------------------
# Index build
# ---------------------------------------------------------------------------


class IndexBuildError(RuntimeError):
    """The file is not what the index builder understands."""


@dataclass
class _Supplier:
    awards: int = 0
    value: int = 0
    no_value: int = 0
    direct: int = 0
    amended: int = 0
    first: str = "9999-99-99"
    last: str = "0000-00-00"
    # buyer id → [awards, value]
    buyers: dict[int, list[int]] = field(default_factory=dict)
    latest: list[tuple[str, str, int, tuple[Any, ...]]] = field(default_factory=list)
    largest: list[tuple[int, str, int, tuple[Any, ...]]] = field(default_factory=list)


def _keep(heap: list[Any], entry: Any, size: int) -> None:
    if len(heap) < size:
        heapq.heappush(heap, entry)
    elif entry > heap[0]:
        heapq.heapreplace(heap, entry)


def iter_releases(path: Path | str) -> Iterator[dict[str, Any]]:
    """The compiled releases in a registry ``.jsonl`` or ``.jsonl.gz``."""
    path = Path(path)
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as fh:  # type: ignore[operator]
        for line in fh:
            line = line.strip()
            if line:
                yield json.loads(line)


def sole_proprietorships_from_req(req_index: Path | str) -> Callable[[str], bool]:
    """A test for "this NEQ is a sole proprietorship", read from the
    ``req_quebec`` index (form ``IND``). Raises when the index cannot be read:
    decision B depends on it, so no index is built without it."""
    path = Path(req_index)
    if not path.exists():
        raise IndexBuildError(f"the req_quebec index is needed to drop sole proprietorships: {path}")
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        neqs = {str(r[0]) for r in conn.execute("SELECT neq FROM company WHERE form = 'IND'")}
    except sqlite3.Error as exc:
        raise IndexBuildError(f"not a req_quebec index: {path}") from exc
    finally:
        conn.close()
    if not neqs:
        raise IndexBuildError(f"the req_quebec index at {path} lists no sole proprietorship")
    return neqs.__contains__


def build_index(
    releases: Iterable[dict[str, Any]],
    out_path: Path | str,
    *,
    is_sole_proprietorship: Callable[[str], bool],
    source_meta: dict[str, str] | None = None,
) -> dict[str, str]:
    """Build the SQLite index from compiled releases.

    Written beside ``out_path`` and renamed into place, so a reader never sees
    a half-built file. Returns the ``meta`` table.
    """
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    counts = {
        k: 0
        for k in (
            "releases", "awards", "awards_cancelled", "awards_repeated",
            "supplier_refs", "supplier_refs_neq", "supplier_refs_sole_proprietor",
            "awards_without_neq", "awards_shared", "awards_without_value", "awards_amended",
        )
    }
    suppliers: dict[str, _Supplier] = {}
    buyers: dict[str, int] = {}
    buyer_rows: dict[int, tuple[str, str]] = {}
    seen: set[str] = set()
    data_to = ""

    for release in releases:
        counts["releases"] += 1
        ocid = str(release.get("ocid") or release.get("id") or "")
        parties = {str(p.get("id")): p for p in release.get("parties") or [] if p.get("id")}
        buyer_ref = release.get("buyer") or {}
        # One public body has many portal ids (``OP-…``, one per account),
        # so buyers are told apart by name, as SEAO prints it.
        name = " ".join(str(buyer_ref.get("name") or "").split())
        buyer_key = buyer_name_key(name)
        buyer: int | None = None
        if buyer_key:
            if buyer_key not in buyers:
                buyers[buyer_key] = len(buyers) + 1
            buyer = buyers[buyer_key]
            if buyer not in buyer_rows:
                buyer_rows[buyer] = (name.rstrip(". "), _municipal(parties.get(str(buyer_ref.get("id")))))
        tender = release.get("tender") or {}
        item = _item_id(tender)
        title = clean_text(tender.get("title"), TITLE_CHARS)
        method = method_code(tender.get("procurementMethodDetails"))
        category = str(tender.get("mainProcurementCategory") or "")
        category = category if category in CATEGORY_WORDS else ""
        amendments: dict[str, int] = {}
        for contract in release.get("contracts") or []:
            award_id = str(contract.get("awardID") or "")
            if award_id:
                amendments[award_id] = amendments.get(award_id, 0) + len(contract.get("amendments") or [])
        for award in release.get("awards") or []:
            counts["awards"] += 1
            award_id = str(award.get("id") or "")
            key = f"{ocid}/{award_id}"
            if key in seen:
                counts["awards_repeated"] += 1
                continue
            seen.add(key)
            if str(award.get("status") or "") == "cancelled":
                counts["awards_cancelled"] += 1
                continue
            neqs: list[str] = []
            for sup in award.get("suppliers") or []:
                counts["supplier_refs"] += 1
                party = parties.get(str(sup.get("id") or ""))
                neq = _party_neq(party) if party else None
                if neq is None:
                    continue
                if is_sole_proprietorship(neq):
                    counts["supplier_refs_sole_proprietor"] += 1  # decision B
                    continue
                counts["supplier_refs_neq"] += 1
                if neq not in neqs:
                    neqs.append(neq)
            if not neqs:
                counts["awards_without_neq"] += 1
                continue
            day = _day(award.get("date"))
            if day and day > data_to:
                data_to = day
            value = _amount((award.get("value") or {}).get("amount"))
            counts["awards_without_value"] += value is None
            shared = len(neqs) > 1
            counts["awards_shared"] += shared
            n_amend = amendments.get(award_id, 0)
            counts["awards_amended"] += n_amend > 0
            record = (day, ocid, item, buyer, title, value, method or None, category or None, n_amend, len(neqs) - 1)
            for neq in neqs:
                sup = suppliers.setdefault(neq, _Supplier())
                sup.awards += 1
                if value is None:
                    sup.no_value += 1
                else:
                    sup.value += value
                sup.direct += method == "G"
                sup.amended += n_amend > 0
                if day:
                    sup.first = min(sup.first, day)
                    sup.last = max(sup.last, day)
                if buyer is not None:
                    tally = sup.buyers.setdefault(buyer, [0, 0])
                    tally[0] += 1
                    tally[1] += value or 0
                seq = counts["awards"]  # a tie-break, so a record is never compared
                _keep(sup.latest, (day or "", key, seq, record), LATEST_KEPT)
                _keep(sup.largest, (value or 0, key, seq, record), LARGEST_KEPT)

    if counts["supplier_refs_neq"] < 1:
        raise IndexBuildError("no supplier carries a valid NEQ — not the SEAO file shape")

    tmp = out_path.with_name(out_path.name + ".building")
    if tmp.exists():
        tmp.unlink()
    conn = sqlite3.connect(str(tmp))
    conn.executescript(_SCHEMA)
    buyers_used: set[int] = set()
    for neq, sup in suppliers.items():
        key_neq = int(neq)
        conn.execute(
            "INSERT INTO supplier VALUES (?,?,?,?,?,?,?,?,?)",
            (
                key_neq, sup.awards, sup.value, len(sup.buyers),
                sup.first if sup.first != "9999-99-99" else None,
                sup.last if sup.last != "0000-00-00" else None,
                sup.no_value, sup.direct, sup.amended,
            ),
        )
        ranked = sorted(sup.buyers.items(), key=lambda kv: (-kv[1][1], -kv[1][0], kv[0]))
        for bid, (n, total) in ranked[:TOP_BUYERS]:
            buyers_used.add(bid)
            conn.execute("INSERT INTO supplier_buyer VALUES (?,?,?,?)", (key_neq, bid, n, total))
        kept: dict[str, tuple[Any, ...]] = {}
        for _rank, award_key, _seq, row in (*sup.latest, *sup.largest):
            kept[award_key] = row
        for award_key, row in kept.items():
            day, ocid, item, bid, title, value, method, category, n_amend, others = row
            if bid is not None:
                buyers_used.add(bid)
            conn.execute(
                "INSERT INTO award VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (key_neq, award_key, ocid, item, day, bid, title, value, method, category, n_amend, others),
            )
    conn.executemany(
        "INSERT INTO buyer VALUES (?,?,?)",
        [(b, *buyer_rows.get(b, ("", ""))) for b in sorted(buyers_used)],
    )
    stored = conn.execute("SELECT COUNT(*) FROM supplier").fetchone()[0]
    meta = {
        "schema_version": INDEX_SCHEMA_VERSION,
        "built_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "build_seconds": f"{time.monotonic() - started:.1f}",
        "data_to": data_to,
        "suppliers": str(stored),
        **{k: str(v) for k, v in counts.items()},
        **(source_meta or {}),
    }
    conn.executemany("INSERT INTO meta VALUES (?, ?)", list(meta.items()))
    conn.commit()
    conn.execute("VACUUM")
    conn.close()
    os.replace(tmp, out_path)
    logger.info("seao_quebec: index built at %s: %s suppliers", out_path, stored)
    return meta


_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE supplier (
    neq INTEGER PRIMARY KEY,
    awards INTEGER NOT NULL,
    value_cad INTEGER NOT NULL,
    buyers INTEGER NOT NULL,
    first_date TEXT,
    last_date TEXT,
    no_value INTEGER NOT NULL,
    direct INTEGER NOT NULL,
    amended INTEGER NOT NULL
);
CREATE TABLE buyer (id INTEGER PRIMARY KEY, name TEXT, kind TEXT);
CREATE TABLE supplier_buyer (
    neq INTEGER NOT NULL,
    buyer INTEGER NOT NULL,
    awards INTEGER NOT NULL,
    value_cad INTEGER NOT NULL,
    PRIMARY KEY (neq, buyer)
) WITHOUT ROWID;
CREATE TABLE award (
    neq INTEGER NOT NULL,
    key TEXT NOT NULL,
    ocid TEXT,
    item TEXT,
    awarded TEXT,
    buyer INTEGER,
    title TEXT,
    value_cad INTEGER,
    method TEXT,
    category TEXT,
    amendments INTEGER NOT NULL,
    other_suppliers INTEGER NOT NULL,
    PRIMARY KEY (neq, key)
) WITHOUT ROWID;
"""


# ---------------------------------------------------------------------------
# Where the index lives, and getting it onto the host
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``SEAO_QUEBEC_DB_FILE`` or the data-root default."""
    from ..cache import data_root

    configured = get_settings().seao_quebec_db_file
    return Path(configured) if configured else data_root() / "seao_quebec.sqlite"


_SHARED: dict[str, sqlite3.Connection | None] = {}


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().seao_quebec_db_file:
            logger.warning("seao_quebec: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning("seao_quebec: index at %s has an unexpected schema; ignoring", path)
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


def _moment(text: str | None) -> datetime | None:
    try:
        return datetime.fromisoformat(str(text or "")).replace(tzinfo=UTC) if text else None
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """The registry's retrieval is the cut; the build is our clock."""
    meta = read_meta() if meta is None else meta
    cut = provenance.parse_moment(meta.get("source_last_modified")) or _moment(meta.get("data_to"))
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut,
        detail="SEAO public contracts (OCDS), via the OCP Data Registry",
    )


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
    url = settings.seao_quebec_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"seao_quebec": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"seao_quebec": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"seao_quebec": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("seao_quebec: asset check/download failed: %s", exc)
        return {"seao_quebec": f"failed: {exc}"}


# ---------------------------------------------------------------------------
# Reading one supplier
# ---------------------------------------------------------------------------


def supplier_record(neq: str) -> dict[str, Any] | None:
    """Everything the index holds for one NEQ, or None."""
    conn = _shared_conn()
    if conn is None:
        return None
    key = int(neq)
    row = conn.execute("SELECT * FROM supplier WHERE neq = ?", (key,)).fetchone()
    if row is None:
        return None
    supplier = dict(row)
    supplier["neq"] = neq
    award_rows = conn.execute("SELECT * FROM award WHERE neq = ?", (key,)).fetchall()
    buyer_rows = conn.execute(
        "SELECT * FROM supplier_buyer WHERE neq = ? ORDER BY value_cad DESC, awards DESC",
        (key,),
    ).fetchall()
    wanted = {r["buyer"] for r in (*award_rows, *buyer_rows) if r["buyer"] is not None}
    info: dict[int, sqlite3.Row] = {}
    if wanted:
        marks = ",".join("?" * len(wanted))
        info = {
            r["id"]: r
            for r in conn.execute(f"SELECT * FROM buyer WHERE id IN ({marks})", list(wanted))
        }

    def buyer_fields(bid: int | None) -> dict[str, str]:
        b = info.get(bid) if bid is not None else None
        if b is None:
            return {"name": "", "kind": ""}
        return {"name": b["name"] or "", "kind": BUYER_KIND_WORDS.get(b["kind"] or "", "")}

    buyers = [
        {**buyer_fields(r["buyer"]), "awards": r["awards"], "value_cad": r["value_cad"]}
        for r in buyer_rows
    ]
    awards = []
    for r in award_rows:
        b = buyer_fields(r["buyer"])
        awards.append({
            "key": r["key"],
            "ocid": r["ocid"] or "",
            "url": notice_url(r["item"]),
            "awarded": r["awarded"],
            "buyer": b["name"],
            "buyer_kind": b["kind"],
            "title": r["title"] or "",
            "value_cad": r["value_cad"],
            "method": METHOD_WORDS.get(r["method"] or "", ""),
            "category": CATEGORY_WORDS.get(r["category"] or "", ""),
            "amendments": r["amendments"],
            "other_suppliers": r["other_suppliers"],
        })
    awards.sort(key=lambda a: (a["awarded"] or "", a["key"]), reverse=True)
    return {"supplier": supplier, "buyers": buyers, "awards": awards}


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class SeaoQuebecAdapter(SourceAdapter):
    """SEAO public contracts, via the NEQ GLEIF files under RA000081."""

    id = "seao_quebec"
    #: The re-fetch behind /deepen and the export passes GLEIF's name too
    #: (``_legal_name_kwargs``): the bundle stores no supplier name, so
    #: without it the mapper names nothing (or a bare number).
    lookup_pass_legal_name = True
    supplies = frozenset({"identity"})

    # No ``lookup_derivers``: procurement is reached the way TED, AusTender
    # and Compras.gov.br are, from ``_dispatch`` via ``fetch_by_identifiers``.
    # ``req_quebec`` owns RA000081 as the register.

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="SEAO — Québec public contracts",
            homepage=DATASET_URL,
            description=(
                "Contracts awarded by Québec public bodies — government "
                "departments and agencies, the education and health networks "
                "and municipalities — as published on the Système électronique "
                "d'appel d'offres (SEAO), from the Open Contracting "
                "Partnership's Data Registry copy, rebuilt monthly. For a "
                "company (by its NEQ): its latest and largest awards with "
                "buyer, published value, procurement method and a link to the "
                "SEAO notice, plus totals since 2004. Awards won, not "
                "ownership. Sole proprietorships are left out."
            ),
            license=LICENSE_ID,
            attribution=(
                "Contains information from \"Système électronique d'appel "
                "d'offres (SEAO)\", published by the Secrétariat du Conseil du "
                "trésor on Données Québec under CC BY 4.0, via the Open "
                "Contracting Partnership's Data Registry. OpenCheck is not "
                "endorsed by the Gouvernement du Québec."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=False,
            # None, like every non-register source: knowability rows are about
            # what a register publishes on owners, not procurement.
            country=None,
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file (the ChileCompra rule)."""
        return index_available()

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        """Not name-searchable: reached from the NEQ GLEIF files."""
        return []

    def _bundle(self, neq: str, legal_name: str, **extra: Any) -> dict[str, Any]:
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "neq": neq,
            "legal_name": legal_name or "",
            "supplier": None,
            "buyers": [],
            "awards": [],
            "data_to": None,
            "link": DATASET_URL,
            "registry_url": REGISTRY_URL,
            "not_found": False,
            "is_stub": True,
        }
        bundle.update(extra)
        return bundle

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """What SEAO's contracts say about one company, by its NEQ, or by
        ``CA-CORP:<n>`` for a federal corporation the REQ index's bridge
        links to a NEQ (the federal companies ticket): the bundle then
        carries the bridge, so every surface says the link is OpenCheck's."""
        from . import req_quebec

        bridge: dict[str, Any] | None = None
        if str(hit_id or "").strip().upper().startswith(req_quebec.FEDERAL_KEY_PREFIX):
            resolved = req_quebec.resolve_key(hit_id)
            if resolved is None:
                return self._bundle("", legal_name)
            hit_id, bridge = resolved
        neq = normalise_neq(hit_id)
        if neq is None:
            return self._bundle("", legal_name)
        bundle = await self._fetch_neq(neq, legal_name)
        if bridge is not None and bundle.get("supplier"):
            bundle["federal_bridge"] = bridge
            bundle["dispatch_key"] = f"{req_quebec.FEDERAL_KEY_PREFIX}{bridge['corp_id']}"
        return bundle

    async def _fetch_neq(self, neq: str, legal_name: str) -> dict[str, Any]:
        if _shared_conn() is None:
            return self._bundle(neq, legal_name)
        meta = read_meta()
        declare_snapshot(meta)
        extra = {"data_to": meta.get("data_to") or None}
        found = supplier_record(neq)
        if found is None:
            return self._bundle(neq, legal_name, not_found=True, is_stub=False, **extra)
        bundle = self._bundle(neq, legal_name, is_stub=False, **extra, **found)
        validate_raw(self.id, SeaoQuebecBundle, bundle)
        return bundle

    @staticmethod
    def applies_to(registered_at: str, registered_as: str) -> bool:
        """The REQ filing a valid NEQ, or Corporations Canada filing a
        corporation the REQ index's bridge links to a NEQ. Asked before
        dispatch, so a company outside Québec is never announced as checked
        against SEAO."""
        return _dispatch_key(registered_at, registered_as) is not None

    async def fetch_by_identifiers(
        self,
        lei: str,
        registered_as: str,
        registered_at: str,
        *,
        legal_name: str = "",
    ) -> dict[str, Any] | None:
        """The pipeline's entry point (the TED / ChileCompra shape)."""
        key = _dispatch_key(registered_at, registered_as)
        if key is None:
            return None
        return await self.fetch(key, legal_name=legal_name)
