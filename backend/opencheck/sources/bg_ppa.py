"""Bulgaria — public contracts from CAIS EOP, the Public Procurement Agency's open data.

The Public Procurement Agency (Агенция по обществени поръчки, АОП) runs the
Centralised Automated Information System "Electronic Public Procurement"
(ЦАИС ЕОП, CAIS EOP), which every Bulgarian contracting authority has used
since 2020. The agency publishes what CAIS EOP holds in an open store,
``https://storage.eop.bg/open-data-<period>/``, one bucket per day, month and
year. This adapter answers one question from it: **which Bulgarian public
bodies signed contracts with this company** — contracts won, never ownership.

Two formats, one card (decision C on the ticket)
------------------------------------------------
* **JSON** (``договори``, contracts): one row per contract or lot, published
  for everything since 1 January 2020 (the agency's JSON publishing rules,
  v1.1 of 1 Dec 2026, § 3.A). Read for contracts published **before**
  ``OCDS_FROM``.
* **OCDS** (``обявления … съгласно стандарт OCDS``): release packages, only
  from 1 January 2026 (the OCDS publishing rules, v1.2). Read for every
  contract published from ``OCDS_FROM``. The OCP Data Registry's copy
  (publication 162) is this same file, retrieved monthly.

A contract has the same id in both (the JSON ``contractNumber`` is the OCDS
``contracts[].id``; measured on 10 Dec 2026: 137 of 137), so an OCDS
amendment of a contract first published as JSON in 2025 replaces it rather
than adding a second.

The join key is the ЕИК
-----------------------
GLEIF files a Bulgarian company's ЕИК (UIC) under the Registry Agency
(``RA000065``), the BULSTAT register (``RA000730``) and the register of
public-benefit non-profits (``RA000731``) — ``bg_tr.BG_RA_CODES``. A supplier
is read only on a nine-digit number that passes the ЕИК check digit, or a
13-digit BULSTAT branch code reduced to its nine-digit root. Measured on
14 Dec 2026: 310 of 3,727 ISSUED Bulgarian LEIs are suppliers.

What is never read (decision A)
-------------------------------
The OCDS labels every supplier identifier ``BG-EIK``, foreign numbers and
placeholders (``0``, ``99999999``, ``.............``) included; an OCDS
supplier whose address is outside Bulgaria is not read. A natural person's
identifier is withheld ("не се публикува") but their name, street address
and email are published; the JSON files carry ten-digit numbers, some of
which pass the ЕГН (personal number) checksum. None of that is read: no
supplier name, address, contact point or ten-digit number is stored, and a
ten-digit number in a contract title is removed. Sole traders (ЕТ) with an
ЕИК are read, as the Commercial Register publishes them.

Values
------
Contract values as published, in the currency published: BGN until 2025,
EUR from 2026 (the euro changeover). Totals are kept per currency and never
added together; ``RANK_BGN_PER_EUR`` (the fixed conversion rate) is used only
to pick the largest contracts. A contract shared by several suppliers (a
consortium) counts its whole value for each. A framework agreement the JSON
files mark (``isFrameworkAgreement``) is counted but its value is never summed
or ranked: it is the agreement's, shared by all its parties (one Ministry of
Health agreement of 2025 reads BGN 2.56 billion across 16 suppliers). The
OCDS files carry no such mark.

Index, not live API
-------------------
The store has no supplier search, only period files, so the index is built
weekly by ``.github/workflows/refresh-bg-ppa-index.yml``
(``scripts/build_bg_ppa_index.py``) from the yearly JSON files and the
monthly and daily OCDS files, published as the ``bg-ppa-index`` release
asset and downloaded at boot (``warm_index``). Without it the source is not
announced (``covers_lei``).

Licence: CC0-1.0 (both publishing rules, § 6 and § 7; the OCDS package's
``license``).
"""

from __future__ import annotations

import heapq
import json
import logging
import os
import re
import sqlite3
import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from .. import provenance
from ..config import get_settings
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .bg_tr import BG_RA_CODES, eik_check_digit, normalise_eik
from .schemas import validate_raw
from .schemas.bg_ppa import BgPpaBundle

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Where the data is
# ---------------------------------------------------------------------------

STORE_URL = "https://storage.eop.bg"
PORTAL_URL = "https://app.eop.bg/today/reporting/open-data"
#: The procurement's public page on CAIS EOP (checked 14 Dec 2026 on 280588).
TENDER_URL = "https://app.eop.bg/today/{}"
RULES_URL = "https://www2.aop.bg/e-uslugi/otvoreni-danni-ot-rop/"
REGISTRY_URL = "https://data.open-contracting.org/en/publication/162"
LICENSE_ID = "CC0-1.0"

#: Contracts published from this day are read from the OCDS files, earlier
#: ones from the JSON files. The OCDS files begin here.
OCDS_FROM = "2026-01-01"
#: The JSON files begin here (CAIS EOP's first year).
JSON_FROM_YEAR = 2020

#: Bumped whenever the index tables change shape.
INDEX_SCHEMA_VERSION = "1"

TOP_BUYERS = 5
LATEST_KEPT = 8
LARGEST_KEPT = 4
TITLE_CHARS = 160

#: BGN per EUR, the rate fixed for the changeover. Used only to rank
#: contracts by size; no figure is ever converted on the card.
RANK_BGN_PER_EUR = Decimal("1.95583")

#: An OCDS supplier address in Bulgaria, or none given.
_BG_COUNTRY = {"", "BGR", "BG", "БЪЛГАРИЯ", "BULGARIA"}

#: A ten-digit number (an ЕГН is one) written in free text.
_TEN_DIGITS = re.compile(r"(?<!\d)\d{10}(?!\d)")

#: The JSON files' procedure → the English said on the card. Anything else
#: is shown as filed.
PROCEDURE_WORDS = {
    "Открита процедура": "Open procedure",
    "Публично състезание": "Public competition",
    "Събиране на оферти с обява": "Collection of offers by announcement",
    "Покана до определени лица": "Invitation to selected persons",
    "Пряко договаряне": "Direct negotiation",
    "Вътрешен конкурентен избор по РС": "Call-off under a framework agreement",
    "Договаряне без предварително обявление": "Negotiation without prior notice",
    "Договаряне без публикуване на обявление за поръчка": "Negotiation without a published notice",
    "Договаряне с публикуване на обявление за поръчка": "Negotiation with a published notice",
    "Договаряне с предварителна покана за участие": "Negotiation with a prior call for competition",
    "Договаряне без предварителна покана за участие": "Negotiation without a prior call for competition",
    "Договаряне с предварителна покана за участие по КС": "Negotiation with a prior call (qualification system)",
    "Ограничена процедура": "Restricted procedure",
    "Ограничена процедура по ДСП": "Restricted procedure (dynamic purchasing system)",
    "Ограничена процедура по КС": "Restricted procedure (qualification system)",
    "Състезателна процедура с договаряне": "Competitive procedure with negotiation",
    "Състезателен диалог": "Competitive dialogue",
    "Партньорство за иновации": "Innovation partnership",
    "Конкурс за проект - открит": "Design contest (open)",
    "Конкурс за проект - ограничен": "Design contest (restricted)",
}
#: OCDS ``tender.procurementMethod`` → the card's words.
OCDS_METHOD_WORDS = {
    "open": "Open procedure",
    "selective": "Selective procedure",
    "limited": "Limited procedure",
    "direct": "Direct award",
}


# ---------------------------------------------------------------------------
# Identifiers, text, values and dates
# ---------------------------------------------------------------------------


def eik_root(raw: Any) -> str | None:
    """The nine-digit ЕИК a supplier number names, or None.

    Nine digits with the right check digit, or a 13-digit BULSTAT branch code
    whose first nine are one. Never a ten-digit number (a person's ЕГН is
    one), a placeholder or a foreign number.
    """
    code = normalise_eik(raw)
    if len(code) not in (9, 13) or len(set(code[:9])) == 1:
        return None
    root = code[:9]
    return root if eik_check_digit(root[:8]) == int(root[8]) else None


def candidate_eik(registered_at: str, registered_as: str) -> str | None:
    """The ЕИК GLEIF's (registeredAt, registeredAs) pair names, or None."""
    if registered_at not in BG_RA_CODES:
        return None
    return eik_root(registered_as)


def clean_text(text: Any, limit: int = TITLE_CHARS) -> str:
    """Whitespace folded, any ten-digit number removed, cut to ``limit``."""
    folded = " ".join(str(text or "").split())
    folded = _TEN_DIGITS.sub("[number removed]", folded)
    return folded if len(folded) <= limit else folded[: limit - 1].rstrip() + "…"


def parse_amount(value: Any) -> int | None:
    """``"17678500,00"`` / ``150500.0`` → whole units, half up. Unreadable → None."""
    if value is None or value == "":
        return None
    text = str(value).replace(" ", "").replace(" ", "")
    if "," in text:
        text = text.replace(".", "").replace(",", ".")
    try:
        return int(Decimal(text).quantize(Decimal(1), rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError):
        return None


def parse_day(value: Any) -> str | None:
    """``29.05.2025`` or an ISO timestamp → ``2025-05-29``; else None."""
    text = str(value or "").strip()
    match = re.fullmatch(r"(\d{2})\.(\d{2})\.(\d{4})", text)
    if match:
        return f"{match.group(3)}-{match.group(2)}-{match.group(1)}"
    return text[:10] if re.match(r"\d{4}-\d{2}-\d{2}", text) else None


def _rank_value(value: int | None, currency: str) -> Decimal:
    if value is None:
        return Decimal(0)
    if currency == "EUR":
        return Decimal(value)
    if currency == "BGN":
        return Decimal(value) / RANK_BGN_PER_EUR
    return Decimal(0)


# ---------------------------------------------------------------------------
# Reading the two formats into one contract shape
# ---------------------------------------------------------------------------


@dataclass
class Contract:
    """One contract as the index reads it, whichever format it came from."""

    key: str
    published: str
    signed: str | None
    tender_id: str
    procurement_number: str
    buyer_name: str
    buyer_eik: str
    title: str
    value: int | None
    currency: str
    procedure: str
    ted: bool
    eu_funded: bool
    suppliers: list[str]
    fmt: str
    #: A framework agreement as the JSON files mark it: its value is the
    #: agreement's, shared by its parties, so it is never summed.
    framework: bool = False


@dataclass
class ReadCounts:
    """What the readers saw, for the index's ``meta`` table."""

    json_rows: int = 0
    json_rows_from_ocds_period: int = 0
    json_rows_without_supplier: int = 0
    ocds_releases: int = 0
    ocds_contracts: int = 0
    supplier_entries: int = 0
    supplier_entries_eik: int = 0
    supplier_entries_withheld: int = 0
    supplier_entries_ten_digit: int = 0
    supplier_entries_abroad: int = 0
    supplier_entries_other: int = 0

    def supplier(self, raw: Any) -> str | None:
        """Count one supplier number and return its ЕИК, if it is one."""
        self.supplier_entries += 1
        root = eik_root(raw)
        if root:
            self.supplier_entries_eik += 1
            return root
        digits = re.sub(r"\D", "", str(raw or ""))
        if not digits:
            self.supplier_entries_withheld += 1  # "не се публикува": a person
        elif len(digits) == 10:
            self.supplier_entries_ten_digit += 1  # never read: may be an ЕГН
        else:
            self.supplier_entries_other += 1
        return None


def contracts_from_json(rows: Iterable[dict[str, Any]], counts: ReadCounts) -> Iterator[Contract]:
    """Contracts from a JSON ``договори`` file (a list of rows)."""
    for row in rows:
        counts.json_rows += 1
        published = parse_day(row.get("publicationDate")) or ""
        if published >= OCDS_FROM:
            counts.json_rows_from_ocds_period += 1
            continue
        numbers = [p for p in str(row.get("supplierRegisterNumber") or "").split(";") if p.strip()]
        if not numbers:
            counts.json_rows_without_supplier += 1
            continue
        suppliers: list[str] = []
        for number in numbers:
            root = counts.supplier(number)
            if root and root not in suppliers:
                suppliers.append(root)
        contract_no = str(row.get("contractNumber") or "").strip()
        key = contract_no or f"n{row.get('noticeId')}/{row.get('lotIdentifier') or ''}"
        procedure_text = str(row.get("procedureType") or "").strip()
        yield Contract(
            key=key,
            published=published,
            signed=parse_day(row.get("contractDate")),
            tender_id=str(row.get("tenderId") or "").strip(),
            procurement_number=str(row.get("uniqueProcurementNumber") or "").strip(),
            buyer_name=" ".join(str(row.get("buyerName") or "").split()),
            buyer_eik=eik_root(row.get("buyerRegistryNumber")) or "",
            title=clean_text(row.get("contractSubject") or row.get("tenderName")),
            value=parse_amount(row.get("contractValue")),
            currency=str(row.get("contractCurrency") or "").strip().upper(),
            procedure=PROCEDURE_WORDS.get(procedure_text, procedure_text),
            ted=bool(str(row.get("linkToOjEu") or "").strip()),
            eu_funded=str(row.get("isEuFunded") or "").strip() == "Да",
            suppliers=suppliers,
            fmt="json",
            framework=str(row.get("isFrameworkAgreement") or "").strip() == "Да",
        )


def _party_root(party: dict[str, Any], counts: ReadCounts) -> str | None:
    country = str((party.get("address") or {}).get("countryName") or "").strip().upper()
    if country not in _BG_COUNTRY:
        counts.supplier_entries += 1
        counts.supplier_entries_abroad += 1
        return None
    return counts.supplier((party.get("identifier") or {}).get("id"))


def contracts_from_ocds(
    releases: Iterable[dict[str, Any]], counts: ReadCounts
) -> Iterator[Contract]:
    """Contracts from OCDS releases (a package's ``releases``)."""
    for release in releases:
        counts.ocds_releases += 1
        contracts = release.get("contracts") or []
        if not contracts:
            continue
        parties = {str(p.get("id")): p for p in release.get("parties") or []}
        awards = {str(a.get("id")): a for a in release.get("awards") or []}
        tender = release.get("tender") or {}
        buyer_ref = str((release.get("buyer") or {}).get("id") or "")
        buyer = parties.get(buyer_ref) or {}
        buyer_name = " ".join(str(buyer.get("name") or (release.get("buyer") or {}).get("name") or "").split())
        buyer_eik = eik_root((buyer.get("identifier") or {}).get("id")) or ""
        published = parse_day(release.get("date")) or ""
        method = str(tender.get("procurementMethod") or "").strip()
        tender_id = str(tender.get("id") or "").strip()
        for contract in contracts:
            counts.ocds_contracts += 1
            award = awards.get(str(contract.get("awardID") or "")) or {}
            suppliers: list[str] = []
            for ref in award.get("suppliers") or []:
                party = parties.get(str(ref.get("id") or "")) or {}
                root = _party_root(party, counts)
                if root and root not in suppliers:
                    suppliers.append(root)
            value = contract.get("value") or {}
            yield Contract(
                key=str(contract.get("id") or "").strip() or f"{release.get('ocid')}/{award.get('id')}",
                published=published,
                signed=parse_day(contract.get("dateSigned")),
                tender_id=tender_id,
                procurement_number="",
                buyer_name=buyer_name,
                buyer_eik=buyer_eik,
                title=clean_text(contract.get("title") or award.get("title") or tender.get("title")),
                value=parse_amount(value.get("amount")),
                currency=str(value.get("currency") or "").strip().upper(),
                procedure=OCDS_METHOD_WORDS.get(method, method),
                ted=False,
                eu_funded=False,
                suppliers=suppliers,
                fmt="ocds",
            )


# ---------------------------------------------------------------------------
# Index build
# ---------------------------------------------------------------------------


class IndexBuildError(RuntimeError):
    """The files are not what the index builder understands."""


@dataclass
class _Supplier:
    contracts: int = 0
    value_bgn: int = 0
    value_eur: int = 0
    other_currency: int = 0
    no_value: int = 0
    shared: int = 0
    eu_funded: int = 0
    ted: int = 0
    framework: int = 0
    first: str = "9999-99-99"
    last: str = "0000-00-00"
    buyers: dict[int, int] = field(default_factory=dict)
    latest: list[tuple[str, str, int, tuple[Any, ...]]] = field(default_factory=list)
    largest: list[tuple[Decimal, str, int, tuple[Any, ...]]] = field(default_factory=list)


def _keep(heap: list[Any], entry: Any, size: int) -> None:
    if len(heap) < size:
        heapq.heappush(heap, entry)
    elif entry > heap[0]:
        heapq.heapreplace(heap, entry)


def build_index(
    contracts: Iterable[Contract],
    out_path: Path | str,
    *,
    counts: ReadCounts | None = None,
    source_meta: dict[str, str] | None = None,
) -> dict[str, str]:
    """Build the SQLite index from contracts, in publication order.

    A later contract with the same key replaces an earlier one (an OCDS
    amendment replaces the contract it amends). Written beside ``out_path``
    and renamed into place. Returns the ``meta`` table.
    """
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    latest_by_key: dict[str, Contract] = {}
    for contract in contracts:
        latest_by_key[contract.key] = contract

    suppliers: dict[str, _Supplier] = {}
    buyers: dict[str, int] = {}
    buyer_rows: dict[int, tuple[str, str]] = {}
    tally = {"contracts": 0, "contracts_with_eik": 0, "contracts_shared": 0, "contracts_json": 0,
             "contracts_ocds": 0}
    data_to = ""
    for seq, c in enumerate(latest_by_key.values()):
        tally["contracts"] += 1
        tally[f"contracts_{c.fmt}"] += 1
        if not c.suppliers:
            continue
        tally["contracts_with_eik"] += 1
        shared = len(c.suppliers) > 1
        tally["contracts_shared"] += shared
        # A signing day after the notice that published it is a typo (one
        # contract reads 2029-05-14): the publication day stands in for it.
        day = c.signed if c.signed and (not c.published or c.signed <= c.published) else None
        day = day or c.published or None
        if day and day > data_to:
            data_to = day
        bkey = c.buyer_eik or f"|{c.buyer_name}"
        if bkey not in buyers:
            buyers[bkey] = len(buyers) + 1
        bid = buyers[bkey]
        if c.buyer_name or bid not in buyer_rows:
            buyer_rows[bid] = (c.buyer_name, c.buyer_eik)
        record = (
            day, c.tender_id, c.procurement_number, bid, c.title, c.value, c.currency or None,
            c.procedure or None, int(c.ted), int(c.eu_funded), len(c.suppliers) - 1, c.fmt,
            int(c.framework),
        )
        # A framework agreement's value is the agreement's: never ranked.
        rank = Decimal(0) if c.framework else _rank_value(c.value, c.currency)
        for root in c.suppliers:
            sup = suppliers.setdefault(root, _Supplier())
            sup.contracts += 1
            if c.framework:
                sup.framework += 1
            elif c.value is None:
                sup.no_value += 1
            elif c.currency == "BGN":
                sup.value_bgn += c.value
            elif c.currency == "EUR":
                sup.value_eur += c.value
            else:
                sup.other_currency += 1
            sup.shared += shared
            sup.eu_funded += c.eu_funded
            sup.ted += c.ted
            if day:
                sup.first = min(sup.first, day)
                sup.last = max(sup.last, day)
            sup.buyers[bid] = sup.buyers.get(bid, 0) + 1
            _keep(sup.latest, (day or "", c.key, seq, record), LATEST_KEPT)
            _keep(sup.largest, (rank, c.key, seq, record), LARGEST_KEPT)

    if tally["contracts_with_eik"] < 1:
        raise IndexBuildError("no contract names a supplier by a valid ЕИК — not the CAIS EOP shape")

    tmp = out_path.with_name(out_path.name + ".building")
    if tmp.exists():
        tmp.unlink()
    conn = sqlite3.connect(str(tmp))
    conn.executescript(_SCHEMA)
    buyers_used: set[int] = set()
    for root, sup in suppliers.items():
        key = int(root)
        conn.execute(
            "INSERT INTO supplier VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                key, sup.contracts, sup.value_bgn, sup.value_eur, sup.other_currency,
                sup.no_value, len(sup.buyers),
                sup.first if sup.first != "9999-99-99" else None,
                sup.last if sup.last != "0000-00-00" else None,
                sup.shared, sup.eu_funded, sup.ted, sup.framework,
            ),
        )
        ranked = sorted(sup.buyers.items(), key=lambda kv: (-kv[1], kv[0]))
        for bid, n in ranked[:TOP_BUYERS]:
            buyers_used.add(bid)
            conn.execute("INSERT INTO supplier_buyer VALUES (?,?,?)", (key, bid, n))
        kept: dict[str, tuple[Any, ...]] = {}
        for _rank, ckey, _seq, row in (*sup.latest, *sup.largest):
            kept[ckey] = row
        for ckey, row in kept.items():
            buyers_used.add(row[3])
            conn.execute(
                "INSERT INTO contract VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (key, ckey, *row)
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
        "ocds_from": OCDS_FROM,
        "suppliers": str(stored),
        **{k: str(v) for k, v in tally.items()},
        **({k: str(v) for k, v in vars(counts).items()} if counts else {}),
        **(source_meta or {}),
    }
    conn.executemany("INSERT INTO meta VALUES (?, ?)", list(meta.items()))
    conn.commit()
    conn.execute("VACUUM")
    conn.close()
    os.replace(tmp, out_path)
    logger.info("bg_ppa: index built at %s: %s suppliers", out_path, stored)
    return meta


_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE supplier (
    eik INTEGER PRIMARY KEY,
    contracts INTEGER NOT NULL,
    value_bgn INTEGER NOT NULL,
    value_eur INTEGER NOT NULL,
    other_currency INTEGER NOT NULL,
    no_value INTEGER NOT NULL,
    buyers INTEGER NOT NULL,
    first_date TEXT,
    last_date TEXT,
    shared INTEGER NOT NULL,
    eu_funded INTEGER NOT NULL,
    ted INTEGER NOT NULL,
    framework INTEGER NOT NULL
);
CREATE TABLE buyer (id INTEGER PRIMARY KEY, name TEXT, eik TEXT);
CREATE TABLE supplier_buyer (
    eik INTEGER NOT NULL,
    buyer INTEGER NOT NULL,
    contracts INTEGER NOT NULL,
    PRIMARY KEY (eik, buyer)
) WITHOUT ROWID;
CREATE TABLE contract (
    eik INTEGER NOT NULL,
    key TEXT NOT NULL,
    signed TEXT,
    tender_id TEXT,
    procurement_number TEXT,
    buyer INTEGER,
    title TEXT,
    value INTEGER,
    currency TEXT,
    procedure TEXT,
    ted INTEGER NOT NULL,
    eu_funded INTEGER NOT NULL,
    other_suppliers INTEGER NOT NULL,
    format TEXT NOT NULL,
    framework INTEGER NOT NULL,
    PRIMARY KEY (eik, key)
) WITHOUT ROWID;
"""


# ---------------------------------------------------------------------------
# Where the index lives, and getting it onto the host
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``BG_PPA_DB_FILE`` or the data-root default."""
    from ..cache import data_root

    configured = get_settings().bg_ppa_db_file
    return Path(configured) if configured else data_root() / "bg_ppa.sqlite"


_SHARED: dict[str, sqlite3.Connection | None] = {}


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().bg_ppa_db_file:
            logger.warning("bg_ppa: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning("bg_ppa: index at %s has an unexpected schema; ignoring", path)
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
    """The last day of files read is the cut; the build is our clock."""
    meta = read_meta() if meta is None else meta
    cut = _moment(meta.get("source_as_of")) or _moment(meta.get("data_to"))
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut,
        detail="CAIS EOP public contracts (JSON and OCDS open data, Public Procurement Agency)",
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
    url = settings.bg_ppa_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"bg_ppa": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"bg_ppa": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"bg_ppa": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("bg_ppa: asset check/download failed: %s", exc)
        return {"bg_ppa": f"failed: {exc}"}


# ---------------------------------------------------------------------------
# Reading one supplier
# ---------------------------------------------------------------------------


def supplier_record(eik: str) -> dict[str, Any] | None:
    """Everything the index holds for one ЕИК, or None."""
    conn = _shared_conn()
    if conn is None:
        return None
    key = int(eik)
    row = conn.execute("SELECT * FROM supplier WHERE eik = ?", (key,)).fetchone()
    if row is None:
        return None
    supplier = dict(row)
    supplier["eik"] = eik
    contract_rows = conn.execute("SELECT * FROM contract WHERE eik = ?", (key,)).fetchall()
    buyer_rows = conn.execute(
        "SELECT * FROM supplier_buyer WHERE eik = ? ORDER BY contracts DESC, buyer", (key,)
    ).fetchall()
    wanted = {r["buyer"] for r in (*contract_rows, *buyer_rows) if r["buyer"] is not None}
    info: dict[int, sqlite3.Row] = {}
    if wanted:
        marks = ",".join("?" * len(wanted))
        info = {
            r["id"]: r
            for r in conn.execute(f"SELECT * FROM buyer WHERE id IN ({marks})", list(wanted))
        }

    def buyer_name(bid: int | None) -> str:
        b = info.get(bid) if bid is not None else None
        return (b["name"] or "") if b is not None else ""

    buyers = [{"name": buyer_name(r["buyer"]), "contracts": r["contracts"]} for r in buyer_rows]
    contracts = [
        {
            "key": r["key"],
            "signed": r["signed"],
            "buyer": buyer_name(r["buyer"]),
            "title": r["title"] or "",
            "value": r["value"],
            "currency": r["currency"] or "",
            "procedure": r["procedure"] or "",
            "procurement_number": r["procurement_number"] or "",
            "url": TENDER_URL.format(r["tender_id"]) if r["tender_id"] else "",
            "ted": bool(r["ted"]),
            "eu_funded": bool(r["eu_funded"]),
            "other_suppliers": r["other_suppliers"],
            "format": r["format"],
            "framework": bool(r["framework"]),
        }
        for r in contract_rows
    ]
    contracts.sort(key=lambda c: (c["signed"] or "", c["key"]), reverse=True)
    return {"supplier": supplier, "buyers": buyers, "contracts": contracts}


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class BgPpaAdapter(SourceAdapter):
    """CAIS EOP public contracts, via the ЕИК GLEIF's filing names."""

    id = "bg_ppa"
    #: The re-fetch behind /deepen and the export passes GLEIF's name too
    #: (``_legal_name_kwargs``): the bundle stores no supplier name, so
    #: without it the mapper names nothing (or a bare number).
    lookup_pass_legal_name = True
    supplies = frozenset({"identity"})

    # No ``lookup_derivers``: procurement is reached the way TED and
    # Compras.gov.br are, from ``_dispatch`` via ``fetch_by_identifiers``.
    # ``bg_tr`` owns RA000065 / RA000730 / RA000731 as the register.

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="CAIS EOP — Bulgarian public contracts",
            homepage=PORTAL_URL,
            description=(
                "Public contracts published by the Bulgarian Public "
                "Procurement Agency from CAIS EOP, the national e-procurement "
                "system every contracting authority uses, rebuilt weekly from "
                "the agency's open data (JSON since 2020, OCDS since 2026). "
                "For a company, by its ЕИК: its latest and largest contracts "
                "with buyer, value, procedure and signing date, plus totals "
                "since 2020. Contracts won, not ownership."
            ),
            license=LICENSE_ID,
            attribution=(
                "Contains public procurement data published by the Public "
                "Procurement Agency of Bulgaria (Агенция по обществени поръчки) "
                "from CAIS EOP, dedicated to the public domain under CC0 1.0."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=False,
            country=None,
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file (the ChileCompra rule)."""
        return index_available()

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        """Not name-searchable: reached from the ЕИК GLEIF files."""
        return []

    def _bundle(self, eik: str, legal_name: str, **extra: Any) -> dict[str, Any]:
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "eik": eik,
            "legal_name": legal_name or "",
            "supplier": None,
            "buyers": [],
            "contracts": [],
            "data_to": None,
            "ocds_from": OCDS_FROM,
            "link": PORTAL_URL,
            "not_found": False,
            "is_stub": True,
        }
        bundle.update(extra)
        return bundle

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """What CAIS EOP's contracts say about one company, by its ЕИК."""
        eik = eik_root(hit_id)
        if eik is None:
            return self._bundle("", legal_name)
        if _shared_conn() is None:
            return self._bundle(eik, legal_name)
        meta = read_meta()
        declare_snapshot(meta)
        extra = {"data_to": meta.get("data_to") or None}
        found = supplier_record(eik)
        if found is None:
            return self._bundle(eik, legal_name, not_found=True, is_stub=False, **extra)
        bundle = self._bundle(eik, legal_name, is_stub=False, **extra, **found)
        validate_raw(self.id, BgPpaBundle, bundle)
        return bundle

    @staticmethod
    def applies_to(registered_at: str, registered_as: str) -> bool:
        """A Bulgarian registration authority filing a valid ЕИК."""
        return candidate_eik(registered_at, registered_as) is not None

    async def fetch_by_identifiers(
        self,
        lei: str,
        registered_as: str,
        registered_at: str,
        *,
        legal_name: str = "",
    ) -> dict[str, Any] | None:
        """The pipeline's entry point (the TED / Compras.gov.br shape)."""
        eik = candidate_eik(registered_at, registered_as)
        if eik is None:
            return None
        return await self.fetch(eik, legal_name=legal_name)


def iter_json_rows(path: Path | str) -> Iterator[dict[str, Any]]:
    """The rows of a JSON ``договори`` file on disk."""
    with open(path, encoding="utf-8-sig") as fh:
        data = json.load(fh)
    if not isinstance(data, list):
        raise IndexBuildError(f"{path}: expected a list of contract rows")
    yield from data


def iter_ocds_releases(path: Path | str) -> Iterator[dict[str, Any]]:
    """The releases of an OCDS release package on disk."""
    with open(path, encoding="utf-8-sig") as fh:
        data = json.load(fh)
    if isinstance(data, dict):
        yield from data.get("releases") or []
    elif isinstance(data, list):  # a list of packages
        for package in data:
            yield from (package or {}).get("releases") or []
