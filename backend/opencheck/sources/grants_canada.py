"""Canada — federal Grants and Contributions (proactive disclosure).

An **index-tier** context source, the ``seao_quebec`` shape. Federal
departments and agencies must disclose every grant and contribution over
$25,000 (and, since 2018, most others) on open.canada.ca: the dataset
"Proactive Disclosure - Grants and Contributions" (432527ab-…, Open
Government Licence - Canada), one CSV of every agreement and amendment,
regenerated daily. A row names the department, the program, the recipient
(legal name, type, city, province and — when the department entered it —
the **Business Number**), the agreement's type, title, value and dates.

The lookup reads a SQLite index downloaded at boot from the
``grants-canada-index`` release asset (``GRANTS_CANADA_DB_URL``) and replaced
when the asset changes. ``scripts/build_grants_canada_index.py`` builds it,
monthly, in ``.github/workflows/refresh-grants-canada-index.yml``, from the
CSV and the ``corporations_canada`` index.

The file, measured on 21 Dec 2026
---------------------------------
* 1,383,317 rows; 1,245,161 agreements (``owner_org`` + ``ref_number``), each
  amendment a row of its own carrying the agreement's whole value then.
* The Business Number is blank on 54% of rows; 14,088 rows carry a
  placeholder (``999999999``, ``000000000``, ``123456789`` …) and 27,621 one
  that is not a Business Number at all (``0``, ``N/A``). 144,861 distinct
  valid numbers; 20,692 of them are federal corporations'.
* ``recipient_type`` ``P`` is an individual or sole proprietorship
  (243,667 rows).
* Of the 3,074 ISSUED LEIs filed under Corporations Canada (RA000072), 522
  reach an agreement by Business Number; of the 23 filed under the CRA's
  List of Charities (RA001121), 8 do.

Stephen's decision (the Grants & Contributions ticket, 21 Dec 2026, "Build,
BN link only"):

* **The Business Number is the only link.** No name matching, so a
  provincial company (whose LEI files a provincial number, never a BN) gets
  no card yet.
* **Who is indexed:** a recipient whose valid Business Number is a federal
  corporation's (resolved in the ``corporations_canada`` index by its rule:
  the only corporation with the number, else the only active one), or a
  not-for-profit or charity (type ``N``, or a number whose program account
  is ``RR``, the charity account).
* **Never indexed:** a row of type ``P`` (an individual or sole
  proprietorship), whatever number it carries.
* **One row per agreement:** the latest amendment (highest number, then
  latest day), because each amendment restates the whole value.
* **Context only**: a "Public funding" card and an entity statement; no
  signal, no verdict clause, no relationship. The total is the sum of the
  published agreement values, not money paid.

The page lists the agreements themselves, the way SEAO, Find a Tender and TED
list awards (Stephen, 21 Dec 2026): each with its department, value, dates and
a link to the record on open.canada.ca. So the adapter is wired as the
procurement sources are, not as a register: no ``lookup_derivers``;
``routers/lookup.py`` asks ``applies_to`` and calls ``fetch_by_identifiers``.

How a lookup reaches it: a Corporations Canada filing (RA000072), whose
corporation number the index's ``federal`` table turns into a Business Number,
or a charity's RA001121 filing, which is one (``119430577RT0001`` →
``119430577``). A company with no agreement answers with no card.
"""

from __future__ import annotations

import csv
import heapq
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

from .. import degradation, provenance
from ..config import get_settings
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .index_conn import PerThreadConnections
from .schemas import validate_raw
from .schemas.grants_canada import GrantsCanadaBundle

logger = logging.getLogger(__name__)

SOURCE_ID = "grants_canada"
#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

DATASET_ID = "432527ab-7aac-45b5-81d6-7597107a7013"
RESOURCE_ID = "1d15a62f-5656-49ad-8c88-f40ce689d831"
DATASET_URL = f"https://open.canada.ca/data/en/dataset/{DATASET_ID}"
CSV_URL = (
    f"https://open.canada.ca/data/dataset/{DATASET_ID}/resource/{RESOURCE_ID}/download/grants.csv"
)
PACKAGE_API = f"https://open.canada.ca/data/api/3/action/package_show?id={DATASET_ID}"
#: The search page of one agreement (verified 21 Dec 2026).
RECORD_URL = "https://search.open.canada.ca/grants/record/{owner_org}%2C{ref_number}%2Ccurrent"
LICENCE = "OGL-Canada-2.0"

#: The CRA's List of Charities (GLEIF's registration authority for charities).
CHARITY_RA_CODE = "RA001121"
#: The CRA's charity program account.
CHARITY_PROGRAM = "RR"
#: ``recipient_type`` of a not-for-profit organisation or charity.
NOT_FOR_PROFIT = "N"
#: ``recipient_type`` of an individual or sole proprietorship: never indexed.
INDIVIDUAL = "P"

AGREEMENT_TYPES = {"G": "Grant", "C": "Contribution", "O": "Other transfer payment"}
RECIPIENT_TYPES = {
    "A": "Indigenous recipient",
    "F": "For-profit organisation",
    "G": "Government",
    "I": "International (non-government)",
    "N": "Not-for-profit organisation or charity",
    "O": "Other",
    "S": "Academia",
}

#: Titles and program names are cut to this many characters.
TEXT_MAX = 140
#: Per recipient, the latest and the largest agreements kept for the card.
LATEST_KEPT = 8
LARGEST_KEPT = 4
#: The departments the card names, by number of agreements.
TOP_DEPARTMENTS = 3

COVERAGE_NOTE = (
    "Federal departments publish their grants and contributions here; a "
    "department enters the recipient's Business Number only sometimes (about "
    "half of rows carry none), so a company with no agreement in this source "
    "may still have received federal funding under its name alone."
)

_BN_RE = re.compile(r"^(\d{9})(?:([A-Z]{2})(\d{4}))?$")
#: Numbers departments enter for "none".
_PLACEHOLDER_BNS = frozenset({"123456789", "987654321", "012345678"})


def parse_bn(raw: object) -> tuple[str, str] | None:
    """A Business Number as departments enter it → ``(9 digits, program)``.

    ``"119430577 RR 0001"`` → ``("119430577", "RR")``; ``"889525010"`` →
    ``("889525010", "")``. A placeholder (``999999999``, ``000000000``,
    ``123456789``), ``0``, ``N/A`` or anything else that is not nine digits
    with an optional program account → None.
    """
    text = re.sub(r"[\s\-]", "", str(raw or "")).upper()
    m = _BN_RE.match(text)
    if not m:
        return None
    bn = m.group(1)
    if len(set(bn)) == 1 or bn in _PLACEHOLDER_BNS:
        return None
    return bn, m.group(2) or ""


def normalise_bn(raw: str) -> str:
    """The key from a charity's RA001121 filing: the nine digits.

    Raises ``ValueError`` when it is not one.
    """
    parsed = parse_bn(raw)
    if parsed is None:
        raise ValueError(f"not a Business Number: {raw!r}")
    return parsed[0]


def amount(value: object) -> int | None:
    """``2420.0`` → whole dollars, half up. Blank or unreadable → None."""
    text = str(value or "").replace(",", "").replace("$", "").strip()
    if not text:
        return None
    try:
        return int(Decimal(text).quantize(Decimal(1), rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError):
        return None


def day(value: object) -> str | None:
    text = str(value or "").strip()
    return text[:10] if re.fullmatch(r"\d{4}-\d{2}-\d{2}.*", text) else None


def clean_text(value: object, limit: int = TEXT_MAX) -> str:
    folded = " ".join(str(value or "").split())
    return folded if len(folded) <= limit else folded[: limit - 1].rstrip(" ,;:.-") + "…"


def recipient_name(value: object) -> str:
    """A recipient's legal name as entered. Some departments write the
    English and French forms as ``"EN|FR"`` (often the same twice): the
    English one is kept."""
    return clean_text(str(value or "").split("|", 1)[0], 200)


def department_name(owner_org_title: object) -> str:
    """``"Canadian Heritage | Patrimoine canadien"`` → ``"Canadian Heritage"``."""
    return clean_text(str(owner_org_title or "").split("|", 1)[0])


def record_url(owner_org: str, ref_number: str) -> str:
    from urllib.parse import quote

    return RECORD_URL.format(owner_org=quote(owner_org, safe=""), ref_number=quote(ref_number, safe=""))


# ---------------------------------------------------------------------------
# Building the index
# ---------------------------------------------------------------------------


class IndexBuildError(ValueError):
    """The input is not the Grants and Contributions file this builder knows."""


#: The columns the builder needs; a file without them is refused.
REQUIRED_COLUMNS = (
    "ref_number", "amendment_number", "amendment_date", "agreement_type",
    "recipient_type", "recipient_business_number", "recipient_legal_name",
    "recipient_province", "prog_name_en", "agreement_title_en", "agreement_value",
    "agreement_start_date", "agreement_end_date", "owner_org", "owner_org_title",
)


def federal_bns_from_index(cc_index: Path | str) -> dict[str, int]:
    """Business Number → the one federal corporation it names, from the
    ``corporations_canada`` index, by ``resolve_bn``'s rule: the only
    corporation with the number, else the only active one. A number shared
    with no single answer is left out (the link would be a guess)."""
    conn = sqlite3.connect(f"file:{cc_index}?mode=ro", uri=True)
    try:
        by_bn: dict[str, list[tuple[int, bool]]] = {}
        for corp, bn, status in conn.execute(
            "SELECT id, bn, status FROM corp WHERE bn IS NOT NULL AND bn != ''"
        ):
            by_bn.setdefault(str(bn), []).append((int(corp), (status or "") == "Active"))
    finally:
        conn.close()
    out: dict[str, int] = {}
    for bn, corps in by_bn.items():
        if len(corps) == 1:
            out[bn] = corps[0][0]
            continue
        active = [c for c, is_active in corps if is_active]
        if len(active) == 1:
            out[bn] = active[0]
    return out


def iter_rows(path: Path | str) -> Iterator[dict[str, str]]:
    """The CSV's rows (UTF-8 with a byte-order mark)."""
    csv.field_size_limit(1 << 30)
    with open(path, encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in REQUIRED_COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise IndexBuildError(f"missing columns: {', '.join(missing)}")
        yield from reader


def _amendment_rank(row: dict[str, str], seq: int) -> tuple[int, str, int]:
    try:
        number = int(str(row.get("amendment_number") or "0").strip() or 0)
    except ValueError:
        number = 0
    return (number, day(row.get("amendment_date")) or "", seq)


@dataclass
class _Recipient:
    agreements: int = 0
    value: int = 0
    no_value: int = 0
    first: str = "9999-99-99"
    last: str = "0000-00-00"
    kinds: set[str] = field(default_factory=set)
    departments: dict[int, list[int]] = field(default_factory=dict)
    names: dict[str, tuple[str, int]] = field(default_factory=dict)
    latest: list[Any] = field(default_factory=list)
    largest: list[Any] = field(default_factory=list)


def _keep(heap: list[Any], entry: Any, size: int) -> None:
    if len(heap) < size:
        heapq.heappush(heap, entry)
    elif entry > heap[0]:
        heapq.heapreplace(heap, entry)


def build_index(
    rows: Iterable[dict[str, str]],
    out_path: Path | str,
    *,
    federal_bns: dict[str, int],
    source_meta: dict[str, str] | None = None,
    minimums: bool = True,
) -> dict[str, str]:
    """Build the SQLite index from the CSV's rows.

    Written beside ``out_path`` and renamed into place, so a reader never sees
    a half-built file. Returns the ``meta`` table.
    """
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    counts = {
        k: 0
        for k in (
            "rows", "rows_individual", "rows_without_bn", "rows_out_of_scope",
            "rows_kept", "agreements",
        )
    }
    # (owner_org, ref_number) → (rank, row fields), latest amendment wins.
    agreements: dict[tuple[str, str], tuple[tuple[int, str, int], dict[str, Any]]] = {}
    for seq, row in enumerate(rows):
        counts["rows"] += 1
        kind = str(row.get("recipient_type") or "").strip().upper()
        if kind == INDIVIDUAL:
            counts["rows_individual"] += 1
            continue
        parsed = parse_bn(row.get("recipient_business_number"))
        if parsed is None:
            counts["rows_without_bn"] += 1
            continue
        bn, program = parsed
        if bn not in federal_bns and kind != NOT_FOR_PROFIT and program != CHARITY_PROGRAM:
            counts["rows_out_of_scope"] += 1
            continue
        counts["rows_kept"] += 1
        key = (str(row.get("owner_org") or "").strip(), str(row.get("ref_number") or "").strip())
        rank = _amendment_rank(row, seq)
        held = agreements.get(key)
        if held is not None and held[0] >= rank:
            continue
        agreements[key] = (
            rank,
            {
                "bn": bn,
                "kind": kind,
                "type": str(row.get("agreement_type") or "").strip().upper(),
                "name": recipient_name(row.get("recipient_legal_name")),
                "province": clean_text(row.get("recipient_province"), 8),
                "department": department_name(row.get("owner_org_title")),
                "program": clean_text(row.get("prog_name_en")),
                "title": clean_text(row.get("agreement_title_en")),
                "value": amount(row.get("agreement_value")),
                "start": day(row.get("agreement_start_date")),
                "end": day(row.get("agreement_end_date")),
                "amendment": rank[0],
            },
        )

    counts["agreements"] = len(agreements)
    if minimums and counts["agreements"] < 50_000:
        raise IndexBuildError(f"only {counts['agreements']:,} agreements in scope — not the file")

    departments: dict[str, int] = {}
    recipients: dict[str, _Recipient] = {}
    data_to = ""
    for (owner_org, ref), (_rank, a) in agreements.items():
        rec = recipients.setdefault(a["bn"], _Recipient())
        dept_name = a["department"] or owner_org
        dept = departments.setdefault(dept_name, len(departments) + 1)
        rec.agreements += 1
        if a["value"] is None:
            rec.no_value += 1
        else:
            rec.value += a["value"]
        start = a["start"] or ""
        if start:
            rec.first = min(rec.first, start)
            rec.last = max(rec.last, start)
            data_to = max(data_to, start)
        if a["kind"]:
            rec.kinds.add(a["kind"])
        tally = rec.departments.setdefault(dept, [0, 0])
        tally[0] += 1
        tally[1] += a["value"] or 0
        if a["name"]:
            last, n = rec.names.get(a["name"], ("", 0))
            rec.names[a["name"]] = (max(last, start), n + 1)
        record = (owner_org, ref, a["start"], a["end"], dept, a["type"], a["program"], a["title"],
                  a["value"], a["amendment"])
        _keep(rec.latest, (start, owner_org, ref, record), LATEST_KEPT)
        _keep(rec.largest, (a["value"] or 0, owner_org, ref, record), LARGEST_KEPT)

    tmp = out_path.with_name(out_path.name + ".building")
    tmp.unlink(missing_ok=True)
    conn = sqlite3.connect(str(tmp))
    conn.executescript(_SCHEMA)
    for bn, rec in recipients.items():
        names = sorted(rec.names.items(), key=lambda kv: (kv[1][0], kv[1][1]), reverse=True)
        conn.execute(
            "INSERT INTO recipient VALUES (?,?,?,?,?,?,?,?,?)",
            (
                bn, rec.agreements, rec.value, rec.no_value, len(rec.departments),
                rec.first if rec.first != "9999-99-99" else None,
                rec.last if rec.last != "0000-00-00" else None,
                "".join(sorted(rec.kinds)),
                "\n".join(name for name, _ in names[:3]),
            ),
        )
        for dept, (n, total) in rec.departments.items():
            conn.execute("INSERT INTO recipient_department VALUES (?,?,?,?)", (bn, dept, n, total))
        kept: dict[tuple[str, str], tuple[Any, ...]] = {}
        for _r, org, ref, agreement in (*rec.latest, *rec.largest):
            kept[(org, ref)] = agreement
        for agreement in kept.values():
            conn.execute("INSERT INTO agreement VALUES (?,?,?,?,?,?,?,?,?,?,?)", (bn, *agreement))
    conn.executemany(
        "INSERT INTO department VALUES (?, ?)",
        [(i, name) for name, i in departments.items()],
    )
    linked = [(corp, bn) for bn, corp in federal_bns.items() if bn in recipients]
    conn.executemany("INSERT INTO federal VALUES (?, ?)", linked)
    meta = {
        "schema_version": INDEX_SCHEMA_VERSION,
        "built_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "build_seconds": f"{time.monotonic() - started:.1f}",
        "data_to": data_to,
        "recipients": str(len(recipients)),
        "federal_corporations": str(len(linked)),
        **{k: str(v) for k, v in counts.items()},
        **(source_meta or {}),
    }
    conn.executemany("INSERT INTO meta VALUES (?, ?)", list(meta.items()))
    conn.commit()
    conn.execute("VACUUM")
    conn.close()
    os.replace(tmp, out_path)
    logger.info("grants_canada: index built at %s: %s recipients", out_path, len(recipients))
    return meta


_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE recipient (
    bn TEXT PRIMARY KEY,
    agreements INTEGER NOT NULL,
    value_cad INTEGER NOT NULL,
    no_value INTEGER NOT NULL,
    departments INTEGER NOT NULL,
    first_start TEXT,
    last_start TEXT,
    kinds TEXT NOT NULL,
    names TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE department (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE recipient_department (
    bn TEXT NOT NULL,
    department INTEGER NOT NULL,
    agreements INTEGER NOT NULL,
    value_cad INTEGER NOT NULL,
    PRIMARY KEY (bn, department)
) WITHOUT ROWID;
CREATE TABLE agreement (
    bn TEXT NOT NULL,
    owner_org TEXT NOT NULL,
    ref_number TEXT NOT NULL,
    start TEXT,
    end TEXT,
    department INTEGER,
    type TEXT,
    program TEXT,
    title TEXT,
    value_cad INTEGER,
    amendment INTEGER NOT NULL,
    PRIMARY KEY (bn, owner_org, ref_number)
) WITHOUT ROWID;
CREATE TABLE federal (corp INTEGER PRIMARY KEY, bn TEXT NOT NULL);
"""


# ---------------------------------------------------------------------------
# Where the index lives, and getting it onto the host
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``GRANTS_CANADA_DB_FILE`` or the data-root default."""
    from ..cache import data_root

    configured = get_settings().grants_canada_db_file
    return Path(configured) if configured else data_root() / "grants_canada.sqlite"


_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().grants_canada_db_file:
            logger.warning("grants_canada: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "grants_canada: index at %s has an unexpected schema (want %s); ignoring",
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
    """The day open.canada.ca last regenerated the file (CKAN ``last_modified``)."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime((meta.get("cut") or "")[:10], "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """An index read is a snapshot: the file's day is the publisher's clock,
    ``built_at`` is ours (Phase 314)."""
    meta = read_meta() if meta is None else meta
    cut = (meta.get("cut") or "")[:10]
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=(
            f"Proactive Disclosure - Grants and Contributions, open.canada.ca file of {cut}"
            if cut else "Proactive Disclosure - Grants and Contributions, open.canada.ca"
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
    url = get_settings().grants_canada_db_url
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
        logger.warning("grants_canada: asset check/download failed: %s", exc)
        return {SOURCE_ID: f"failed: {exc}"}


# ---------------------------------------------------------------------------
# Reading one recipient
# ---------------------------------------------------------------------------


def bn_for_key(key: str) -> tuple[str | None, str | None]:
    """A dispatch key → ``(Business Number, corporation number)``.

    Nine digits is a Business Number. Anything else is a Corporations Canada
    key: a corporation number, read through
    the index's ``federal`` table, or ``BN<9 digits>`` (a BN GLEIF filed
    under RA000072). Raises ``sqlite3.Error``.
    """
    text = str(key or "").strip().upper()
    if re.fullmatch(r"\d{9}", text):
        return text, None
    m = re.fullmatch(r"BN\s*(\d{9})", text)
    if m:
        return m.group(1), None
    digits = re.sub(r"\D", "", text).lstrip("0")
    conn = _shared_conn()
    if not digits or conn is None:
        return None, digits or None
    row = conn.execute("SELECT bn FROM federal WHERE corp = ?", (int(digits),)).fetchone()
    return (str(row["bn"]) if row else None), digits


def agreement_title(title: str, program: str) -> tuple[str, str]:
    """``(title, program)`` as the card shows them.

    A sixth of titles are blank or a bare file number (``506527``): the
    program's name then stands as the title, and is not repeated beside it.
    """
    title, program = title.strip(), program.strip()
    if not any(c.isalpha() for c in title) and program:
        return program, ""
    return title, "" if program.casefold() == title.casefold() else program


def recipient_record(bn: str) -> dict[str, Any] | None:
    """What the index holds for one Business Number, or None: the totals
    (``recipient``), the departments met most often, and the latest and
    largest ``agreements``, newest first."""
    conn = _shared_conn()
    if conn is None:
        return None
    row = conn.execute("SELECT * FROM recipient WHERE bn = ?", (bn,)).fetchone()
    if row is None:
        return None
    departments = [
        {"department": r["name"], "agreements": int(r["agreements"]), "value_cad": int(r["value_cad"])}
        for r in conn.execute(
            "SELECT d.name, rd.agreements, rd.value_cad FROM recipient_department rd"
            " JOIN department d ON d.id = rd.department WHERE rd.bn = ?"
            " ORDER BY rd.agreements DESC, rd.value_cad DESC, d.name LIMIT ?",
            (bn, TOP_DEPARTMENTS),
        )
    ]
    agreements: list[dict[str, Any]] = []
    for r in conn.execute(
        "SELECT a.*, d.name AS department_name FROM agreement a"
        " LEFT JOIN department d ON d.id = a.department WHERE a.bn = ?"
        " ORDER BY a.start DESC, a.ref_number DESC, a.owner_org",
        (bn,),
    ):
        title, program = agreement_title(r["title"] or "", r["program"] or "")
        agreements.append({
            "key": f"{r['owner_org']},{r['ref_number']}",
            "url": record_url(r["owner_org"], r["ref_number"]),
            "title": title,
            "program": program,
            "department": r["department_name"] or "",
            "type": AGREEMENT_TYPES.get(str(r["type"] or ""), ""),
            "value_cad": r["value_cad"],
            "start": r["start"],
            "end": r["end"],
            "amendments": int(r["amendment"] or 0),
        })
    return {
        "recipient": {
            "agreements": int(row["agreements"]),
            "value_cad": int(row["value_cad"]),
            "no_value": int(row["no_value"]),
            "departments": int(row["departments"]),
            "first_start": row["first_start"],
            "last_start": row["last_start"],
            "types": [RECIPIENT_TYPES[k] for k in str(row["kinds"] or "") if k in RECIPIENT_TYPES],
            "names": [n for n in str(row["names"] or "").split("\n") if n],
        },
        "departments": departments,
        "agreements": agreements,
    }


def _dispatch_key(registered_at: str, registered_as: str) -> str | None:
    """What ``fetch`` is asked for: the nine digits of a charity's filing, or
    the Corporations Canada key (a corporation number, or ``BN<9 digits>``).
    None for any other filing."""
    if registered_at == CHARITY_RA_CODE:
        parsed = parse_bn(registered_as)
        return parsed[0] if parsed else None
    from .corporations_canada import CA_CORP_RA_CODE, normalise_corp_id

    if registered_at != CA_CORP_RA_CODE:
        return None
    return normalise_corp_id(registered_as) or None


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class GrantsCanadaAdapter(SourceAdapter):
    """Canada's federal grants and contributions (index tier)."""

    id = SOURCE_ID
    supplies = frozenset({"identity"})

    # No ``lookup_derivers``: reached the way SEAO, Find a Tender and TED are,
    # from ``_dispatch`` via ``fetch_by_identifiers``. ``corporations_canada``
    # owns RA000072 as the register.
    #: The names departments entered are compared with GLEIF's, and the card
    #: says when none agrees (the link stays the Business Number). The
    #: re-fetch behind /deepen and the export passes the name too.
    lookup_pass_legal_name = True

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="Grants and Contributions — Government of Canada proactive disclosure",
            homepage=DATASET_URL,
            description=(
                "The grants and contributions federal departments and agencies "
                "disclose on open.canada.ca, read from a monthly index of the "
                "whole file: for a federal corporation or a charity, by its "
                "Business Number, how many agreements, the sum of their "
                "published values, the departments and the latest and largest "
                "agreements with a link to each. The Business Number is the "
                "only link (no name matching), so a provincial company has no "
                "card yet; rows about individuals and sole proprietorships are "
                "left out. Context only: public funding is not ownership or "
                "control, and not a finding against the company."
            ),
            license=LICENCE,
            attribution=(
                "Contains information licensed under the Open Government "
                "Licence – Canada: Proactive Disclosure - Grants and "
                "Contributions, Treasury Board of Canada Secretariat and the "
                "disclosing departments (open.canada.ca); the date of the file "
                "read is on each statement."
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
        # Reached by Business Number; the file is not a directory of companies.
        return []

    def _bundle(self, bn: str, legal_name: str, **extra: Any) -> dict[str, Any]:
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "bn": bn,
            "corp_id": None,
            "legal_name": legal_name or "",
            "recipient": None,
            "departments": [],
            "agreements": [],
            "names_agree": None,
            "cut": None,
            "data_to": None,
            "link": DATASET_URL,
            "not_found": False,
            "is_stub": True,
        }
        bundle.update(extra)
        return bundle

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """The index's record of one Business Number (or of the corporation
        whose Business Number the index holds)."""
        if _shared_conn() is None:
            return self._bundle("", legal_name)
        try:
            bn, corp_id = bn_for_key(hit_id)
            record = recipient_record(bn) if bn else None
            meta = read_meta()
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The federal grants and contributions index could not be read; "
                "this is not a confirmation that the company received none.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._bundle("", legal_name)
        declare_snapshot(meta)
        extra: dict[str, Any] = {
            "corp_id": corp_id,
            "cut": (meta.get("cut") or "")[:10] or None,
            "data_to": meta.get("data_to") or None,
            "coverage_note": COVERAGE_NOTE,
            "is_stub": False,
        }
        if not bn or record is None:
            return self._bundle(bn or "", legal_name, not_found=True, **extra)
        names = record["recipient"]["names"]
        if legal_name and names:
            from ..names import register_names_agree

            extra["names_agree"] = any(register_names_agree(n, legal_name) for n in names)
        bundle = self._bundle(bn, legal_name, **extra, **record)
        validate_raw(self.id, GrantsCanadaBundle, bundle)
        return bundle

    @staticmethod
    def applies_to(registered_at: str, registered_as: str) -> bool:
        """A Corporations Canada filing, or a charity's Business Number. Asked
        before dispatch, so any other company is never announced as checked."""
        return _dispatch_key(registered_at, registered_as) is not None

    async def fetch_by_identifiers(
        self,
        lei: str,
        registered_as: str,
        registered_at: str,
        *,
        legal_name: str = "",
    ) -> dict[str, Any] | None:
        """The pipeline's entry point (the SEAO / TED shape)."""
        key = _dispatch_key(registered_at, registered_as)
        if key is None:
            return None
        return await self.fetch(key, legal_name=legal_name)
