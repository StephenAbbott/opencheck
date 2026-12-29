"""England and Wales — the Charity Commission's Register of Charities.

An **index-tier** register source, the ``cyprus_drcor`` shape: the lookup
reads a SQLite index of the Commission's daily extract, downloaded at boot
from the ``ccew-index`` release asset (``CCEW_DB_URL``) and replaced when the
asset changes. Dispatch is gated on the index being present (``covers_lei``);
a number the index does not hold is a note card, never a failure. The index
is rebuilt daily by ``.github/workflows/refresh-ccew-index.yml`` running
``scripts/build_ccew_index.py`` — the extract answers a datacentre address.

What the register publishes
---------------------------
Every charity registered in England and Wales since the register began,
removed charities included (with the removal date and reason), and the
**linked charities** registered under a main charity's number with a suffix
(``1089464-1``). Per charity: name, type (charitable company, CIO, trust,
other), registration date, reporting status, accounting period, the company
number of a charitable company, the insolvency / administration / CIO
dissolution flags; working and previous names; removals and asset transfers
with the other charity named; the Commission's published regulatory reports;
and the **current trustees** of a registered charity — name, chair, person
or organisation, appointment date. Trustees run a charity; nobody owns one,
and the register says nothing about ownership.

How a lookup reaches it
-----------------------
* GLEIF files 11,085 LEIs under **RA000589**, the charity number (2,765
  ISSUED, 30 Nov 2026), plain or with a linked suffix.
* A charitable company files its Companies House number instead; the index
  maps it back to its charity (``charity_for_company``), so the Companies
  House LEI reaches the register too (about 700 ISSUED LEIs).

Stephen's decisions (30 Nov 2026, the Notion ticket): ``GB-CHC`` register
lookups (D1); a linked charity is its own record keyed ``<number>-<suffix>``
with no relationship to its main charity (D2); a trustee who is also a
director at Companies House stays two people, with a note on the card (D3);
the contact address only as a town and postcode district, never a phone or
an e-mail (D4); facts about the accounts, never an amount (D5); a regulatory
report is a finding and a note, never a signal (D6).

Licence: Open Government Licence v3.0, Charity Commission for England and
Wales.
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
from ..identifiers import normalise_ch_company_number
from .base import LookupDeriver, SearchKind, SourceAdapter, SourceHit, SourceInfo, index_search
from .index_conn import PerThreadConnections
from .name_fts import SHOWN, has_name_index, preferred_rowids
from .schemas import validate_raw
from .schemas.ccew import CcewBundle

logger = logging.getLogger(__name__)

#: GLEIF Registration Authority code for the Charity Commission for England
#: and Wales. Not a company register (``test_ra_codes.NOT_A_COMPANY_REGISTRY``),
#: so it is in no country map.
CCEW_RA_CODE: str = "RA000589"

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

DOWNLOAD_URL = (
    "https://register-of-charities.charitycommission.gov.uk/en/register/full-register-download"
)
#: A charity's page on the register, keyed on the Commission's organisation
#: number (a linked charity has its own), checked 30 Nov 2026.
RECORD_URL = (
    "https://register-of-charities.charitycommission.gov.uk/en/charity-search/-/charity-details/{org_no}"
)

#: The register's two statuses.
STATUSES: dict[str, str] = {"Registered": "live", "Removed": "terminal"}

#: The reporting statuses, glossed for the finding. ``Submission Double
#: Default`` is the Commission's term for two years' accounts and returns
#: overdue.
REPORTING_WORDS: dict[str, str] = {
    "Submission Received": "accounts and annual return received",
    "Submission Received Late": "accounts and annual return received late",
    "Submission Overdue": "accounts or annual return overdue",
    "Submission Double Default": "two years' accounts or annual returns overdue",
    "New": "newly registered, no accounts due yet",
    "Suppressed": "reporting details withheld by the Commission",
}

#: The Commission's published report types, in the register's words.
REPORT_WORDS: dict[str, str] = {
    "STATEMENT OF INQUIRY": "Statement of inquiry",
    "INQUIRY REPORT (SORI)": "Inquiry report",
    "INTERIM MANAGER": "Interim manager appointed",
    "OFFICIAL WARNING": "Official warning",
    "REGULATORY CASE REPORT": "Regulatory case report",
}

COVERAGE_NOT_IN_INDEX = (
    "This charity number is not in the Charity Commission's register extract "
    "as indexed. GLEIF may hold a number the register does not use, or a "
    "charity registered in Scotland or Northern Ireland, which have their own "
    "regulators."
)

_NUMBER = re.compile(r"^(\d{6,7})(?:-(\d{1,3}))?$")
_DISTRICT = re.compile(r"^[A-Z]{1,2}\d[A-Z\d]?$")


def normalise_charity_number(raw: str) -> str:
    """The register key for a filed charity number: ``1089464`` for a main
    charity, ``1089464-1`` for a linked one (a ``-0`` suffix is the main
    charity). Raises ``ValueError`` for anything else — a company number
    filed under the charity authority in error, ``NIC 105105`` — so the
    source is skipped rather than asked about a number it cannot hold."""
    text = re.sub(r"\s+", "", str(raw or "")).strip()
    m = _NUMBER.match(text)
    if not m:
        raise ValueError(f"not a charity number: {raw!r}")
    number, suffix = m.group(1), m.group(2)
    if suffix and int(suffix):
        return f"{number}-{int(suffix)}"
    return number


def split_number(key: str) -> tuple[str, int]:
    """``1089464-1`` → (``1089464``, 1); ``1089464`` → (``1089464``, 0)."""
    number, _, suffix = key.partition("-")
    return number, int(suffix) if suffix.isdigit() else 0


def postcode_district(raw: str | None) -> str | None:
    """The outward code of a UK postcode (``S11`` of ``S11 9QF``), or None."""
    text = re.sub(r"\s+", " ", str(raw or "")).strip().upper()
    if not text:
        return None
    outward = text.split(" ")[0] if " " in text else (text[:-3] if len(text) >= 5 else text)
    return outward if _DISTRICT.match(outward) else None


#: Removal reasons that say the charity itself came to an end (30 Nov 2026,
#: every reason in the extract). The others — a voluntary removal, an
#: exempt or excepted charity, one that ceased to be charitable, a
#: duplicate or an error — take a body off the register without ending it.
ENDING_REASONS = frozenset({
    "Ceased to exist", "Does not operate", "Amalgamated",
    "Funds transferred (incor)", "Funds transferred (gi)", "Funds transferred (s.74)",
    "Transfer of funds", "Funds spent up (s.75)", "Funds spent (by trustees)",
})


def status_class(bundle: dict[str, Any]) -> str:
    """``live`` / ``pending`` / ``terminal`` / ``unknown``.

    A registered charity that is insolvent, in administration or a CIO under
    a dissolution notice is pending. A removed charity is terminal only when
    the removal reason says it ended, and never for a charitable company:
    whether the company still exists is Companies House's to say. Any other
    removal is ``unknown`` — the finding still says it was removed."""
    cls = STATUSES.get(str(bundle.get("status") or "").strip(), "unknown")
    if cls == "live" and pending_reasons(bundle):
        return "pending"
    if cls == "terminal":
        if bundle.get("company_no") or bundle.get("charity_type") == "Charitable company":
            return "unknown"
        if str(bundle.get("removal_reason") or "").strip() not in ENDING_REASONS:
            return "unknown"
    return cls


def pending_reasons(bundle: dict[str, Any]) -> list[str]:
    """The register's flags that put a registered charity's future in doubt."""
    out: list[str] = []
    if bundle.get("insolvent"):
        out.append("insolvent")
    if bundle.get("in_administration"):
        out.append("in administration")
    if bundle.get("cio_dissolution_notice") or bundle.get("cio_dissolved"):
        out.append("CIO dissolution notice")
    return out


def report_label(name: str | None) -> str:
    text = (name or "").strip()
    return REPORT_WORDS.get(text.upper(), text.capitalize() if text.isupper() else text)


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``CCEW_DB_FILE`` or the data-root default — one function, so the
    reader, the boot download and the sweep's ``requires_files`` agree."""
    from ..cache import data_root

    configured = get_settings().ccew_db_file
    return Path(configured) if configured else data_root() / "ccew.sqlite"


#: Per thread: an index search runs in a worker thread (``index_conn``).
_SHARED: PerThreadConnections = PerThreadConnections()


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().ccew_db_file:
            logger.warning("ccew: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "ccew: index at %s has an unexpected schema (want %s); ignoring",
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
    """The extract's own date (``date_of_extract``)."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime(meta.get("cut") or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """Declare an index read as a snapshot: the extract's date is the
    register's clock, ``built_at`` is ours (Phase 314)."""
    meta = read_meta() if meta is None else meta
    cut = meta.get("cut") or ""
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=(
            f"Charity Commission register extract of {cut}"
            if cut else "Charity Commission register extract"
        ),
    )


def warm_index() -> dict[str, Any]:
    """Download the index at boot when absent; replace it when the release
    asset changed; keep it otherwise. Never raises — no index is a state
    this module models (``covers_lei`` is False, the source not announced)."""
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
    url = settings.ccew_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"ccew": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"ccew": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"ccew": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("ccew: asset check/download failed: %s", exc)
        return {"ccew": f"failed: {exc}"}


_CHARITY_COLUMNS = (
    "org_no, reg_no, suffix, name, charity_type, status, registered_on, removed_on,"
    " reporting_status, acc_start, acc_end, company_no, insolvent, in_administration,"
    " previously_excepted, is_cio, cio_dissolved, cio_dissolution_notice, locality,"
    " postcode_district"
)


def charity_record(key: str) -> dict[str, Any] | None:
    """The index's row for one charity key (``1089464`` / ``1089464-1``)."""
    conn = _shared_conn()
    if conn is None:
        return None
    number, suffix = split_number(key)
    row = conn.execute(
        f"SELECT {_CHARITY_COLUMNS} FROM charity WHERE reg_no = ? AND suffix = ?",
        (number, suffix),
    ).fetchone()
    return dict(row) if row is not None else None


def charity_for_company(company_number: str) -> str | None:
    """The charity key a Companies House number belongs to, or None.

    Only main charities carry a company number. A number on one charity
    answers that charity; on several, the one still registered, and nothing
    when that is not exactly one (a company re-registered under a new
    charity number keeps the old, removed row)."""
    conn = _shared_conn()
    company = normalise_ch_company_number(company_number)
    if conn is None or not company:
        return None
    try:
        rows = conn.execute(
            "SELECT reg_no, suffix, status FROM charity WHERE company_no = ?", (company,)
        ).fetchall()
    except sqlite3.Error:
        return None
    if len(rows) > 1:
        rows = [r for r in rows if r["status"] == "Registered"]
    if len(rows) != 1:
        return None
    row = rows[0]
    return f"{row['reg_no']}-{row['suffix']}" if row["suffix"] else str(row["reg_no"])


def _children(org_no: int) -> dict[str, list[dict[str, Any]]]:
    conn = _shared_conn()
    assert conn is not None
    trustees = [
        dict(r) for r in conn.execute(
            "SELECT trustee_id, name, is_chair, kind, appointed_on FROM trustee"
            " WHERE org_no = ? ORDER BY is_chair DESC, name", (org_no,),
        )
    ]
    other_names = [
        dict(r) for r in conn.execute(
            "SELECT name_type, name FROM other_name WHERE org_no = ? ORDER BY rowid", (org_no,)
        )
    ]
    events = [
        dict(r) for r in conn.execute(
            "SELECT ord, event_type, day, reason, assoc_reg_no, assoc_name FROM event"
            " WHERE org_no = ? ORDER BY ord, day", (org_no,),
        )
    ]
    reports = [
        dict(r) for r in conn.execute(
            "SELECT name, url, day FROM report WHERE org_no = ? ORDER BY day", (org_no,)
        )
    ]
    return {"trustees": trustees, "other_names": other_names, "events": events, "reports": reports}


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class CcewAdapter(SourceAdapter):
    """Source adapter for the Charity Commission's register (local index)."""

    id = "ccew"
    supplies = frozenset({"identity", "status", "officers"})

    lookup_derivers = (
        LookupDeriver(frozenset({CCEW_RA_CODE}), "gb_chc", normalise_charity_number),
    )
    lookup_pass_legal_name = True

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="Charity Commission for England and Wales — Register of Charities",
            homepage="https://register-of-charities.charitycommission.gov.uk/",
            description=(
                "The register of charities in England and Wales, read from a "
                "daily index of the Charity Commission's full register "
                "extract: name, type, registration and removal, reporting "
                "status, the company number of a charitable company, working "
                "and previous names, asset transfers, the Commission's "
                "regulatory reports, and the current trustees. Charities have "
                "no owners; trustees are listed as board members."
            ),
            license="OGL-3.0",
            attribution=(
                "Contains public sector information from the Register of "
                "Charities, Charity Commission for England and Wales, licensed "
                "under the Open Government Licence v3.0 "
                "(https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=True,
            country="GB",
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file, not on the LEI (the JAR gate)."""
        return index_available()

    @index_search
    def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        if kind != SearchKind.ENTITY or not (query or "").strip():
            return []
        conn = _shared_conn()
        if conn is None:
            return []
        q = query.strip()
        try:
            if has_name_index(conn):
                return self._hits(self._by_name(conn, q))
            # An index built before ``entity_fts``: a scan of the whole table.
            rows = conn.execute(
                f"SELECT {_CHARITY_COLUMNS} FROM charity WHERE name LIKE ?"
                " ORDER BY status = 'Registered' DESC, suffix = 0 DESC, name = ? DESC, name"
                " LIMIT 10",
                (f"%{q}%", q.upper()),
            ).fetchall()
        except sqlite3.Error:
            return []
        return self._hits(rows)

    @staticmethod
    def _by_name(conn: sqlite3.Connection, text: str) -> list[sqlite3.Row]:
        """Registered charities first, then unlinked ones, then an exact
        name, then the best match."""
        numbers = preferred_rowids(conn, text)
        place = {number: n for n, number in enumerate(numbers)}
        rows = conn.execute(
            f"SELECT org_no AS row_id, {_CHARITY_COLUMNS} FROM charity"
            f" WHERE org_no IN ({','.join('?' * len(numbers))})",
            numbers,
        ).fetchall()
        rows.sort(key=lambda r: (
            r["status"] != "Registered", r["suffix"] != 0, r["name"] != text.upper(),
            place[r["row_id"]],
        ))
        return rows[:SHOWN]

    def _hits(self, rows: list[sqlite3.Row]) -> list[SourceHit]:
        if not rows:
            return []
        declare_snapshot()
        return [self._search_hit(dict(row)) for row in rows]

    @staticmethod
    def _search_hit(row: dict[str, Any]) -> SourceHit:
        key = f"{row['reg_no']}-{row['suffix']}" if row["suffix"] else str(row["reg_no"])
        segments = [f"GB-CHC {key}"]
        if row.get("charity_type"):
            segments.append(str(row["charity_type"]).lower())
        if row.get("status") and row["status"] != "Registered":
            segments.append(str(row["status"]).lower())
        return SourceHit(
            source_id="ccew",
            hit_id=key,
            kind=SearchKind.ENTITY,
            name=row.get("name") or f"Charity {key}",
            summary=" · ".join(segments),
            identifiers={"gb_chc": key},
            raw={"reg_no": row["reg_no"], "suffix": row["suffix"]},
            is_stub=False,
            liveness="snapshot",
        )

    def _stub(self, key: str, legal_name: str) -> dict[str, Any]:
        """Nothing was read: no index, or not a number. Dropped by the pipeline."""
        number, suffix = split_number(key) if key else ("", 0)
        return {
            "source_id": self.id,
            "key": key,
            "reg_no": number,
            "suffix": suffix,
            "name": legal_name or "",
            "legal_name": legal_name,
            "trustees": [],
            "link": DOWNLOAD_URL,
            "is_stub": True,
        }

    def _not_in_index(self, key: str, legal_name: str, meta: dict[str, str]) -> dict[str, Any]:
        """The index answered and holds no such charity — a note card."""
        bundle = self._stub(key, legal_name)
        bundle.update({
            "is_stub": False,
            "not_found": True,
            "coverage_note": COVERAGE_NOT_IN_INDEX,
            "cut": meta.get("cut"),
        })
        return bundle

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """Return the index's record for one charity.

        ``hit_id`` is a charity key (``1089464``, ``1089464-1``) as the lookup
        derives it from GLEIF's ``registeredAs`` or from a charitable
        company's number; ``legal_name`` is GLEIF's name, used for the card
        when the register holds nothing.
        """
        try:
            key = normalise_charity_number(hit_id)
        except ValueError:
            logger.warning("ccew: not a charity number: %r", hit_id)
            return self._stub("", legal_name)
        if _shared_conn() is None:
            return self._stub(key, legal_name)
        try:
            row = charity_record(key)
            meta = read_meta()
            # Declared as soon as the index has answered: "not in it" is what the
            # read found, and a note card must say which snapshot was read.
            declare_snapshot(meta)
            if row is None:
                return self._not_in_index(key, legal_name, meta)
            children = _children(int(row["org_no"]))
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The charity register index could not be read; the card shows "
                "nothing from the register. This is not a confirmation that "
                "the register holds nothing.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(key, legal_name)

        removals = [e for e in children["events"] if e.get("event_type") == "Removed"]
        bundle: dict[str, Any] = {
            "source_id": self.id,
            "key": key,
            "org_no": int(row["org_no"]),
            "reg_no": str(row["reg_no"]),
            "suffix": int(row["suffix"]),
            "name": row.get("name") or legal_name or f"Charity {key}",
            "legal_name": legal_name,
            "charity_type": row.get("charity_type"),
            "status": row.get("status"),
            "registered_on": row.get("registered_on"),
            "removed_on": row.get("removed_on"),
            "removal_reason": (removals[-1].get("reason") if removals else None),
            "reporting_status": row.get("reporting_status"),
            "acc_start": row.get("acc_start"),
            "acc_end": row.get("acc_end"),
            "company_no": row.get("company_no"),
            "insolvent": bool(row.get("insolvent")),
            "in_administration": bool(row.get("in_administration")),
            "previously_excepted": bool(row.get("previously_excepted")),
            "is_cio": bool(row.get("is_cio")),
            "cio_dissolved": bool(row.get("cio_dissolved")),
            "cio_dissolution_notice": row.get("cio_dissolution_notice"),
            "locality": row.get("locality"),
            "postcode_district": row.get("postcode_district"),
            **children,
            "cut": meta.get("cut"),
            "link": RECORD_URL.format(org_no=int(row["org_no"])),
            "is_stub": False,
        }
        bundle["status_class"] = status_class(bundle)
        validate_raw("ccew", CcewBundle, bundle)
        return bundle
