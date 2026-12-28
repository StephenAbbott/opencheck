"""Australia — ASIC's company register, from its weekly open-data extract.

An **index-tier** register source, the ``ccew`` shape: the lookup reads a
SQLite index of the Australian Securities and Investments Commission's
company dataset, downloaded at boot from the ``asic-companies-index`` release
asset (``ASIC_COMPANIES_DB_URL``) and replaced when the asset changes.
Dispatch is gated on the index being present (``covers_lei``); a number the
index does not hold is a note card, never a failure. The index is rebuilt
weekly by ``.github/workflows/refresh-asic-companies-index.yml`` running
``scripts/build_asic_companies_index.py`` — data.gov.au answers a datacentre
address.

What the register publishes
---------------------------
Every company registered with ASIC (about 4.2 million on the 1 December 2026
file) and the companies **deregistered in the past year only**: name, the
Australian Company Number (the Australian Registered Body Number for a
foreign company or a registrable Australian body), type, class, sub-class
(a listed public company is one), status, registration and deregistration
dates, the state a pre-1991 company was first registered in, the ABN, and
former names. **No officers, no shareholders, no beneficial owners**: they
are on ASIC's paid extracts, not in the open data, and the finding never
says "none on file".

Alongside it, ASIC's register of banned and disqualified **organisations**
(15 rows on 23 Nov 2026) is joined on the ACN and said as a fact on the card
and a note in the BODS — never a signal (Stephen's decision 4, 1 Dec 2026).
The banned and disqualified *persons*, the business names register, the
auditors, licensees and advisers are not read.

How a lookup reaches it
-----------------------
GLEIF files the ACN under **RA000014** (17,591 ISSUED records on the
1 Dec 2026 Golden Copy, every one nine digits). ``abr_australia`` already
derives ``au_acn`` from it, so this source dispatches on the same key
(``lookup_dispatch_keys``, the ``rpvs_slovakia`` pattern). 17,483 resolve;
the 108 misses are managed investment schemes, which GLEIF files with their
ARSN — a register this extract does not carry.

**A name gate.** A trust has no ACN, so GLEIF files a trust under its
trustee company's: "The Trustee for Austral 151 Trust" → ARCSIDE PTY LTD.
When GLEIF's name is a trust's or a fund's and no name the register holds
for the company is, the card says the number is the trustee company's and
maps nothing (25 ISSUED records). Any other disagreement is a note card too
(about 10); "Pty Ltd" against "Proprietary Limited", and a name GLEIF holds
only in Chinese, agree.

Stephen's decisions (1 Dec 2026, the Notion ticket): 1 the whole register,
weekly; 2 the index on the data root, re-downloaded at boot (a config switch
moves it to the persistent disk); 3 ``AU-ACN`` register lookups, with ASIC
first and ABR when ASIC holds no record; 4 banned organisations as a fact,
never a signal; 5 business names, banned persons, auditors and advisers left
out.

Licence: CC BY 3.0 AU, ASIC via data.gov.au.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .. import degradation, names, provenance
from ..config import get_settings
from .base import SearchKind, SourceAdapter, SourceHit, SourceInfo
from .schemas import validate_raw
from .schemas.asic_companies import AsicCompaniesBundle

logger = logging.getLogger(__name__)

#: GLEIF's Registration Authority code for ASIC's company register.
ASIC_RA_CODE: str = "RA000014"

#: ``meta.schema_version`` the reader accepts.
INDEX_SCHEMA_VERSION = "1"

DATASET_URL = "https://data.gov.au/data/dataset/asic-companies"
BANNED_DATASET_URL = "https://data.gov.au/data/dataset/asic-banned-disqualified-org"

#: The register's company types (the help file's data dictionary, 11 July
#: 2025). ``CCIV`` is in the file and not in the dictionary: the corporate
#: collective investment vehicle, registrable since 1 July 2022.
TYPE_WORDS: dict[str, str] = {
    "APTY": "Australian proprietary company",
    "APUB": "Australian public company",
    "FNOS": "foreign company registered in Australia",
    "RACN": "registrable Australian body",
    "CCIV": "corporate collective investment vehicle",
}

#: Types whose number in the ACN column is an ARBN (the help file says so
#: for ``RACN``; a foreign company is allotted an ARBN on registration,
#: Corporations Act s 601CE).
ARBN_TYPES = frozenset({"FNOS", "RACN"})

CLASS_WORDS: dict[str, str] = {
    "LMSH": "limited by shares",
    "LMGT": "limited by guarantee",
    "LMSG": "limited by shares and guarantee",
    "NLIA": "no liability company",
    "UNLM": "unlimited company",
}

SUBCLASS_WORDS: dict[str, str] = {
    "EXPT": "exempt proprietary company",
    "HUNT": "proprietary home unit company",
    "LISN": "licensed to omit 'Limited' from its name",
    "LISS": "superannuation trustee company licensed to omit 'Limited'",
    "LIST": "listed public company",
    "NEXT": "non-exempt proprietary company",
    "NLTD": "non-profit public company registered without 'Limited'",
    "PNPC": "proprietary non-profit company",
    "PROP": "proprietary company",
    "PSTC": "proprietary superannuation trustee company",
    "PUBF": "foreign company required to lodge a balance sheet",
    "RACA": "registrable Australian corporation (association)",
    "RACO": "registrable Australian corporation (non-association)",
    "STFI": "small transferring financial institution",
    "ULSN": "unlisted public non-profit company",
    "ULSS": "unlisted public superannuation trustee company",
    "ULST": "unlisted public company",
}

#: The status codes, in the help file's words.
STATUS_WORDS: dict[str, str] = {
    "REGD": "Registered",
    "DRGD": "Deregistered",
    "EXAD": "External administration (in receivership or liquidation)",
    "SOFF": "Strike-off action in progress",
    "NOAC": "Not active",
    "NRGD": "Not registered",
    "DISS": "Dissolved by special Act of Parliament",
    "CNCL": "Cancelled (transferred to another law or Act)",
    "DIV3": "Registration transferred under Division 3",
    "PEND": "Pending",
    "PROV": "Provisional",
}

#: Status code → liveness. ``CNCL`` moves a body to another law, which does
#: not end it; ``NOAC`` and the rest say nothing either way.
STATUS_CLASS: dict[str, str] = {
    "REGD": "live",
    "SOFF": "pending",
    "EXAD": "pending",
    "DRGD": "terminal",
    "DISS": "terminal",
}

COVERAGE_NOT_IN_INDEX = (
    "This number is not in ASIC's open company extract as indexed. The "
    "extract keeps deregistered companies for one year only; GLEIF may also "
    "hold a scheme's ARSN, which this register does not carry."
)

#: Words that make a name a trust's or a fund's (a trust has no ACN).
_TRUST_WORDS = re.compile(r"\b(TRUST|TRUSTEE|ATF|FUND|SUPERANNUATION)\b", re.IGNORECASE)

_AU_FORM_WORDS = (
    (re.compile(r"\bPROPRIETARY\b", re.IGNORECASE), "PTY"),
    (re.compile(r"\bLIMITED\b", re.IGNORECASE), "LTD"),
    (re.compile(r"\bPTY\.", re.IGNORECASE), "PTY"),
    (re.compile(r"\bLTD\.", re.IGNORECASE), "LTD"),
)


def acn_check_digit_ok(digits: str) -> bool:
    """ASIC's check digit: weights 8…1 over the first eight digits; the
    complement of the sum mod 10 (10 → 0) is the ninth."""
    if len(digits) != 9 or not digits.isdigit():
        return False
    total = sum(int(d) * w for d, w in zip(digits[:8], range(8, 0, -1), strict=True))
    return (10 - total % 10) % 10 == int(digits[8])


def normalise_acn(raw: str) -> str:
    """The nine-digit ACN (or ARBN) for a filed value: ``004 085 616`` →
    ``004085616``. Raises ``ValueError`` for anything that is not nine digits
    with a valid check digit — an ABN filed under RA000014 in error — so the
    source is skipped rather than asked about a number it cannot hold."""
    digits = re.sub(r"\D", "", str(raw or ""))
    if len(digits) != 9 or not acn_check_digit_ok(digits):
        raise ValueError(f"not an ACN: {raw!r}")
    return digits


def display_acn(acn: str) -> str:
    """``004085616`` → ``004 085 616``, ASIC's own spacing."""
    return f"{acn[:3]} {acn[3:6]} {acn[6:]}" if len(acn) == 9 else acn


def display_abn(abn: str) -> str:
    """``89000000019`` → ``89 000 000 019``."""
    return f"{abn[:2]} {abn[2:5]} {abn[5:8]} {abn[8:]}" if len(abn) == 11 else abn


def status_class(bundle: dict[str, Any]) -> str:
    """``live`` / ``pending`` / ``terminal`` / ``unknown``."""
    return STATUS_CLASS.get(str(bundle.get("status") or "").strip().upper(), "unknown")


def number_kind(company_type: str | None) -> str:
    """``ARBN`` for a foreign company or a registrable body, else ``ACN``."""
    return "ARBN" if (company_type or "").upper() in ARBN_TYPES else "ACN"


def _au_fold(name: str) -> str:
    text = name
    for pattern, word in _AU_FORM_WORDS:
        text = pattern.sub(word, text)
    return text


def is_trust_name(name: str | None) -> bool:
    return bool(_TRUST_WORDS.search(name or ""))


def name_check(legal_name: str | None, bundle: dict[str, Any]) -> str:
    """``agrees``, ``trustee`` or ``differs``.

    * An empty name, or one GLEIF holds only in a dense script (Chinese,
      Japanese), cannot contradict the number: ``agrees``.
    * A trust's or a fund's name against a register that holds no such name
      for the company is ``trustee``, whatever else agrees: the LEI is the
      trust's and the number its trustee company's.
    * Otherwise the current name or a former one must agree
      (``names.register_names_agree``), "Proprietary Limited" read as
      "Pty Ltd".
    """
    wanted = " ".join(str(legal_name or "").split())
    if not wanted or names.has_dense_script(wanted):
        return "agrees"
    held = [str(n) for n in [bundle.get("name"), *(bundle.get("former_names") or [])] if n]
    if is_trust_name(wanted) and not any(is_trust_name(n) for n in held):
        return "trustee"
    for candidate in held:
        if names.register_names_agree(wanted, candidate) or names.register_names_agree(
            _au_fold(wanted), _au_fold(candidate)
        ):
            return "agrees"
    return "differs"


# ---------------------------------------------------------------------------
# Index access
# ---------------------------------------------------------------------------


def db_path() -> Path:
    """``ASIC_COMPANIES_DB_FILE`` or the data-root default — one function, so
    the reader, the boot download and the sweep's ``requires_files`` agree."""
    from ..cache import data_root

    configured = get_settings().asic_companies_db_file
    return Path(configured) if configured else data_root() / "asic_companies.sqlite"


_SHARED: dict[str, sqlite3.Connection | None] = {}


def _connect() -> sqlite3.Connection | None:
    path = db_path()
    if not path.exists():
        if get_settings().asic_companies_db_file:
            logger.warning("asic_companies: index not found at %s", path)
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        version = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()
    except sqlite3.Error:
        version = None
    if not version or version[0] != INDEX_SCHEMA_VERSION:
        logger.warning(
            "asic_companies: index at %s has an unexpected schema (want %s); ignoring",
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
    """The day ASIC published the extract (the resource's last-modified day)."""
    meta = read_meta() if meta is None else meta
    try:
        return datetime.strptime(meta.get("cut") or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        return None


def declare_snapshot(meta: dict[str, str] | None = None) -> None:
    """Declare an index read as a snapshot: the extract's publication day is
    the register's clock, ``built_at`` is ours (Phase 314)."""
    meta = read_meta() if meta is None else meta
    cut = meta.get("cut") or ""
    provenance.record_snapshot(
        retrieved_at=provenance.parse_moment(meta.get("built_at")),
        source_as_of=cut_date(meta),
        detail=f"ASIC company extract of {cut}" if cut else "ASIC company extract",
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
    url = settings.asic_companies_db_url
    if not url:
        state = "present" if path.exists() else "absent"
        return {"asic_companies": f"{state}: {path} (no URL)"}
    try:
        last_modified: str | None = None
        if path.exists():
            decision, last_modified = asset_check(url, path)
            if decision == "keep":
                if last_modified and read_file_meta(path).get(ASSET_STAMP_KEY) is None:
                    record_asset_stamp(path, last_modified)
                return {"asic_companies": f"already present: {path}"}
            outcome = "replaced"
        else:
            outcome = "downloaded"
        downloaded, elapsed = download_db(url, path, last_modified=last_modified)
        reset_connection()
        return {"asic_companies": f"{outcome}: {path} ({downloaded} bytes in {elapsed:.1f}s)"}
    except Exception as exc:  # noqa: BLE001 — no index is a state, not a crash
        logger.warning("asic_companies: asset check/download failed: %s", exc)
        return {"asic_companies": f"failed: {exc}"}


_COMPANY_COLUMNS = (
    "acn, name, type, class, subclass, status, registered_on, deregistered_on,"
    " prev_state, state_number, abn, name_since"
)


def company_record(acn: str) -> dict[str, Any] | None:
    """The index's row for one ACN (or ARBN), with its former names and any
    banned-organisation entries."""
    conn = _shared_conn()
    if conn is None:
        return None
    row = conn.execute(
        f"SELECT {_COMPANY_COLUMNS} FROM company WHERE acn = ?", (acn,)
    ).fetchone()
    if row is None:
        return None
    record = dict(row)
    record["former_names"] = [
        str(r[0]) for r in conn.execute(
            "SELECT name FROM former_name WHERE acn = ? ORDER BY rowid", (acn,)
        )
    ]
    record["bans"] = banned_entries(acn)
    return record


def banned_entries(acn: str) -> list[dict[str, Any]]:
    """ASIC's banned and disqualified organisations entries for one ACN."""
    conn = _shared_conn()
    if conn is None:
        return []
    return [
        dict(r) for r in conn.execute(
            "SELECT kind, start_on, end_on, permanent, url, comment FROM banned_org"
            " WHERE acn = ? ORDER BY start_on", (acn,),
        )
    ]


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class AsicCompaniesAdapter(SourceAdapter):
    """Source adapter for ASIC's company register (local index)."""

    id = "asic_companies"
    supplies = frozenset({"identity", "status"})

    # ``au_acn`` is derived from RA000014 by abr_australia's deriver.
    lookup_dispatch_keys = ("au_acn",)
    lookup_pass_legal_name = True

    @property
    def info(self) -> SourceInfo:
        return SourceInfo(
            id=self.id,
            name="ASIC company register",
            homepage=DATASET_URL,
            description=(
                "Australia's company register, read from a weekly index of "
                "the Australian Securities and Investments Commission's open "
                "company extract: name, ACN (ARBN for a foreign company), "
                "type, class, sub-class, status, registration and "
                "deregistration dates, ABN and former names, with ASIC's "
                "banned and disqualified organisations register joined on "
                "the ACN. The open data carries no officers, shareholders "
                "or beneficial owners; deregistered companies are kept for "
                "one year."
            ),
            license="CC-BY-3.0-AU",
            attribution=(
                "Contains data from the Australian Securities and Investments "
                "Commission (ASIC) Company and Banned and Disqualified "
                "Organisations datasets, data.gov.au, used under CC BY 3.0 AU "
                "(https://creativecommons.org/licenses/by/3.0/au/). ASIC does "
                "not endorse OpenCheck or this use."
            ),
            supports=[SearchKind.ENTITY],
            requires_api_key=False,
            live_available=index_available(),
            is_national_register=True,
            country="AU",
        )

    def covers_lei(self, lei: str) -> bool:
        """Gate dispatch on the index file, not on the LEI (the JAR gate)."""
        return index_available()

    async def search(self, query: str, kind: SearchKind) -> list[SourceHit]:
        """No name search: the index has no name index (it would add about
        150 MB), and ABR answers Australian name searches live."""
        return []

    def _stub(self, acn: str, legal_name: str) -> dict[str, Any]:
        """Nothing was read: no index, or not a number. Dropped by the pipeline."""
        return {
            "source_id": self.id,
            "acn": acn,
            "name": legal_name or "",
            "legal_name": legal_name,
            "former_names": [],
            "bans": [],
            "link": DATASET_URL,
            "is_stub": True,
        }

    def _note(self, acn: str, legal_name: str, meta: dict[str, str], **extra: Any) -> dict[str, Any]:
        bundle = self._stub(acn, legal_name)
        bundle.update({"is_stub": False, "cut": meta.get("cut"), **extra})
        return bundle

    async def fetch(self, hit_id: str, *, legal_name: str = "") -> dict[str, Any]:
        """Return the index's record for one ACN.

        ``hit_id`` is the ACN as the lookup derives it from GLEIF's
        ``registeredAs`` under RA000014; ``legal_name`` is GLEIF's name, used
        for the name gate and for the card when the register holds nothing.
        """
        try:
            acn = normalise_acn(hit_id)
        except ValueError:
            logger.warning("asic_companies: not an ACN: %r", hit_id)
            return self._stub("", legal_name)
        if _shared_conn() is None:
            return self._stub(acn, legal_name)
        try:
            row = company_record(acn)
            meta = read_meta()
            # Declared as soon as the index has answered: "not in it" is what the
            # read found, and a note card must say which snapshot was read.
            declare_snapshot(meta)
        except sqlite3.Error as exc:
            degradation.record(
                self.id,
                "The ASIC company index could not be read; the card shows "
                "nothing from the register. This is not a confirmation that "
                "the register holds nothing.",
                reason=degradation.reason_for_failure(type(exc).__name__),
            )
            return self._stub(acn, legal_name)
        if row is None:
            return self._note(
                acn, legal_name, meta, not_found=True, coverage_note=COVERAGE_NOT_IN_INDEX
            )

        bundle: dict[str, Any] = {
            "source_id": self.id,
            "acn": acn,
            "number_kind": number_kind(row.get("type")),
            "name": row.get("name") or legal_name or f"ACN {display_acn(acn)}",
            "legal_name": legal_name,
            "type": row.get("type"),
            "company_class": row.get("class"),
            "subclass": row.get("subclass"),
            "status": row.get("status"),
            "registered_on": row.get("registered_on"),
            "deregistered_on": row.get("deregistered_on"),
            "prev_state": row.get("prev_state"),
            "state_number": row.get("state_number"),
            "abn": row.get("abn"),
            "name_since": row.get("name_since"),
            "former_names": row.get("former_names") or [],
            "bans": row.get("bans") or [],
            "cut": meta.get("cut"),
            "banned_cut": meta.get("banned_cut"),
            "link": DATASET_URL,
            "is_stub": False,
        }
        bundle["status_class"] = status_class(bundle)
        check = name_check(legal_name, bundle)
        if check != "agrees":
            # A note card: the register's company is not GLEIF's subject. Its
            # name is said, nothing is mapped and no identifier is asserted.
            note = self._note(
                acn, legal_name, meta,
                name_mismatch=check == "differs",
                trustee_mismatch=check == "trustee",
                registered_name=bundle["name"],
            )
            validate_raw("asic_companies", AsicCompaniesBundle, note)
            return note
        validate_raw("asic_companies", AsicCompaniesBundle, bundle)
        return bundle
